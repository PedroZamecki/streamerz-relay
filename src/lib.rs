//! Self-hosted Kick webhook relay. Kick posts signed events here; paired desktops listen on a
//! WebSocket and check Kick's signature themselves, so the relay can't invent or change an event.
//! The wire format is the Node relay's (streamerz-web/vps-relay), so desktops need no change.
pub mod config;
pub mod events;
#[cfg(feature = "bench")]
pub mod fake;
pub mod kick;
pub mod store;

use axum::body::Bytes;
use axum::extract::FromRequestParts;
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header as name};
use base64::Engine;
use config::{Auth, Config};
use events::{FOLLOW, Mask, SUPPORTED};
use futures_util::SinkExt;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use kick::{Kick, integer};
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use store::{Replay, Room, Store, Sub};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::{OwnedMutexGuard, Semaphore, mpsc};

pub type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Takes a lock also after someone panicked holding it: one bad request must not stop all those after it.
pub(crate) trait Held<T> {
    fn held(&self) -> MutexGuard<'_, T>;
}

impl<T> Held<T> for Mutex<T> {
    fn held(&self) -> MutexGuard<'_, T> {
        self.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub const HOOK: &str = "/api/v1/kick/events";
const FEED: &str = "/api/v1/desktop/kick/";
const BODY_LIMIT: usize = 64 * 1024;
const CLIENTS_PER_BROADCASTER: usize = 8;
/// Events a desktop may fall behind by before it is dropped; it resumes from its last one.
const QUEUE: usize = 4096;
/// A desktop that takes this long to take one message is gone.
const SEND_TIMEOUT: Duration = Duration::from_secs(10);
/// A webhook's body has this long to arrive.
const BODY_TIMEOUT: Duration = Duration::from_secs(10);
const FRESH_MS: i64 = 300_000;
const SWEEP: Duration = Duration::from_secs(300);
static HEADERS: [(HeaderName, HeaderValue); 4] = [
    (name::CACHE_CONTROL, HeaderValue::from_static("no-store")),
    (
        name::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    ),
    (
        name::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    ),
    (name::X_FRAME_OPTIONS, HeaderValue::from_static("DENY")),
];

type Request = hyper::Request<Incoming>;
type Response = hyper::Response<Full<Bytes>>;

pub fn system_clock() -> Clock {
    Arc::new(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    })
}

pub struct Options {
    /// Events kept per broadcaster.
    pub cap: usize,
    /// How long events are kept, in milliseconds.
    pub ttl: i64,
    pub heartbeat: Duration,
    /// In streamerz mode, how often a desktop proves its session again.
    pub renew_ms: i64,
    pub clock: Clock,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            cap: 5000,
            ttl: 86_400_000,
            heartbeat: Duration::from_secs(30),
            renew_ms: 900_000,
            clock: system_clock(),
        }
    }
}

struct Client {
    mask: Mask,
    tx: mpsc::Sender<Utf8Bytes>,
}

/// Per broadcaster, only while the process runs.
#[derive(Default)]
struct Live {
    clients: HashMap<u64, Client>,
    /// Desktops accepted but not yet joined.
    pending: usize,
    /// Subscription work running or waiting.
    busy: usize,
    idle: Option<tokio::task::AbortHandle>,
    refused: Vec<&'static str>,
}

impl Live {
    fn active(&self) -> bool {
        !self.clients.is_empty() || self.pending > 0 || self.busy > 0
    }
}

struct Shared {
    store: Store,
    live: HashMap<u64, Live>,
}

pub struct Relay {
    pub config: Config,
    kick: Kick,
    opts: Options,
    started: i64,
    shared: Mutex<Shared>,
    locks: Mutex<HashMap<u64, Arc<tokio::sync::Mutex<()>>>>,
    last_webhook_at: AtomicI64,
    closed: AtomicBool,
    next_client: AtomicU64,
}

/// The envelope a desktop gets, fields in this order.
#[derive(Serialize)]
struct Envelope<'a> {
    id: &'a str,
    time: &'a str,
    signature: &'a str,
    #[serde(rename = "eventType")]
    event_type: &'a str,
    #[serde(rename = "eventVersion")]
    event_version: &'a str,
    body: &'a str,
}

fn reply(status: u16, body: Option<Value>) -> Response {
    let (kind, body) = match body {
        Some(body) => (
            (name::CONTENT_TYPE, "application/json"),
            Bytes::from(body.to_string()),
        ),
        None => ((name::CONTENT_LENGTH, "0"), Bytes::new()),
    };
    let mut response = Response::new(Full::new(body));
    *response.status_mut() = StatusCode::from_u16(status).expect("status");
    let headers = response.headers_mut();
    headers.extend(HEADERS.iter().cloned());
    headers.insert(kind.0, HeaderValue::from_static(kind.1));
    response
}

fn error(status: u16, code: &str) -> Response {
    reply(status, Some(json!({ "error": code })))
}

fn iso(ms: i64) -> String {
    let at = time::OffsetDateTime::from_unix_timestamp_nanos(ms as i128 * 1_000_000)
        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
    let format = time::macros::format_description!(
        "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z"
    );
    at.format(&format).unwrap_or_default()
}

fn ulid(text: &str) -> bool {
    text.len() == 26
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b.is_ascii_alphabetic() && !b"IiLlOoUu".contains(&b)))
}

fn signature_shape(text: &str) -> bool {
    let body = text.trim_end_matches('=');
    text.len() - body.len() <= 2
        && (300..=700).contains(&body.len())
        && body
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/')
}

fn bearer(text: &str) -> bool {
    let Some(token) = text.strip_prefix("Bearer ") else {
        return false;
    };
    let body = token.trim_end_matches('=');
    !body.is_empty()
        && body
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.~+/-".contains(&b))
}

fn truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_f64().is_some_and(|f| f != 0.0),
        Some(Value::String(s)) => !s.is_empty(),
        Some(_) => true,
    }
}

/// What the relay looks at in Kick's body; the rest is only skipped over.
#[derive(Deserialize)]
struct Payload {
    #[serde(default)]
    broadcaster: Value,
    #[serde(default, deserialize_with = "present")]
    broadcaster_user_id: Option<Value>,
    #[serde(default)]
    follower: Value,
}

/// Tells a null from nothing at all.
fn present<'de, D: Deserializer<'de>>(value: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(value).map(Some)
}

impl Payload {
    /// The channel it belongs to, or None when it doesn't name exactly one.
    fn broadcaster(&self) -> Option<u64> {
        let by_user = self.broadcaster.get("user_id").map(integer);
        let by_id = self.broadcaster_user_id.as_ref().map(integer);
        match (by_user, by_id) {
            (Some(one), Some(other)) if one != other => None,
            (one, other) => one.or(other)?,
        }
    }

    /// Whether it names who followed, or says it can't.
    fn names_follower(&self) -> bool {
        self.follower.get("user_id").and_then(integer).is_some()
            || truthy(self.follower.get("is_anonymous"))
    }
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// Counts subscription work for a broadcaster while it runs or waits, and stops counting on drop.
struct Busy {
    relay: Arc<Relay>,
    uid: u64,
}

impl Drop for Busy {
    fn drop(&mut self) {
        if let Some(live) = self.relay.shared.held().live.get_mut(&self.uid) {
            live.busy -= 1;
        }
    }
}

/// A desktop accepted but not yet joined. Dropped before it joined, the channel is idle again.
struct Pending {
    relay: Arc<Relay>,
    uid: u64,
    joined: bool,
}

impl Drop for Pending {
    fn drop(&mut self) {
        if self.joined {
            return;
        }
        if let Some(live) = self.relay.shared.held().live.get_mut(&self.uid) {
            live.pending -= 1;
        }
        self.relay
            .schedule_idle(self.uid, self.relay.config.idle_ms);
    }
}

impl Relay {
    pub fn new(config: Config, opts: Options) -> std::io::Result<Arc<Relay>> {
        let kick = Kick::new(
            &config.kick_api,
            &config.kick_token_url,
            &config.client_id,
            &config.client_secret,
            opts.clock.clone(),
        );
        let store = Store::open(&config.data_dir, opts.cap, opts.ttl)?;
        let started = (opts.clock)();
        let relay = Arc::new(Relay {
            config,
            kick,
            opts,
            started,
            shared: Mutex::new(Shared {
                store,
                live: HashMap::new(),
            }),
            locks: Mutex::new(HashMap::new()),
            last_webhook_at: AtomicI64::new(i64::MIN),
            closed: AtomicBool::new(false),
            next_client: AtomicU64::new(1),
        });
        Ok(relay)
    }

    /// Starts the timers: idle unsubscribes for subscriptions held before a restart, and the sweep.
    /// Needs a Tokio runtime.
    pub fn start(self: &Arc<Self>) {
        let held: Vec<u64> = self
            .shared
            .held()
            .store
            .rooms
            .iter()
            .filter(|(_, r)| !r.subs.is_empty())
            .map(|(id, _)| *id)
            .collect();
        for uid in held {
            self.schedule_idle(uid, self.config.idle_ms);
        }
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut every = tokio::time::interval_at(tokio::time::Instant::now() + SWEEP, SWEEP);
            loop {
                every.tick().await;
                let Some(relay) = weak.upgrade() else { break };
                if relay.closed.load(Ordering::Relaxed) {
                    break;
                }
                relay.sweep();
            }
        });
    }

    fn now(&self) -> i64 {
        (self.opts.clock)()
    }

    fn log(&self, text: &str) {
        eprintln!("{text}");
    }

    fn lock_for(&self, uid: u64) -> Arc<tokio::sync::Mutex<()>> {
        self.locks.held().entry(uid).or_default().clone()
    }

    fn busy(self: &Arc<Self>, uid: u64) -> Busy {
        self.shared.held().live.entry(uid).or_default().busy += 1;
        let relay = self.clone();
        Busy { relay, uid }
    }

    /// Drops expired events, and the broadcasters with nothing left. Runs every five minutes.
    pub fn sweep(&self) {
        let mut shared = self.shared.held();
        let Shared { store, live } = &mut *shared;
        let now = self.now();
        let ids: Vec<u64> = store.rooms.keys().copied().collect();
        for uid in ids {
            let busy = live.get(&uid).is_some_and(Live::active);
            if let Err(e) = store.sweep(uid, busy, now) {
                self.log(&format!("could not sweep: {:?}", e.kind()));
            }
        }
        live.retain(|uid, l| l.active() || l.idle.is_some() || store.rooms.contains_key(uid));
        let kept: BTreeSet<u64> = live.keys().copied().collect();
        self.locks
            .held()
            .retain(|uid, lock| kept.contains(uid) || Arc::strong_count(lock) > 1);
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::Relaxed);
        let mut shared = self.shared.held();
        for live in shared.live.values_mut() {
            if let Some(idle) = live.idle.take() {
                idle.abort();
            }
            // Dropping the senders ends every desktop's task.
            live.clients.clear();
        }
    }

    fn schedule_idle(self: &Arc<Self>, uid: u64, delay: u64) {
        let mut shared = self.shared.held();
        let live = shared.live.entry(uid).or_default();
        if let Some(idle) = live.idle.take() {
            idle.abort();
        }
        // 0 keeps the subscriptions, so events queue while no desktop listens.
        if self.closed.load(Ordering::Relaxed)
            || self.config.idle_ms == 0
            || !live.clients.is_empty()
            || live.pending > 0
        {
            return;
        }
        let relay = self.clone();
        let task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(delay)).await;
            if let Some(live) = relay.shared.held().live.get_mut(&uid) {
                live.idle = None;
            }
            relay.unsubscribe_idle(uid, delay).await;
        });
        live.idle = Some(task.abort_handle());
    }

    async fn unsubscribe_idle(self: &Arc<Self>, uid: u64, delay: u64) {
        let lock = self.lock_for(uid);
        let _busy = self.busy(uid);
        let _one = lock.lock().await;
        let owned: Vec<String> = {
            let shared = self.shared.held();
            let listening = shared
                .live
                .get(&uid)
                .is_some_and(|l| !l.clients.is_empty() || l.pending > 0);
            match shared.store.rooms.get(&uid) {
                Some(room) if !listening => room
                    .subs
                    .values()
                    .filter(|s| s.owned)
                    .map(|s| s.id.clone())
                    .collect(),
                _ => return,
            }
        };
        if !owned.is_empty() && self.kick.remove(&owned).await.is_err() {
            drop(_one);
            drop(_busy);
            self.schedule_idle(uid, delay.max(60_000));
            return;
        }
        let mut shared = self.shared.held();
        shared.store.room(uid).subs.clear();
        if let Err(e) = shared.store.save_subscriptions(uid) {
            self.log(&format!("could not save subscriptions: {:?}", e.kind()));
        }
    }

    /// Makes sure Kick sends `mask`'s events for the channel. Runs under the broadcaster's lock.
    async fn subscribe(&self, uid: u64, mask: Mask) -> Result<(), &'static str> {
        let names: Vec<&'static str> = mask.names().collect();
        let current = {
            let mut shared = self.shared.held();
            let listening = shared.live.get(&uid).is_some_and(|l| !l.clients.is_empty());
            let room = shared.store.room(uid);
            // With another desktop listening, what is already subscribed needs no second look.
            if listening && names.iter().all(|n| room.subs.contains_key(*n)) {
                return Ok(());
            }
            room.subs.clone()
        };
        let list = self.kick.list(Some(uid)).await?;
        let found = |name: &str| {
            list.iter()
                .find(|row| {
                    row["event"] == name
                        && row["version"] == 1
                        && integer(&row["broadcaster_user_id"]) == Some(uid)
                        && row["method"] == "webhook"
                })
                .and_then(|row| row["id"].as_str().map(str::to_owned))
        };
        let mut next = current.clone();
        let mut missing = vec![];
        for name in &names {
            match found(name) {
                Some(id) => {
                    let owned = current.get(*name).is_some_and(|s| s.id == id && s.owned);
                    next.insert(name.to_string(), Sub { id, owned });
                }
                None => {
                    next.remove(*name);
                    missing.push(*name);
                }
            }
        }
        let mut refused = vec![];
        if !missing.is_empty() {
            let rows = self.kick.create(uid, &missing).await?;
            for name in &missing {
                let row = rows.iter().find(|r| {
                    r["name"] == *name
                        && r["version"] == 1
                        && !truthy(r.get("error"))
                        && truthy(r.get("subscription_id"))
                });
                match row.and_then(|r| r["subscription_id"].as_str()) {
                    Some(id) => {
                        next.insert(
                            name.to_string(),
                            Sub {
                                id: id.to_owned(),
                                owned: true,
                            },
                        );
                    }
                    None => refused.push(*name),
                }
            }
        }
        let mut shared = self.shared.held();
        shared.live.entry(uid).or_default().refused = refused;
        let any = names.iter().any(|n| next.contains_key(*n));
        shared.store.room(uid).subs = next;
        if let Err(e) = shared.store.save_subscriptions(uid) {
            self.log(&format!("could not save subscriptions: {:?}", e.kind()));
        }
        if any { Ok(()) } else { Err("kick_refused") }
    }

    /// Adds the whole body to `data`; false when it is too large or cut short.
    async fn read_body(mut body: Incoming, data: &mut Vec<u8>) -> bool {
        let mut size = 0;
        // Read an oversized chunked body to its end, keeping none of it, so the answer gets through.
        while let Some(frame) = body.frame().await {
            let Ok(frame) = frame else { return false };
            if let Ok(chunk) = frame.into_data() {
                size += chunk.len();
                if size <= BODY_LIMIT {
                    data.extend_from_slice(&chunk);
                }
            }
        }
        size <= BODY_LIMIT
    }

    async fn webhook(&self, headers: &HeaderMap, body: Incoming) -> Response {
        let id = header(headers, "kick-event-message-id").unwrap_or("");
        let time = header(headers, "kick-event-message-timestamp").unwrap_or("");
        let signature = header(headers, "kick-event-signature").unwrap_or("");
        let event_type = header(headers, "kick-event-type").unwrap_or("");
        let version = header(headers, "kick-event-version").unwrap_or("");
        let Some(kind) = events::index(event_type).filter(|_| version == "1") else {
            return reply(204, None);
        };
        let sent = store::parse_time(time).filter(|t| (self.now() - t).abs() < FRESH_MS);
        let Some(sent) = sent.filter(|_| ulid(id) && signature_shape(signature)) else {
            return reply(403, None);
        };
        let declared = header(headers, "content-length").and_then(|v| v.parse().ok());
        let declared = declared.unwrap_or(0);
        // What Kick signed: the id, the time and the body, in one buffer.
        let mut signed = format!("{id}.{time}.").into_bytes();
        let start = signed.len();
        let whole = declared <= BODY_LIMIT && {
            signed.reserve_exact(declared.min(4096));
            let read = Self::read_body(body, &mut signed);
            matches!(tokio::time::timeout(BODY_TIMEOUT, read).await, Ok(true))
        };
        if !whole {
            let mut response = reply(413, None);
            let close = HeaderValue::from_static("close");
            response.headers_mut().insert(name::CONNECTION, close);
            return response;
        }
        let Ok(sig) = base64::engine::general_purpose::STANDARD.decode(signature) else {
            return reply(403, None);
        };
        match self.kick.signed(&signed, &sig).await {
            Err(_) => return reply(503, None),
            Ok(false) => return reply(403, None),
            Ok(true) => {}
        }
        let Ok(text) = std::str::from_utf8(&signed[start..]) else {
            return reply(400, None);
        };
        let Ok(payload) = serde_json::from_str::<Payload>(text) else {
            return reply(400, None);
        };
        let Some(uid) = payload.broadcaster() else {
            return reply(400, None);
        };
        // Kick signs the id, time and body, not the type header: a follow has to look like one.
        if kind == FOLLOW && !payload.names_follower() {
            return reply(400, None);
        }
        let now = self.now();
        self.last_webhook_at.store(now, Ordering::Relaxed);
        let data = serde_json::to_string(&Envelope {
            id,
            time,
            signature,
            event_type,
            event_version: version,
            body: text,
        })
        .expect("envelope");
        let mut shared = self.shared.held();
        let Shared { store, live } = &mut *shared;
        // Keep events only for channels a desktop asked for.
        let state = live.get_mut(&uid);
        let wanted = state.as_ref().is_some_and(|l| l.active())
            || store.rooms.get(&uid).is_some_and(|r| !r.subs.is_empty());
        if !wanted || store.rooms.get(&uid).is_some_and(|r| r.has(id)) {
            return reply(204, None);
        }
        if let Err(e) = store.append(uid, id, sent, kind, &data) {
            self.log(&format!("could not store an event: {:?}", e.kind()));
            return reply(503, None);
        }
        if let Some(state) = state {
            let message = Utf8Bytes::from(data);
            // A desktop too far behind is dropped; it resumes from its last event when it comes back.
            state
                .clients
                .retain(|_, c| !c.mask.has(kind) || c.tx.try_send(message.clone()).is_ok());
        }
        reply(204, None)
    }

    /// Who is asking: `Some(uid)` for a signed-in channel owner, None for the holder of the shared
    /// secret, or a status and error.
    async fn authenticate(&self, headers: &HeaderMap) -> Result<Option<u64>, (u16, &'static str)> {
        if headers.contains_key("origin") {
            return Err((403, "origin_denied"));
        }
        let authorization = header(headers, "authorization").unwrap_or("");
        match &self.config.auth {
            Auth::Secret(secret) => {
                let given = header(headers, "x-relay-secret")
                    .or_else(|| authorization.strip_prefix("Bearer "))
                    .unwrap_or("");
                let digest = |text: &str| digest(&SHA256, text.as_bytes());
                if bool::from(digest(given).as_ref().ct_eq(digest(secret).as_ref())) {
                    Ok(None)
                } else {
                    Err((401, "relay_secret_required"))
                }
            }
            Auth::Streamerz {
                verify_url,
                feature,
            } => {
                if authorization.len() > 4096 || !bearer(authorization) {
                    return Err((401, "sign_in_required"));
                }
                let response = self
                    .kick
                    .http()
                    .get(verify_url)
                    .header("Authorization", authorization)
                    .send()
                    .await
                    .map_err(|_| (503, "account_unavailable"))?;
                match response.status().as_u16() {
                    401 | 403 => return Err((401, "sign_in_required")),
                    s if !(200..300).contains(&s) => return Err((503, "account_unavailable")),
                    _ => {}
                }
                let account: Value = response
                    .json()
                    .await
                    .map_err(|_| (503, "account_unavailable"))?;
                let enabled = account["features"]
                    .as_array()
                    .is_some_and(|f| f.iter().any(|v| v == feature.as_str()));
                if !enabled {
                    return Err((403, "kick_follows_not_enabled"));
                }
                let kick_authorization = header(headers, "kick-authorization").unwrap_or("");
                if kick_authorization.len() > 4096 || !bearer(kick_authorization) {
                    return Err((401, "kick_sign_in_required"));
                }
                match self.kick.owner(kick_authorization).await {
                    Ok(uid) => Ok(Some(uid)),
                    Err(401) => Err((401, "kick_sign_in_required")),
                    Err(_) => Err((503, "kick_unavailable")),
                }
            }
        }
    }

    fn last_webhook(&self) -> Value {
        match self.last_webhook_at.load(Ordering::Relaxed) {
            i64::MIN => Value::Null,
            at => iso(at).into(),
        }
    }

    fn uptime(&self) -> i64 {
        (self.now() - self.started) / 1000
    }

    pub fn status(&self, only: Option<u64>) -> Value {
        let shared = self.shared.held();
        let ids: BTreeSet<u64> = shared
            .store
            .rooms
            .keys()
            .chain(shared.live.keys())
            .copied()
            .collect();
        let mut broadcasters = vec![];
        for uid in ids {
            if only.is_some_and(|o| o != uid) {
                continue;
            }
            let room = shared.store.rooms.get(&uid);
            let live = shared.live.get(&uid);
            let clients = live.map_or(0, |l| l.clients.len());
            if room.is_none() && clients == 0 {
                continue;
            }
            let subscriptions: Vec<Value> = room
                .map(|r| {
                    r.subs
                        .iter()
                        .map(|(event, s)| json!({ "event": event, "id": s.id, "owned": s.owned }))
                        .collect()
                })
                .unwrap_or_default();
            broadcasters.push(json!({
                "id": uid,
                "clients": clients,
                "subscriptions": subscriptions,
                "refused": live.map(|l| l.refused.clone()).unwrap_or_default(),
                "queuedEvents": room.map_or(0, Room::queued),
                "lastEventAt": room.filter(|r| r.last_event_at > 0).map(|r| iso(r.last_event_at)),
            }));
        }
        json!({
            "ok": true, "mode": self.config.auth.mode(), "uptimeSec": self.uptime(),
            "lastWebhookAt": self.last_webhook(), "publicKey": self.kick.key_status(),
            "supportedEvents": SUPPORTED, "broadcasters": broadcasters,
        })
    }

    pub fn health(&self) -> Value {
        let shared = self.shared.held();
        let ids: BTreeSet<u64> = shared
            .store
            .rooms
            .keys()
            .chain(shared.live.keys())
            .copied()
            .collect();
        let (mut connected, mut active) = (0, 0);
        for uid in ids {
            let clients = shared.live.get(&uid).map_or(0, |l| l.clients.len());
            connected += clients;
            if clients > 0
                || shared
                    .store
                    .rooms
                    .get(&uid)
                    .is_some_and(|r| !r.subs.is_empty())
            {
                active += 1;
            }
        }
        json!({
            "ok": true, "mode": self.config.auth.mode(), "uptimeSec": self.uptime(),
            "connectedClients": connected, "activeBroadcasters": active, "supportedEvents": SUPPORTED,
        })
    }

    async fn self_test(&self, uid: Option<u64>) -> Value {
        fn check<T>(result: Result<T, &'static str>) -> Value {
            match result {
                Ok(_) => json!({ "ok": true }),
                // Only this relay's own error codes: nothing Kick or the network said.
                Err(e) => json!({ "ok": false, "error": e }),
            }
        }
        let checks = json!({
            "appCredentials": check(self.kick.app_token(true).await),
            "publicKey": check(self.kick.fetch_key(self.now() + 1).await),
            "subscriptions": check(self.kick.list(uid).await),
        });
        let ok = checks
            .as_object()
            .unwrap()
            .values()
            .all(|c| c["ok"] == true);
        json!({ "ok": ok, "checks": checks, "lastWebhookAt": self.last_webhook() })
    }

    async fn route(self: Arc<Self>, request: Request) -> Response {
        let path = request.uri().path();
        let method = request.method();
        let only = |allowed: Method| -> Option<Response> {
            (*method != allowed).then(|| {
                let mut response = error(405, "method_not_allowed");
                let allowed = HeaderValue::from_str(allowed.as_str()).expect("method");
                response.headers_mut().insert(name::ALLOW, allowed);
                response
            })
        };
        if path == HOOK {
            if let Some(refused) = only(Method::POST) {
                return refused;
            }
            let (parts, body) = request.into_parts();
            return self.webhook(&parts.headers, body).await;
        }
        if path == "/healthz" {
            return only(Method::GET).unwrap_or_else(|| reply(200, Some(self.health())));
        }
        if path == "/api/v1/relay/status" || path == "/api/v1/relay/test" {
            let test = path.ends_with("test");
            if let Some(refused) = only(if test { Method::POST } else { Method::GET }) {
                return refused;
            }
            return match self.authenticate(request.headers()).await {
                Err((status, code)) => error(status, code),
                Ok(uid) if test => reply(200, Some(self.self_test(uid).await)),
                Ok(uid) => reply(200, Some(self.status(uid))),
            };
        }
        let Some((feed, uid)) = feed(path) else {
            return error(404, "not_found");
        };
        self.feed(request, feed, uid).await
    }

    async fn feed(self: Arc<Self>, request: Request, feed: &str, uid: u64) -> Response {
        if !request.headers().contains_key("upgrade") {
            return error(400, "websocket_required");
        }
        let query: HashMap<String, String> =
            url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes())
                .into_owned()
                .collect();
        let after = query.get("after").filter(|a| !a.is_empty()).cloned();
        // The follows feed is the one older desktops know: follows only.
        let mask = match (feed, query.get("events").filter(|e| !e.is_empty())) {
            ("follows", _) => Some(Mask::FOLLOWS),
            (_, Some(list)) => Mask::parse(list),
            _ => Some(Mask::DEFAULT),
        };
        let (mut parts, _) = request.into_parts();
        let upgrade = WebSocketUpgrade::from_request_parts(&mut parts, &()).await;
        let (Ok(upgrade), Some(mask)) = (upgrade, mask) else {
            return error(400, "invalid_input");
        };
        if after.as_deref().is_some_and(|a| !ulid(a)) {
            return error(400, "invalid_input");
        }
        match self.authenticate(&parts.headers).await {
            Err((status, code)) => return error(status, code),
            Ok(Some(owner)) if owner != uid => return error(403, "kick_channel_not_yours"),
            Ok(_) => {}
        }
        let busy = self.busy(uid);
        let one = self.lock_for(uid).lock_owned().await;
        // On its own: a desktop gone while Kick answers must not leave a subscription nobody knows of.
        let admitted = tokio::spawn(self.clone().admit(uid, mask, one, busy)).await;
        let pending = match admitted {
            Ok(Ok(pending)) => pending,
            Ok(Err((status, code))) => return error(status, code),
            Err(_) => return error(503, "kick_unavailable"),
        };
        let since = self.now();
        upgrade
            // Desktops send only control frames: a small buffer keeps each socket light.
            .read_buffer_size(512)
            .write_buffer_size(16 * 1024)
            .max_message_size(4096)
            .max_frame_size(4096)
            .on_upgrade(move |socket| self.desktop(socket, pending, mask, after, since))
            .map(|_| Full::default())
    }

    /// Makes room for one more desktop on a channel, with Kick sending what it wants.
    async fn admit(
        self: Arc<Self>,
        uid: u64,
        mask: Mask,
        _one: OwnedMutexGuard<()>,
        busy: Busy,
    ) -> Result<Pending, (u16, &'static str)> {
        {
            let mut shared = self.shared.held();
            let live = shared.live.entry(uid).or_default();
            if live.clients.len() + live.pending >= CLIENTS_PER_BROADCASTER {
                return Err((429, "too_many_connections"));
            }
            if let Some(idle) = live.idle.take() {
                idle.abort();
            }
        }
        if let Err(e) = self.subscribe(uid, mask).await {
            self.log(&format!("subscribe failed: {e}"));
            drop(busy);
            self.schedule_idle(uid, self.config.idle_ms);
            return Err((503, "kick_unavailable"));
        }
        self.shared.held().live.entry(uid).or_default().pending += 1;
        drop(busy);
        Ok(Pending {
            relay: self,
            uid,
            joined: false,
        })
    }

    /// One desktop's socket: the replay, then live events, pings and nothing else.
    async fn desktop(
        self: Arc<Self>,
        mut socket: WebSocket,
        mut pending: Pending,
        mask: Mask,
        after: Option<String>,
        since: i64,
    ) {
        let uid = pending.uid;
        let (tx, mut rx) = mpsc::channel(QUEUE);
        let cid = self.next_client.fetch_add(1, Ordering::Relaxed);
        // Replay and join under one lock, so no live event lands between them.
        let replay = {
            let mut shared = self.shared.held();
            let Shared { store, live } = &mut *shared;
            let state = live.entry(uid).or_default();
            state.pending -= 1;
            pending.joined = true;
            if self.closed.load(Ordering::Relaxed) {
                return;
            }
            state.clients.insert(cid, Client { mask, tx });
            store
                .replay(uid, after.as_deref(), mask, self.now())
                .unwrap_or_else(|e| {
                    self.log(&format!("could not read kept events: {:?}", e.kind()));
                    Replay::default()
                })
        };
        let streamerz = matches!(self.config.auth, Auth::Streamerz { .. });
        let mut open = true;
        for line in replay {
            match line {
                Ok(line) => open = send(&mut socket, Message::Text(line.into())).await,
                Err(e) => {
                    self.log(&format!("could not read kept events: {:?}", e.kind()));
                    break;
                }
            }
            if !open {
                break;
            }
        }
        let beat = self.opts.heartbeat;
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + beat, beat);
        let mut alive = true;
        let close = |code: u16, reason: &'static str| {
            Message::Close(Some(CloseFrame {
                code,
                reason: reason.into(),
            }))
        };
        while open {
            tokio::select! {
                next = rx.recv() => match next {
                    Some(text) => open = send(&mut socket, Message::Text(text)).await,
                    None => break,
                },
                incoming = socket.recv() => match incoming {
                    Some(Ok(Message::Pong(_))) => alive = true,
                    // Tungstenite queues the pong; this sends it.
                    Some(Ok(Message::Ping(_))) => open = matches!(tokio::time::timeout(SEND_TIMEOUT, socket.flush()).await, Ok(Ok(()))),
                    Some(Ok(Message::Text(_) | Message::Binary(_))) => {
                        send(&mut socket, close(1008, "Receive only")).await;
                        break;
                    }
                    _ => break,
                },
                _ = ticks.tick() => {
                    if !alive {
                        break;
                    }
                    if streamerz && self.now() - since >= self.opts.renew_ms {
                        send(&mut socket, close(1000, "Renew")).await;
                        break;
                    }
                    alive = false;
                    open = send(&mut socket, Message::Ping(Default::default())).await;
                }
            }
        }
        let empty = {
            let mut shared = self.shared.held();
            let state = shared.live.entry(uid).or_default();
            state.clients.remove(&cid);
            state.clients.is_empty()
        };
        if empty {
            self.schedule_idle(uid, self.config.idle_ms);
        }
    }
}

/// Sends one message, giving up on a desktop that takes too long to take it.
async fn send(socket: &mut WebSocket, message: Message) -> bool {
    matches!(
        tokio::time::timeout(SEND_TIMEOUT, socket.send(message)).await,
        Ok(Ok(()))
    )
}

fn feed(path: &str) -> Option<(&'static str, u64)> {
    let rest = path.strip_prefix(FEED)?;
    let (feed, id) = rest.split_once('/')?;
    let feed = match feed {
        "events" => "events",
        "follows" => "follows",
        _ => return None,
    };
    let valid = (1..=16).contains(&id.len())
        && !id.starts_with('0')
        && id.bytes().all(|b| b.is_ascii_digit());
    let uid: u64 = id.parse().ok().filter(|_| valid)?;
    (uid <= 9_007_199_254_740_991).then_some((feed, uid))
}

/// Serves HTTP/1.1 with WebSocket upgrades until `shutdown` resolves, then closes idle
/// connections at once and gives requests in flight up to five seconds.
pub async fn serve(relay: Arc<Relay>, listener: TcpListener, shutdown: impl Future<Output = ()>) {
    use hyper_util::rt::{TokioIo, TokioTimer};
    let max = relay.config.max_connections;
    let slots = Arc::new(Semaphore::new(max));
    let (stopping, stop) = tokio::sync::watch::channel(false);
    tokio::pin!(shutdown);
    loop {
        let permit = tokio::select! {
            _ = &mut shutdown => break,
            permit = slots.clone().acquire_owned() => permit.expect("open"),
        };
        let (stream, _) = tokio::select! {
            _ = &mut shutdown => break,
            accepted = listener.accept() => match accepted {
                Ok(found) => found,
                Err(_) => {
                    // Out of file descriptors or similar: wait a moment instead of spinning.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
        };
        let _ = stream.set_nodelay(true);
        let relay = relay.clone();
        let service = hyper::service::service_fn(move |request| {
            let answer = relay.clone().route(request);
            async { Ok::<_, std::convert::Infallible>(answer.await) }
        });
        let connection = hyper::server::conn::http1::Builder::new()
            .timer(TokioTimer::new())
            .header_read_timeout(Duration::from_secs(10))
            .max_buf_size(64 * 1024)
            .serve_connection(TokioIo::new(stream), service)
            .with_upgrades();
        let mut stop = stop.clone();
        tokio::spawn(async move {
            let _permit = permit;
            tokio::pin!(connection);
            tokio::select! {
                _ = connection.as_mut() => return,
                _ = stop.changed() => {}
            }
            // Idle keep-alive connections close now; a request in flight finishes first.
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        });
    }
    drop(listener);
    // Dropping the desktops' senders closes their sockets; they resume from their last event.
    relay.close();
    let _ = stopping.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), slots.acquire_many(max as u32)).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panic_with_a_lock_held_stops_nobody_else() {
        let shared = Arc::new(Mutex::new(1));
        let bad = shared.clone();
        let ended = std::thread::spawn(move || {
            let _held = bad.held();
            panic!("a bad request");
        });
        assert!(ended.join().is_err());
        assert!(shared.is_poisoned());
        *shared.held() += 1;
        assert_eq!(*shared.held(), 2);
    }

    #[test]
    fn shapes_are_checked_like_the_node_relay() {
        assert!(ulid("01JFGT0Y9Z0000000000000001"));
        assert!(!ulid("01JFGT0Y9Z000000000000000I"));
        assert!(!ulid("nope"));
        assert!(signature_shape(&"A".repeat(344)));
        assert!(signature_shape(&format!("{}==", "A".repeat(342))));
        assert!(!signature_shape("c2ln"));
        assert!(!signature_shape(&format!("{}===", "A".repeat(342))));
        assert!(bearer("Bearer sza_ok"));
        assert!(!bearer("Bearer "));
        assert!(!bearer("Basic x"));
        assert_eq!(feed("/api/v1/desktop/kick/events/42"), Some(("events", 42)));
        assert_eq!(
            feed("/api/v1/desktop/kick/follows/42"),
            Some(("follows", 42))
        );
        assert_eq!(feed("/api/v1/desktop/kick/events/0"), None);
        assert_eq!(feed("/api/v1/desktop/kick/events/042"), None);
        assert_eq!(feed("/api/v1/desktop/kick/other/42"), None);
        assert_eq!(iso(0), "1970-01-01T00:00:00.000Z");
    }

    #[test]
    fn a_payload_names_exactly_one_channel() {
        let channel = |payload: Value| {
            serde_json::from_str::<Payload>(&payload.to_string())
                .unwrap()
                .broadcaster()
        };
        let user = |id: Value| json!({ "broadcaster": { "user_id": id } });
        let both = |id: Value, other: Value| json!({ "x": [{}], "broadcaster": { "user_id": id }, "broadcaster_user_id": other });
        assert_eq!(channel(user(json!(42))), Some(42));
        assert_eq!(channel(json!({ "broadcaster_user_id": 42 })), Some(42));
        assert_eq!(channel(both(json!(42), json!(42))), Some(42));
        assert_eq!(channel(both(json!(42), json!(43))), None);
        assert_eq!(channel(both(json!(42), json!(null))), None);
        assert_eq!(channel(both(json!(null), json!(42))), None);
        assert_eq!(channel(both(json!("a"), json!("a"))), None);
        assert_eq!(channel(user(json!("42"))), None);
        assert_eq!(channel(json!({ "broadcaster_user_id": null })), None);
        assert_eq!(
            channel(json!({ "broadcaster": "me", "broadcaster_user_id": 42 })),
            Some(42)
        );
        assert_eq!(channel(json!({})), None);
    }
}
