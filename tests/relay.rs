//! The Node relay's test suite, ported: the same requests must get the same answers.
use futures_util::{SinkExt, StreamExt};
use rsa::RsaPrivateKey;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use streamerz_relay::config::{self, Config};
use streamerz_relay::events::SUPPORTED;
use streamerz_relay::fake::{FakeKick, new_key, sign};
use streamerz_relay::{Clock, HOOK, Options, Relay, serve};
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

const SECRET: &str = "ssssssssssssssssssssssssssssssssssssssss";

fn kick_key() -> &'static RsaPrivateKey {
    static KEY: OnceLock<RsaPrivateKey> = OnceLock::new();
    KEY.get_or_init(new_key)
}

fn other_key() -> &'static RsaPrivateKey {
    static KEY: OnceLock<RsaPrivateKey> = OnceLock::new();
    KEY.get_or_init(new_key)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn iso(ms: i64) -> String {
    let at = time::OffsetDateTime::from_unix_timestamp_nanos(ms as i128 * 1_000_000).unwrap();
    at.format(&time::format_description::well_known::Rfc3339)
        .unwrap()
}

struct Server {
    relay: Arc<Relay>,
    kick: Arc<FakeKick>,
    dir: std::path::PathBuf,
    http: String,
    ws: String,
    stop: Option<oneshot::Sender<()>>,
    done: Option<tokio::task::JoinHandle<()>>,
    _temp: Option<Arc<tempfile::TempDir>>,
}

impl Server {
    async fn close(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(done) = self.done.take() {
            let _ = done.await;
        }
    }
}

struct Setup {
    env: Vec<(&'static str, String)>,
    opts: Options,
    kick: Option<Arc<FakeKick>>,
    temp: Option<Arc<tempfile::TempDir>>,
}

impl Default for Setup {
    fn default() -> Self {
        Setup {
            env: vec![],
            opts: Options {
                clock: clock_at(None),
                ..Options::default()
            },
            kick: None,
            temp: None,
        }
    }
}

fn clock_at(cell: Option<Arc<AtomicI64>>) -> Clock {
    match cell {
        Some(cell) => Arc::new(move || cell.load(Ordering::Relaxed)),
        None => Arc::new(now_ms),
    }
}

async fn start(setup: Setup) -> Server {
    let kick = match setup.kick {
        Some(kick) => kick,
        None => FakeKick::new(kick_key().clone()),
    };
    let base = kick.start().await;
    let temp = setup
        .temp
        .unwrap_or_else(|| Arc::new(tempfile::tempdir().unwrap()));
    let mut env: HashMap<&str, String> = HashMap::from([
        ("KICK_CLIENT_ID", "client-id".into()),
        ("KICK_CLIENT_SECRET", "client-secret".into()),
        ("RELAY_SHARED_SECRET", SECRET.into()),
        ("DATA_DIR", temp.path().to_string_lossy().into_owned()),
        ("KICK_API_URL", format!("{base}/public/v1")),
        ("KICK_TOKEN_URL", format!("{base}/oauth/token")),
    ]);
    for (k, v) in setup.env {
        env.insert(k, v.replace("{kick}", &base));
    }
    let config: Config = config::read(|name| env.get(name).cloned()).unwrap();
    let relay = Relay::new(config, setup.opts).unwrap();
    relay.start();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, stopped) = oneshot::channel::<()>();
    let done = tokio::spawn(serve(relay.clone(), listener, async move {
        let _ = stopped.await;
    }));
    Server {
        relay,
        kick,
        dir: temp.path().to_owned(),
        http: format!("http://127.0.0.1:{port}"),
        ws: format!("ws://127.0.0.1:{port}"),
        stop: Some(stop),
        done: Some(done),
        _temp: Some(temp),
    }
}

fn owner() -> Vec<(&'static str, String)> {
    vec![("Authorization", format!("Bearer {SECRET}"))]
}

struct Desktop {
    got: Arc<Mutex<Vec<Value>>>,
    closed: Arc<Mutex<Option<(u16, String)>>>,
    out: tokio::sync::mpsc::UnboundedSender<Message>,
}

impl Desktop {
    fn count(&self) -> usize {
        self.got.lock().unwrap().len()
    }
    fn ids(&self) -> Vec<String> {
        self.got
            .lock()
            .unwrap()
            .iter()
            .map(|m| m["id"].as_str().unwrap().to_owned())
            .collect()
    }
    fn close(&self) {
        let _ = self.out.send(Message::Close(None));
    }
    fn closed(&self) -> Option<(u16, String)> {
        self.closed.lock().unwrap().clone()
    }
}

async fn until(label: &str, check: impl Fn() -> bool) {
    for _ in 0..300 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {label}");
}

/// A desktop listening on a feed.
async fn listen(server: &Server, path: &str, headers: Vec<(&'static str, String)>) -> Desktop {
    let mut request = format!("{}/api/v1/desktop/kick/{path}", server.ws)
        .into_client_request()
        .unwrap();
    for (k, v) in headers {
        request.headers_mut().insert(k, v.parse().unwrap());
    }
    let (socket, _) = tokio_tungstenite::connect_async(request)
        .await
        .expect("websocket refused");
    let (mut sink, mut stream) = socket.split();
    let got = Arc::new(Mutex::new(vec![]));
    let closed = Arc::new(Mutex::new(None));
    let (out, mut outgoing) = tokio::sync::mpsc::unbounded_channel::<Message>();
    let (g, c) = (got.clone(), closed.clone());
    tokio::spawn(async move {
        loop {
            tokio::select! {
                next = stream.next() => match next {
                    Some(Ok(Message::Text(text))) => g.lock().unwrap().push(serde_json::from_str(&text).unwrap()),
                    Some(Ok(Message::Close(frame))) => {
                        let frame = frame.map(|f| (u16::from(f.code), f.reason.to_string())).unwrap_or((1005, String::new()));
                        *c.lock().unwrap() = Some(frame);
                        break;
                    }
                    Some(Ok(_)) => {}
                    _ => {
                        c.lock().unwrap().get_or_insert((1006, String::new()));
                        break;
                    }
                },
                Some(message) = outgoing.recv() => { let _ = sink.send(message).await; }
            }
        }
    });
    Desktop { got, closed, out }
}

/// The HTTP answer to a refused upgrade.
async fn refused(
    server: &Server,
    path: &str,
    headers: Vec<(&'static str, String)>,
) -> (u16, String) {
    let mut request = format!("{}/api/v1/desktop/kick/{path}", server.ws)
        .into_client_request()
        .unwrap();
    for (k, v) in headers {
        request.headers_mut().insert(k, v.parse().unwrap());
    }
    match tokio_tungstenite::connect_async(request).await {
        Ok(_) => (101, String::new()),
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            let body: Value =
                serde_json::from_slice(response.body().as_deref().unwrap_or(b"{}")).unwrap();
            (
                response.status().as_u16(),
                body["error"].as_str().unwrap_or("").to_owned(),
            )
        }
        Err(e) => panic!("{e}"),
    }
}

static SEQUENCE: AtomicUsize = AtomicUsize::new(0);
fn ulid() -> String {
    format!(
        "01JFGT0Y9Z{:016}",
        SEQUENCE.fetch_add(1, Ordering::Relaxed) + 1
    )
}

#[derive(Clone, Debug, PartialEq)]
struct Envelope {
    id: String,
    time: String,
    signature: String,
    event_type: String,
    body: String,
}

impl Envelope {
    fn json(&self) -> Value {
        json!({ "id": self.id, "time": self.time, "signature": self.signature, "eventType": self.event_type,
            "eventVersion": "1", "body": self.body })
    }
}

fn envelope_at(kind: &str, body: &str, time: i64, key: &RsaPrivateKey) -> Envelope {
    let id = ulid();
    let time = iso(time);
    let signature = sign(key, &id, &time, body);
    Envelope {
        id,
        time,
        signature,
        event_type: kind.into(),
        body: body.into(),
    }
}

fn envelope(kind: &str, payload: &Value) -> Envelope {
    envelope_at(kind, &payload.to_string(), now_ms(), kick_key())
}

fn payload(kind: &str) -> Value {
    let broadcaster = json!({ "user_id": 42, "username": "me", "channel_slug": "me" });
    let fan =
        json!({ "user_id": 7, "username": "Fan", "channel_slug": "fan", "is_anonymous": false });
    match kind {
        "channel.followed" => json!({ "broadcaster": broadcaster, "follower": fan }),
        "livestream.status.updated" => {
            json!({ "broadcaster": broadcaster, "is_live": true, "title": "Hi" })
        }
        "livestream.metadata.updated" => {
            json!({ "broadcaster": broadcaster, "metadata": { "title": "New" } })
        }
        "channel.subscription.new" => {
            json!({ "broadcaster": broadcaster, "subscriber": fan, "duration": 1 })
        }
        "channel.subscription.renewal" => {
            json!({ "broadcaster": broadcaster, "subscriber": fan, "duration": 3 })
        }
        "channel.subscription.gifts" => {
            json!({ "broadcaster": broadcaster, "gifter": fan, "giftees": [fan] })
        }
        "moderation.banned" => {
            json!({ "broadcaster": broadcaster, "moderator": broadcaster, "banned_user": fan })
        }
        "kicks.gifted" => {
            json!({ "broadcaster": broadcaster, "sender": fan, "gift": { "amount": 10 } })
        }
        _ => {
            json!({ "message_id": "m1", "broadcaster": broadcaster, "sender": fan, "content": "héllo 👋" })
        }
    }
}

fn follow() -> Envelope {
    envelope("channel.followed", &payload("channel.followed"))
}

async fn post_with(server: &Server, m: &Envelope, body: &str, extra: &[(&str, &str)]) -> u16 {
    let mut headers = vec![
        ("Content-Type", "application/json".to_owned()),
        ("Kick-Event-Type", m.event_type.clone()),
        ("Kick-Event-Version", "1".into()),
        ("Kick-Event-Message-Id", m.id.clone()),
        ("Kick-Event-Message-Timestamp", m.time.clone()),
        ("Kick-Event-Signature", m.signature.clone()),
    ];
    for (k, v) in extra {
        headers.retain(|(name, _)| !name.eq_ignore_ascii_case(k));
        headers.push((k, v.to_string()));
    }
    let mut request = reqwest::Client::new()
        .post(format!("{}{HOOK}", server.http))
        .body(body.to_owned());
    for (k, v) in headers {
        request = request.header(k, v);
    }
    request.send().await.unwrap().status().as_u16()
}

async fn post(server: &Server, m: &Envelope) -> u16 {
    post_with(server, m, &m.body, &[]).await
}

async fn get(
    server: &Server,
    path: &str,
    headers: Vec<(&'static str, String)>,
) -> reqwest::Response {
    let mut request = reqwest::Client::new().get(format!("{}{path}", server.http));
    for (k, v) in headers {
        request = request.header(k, v);
    }
    request.send().await.unwrap()
}

async fn post_route(
    server: &Server,
    path: &str,
    headers: Vec<(&'static str, String)>,
) -> reqwest::Response {
    let mut request = reqwest::Client::new().post(format!("{}{path}", server.http));
    for (k, v) in headers {
        request = request.header(k, v);
    }
    request.send().await.unwrap()
}

fn all_events() -> String {
    SUPPORTED.join(",")
}

#[tokio::test]
async fn every_signed_event_type_reaches_the_desktop_with_kicks_exact_body() {
    let server = start(Setup::default()).await;
    let all = listen(
        &server,
        &format!("events/42?events={}", all_events()),
        owner(),
    )
    .await;
    let usual = listen(&server, "events/42", owner()).await;
    let follows = listen(&server, "follows/42", owner()).await;
    let mut subscribed: Vec<String> = server
        .kick
        .subs
        .lock()
        .unwrap()
        .iter()
        .map(|s| s["event"].as_str().unwrap().to_owned())
        .collect();
    subscribed.sort();
    let mut expected: Vec<String> = SUPPORTED.iter().map(|s| s.to_string()).collect();
    expected.sort();
    assert_eq!(subscribed, expected);
    let sent: Vec<Envelope> = SUPPORTED.iter().map(|t| envelope(t, &payload(t))).collect();
    for m in &sent {
        assert_eq!(post(&server, m).await, 204, "{}", m.event_type);
    }
    until("all events", || all.count() == sent.len()).await;
    assert_eq!(
        *all.got.lock().unwrap(),
        sent.iter().map(Envelope::json).collect::<Vec<_>>()
    );
    until("events without chat", || usual.count() == sent.len() - 1).await;
    assert!(
        !usual
            .got
            .lock()
            .unwrap()
            .iter()
            .any(|m| m["eventType"] == "chat.message.sent")
    );
    until("the follow", || follows.count() == 1).await;
    // Spacing and key order are kept byte for byte.
    let spaced = envelope_at(
        "channel.followed",
        r#"{"broadcaster": {"user_id": 42},"follower":{"user_id":8} }"#,
        now_ms(),
        kick_key(),
    );
    post(&server, &spaced).await;
    until("the spaced follow", || follows.count() == 2).await;
    assert_eq!(follows.got.lock().unwrap()[1]["body"], spaced.body.as_str());
}

#[tokio::test]
async fn forged_altered_stale_and_repeated_webhooks_are_refused_or_dropped() {
    let server = start(Setup::default()).await;
    let desktop = listen(&server, "events/42", owner()).await;
    let good = follow();
    assert_eq!(
        post_with(&server, &good, &good.body.replace("Fan", "Fam"), &[]).await,
        403,
        "altered body"
    );
    let theirs = envelope_at(
        "channel.followed",
        &payload("channel.followed").to_string(),
        now_ms(),
        other_key(),
    );
    assert_eq!(post(&server, &theirs).await, 403, "someone else's key");
    let old = envelope_at(
        "channel.followed",
        &payload("channel.followed").to_string(),
        now_ms() - 301_000,
        kick_key(),
    );
    assert_eq!(
        post(&server, &old).await,
        403,
        "replayed after five minutes"
    );
    let ahead = envelope_at(
        "channel.followed",
        &payload("channel.followed").to_string(),
        now_ms() + 301_000,
        kick_key(),
    );
    assert_eq!(post(&server, &ahead).await, 403);
    assert_eq!(
        post_with(
            &server,
            &good,
            &good.body,
            &[("Kick-Event-Message-Id", "nope")]
        )
        .await,
        403
    );
    assert_eq!(
        post_with(
            &server,
            &good,
            &good.body,
            &[("Kick-Event-Signature", "c2ln")]
        )
        .await,
        403
    );
    assert_eq!(
        post_with(&server, &good, &good.body, &[("Kick-Event-Version", "2")]).await,
        204
    );
    assert_eq!(
        post_with(
            &server,
            &good,
            &good.body,
            &[("Kick-Event-Type", "unknown.event")]
        )
        .await,
        204
    );
    let fan = json!({ "user_id": 7 });
    for bad in [
        json!({ "follower": fan }),
        json!({ "broadcaster": { "user_id": "42" }, "follower": fan }),
        json!({ "broadcaster": { "user_id": 42 }, "broadcaster_user_id": 43, "follower": fan }),
        json!({ "broadcaster": { "user_id": 42 } }),
    ] {
        assert_eq!(
            post(&server, &envelope("channel.followed", &bad)).await,
            400,
            "{bad}"
        );
    }
    let text = envelope_at("channel.followed", "not json", now_ms(), kick_key());
    assert_eq!(post(&server, &text).await, 400);
    let mut huge = payload("channel.followed");
    huge["pad"] = json!("a".repeat(70_000));
    assert_eq!(
        post(&server, &envelope("channel.followed", &huge)).await,
        413
    );
    // Chunked, with no length given.
    let big = envelope("channel.followed", &huge);
    let stream =
        futures_util::stream::iter(vec![Ok::<_, std::io::Error>(big.body.clone().into_bytes())]);
    let chunked = reqwest::Client::new()
        .post(format!("{}{HOOK}", server.http))
        .header("Kick-Event-Type", "channel.followed")
        .header("Kick-Event-Version", "1")
        .header("Kick-Event-Message-Id", &big.id)
        .header("Kick-Event-Message-Timestamp", &big.time)
        .header("Kick-Event-Signature", &big.signature)
        .body(reqwest::Body::wrap_stream(stream))
        .send()
        .await
        .unwrap();
    assert_eq!(chunked.status(), 413);
    assert_eq!(desktop.count(), 0);
    assert_eq!(post(&server, &good).await, 204);
    assert_eq!(post(&server, &good).await, 204);
    post(
        &server,
        &envelope(
            "channel.followed",
            &json!({ "broadcaster_user_id": 42, "follower": fan }),
        ),
    )
    .await;
    until("two events", || desktop.count() == 2).await;
    assert_eq!(
        desktop.ids().iter().filter(|id| **id == good.id).count(),
        1,
        "a repeat is sent once"
    );
    let other = envelope(
        "channel.followed",
        &json!({ "broadcaster": { "user_id": 99 }, "follower": fan }),
    );
    assert_eq!(post(&server, &other).await, 204);
    let names: Vec<String> = std::fs::read_dir(&server.dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        !names.iter().any(|n| n.starts_with("99.")),
        "nothing kept for unknown channels"
    );
}

#[tokio::test]
async fn kicks_key_is_cached_and_fetched_again_after_it_changes() {
    let clock = Arc::new(AtomicI64::new(now_ms()));
    let setup = Setup {
        opts: Options {
            clock: clock_at(Some(clock.clone())),
            ..Options::default()
        },
        ..Setup::default()
    };
    let server = start(setup).await;
    listen(&server, "events/42", owner()).await;
    let at = |key: &RsaPrivateKey| {
        envelope_at(
            "channel.followed",
            &payload("channel.followed").to_string(),
            clock.load(Ordering::Relaxed),
            key,
        )
    };
    post(&server, &at(kick_key())).await;
    post(&server, &at(kick_key())).await;
    assert_eq!(server.kick.key_fetches.load(Ordering::Relaxed), 1);
    *server.kick.key.lock().unwrap() = other_key().clone();
    assert_eq!(
        post(&server, &at(other_key())).await,
        403,
        "just fetched: no refetch"
    );
    assert_eq!(server.kick.key_fetches.load(Ordering::Relaxed), 1);
    clock.fetch_add(61_000, Ordering::Relaxed);
    assert_eq!(post(&server, &at(other_key())).await, 204);
    assert_eq!(server.kick.key_fetches.load(Ordering::Relaxed), 2);
    clock.fetch_add(3_600_001, Ordering::Relaxed);
    server.kick.down.store(true, Ordering::Relaxed);
    assert_eq!(
        post(&server, &at(other_key())).await,
        503,
        "Kick retries later"
    );
}

#[tokio::test]
async fn queued_events_survive_a_restart_and_resume_after_the_desktops_last_one() {
    let mut first = start(Setup::default()).await;
    let desktop = listen(&first, "events/42", owner()).await;
    let sent = [
        follow(),
        envelope("kicks.gifted", &payload("kicks.gifted")),
        follow(),
    ];
    for m in &sent {
        post(&first, m).await;
    }
    until("three events", || desktop.count() == 3).await;
    desktop.close();
    until("the close", || desktop.closed().is_some()).await;
    let later = follow();
    post(&first, &later).await;
    first.close().await;

    let temp = first._temp.take();
    let second = start(Setup {
        kick: Some(first.kick.clone()),
        temp,
        ..Setup::default()
    })
    .await;
    assert_eq!(post(&second, &later).await, 204, "still known as a repeat");
    let missed = follow();
    assert_eq!(
        post(&second, &missed).await,
        204,
        "the subscription is remembered"
    );
    let resumed = listen(&second, &format!("events/42?after={}", sent[2].id), owner()).await;
    until("the missed two", || resumed.count() == 2).await;
    assert_eq!(resumed.ids(), [later.id.clone(), missed.id.clone()]);
    let all = listen(
        &second,
        "events/42?after=01JFGT0Y9ZABCDEFGHJKMNPQRS",
        owner(),
    )
    .await;
    until("an unknown cursor sends everything", || all.count() == 5).await;
    assert_eq!(all.got.lock().unwrap()[0], sent[0].json());
    let follows = listen(
        &second,
        &format!("follows/42?after={}", sent[0].id),
        owner(),
    )
    .await;
    until("the follows", || follows.count() == 3).await;
    assert_eq!(
        follows.ids(),
        [sent[2].id.clone(), later.id.clone(), missed.id.clone()]
    );
}

#[tokio::test]
async fn the_queue_drops_chat_first_then_the_oldest_and_expires_after_its_time() {
    let clock = Arc::new(AtomicI64::new(now_ms()));
    let opts = Options {
        cap: 3,
        ttl: 1_000_000,
        clock: clock_at(Some(clock.clone())),
        ..Options::default()
    };
    let server = start(Setup {
        opts,
        ..Setup::default()
    })
    .await;
    let path = format!("events/42?events={}", all_events());
    let desktop = listen(&server, &path, owner()).await;
    let chat = || envelope("chat.message.sent", &payload("chat.message.sent"));
    let sent = [follow(), chat(), follow(), follow(), chat(), follow()];
    for m in &sent {
        post(&server, m).await;
    }
    until("six events", || desktop.count() == 6).await;
    let replayed = listen(&server, &path, owner()).await;
    until("the replay", || replayed.count() == 3).await;
    assert_eq!(
        replayed.ids(),
        [sent[2].id.clone(), sent[3].id.clone(), sent[5].id.clone()]
    );
    for _ in 0..60 {
        post(&server, &follow()).await;
    }
    let lines = std::fs::read_to_string(server.dir.join("42.jsonl")).unwrap();
    assert!(
        lines.trim().split('\n').count() <= 19,
        "the file is compacted: {}",
        lines.lines().count()
    );
    clock.fetch_add(1_100_000, Ordering::Relaxed);
    desktop.close();
    replayed.close();
    until("both closed", || {
        desktop.closed().is_some() && replayed.closed().is_some()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    server.relay.sweep();
    assert_eq!(
        std::fs::read_to_string(server.dir.join("42.jsonl")).unwrap(),
        ""
    );
}

#[tokio::test]
async fn the_shared_secret_guards_the_feeds_and_the_relays_routes() {
    let server = start(Setup::default()).await;
    assert_eq!(
        refused(&server, "events/42", vec![]).await,
        (401, "relay_secret_required".into())
    );
    let wrong = vec![("Authorization", format!("Bearer {}", "x".repeat(40)))];
    assert_eq!(
        refused(&server, "events/42", wrong).await,
        (401, "relay_secret_required".into())
    );
    let mut evil = owner();
    evil.push(("Origin", "https://evil.invalid".into()));
    assert_eq!(
        refused(&server, "follows/42", evil).await,
        (403, "origin_denied".into())
    );
    assert_eq!(
        refused(&server, "events/42?events=nope", owner()).await,
        (400, "invalid_input".into())
    );
    assert_eq!(
        refused(&server, "events/42?after=nope", owner()).await,
        (400, "invalid_input".into())
    );
    assert_eq!(
        refused(&server, "events/0", owner()).await,
        (404, "not_found".into())
    );
    assert_eq!(
        server.kick.calls.lock().unwrap().len(),
        0,
        "no Kick call for a refused desktop"
    );
    listen(
        &server,
        "events/42",
        vec![("X-Relay-Secret", SECRET.into())],
    )
    .await;
    assert_eq!(
        get(&server, "/api/v1/desktop/kick/events/42", owner())
            .await
            .status(),
        400
    );
    assert_eq!(
        get(&server, "/api/v1/relay/status", vec![]).await.status(),
        401
    );
    assert_eq!(
        post_route(&server, "/api/v1/relay/test", vec![])
            .await
            .status(),
        401
    );
    assert_eq!(
        get(&server, "/api/v1/relay/test", owner()).await.status(),
        405
    );
    assert_eq!(get(&server, HOOK, vec![]).await.status(), 405);
    assert_eq!(get(&server, "/nothing", vec![]).await.status(), 404);
}

#[tokio::test]
async fn streamerz_mode_needs_the_account_feature_and_the_channels_owner() {
    let clock = Arc::new(AtomicI64::new(now_ms()));
    let opts = Options {
        heartbeat: Duration::from_millis(120),
        renew_ms: 5000,
        clock: clock_at(Some(clock.clone())),
        ..Options::default()
    };
    let env = vec![
        ("AUTH_MODE", "streamerz".into()),
        ("STREAMERZ_VERIFY_URL", "{kick}/account".into()),
    ];
    let server = start(Setup {
        env,
        opts,
        ..Setup::default()
    })
    .await;
    let mine = || {
        vec![
            ("Authorization", "Bearer sza_ok".to_owned()),
            ("Kick-Authorization", "Bearer kick-42".to_owned()),
        ]
    };
    let with = |name: &'static str, value: &str| {
        let mut h = mine();
        h.retain(|(k, _)| *k != name);
        h.push((name, value.to_owned()));
        h
    };
    assert_eq!(
        refused(&server, "events/42", owner()).await,
        (401, "sign_in_required".into()),
        "no shared secret here"
    );
    assert_eq!(
        refused(&server, "events/42", vec![]).await,
        (401, "sign_in_required".into())
    );
    assert_eq!(
        refused(&server, "events/42", with("Authorization", "Bearer sza_no")).await,
        (401, "sign_in_required".into())
    );
    assert_eq!(
        refused(
            &server,
            "events/42",
            with("Authorization", "Bearer sza_free")
        )
        .await,
        (403, "kick_follows_not_enabled".into())
    );
    let no_kick = vec![("Authorization", "Bearer sza_ok".to_owned())];
    assert_eq!(
        refused(&server, "events/42", no_kick).await,
        (401, "kick_sign_in_required".into())
    );
    assert_eq!(
        refused(
            &server,
            "events/42",
            with("Kick-Authorization", "Bearer stale")
        )
        .await,
        (401, "kick_sign_in_required".into())
    );
    assert_eq!(
        refused(
            &server,
            "events/42",
            with("Kick-Authorization", "Bearer kick-43")
        )
        .await,
        (403, "kick_channel_not_yours".into())
    );
    assert_eq!(server.kick.of("POST").len(), 0);
    let desktop = listen(&server, "follows/42", mine()).await;
    listen(
        &server,
        "follows/43",
        with("Kick-Authorization", "Bearer kick-43"),
    )
    .await;
    let status: Value = get(&server, "/api/v1/relay/status", mine())
        .await
        .json()
        .await
        .unwrap();
    let ids: Vec<u64> = status["broadcasters"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["id"].as_u64().unwrap())
        .collect();
    assert_eq!(ids, [42], "only the caller's channel");
    for entry in std::fs::read_dir(&server.dir).unwrap() {
        let text = std::fs::read_to_string(entry.unwrap().path()).unwrap();
        assert!(
            !text.contains("sza_") && !text.contains("kick-4"),
            "no token on disk"
        );
    }
    clock.fetch_add(5001, Ordering::Relaxed);
    until("the renewal", || desktop.closed().is_some()).await;
    assert_eq!(desktop.closed(), Some((1000, "Renew".into())));
    server.kick.down.store(true, Ordering::Relaxed);
    assert_eq!(
        refused(&server, "events/42", mine()).await,
        (503, "account_unavailable".into())
    );
}

#[tokio::test]
async fn subscriptions_start_with_a_desktop_and_end_after_the_idle_grace() {
    let kick = FakeKick::new(kick_key().clone());
    // Made elsewhere: used, never removed.
    kick.subs.lock().unwrap().push(
        json!({ "id": "theirs", "event": "channel.followed", "version": 1,
        "broadcaster_user_id": 42, "method": "webhook" }),
    );
    let env = vec![("IDLE_UNSUBSCRIBE_MS", "250".to_owned())];
    let server = start(Setup {
        kick: Some(kick.clone()),
        env,
        ..Setup::default()
    })
    .await;
    let one = listen(
        &server,
        "events/42?events=channel.followed,kicks.gifted",
        owner(),
    )
    .await;
    let body: Value = serde_json::from_str(&kick.of("POST")[0].body).unwrap();
    assert_eq!(
        body,
        json!({ "method": "webhook", "broadcaster_user_id": 42, "events": [{ "name": "kicks.gifted", "version": 1 }] })
    );
    let two = listen(&server, "events/42?events=kicks.gifted", owner()).await;
    assert_eq!(kick.of("GET").len(), 1, "nothing new to ask Kick");
    one.close();
    until("one closed", || one.closed().is_some()).await;
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(kick.of("DELETE").len(), 0, "another desktop still listens");
    two.close();
    until("two closed", || two.closed().is_some()).await;
    let back = listen(&server, "events/42?events=kicks.gifted", owner()).await;
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(kick.of("DELETE").len(), 0, "back within the grace");
    back.close();
    until("the unsubscribe", || kick.of("DELETE").len() == 1).await;
    assert_eq!(kick.of("DELETE")[0].query, "?id=sub-kicks.gifted-42");
    let left: Vec<String> = kick
        .subs
        .lock()
        .unwrap()
        .iter()
        .map(|s| s["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(left, ["theirs"]);
    until("the record goes", || !server.dir.join("42.json").exists()).await;
    assert_eq!(post(&server, &follow()).await, 204);
    let again = listen(&server, &format!("events/42?after={}", ulid()), owner()).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(again.count(), 0, "nothing is kept without a subscription");
}

#[tokio::test]
async fn a_desktop_that_leaves_while_kick_is_asked_leaves_no_subscription_behind() {
    let env = vec![("IDLE_UNSUBSCRIBE_MS", "250".to_owned())];
    let server = start(Setup {
        env,
        ..Setup::default()
    })
    .await;
    server.kick.slow.store(300, Ordering::Relaxed);
    let desktop = listen(&server, "events/42?events=kicks.gifted", owner());
    let gone = tokio::time::timeout(Duration::from_millis(150), desktop).await;
    assert!(gone.is_err(), "still asking Kick");
    until("the unsubscribe", || server.kick.of("DELETE").len() == 1).await;
    assert_eq!(server.kick.of("DELETE")[0].query, "?id=sub-kicks.gifted-42");
    assert_eq!(server.kick.subs.lock().unwrap().len(), 0);
}

#[tokio::test]
async fn kick_refusing_or_failing_keeps_the_desktop_out_until_it_retries() {
    let server = start(Setup::default()).await;
    server
        .kick
        .refuse
        .lock()
        .unwrap()
        .insert("kicks.gifted".into());
    assert_eq!(
        refused(&server, "events/42?events=kicks.gifted", owner()).await,
        (503, "kick_unavailable".into())
    );
    listen(
        &server,
        "events/42?events=kicks.gifted,channel.followed",
        owner(),
    )
    .await;
    let status: Value = get(&server, "/api/v1/relay/status", owner())
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(
        status["broadcasters"][0]["refused"],
        json!(["kicks.gifted"])
    );
    server.kick.down.store(true, Ordering::Relaxed);
    assert_eq!(
        refused(&server, "events/43", owner()).await,
        (503, "kick_unavailable".into())
    );
}

#[tokio::test]
async fn health_status_and_the_self_check_report_the_relay_without_secrets() {
    let server = start(Setup::default()).await;
    let mut health: Value = get(&server, "/healthz", vec![]).await.json().await.unwrap();
    health["uptimeSec"] = json!(0);
    assert_eq!(
        health,
        json!({ "ok": true, "mode": "shared_secret", "uptimeSec": 0, "connectedClients": 0,
            "activeBroadcasters": 0, "supportedEvents": SUPPORTED })
    );
    let desktop = listen(&server, "follows/42", owner()).await;
    post(&server, &follow()).await;
    until("the follow", || desktop.count() == 1).await;
    let health: Value = get(&server, "/healthz", vec![]).await.json().await.unwrap();
    assert_eq!(health["connectedClients"], 1);
    let read = get(&server, "/api/v1/relay/status", owner()).await;
    assert_eq!(read.headers()["cache-control"], "no-store");
    let status: Value = read.json().await.unwrap();
    assert_eq!(status["publicKey"]["cached"], true);
    assert!(status["lastWebhookAt"].as_str().unwrap().ends_with('Z'));
    let mut b = status["broadcasters"][0].clone();
    assert!(b["lastEventAt"].is_string());
    b["lastEventAt"] = Value::Null;
    assert_eq!(
        b,
        json!({ "id": 42, "clients": 1, "refused": [], "queuedEvents": 1, "lastEventAt": null,
            "subscriptions": [{ "event": "channel.followed", "id": "sub-channel.followed-42", "owned": true }] })
    );
    let good: Value = post_route(&server, "/api/v1/relay/test", owner())
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(good["ok"], true);
    assert_eq!(
        good["checks"],
        json!({ "appCredentials": { "ok": true }, "publicKey": { "ok": true }, "subscriptions": { "ok": true } })
    );
    server.kick.down.store(true, Ordering::Relaxed);
    let bad: Value = post_route(&server, "/api/v1/relay/test", owner())
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(bad["ok"], false);
    assert_eq!(
        bad["checks"]["publicKey"],
        json!({ "ok": false, "error": "kick_unreachable" })
    );
    let all = format!("{status}{good}{bad}");
    assert!(!all.contains("client-secret") && !all.contains("app-token") && !all.contains("sssss"));
}

#[tokio::test]
async fn the_socket_answers_pings_and_closes_a_desktop_that_sends_data() {
    let opts = Options {
        heartbeat: Duration::from_millis(80),
        ..Setup::default().opts
    };
    let server = start(Setup {
        opts,
        ..Setup::default()
    })
    .await;
    let desktop = listen(&server, "events/42", owner()).await;
    tokio::time::sleep(Duration::from_millis(260)).await;
    assert_eq!(desktop.closed(), None, "a live desktop answers each ping");
    let _ = desktop.out.send(Message::Text("hello".into()));
    until("the close", || desktop.closed().is_some()).await;
    assert_eq!(desktop.closed().unwrap().0, 1008);
}

#[tokio::test]
async fn a_channel_takes_eight_desktops_at_most() {
    let server = start(Setup::default()).await;
    let mut open = vec![];
    for _ in 0..8 {
        open.push(listen(&server, "follows/42", owner()).await);
    }
    assert_eq!(
        refused(&server, "follows/42", owner()).await,
        (429, "too_many_connections".into())
    );
}
