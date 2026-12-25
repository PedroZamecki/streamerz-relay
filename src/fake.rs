//! A stand-in for Kick's API and the Streamerz account endpoint, as far as the relay calls them.
//! Used by the tests and the stress test (`relay-bench`); never built into the relay itself.
use axum::Json;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use rsa::RsaPrivateKey;
use rsa::pkcs1v15::SigningKey;
use rsa::pkcs8::{EncodePublicKey, LineEnding};
use rsa::signature::{SignatureEncoding, Signer};
use serde_json::{Value, json};
use sha2::Sha256;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug)]
pub struct Call {
    pub method: String,
    pub path: String,
    pub query: String,
    pub body: String,
}

pub struct FakeKick {
    pub key: Mutex<RsaPrivateKey>,
    pub calls: Mutex<Vec<Call>>,
    pub subs: Mutex<Vec<Value>>,
    pub key_fetches: AtomicUsize,
    /// While set, every connection is dropped, as if Kick were unreachable.
    pub down: AtomicBool,
    /// How long a new subscription takes, in milliseconds.
    pub slow: AtomicU64,
    pub refuse: Mutex<HashSet<String>>,
    pub accounts: HashMap<&'static str, Vec<&'static str>>,
    pub owners: HashMap<&'static str, u64>,
}

pub fn new_key() -> RsaPrivateKey {
    RsaPrivateKey::new(&mut rand::thread_rng(), 2048).expect("key")
}

/// Kick's signature over `id.time.body`, in base64.
pub fn sign(key: &RsaPrivateKey, id: &str, time: &str, body: &str) -> String {
    let signer = SigningKey::<Sha256>::new(key.clone());
    let signature = signer.sign(format!("{id}.{time}.{body}").as_bytes());
    base64::engine::general_purpose::STANDARD.encode(signature.to_bytes())
}

impl FakeKick {
    pub fn new(key: RsaPrivateKey) -> Arc<FakeKick> {
        Arc::new(FakeKick {
            key: Mutex::new(key),
            calls: Mutex::new(vec![]),
            subs: Mutex::new(vec![]),
            key_fetches: AtomicUsize::new(0),
            down: AtomicBool::new(false),
            slow: AtomicU64::new(0),
            refuse: Mutex::new(HashSet::new()),
            accounts: HashMap::from([("sza_ok", vec!["kick_follows"]), ("sza_free", vec![])]),
            owners: HashMap::from([("kick-42", 42), ("kick-43", 43)]),
        })
    }

    /// Calls to the subscriptions API with this method.
    pub fn of(&self, method: &str) -> Vec<Call> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.method == method && c.path == "/public/v1/events/subscriptions")
            .cloned()
            .collect()
    }

    /// Serves on a free local port and returns its address.
    pub async fn start(self: &Arc<Self>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new()
            .fallback(handle)
            .with_state(self.clone());
        let me = self.clone();
        tokio::spawn(async move {
            let service = hyper_util::service::TowerToHyperService::new(app);
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                if me.down.load(Ordering::Relaxed) {
                    drop(stream);
                    continue;
                }
                let service = service.clone();
                tokio::spawn(async move {
                    // No keep-alive: every request opens a connection, so `down` takes effect at once.
                    let _ = hyper::server::conn::http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        address
    }
}

async fn handle(
    State(kick): State<Arc<FakeKick>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    Query(query): Query<Vec<(String, String)>>,
    body: String,
) -> Response {
    let path = uri.path().to_owned();
    kick.calls.lock().unwrap().push(Call {
        method: method.to_string(),
        path: path.clone(),
        query: uri.query().map(|q| format!("?{q}")).unwrap_or_default(),
        body: body.clone(),
    });
    let token = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.get(7..))
        .unwrap_or("");
    let refused = (StatusCode::UNAUTHORIZED, Json(json!({}))).into_response();
    match path.as_str() {
        "/account" => match kick.accounts.get(token) {
            Some(features) => Json(json!({ "features": features })).into_response(),
            None => refused,
        },
        "/oauth/token" => {
            assert!(
                body.contains("client_secret=client-secret"),
                "the app's secret is sent"
            );
            Json(json!({ "access_token": "app-token", "expires_in": 3600 })).into_response()
        }
        "/public/v1/public-key" => {
            kick.key_fetches.fetch_add(1, Ordering::Relaxed);
            let pem = kick
                .key
                .lock()
                .unwrap()
                .to_public_key()
                .to_public_key_pem(LineEnding::LF)
                .unwrap();
            Json(json!({ "data": { "public_key": pem } })).into_response()
        }
        "/public/v1/users" => match kick.owners.get(token) {
            Some(user) => Json(json!({ "data": [{ "user_id": user }] })).into_response(),
            None => refused,
        },
        "/public/v1/events/subscriptions" => {
            assert_eq!(token, "app-token");
            if method == Method::POST {
                let slow = kick.slow.load(Ordering::Relaxed);
                tokio::time::sleep(std::time::Duration::from_millis(slow)).await;
            }
            let mut subs = kick.subs.lock().unwrap();
            match method {
                Method::GET => {
                    let of = query.iter().find(|(k, _)| k == "broadcaster_user_id");
                    let of = of.map(|(_, uid)| json!(uid.parse::<u64>().unwrap()));
                    let rows: Vec<&Value> = subs
                        .iter()
                        .filter(|s| {
                            of.as_ref()
                                .is_none_or(|uid| s["broadcaster_user_id"] == *uid)
                        })
                        .collect();
                    Json(json!({ "data": rows })).into_response()
                }
                Method::DELETE => {
                    let ids: Vec<&String> = query
                        .iter()
                        .filter(|(k, _)| k == "id")
                        .map(|(_, v)| v)
                        .collect();
                    subs.retain(|s| !ids.iter().any(|id| s["id"] == id.as_str()));
                    StatusCode::NO_CONTENT.into_response()
                }
                _ => {
                    let data: Value = serde_json::from_str(&body).unwrap();
                    let uid = data["broadcaster_user_id"].clone();
                    let refuse = kick.refuse.lock().unwrap();
                    let rows: Vec<Value> = data["events"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|e| {
                            let name = e["name"].as_str().unwrap();
                            if refuse.contains(name) {
                                return json!({ "name": name, "version": e["version"], "error": "no" });
                            }
                            let id = format!("sub-{name}-{uid}");
                            subs.push(json!({ "id": id, "event": name, "version": e["version"],
                                "broadcaster_user_id": uid, "method": "webhook" }));
                            json!({ "name": name, "version": e["version"], "subscription_id": id })
                        })
                        .collect();
                    Json(json!({ "data": rows })).into_response()
                }
            }
        }
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}
