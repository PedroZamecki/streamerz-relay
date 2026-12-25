//! Kick's public API: the webhook signing key, the channel behind a user token, and the app's
//! event subscriptions. https://docs.kick.com
use crate::{Clock, Held};
use base64::Engine;
use serde_json::{Value, json};
use std::sync::Mutex;
use std::time::Duration;

/// Errors this relay names itself. Nothing Kick or the network said reaches a desktop.
pub const PUBLIC_KEY_UNAVAILABLE: &str = "public_key_unavailable";
pub const CREDENTIALS_REFUSED: &str = "kick_app_credentials_refused";
pub const SUBSCRIPTIONS_UNAVAILABLE: &str = "kick_subscriptions_unavailable";
pub const UNREACHABLE: &str = "kick_unreachable";

const KEY_TTL_MS: i64 = 3_600_000;
const KEY_RECHECK_MS: i64 = 60_000;

/// A positive integer a JavaScript number holds exactly, the way Kick's ids are.
pub fn integer(value: &Value) -> Option<u64> {
    let n = value.as_f64()?;
    (n > 0.0 && n.fract() == 0.0 && n <= 9_007_199_254_740_991.0).then_some(n as u64)
}

/// Kick's RSA key, kept as PKCS#1 DER for ring.
#[derive(Clone)]
pub struct PublicKey(std::sync::Arc<[u8]>);

/// Takes one DER value of this type: its content, and what comes after it.
fn der(data: &[u8], tag: u8) -> Option<(&[u8], &[u8])> {
    let (first, rest) = data.strip_prefix(&[tag])?.split_first()?;
    let (len, rest) = match first {
        0..=0x7f => (usize::from(*first), rest),
        0x81 => (usize::from(*rest.first()?), &rest[1..]),
        0x82 => (
            usize::from(u16::from_be_bytes(*rest.first_chunk()?)),
            &rest[2..],
        ),
        _ => return None,
    };
    rest.split_at_checked(len)
}

impl PublicKey {
    /// Takes the RSA key out of a "PUBLIC KEY" (SubjectPublicKeyInfo, RFC 5280).
    pub fn from_pem(pem: &str) -> Option<PublicKey> {
        const SEQUENCE: u8 = 0x30;
        const INTEGER: u8 = 2;
        const BIT_STRING: u8 = 3;
        /// The algorithm: rsaEncryption, no parameters.
        const RSA: &[u8] = b"\x06\x09\x2a\x86\x48\x86\xf7\x0d\x01\x01\x01\x05\x00";
        let text = pem
            .trim()
            .strip_prefix("-----BEGIN PUBLIC KEY-----")?
            .strip_suffix("-----END PUBLIC KEY-----")?;
        let text: String = text.split_whitespace().collect();
        let data = base64::engine::general_purpose::STANDARD
            .decode(text)
            .ok()?;
        let (info, _) = der(&data, SEQUENCE)?;
        let (algorithm, info) = der(info, SEQUENCE)?;
        let (key, _) = der(info, BIT_STRING)?;
        let key = key.strip_prefix(&[0]).filter(|_| algorithm == RSA)?;
        let (modulus, exponent) = der(der(key, SEQUENCE)?.0, INTEGER)?;
        // ring takes no key under 2048 bits.
        (modulus.len() > 256 && der(exponent, INTEGER)?.1.is_empty()).then(|| PublicKey(key.into()))
    }

    /// Whether `signature` is RSA PKCS#1 v1.5 with SHA-256 over `data`.
    pub fn verify(&self, data: &[u8], signature: &[u8]) -> bool {
        let key = ring::signature::UnparsedPublicKey::new(
            &ring::signature::RSA_PKCS1_2048_8192_SHA256,
            &*self.0,
        );
        key.verify(data, signature).is_ok()
    }
}

struct Key {
    key: PublicKey,
    at: i64,
}

pub struct Kick {
    http: reqwest::Client,
    api: String,
    token_url: String,
    client_id: String,
    client_secret: String,
    clock: Clock,
    key: Mutex<Option<Key>>,
    fetching: tokio::sync::Mutex<()>,
    app: Mutex<Option<(String, i64)>>,
}

impl Kick {
    pub fn new(
        api: &str,
        token_url: &str,
        client_id: &str,
        client_secret: &str,
        clock: Clock,
    ) -> Self {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(6))
            .connect_timeout(Duration::from_secs(4))
            .pool_idle_timeout(Duration::from_secs(60))
            .user_agent("streamerz-relay")
            .build()
            .expect("HTTP client");
        Kick {
            http,
            api: api.into(),
            token_url: token_url.into(),
            client_id: client_id.into(),
            client_secret: client_secret.into(),
            clock,
            key: Mutex::new(None),
            fetching: tokio::sync::Mutex::new(()),
            app: Mutex::new(None),
        }
    }

    pub fn http(&self) -> &reqwest::Client {
        &self.http
    }

    fn now(&self) -> i64 {
        (self.clock)()
    }

    /// Fetches Kick's key, unless another call fetched one since `since`: one fetch at a time.
    pub async fn fetch_key(&self, since: i64) -> Result<PublicKey, &'static str> {
        let _one = self.fetching.lock().await;
        if let Some(k) = self.key.held().as_ref().filter(|k| k.at >= since) {
            return Ok(k.key.clone());
        }
        let response = self
            .http
            .get(format!("{}/public-key", self.api))
            .send()
            .await
            .map_err(|_| UNREACHABLE)?;
        if !response.status().is_success() {
            return Err(PUBLIC_KEY_UNAVAILABLE);
        }
        let body: Value = response.json().await.map_err(|_| PUBLIC_KEY_UNAVAILABLE)?;
        let pem = body["data"]["public_key"]
            .as_str()
            .ok_or(PUBLIC_KEY_UNAVAILABLE)?;
        let key = PublicKey::from_pem(pem).ok_or(PUBLIC_KEY_UNAVAILABLE)?;
        *self.key.held() = Some(Key {
            key: key.clone(),
            at: self.now(),
        });
        Ok(key)
    }

    /// Whether Kick signed `data`. Errs when its key can't be had.
    pub async fn signed(&self, data: &[u8], signature: &[u8]) -> Result<bool, &'static str> {
        let now = self.now();
        let cached = self.key.held().as_ref().map(|k| (k.key.clone(), k.at));
        let (key, at) = match cached {
            Some((key, at)) if now - at < KEY_TTL_MS => (key, at),
            _ => (self.fetch_key(now).await?, self.now()),
        };
        if key.verify(data, signature) {
            return Ok(true);
        }
        // Kick may have changed its key: one more look, at most once a minute.
        if self.now() - at <= KEY_RECHECK_MS {
            return Ok(false);
        }
        Ok(self.fetch_key(self.now()).await?.verify(data, signature))
    }

    pub fn key_status(&self) -> Value {
        match self.key.held().as_ref() {
            Some(k) => {
                json!({ "cached": true, "ageSec": ((self.now() - k.at) as f64 / 1000.0).round() as i64 })
            }
            None => json!({ "cached": false }),
        }
    }

    /// The user id behind `Bearer <kick token>`, or the status to refuse with.
    pub async fn owner(&self, authorization: &str) -> Result<u64, u16> {
        let response = self
            .http
            .get(format!("{}/users", self.api))
            .header("Authorization", authorization)
            .send()
            .await
            .map_err(|_| 503u16)?;
        match response.status().as_u16() {
            401 | 403 => return Err(401),
            s if !(200..300).contains(&s) => return Err(503),
            _ => {}
        }
        let body: Value = response.json().await.map_err(|_| 503u16)?;
        integer(&body["data"][0]["user_id"]).ok_or(503)
    }

    pub async fn app_token(&self, fresh: bool) -> Result<String, &'static str> {
        if !fresh
            && let Some((token, until)) = self.app.held().as_ref()
            && *until > self.now()
        {
            return Ok(token.clone());
        }
        let form = [
            ("grant_type", "client_credentials"),
            ("client_id", self.client_id.as_str()),
            ("client_secret", self.client_secret.as_str()),
        ];
        let response = self
            .http
            .post(&self.token_url)
            .form(&form)
            .send()
            .await
            .map_err(|_| UNREACHABLE)?;
        if !response.status().is_success() {
            return Err(CREDENTIALS_REFUSED);
        }
        let body: Value = response.json().await.map_err(|_| CREDENTIALS_REFUSED)?;
        let token = body["access_token"]
            .as_str()
            .filter(|t| !t.is_empty())
            .ok_or(CREDENTIALS_REFUSED)?
            .to_owned();
        let life = body["expires_in"].as_f64().unwrap_or(0.0).max(60.0) - 60.0;
        *self.app.held() = Some((token.clone(), self.now() + (life * 1000.0) as i64));
        Ok(token)
    }

    async fn subscriptions(
        &self,
        method: reqwest::Method,
        query: &str,
        data: Option<&Value>,
    ) -> Result<Vec<Value>, &'static str> {
        let url = format!("{}/events/subscriptions{query}", self.api);
        let send = |token: String| {
            let mut request = self.http.request(method.clone(), &url).bearer_auth(token);
            if let Some(data) = data {
                request = request.json(data);
            }
            request.send()
        };
        let mut response = send(self.app_token(false).await?)
            .await
            .map_err(|_| UNREACHABLE)?;
        // Revoked before it expired.
        if response.status() == 401 {
            response = send(self.app_token(true).await?)
                .await
                .map_err(|_| UNREACHABLE)?;
        }
        if method == reqwest::Method::DELETE
            && (response.status().is_success() || response.status() == 404)
        {
            return Ok(vec![]);
        }
        if !response.status().is_success() {
            return Err(SUBSCRIPTIONS_UNAVAILABLE);
        }
        let mut body: Value = response
            .json()
            .await
            .map_err(|_| SUBSCRIPTIONS_UNAVAILABLE)?;
        match body.get_mut("data").map(Value::take) {
            Some(Value::Array(rows)) => Ok(rows),
            _ => Ok(vec![]),
        }
    }

    pub async fn list(&self, uid: Option<u64>) -> Result<Vec<Value>, &'static str> {
        let query = uid
            .map(|u| format!("?broadcaster_user_id={u}"))
            .unwrap_or_default();
        self.subscriptions(reqwest::Method::GET, &query, None).await
    }

    pub async fn create(&self, uid: u64, events: &[&str]) -> Result<Vec<Value>, &'static str> {
        let events: Vec<Value> = events
            .iter()
            .map(|name| json!({ "name": name, "version": 1 }))
            .collect();
        let data = json!({ "method": "webhook", "broadcaster_user_id": uid, "events": events });
        self.subscriptions(reqwest::Method::POST, "", Some(&data))
            .await
    }

    pub async fn remove(&self, ids: &[String]) -> Result<(), &'static str> {
        let query: Vec<String> = ids
            .iter()
            .map(|id| format!("id={}", urlencode(id)))
            .collect();
        self.subscriptions(
            reqwest::Method::DELETE,
            &format!("?{}", query.join("&")),
            None,
        )
        .await
        .map(|_| ())
    }
}

fn urlencode(text: &str) -> String {
    url::form_urlencoded::byte_serialize(text.as_bytes()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_public_key_that_is_not_rsa_or_is_cut_is_refused() {
        let pem = |data: &[u8]| {
            let text = base64::engine::general_purpose::STANDARD.encode(data);
            format!("-----BEGIN PUBLIC KEY-----\n{text}\n-----END PUBLIC KEY-----\n")
        };
        // An RSA key of 2048 bits: the header, a modulus of ones and the exponent 65537.
        let mut good =
            b"\x30\x82\x01\x22\x30\x0d\x06\x09\x2a\x86\x48\x86\xf7\x0d\x01\x01\x01\x05\x00\
            \x03\x82\x01\x0f\x00\x30\x82\x01\x0a\x02\x82\x01\x01\x00"
                .to_vec();
        good.extend_from_slice(&[0xff; 256]);
        good.extend_from_slice(b"\x02\x03\x01\x00\x01");
        let key = PublicKey::from_pem(&pem(&good)).unwrap();
        assert_eq!(*key.0, good[24..]);
        for cut in 0..good.len() {
            assert!(PublicKey::from_pem(&pem(&good[..cut])).is_none(), "{cut}");
        }
        let mut other = good.clone();
        other[16] = 10;
        assert!(PublicKey::from_pem(&pem(&other)).is_none(), "not RSA");
        // Ed25519.
        let other = [
            &b"\x30\x2a\x30\x05\x06\x03\x2b\x65\x70\x03\x21\x00"[..],
            &[7; 32],
        ]
        .concat();
        assert!(PublicKey::from_pem(&pem(&other)).is_none());
        for bad in [
            "",
            "nope",
            "-----BEGIN PUBLIC KEY-----",
            "-----BEGIN PUBLIC KEY----------END PUBLIC KEY-----",
        ] {
            assert!(PublicKey::from_pem(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn ids_are_positive_safe_integers() {
        assert_eq!(integer(&json!(42)), Some(42));
        assert_eq!(integer(&json!(42.0)), Some(42));
        for bad in [
            json!(0),
            json!(-1),
            json!(1.5),
            json!("42"),
            json!(null),
            json!(9_007_199_254_740_992u64),
        ] {
            assert_eq!(integer(&bad), None, "{bad}");
        }
    }
}
