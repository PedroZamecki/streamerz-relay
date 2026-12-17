//! Settings, read once from the environment. Same names as the Node relay, so its `.env` still works.
use std::path::PathBuf;

pub const KICK_API: &str = "https://api.kick.com/public/v1";
pub const KICK_TOKEN_URL: &str = "https://id.kick.com/oauth/token";

#[derive(Clone, Debug)]
pub enum Auth {
    /// One owner: whoever holds the secret listens to every channel.
    Secret(String),
    /// Streamerz accounts: a desktop sign-in with the feature, plus the Kick channel's owner.
    Streamerz { verify_url: String, feature: String },
}

impl Auth {
    pub fn mode(&self) -> &'static str {
        match self {
            Auth::Secret(_) => "shared_secret",
            Auth::Streamerz { .. } => "streamerz",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub auth: Auth,
    pub client_id: String,
    pub client_secret: String,
    pub host: String,
    pub port: u16,
    pub data_dir: PathBuf,
    pub idle_ms: u64,
    /// Kick's API and token addresses. Only the stress test points them elsewhere.
    pub kick_api: String,
    pub kick_token_url: String,
    /// Open connections at most; past it new ones wait.
    pub max_connections: usize,
}

fn loopback(host: &str) -> bool {
    matches!(host, "127.0.0.1" | "localhost" | "[::1]" | "::1")
}

pub fn read(env: impl Fn(&str) -> Option<String>) -> Result<Config, String> {
    let get = |name: &str| {
        env(name)
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
    };
    let need = |name: &str| get(name).ok_or_else(|| format!("{name} is required"));
    let number = |name: &str, fallback: u64, max: u64| match get(name) {
        None => Ok(fallback),
        Some(v) => v
            .parse::<u64>()
            .ok()
            .filter(|n| *n <= max)
            .ok_or_else(|| format!("{name} must be a number")),
    };
    let mode = get("AUTH_MODE").unwrap_or_else(|| "shared_secret".into());
    let client_id = need("KICK_CLIENT_ID")?;
    let client_secret = need("KICK_CLIENT_SECRET")?;
    let auth = match mode.as_str() {
        "shared_secret" => {
            let secret = need("RELAY_SHARED_SECRET")?;
            if secret.chars().count() < 32 {
                return Err("RELAY_SHARED_SECRET must have at least 32 characters".into());
            }
            Auth::Secret(secret)
        }
        "streamerz" => {
            let raw = need("STREAMERZ_VERIFY_URL")?;
            let url = url::Url::parse(&raw).ok().filter(|u| {
                u.scheme() == "https"
                    || (u.scheme() == "http" && u.host_str().is_some_and(loopback))
            });
            let url = url.ok_or("STREAMERZ_VERIFY_URL must be an https URL")?;
            Auth::Streamerz {
                verify_url: url.to_string(),
                feature: get("STREAMERZ_REQUIRED_FEATURE").unwrap_or_else(|| "kick_follows".into()),
            }
        }
        _ => return Err("AUTH_MODE must be shared_secret or streamerz".into()),
    };
    let url = |name: &str, fallback: &str| -> Result<String, String> {
        let value = get(name).unwrap_or_else(|| fallback.into());
        match url::Url::parse(&value) {
            Ok(u) if u.scheme() == "https" || u.scheme() == "http" => {
                Ok(value.trim_end_matches('/').to_owned())
            }
            _ => Err(format!("{name} must be an http(s) URL")),
        }
    };
    Ok(Config {
        auth,
        client_id,
        client_secret,
        host: get("HOST").unwrap_or_else(|| "127.0.0.1".into()),
        port: number("PORT", 8787, 65535)? as u16,
        data_dir: get("DATA_DIR").unwrap_or_else(|| "./data".into()).into(),
        idle_ms: number("IDLE_UNSUBSCRIBE_MS", 600_000, 2_147_483_647)?,
        kick_api: url("KICK_API_URL", KICK_API)?,
        kick_token_url: url("KICK_TOKEN_URL", KICK_TOKEN_URL)?,
        max_connections: number("MAX_CONNECTIONS", 10_000, 1_000_000)?.max(1) as usize,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn with(pairs: &[(&str, &str)]) -> Result<Config, String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        read(|k| map.get(k).cloned())
    }

    #[test]
    fn settings_are_checked_before_the_relay_starts() {
        let kick = [("KICK_CLIENT_ID", "id"), ("KICK_CLIENT_SECRET", "secret")];
        let err = |extra: &[(&str, &str)]| with(&[&kick[..], extra].concat()).unwrap_err();
        assert!(with(&[]).unwrap_err().contains("KICK_CLIENT_ID"));
        assert!(err(&[]).contains("RELAY_SHARED_SECRET"));
        assert!(err(&[("RELAY_SHARED_SECRET", "short")]).contains("32 characters"));
        assert!(err(&[("AUTH_MODE", "none")]).contains("AUTH_MODE"));
        assert!(err(&[("AUTH_MODE", "streamerz")]).contains("STREAMERZ_VERIFY_URL"));
        assert!(
            err(&[
                ("AUTH_MODE", "streamerz"),
                ("STREAMERZ_VERIFY_URL", "http://example.org/a")
            ])
            .contains("https")
        );
        assert!(
            err(&[("RELAY_SHARED_SECRET", &"s".repeat(40)), ("PORT", "70000")]).contains("PORT")
        );
        let ok = with(&[&kick[..], &[("RELAY_SHARED_SECRET", &"s".repeat(40))]].concat()).unwrap();
        assert_eq!(ok.idle_ms, 600_000);
        assert_eq!(ok.kick_api, KICK_API);
        let local = with(
            &[
                &kick[..],
                &[
                    ("AUTH_MODE", "streamerz"),
                    ("STREAMERZ_VERIFY_URL", "http://127.0.0.1:9/a"),
                ],
            ]
            .concat(),
        );
        assert!(
            matches!(local.unwrap().auth, Auth::Streamerz { ref feature, .. } if feature == "kick_follows")
        );
    }
}
