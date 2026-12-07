//! Authentication for Fonn: password, captcha, MFA and QR remote-auth.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use base64::{engine::general_purpose, Engine as _};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use rsa::pkcs8::{EncodePublicKey, LineEnding};
use rsa::{Oaep, RsaPrivateKey, RsaPublicKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::net::TcpStream;
use tokio::sync::Mutex as AsyncMutex;
use tokio_tungstenite::tungstenite::client::ClientRequestBuilder;
use tokio_tungstenite::tungstenite::http::Uri;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};
use uuid::Uuid;

use fonn_http::{
    apply_captcha, build_http_client, captcha_from_body, error_message, http_client, official_ua,
    DISCORD_API,
};
pub use fonn_http::{CaptchaChallenge, CaptchaSolution, LoginError};

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub type QrSessionStore = AsyncMutex<HashMap<String, Arc<StdMutex<QrPollResult>>>>;

const REMOTE_AUTH_WS_URL: &str = "wss://remote-auth-gateway.discord.gg/?v=2";

const REMOTE_AUTH_LOGIN_URL: &str = "https://discord.com/api/v9/users/@me/remote-auth/login";

const QR_URL_TEMPLATE: &str = "https://discordapp.com/ra/{fingerprint}";

const QR_SESSION_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DiscordCredentials {
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionInfo {
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QrLoginSession {
    pub qr_payload: String,
    pub session_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum QrPollResult {
    Pending,
    Expired,
    Cancelled,
    Success { token: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CredentialsStatus {
    Configured,
    Missing,
}

pub fn credentials_configured(creds: &DiscordCredentials) -> bool {
    let filled = |v: &Option<String>| v.as_deref().is_some_and(|s| !s.trim().is_empty());
    filled(&creds.client_id) || filled(&creds.client_secret) || filled(&creds.token)
}

pub fn load_credentials_from(path: &Path) -> Result<DiscordCredentials, LoginError> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| LoginError::Other(format!("cannot read credentials file: {e}")))?;
    toml::from_str(&raw).map_err(|e| LoginError::Other(format!("invalid credentials file: {e}")))
}

pub async fn login_with_password(
    username: &str,
    password: &str,
    captcha: Option<CaptchaSolution>,
) -> Result<SessionInfo, LoginError> {
    let client = http_client()?;
    let resp = apply_captcha(
        client
            .post(format!("{DISCORD_API}/auth/login"))
            .json(&serde_json::json!({ "login": username, "password": password })),
        &captcha,
    )
    .send()
    .await
    .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;

    if status.is_success() {
        if let Some(token) = body.get("token").and_then(|t| t.as_str()) {
            return Ok(SessionInfo {
                token: token.to_string(),
            });
        }
        if body.get("mfa").and_then(|m| m.as_bool()).unwrap_or(false) {
            return Err(LoginError::MfaRequired);
        }
    }

    if let Some(challenge) = captcha_from_body(&body) {
        return Err(LoginError::CaptchaRequired(Box::new(challenge)));
    }

    if status.as_u16() == 429 || body.get("message").is_some() || body.get("errors").is_some() {
        return Err(LoginError::Other(error_message(status.as_u16(), &body)));
    }
    Err(LoginError::InvalidCredentials)
}

pub async fn start_qr_login(store: &QrSessionStore) -> Result<QrLoginSession, LoginError> {
    let request = ClientRequestBuilder::new(
        REMOTE_AUTH_WS_URL
            .parse::<Uri>()
            .map_err(|_| LoginError::Other("invalid remote-auth URL".into()))?,
    )
    .with_header("Origin", "https://discord.com")
    .with_header("User-Agent", official_ua());
    let (ws, _resp) =
        match tokio::time::timeout(Duration::from_secs(15), connect_async(request)).await {
            Ok(Ok(connected)) => connected,
            _ => return Err(LoginError::Network),
        };
    let (mut sink, mut stream) = ws.split();

    let key = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048)
        .map_err(|_| LoginError::Other("RSA key generation failed".into()))?;
    let public_key = RsaPublicKey::from(&key);

    let mut heartbeat_ms: Option<u64> = None;

    let fingerprint: String = loop {
        let next = match tokio::time::timeout(QR_SESSION_TIMEOUT, stream.next()).await {
            Err(_) => return Err(LoginError::Other("remote-auth handshake timed out".into())),
            Ok(None) => return Err(LoginError::Network),
            Ok(Some(Err(_))) => return Err(LoginError::Network),
            Ok(Some(Ok(msg))) => msg,
        };
        if let WsMessage::Text(text) = next {
            let data: serde_json::Value = match serde_json::from_str(text.as_str()) {
                Ok(v) => v,
                Err(_) => continue,
            };
            match data.get("op").and_then(|o| o.as_str()) {
                Some("hello") => {
                    heartbeat_ms = data.get("heartbeat_interval").and_then(|i| i.as_u64());
                    let init = serde_json::json!({
                        "op": "init",
                        "encoded_public_key": encoded_public_key(&public_key),
                    });
                    if sink
                        .send(WsMessage::Text(init.to_string().into()))
                        .await
                        .is_err()
                    {
                        return Err(LoginError::Network);
                    }
                }
                Some("nonce_proof") => {
                    if let Some(encrypted) = data.get("encrypted_nonce").and_then(|n| n.as_str()) {
                        let nonce = general_purpose::STANDARD
                            .decode(encrypted)
                            .map_err(|_| LoginError::Other("bad nonce payload".into()))?;
                        let decrypted = key
                            .decrypt(Oaep::new::<Sha256>(), &nonce)
                            .map_err(|_| LoginError::Other("nonce decrypt failed".into()))?;
                        let digest = Sha256::digest(&decrypted);
                        let proof = general_purpose::URL_SAFE_NO_PAD.encode(digest);
                        let msg = serde_json::json!({ "op": "nonce_proof", "proof": proof });
                        if sink
                            .send(WsMessage::Text(msg.to_string().into()))
                            .await
                            .is_err()
                        {
                            return Err(LoginError::Network);
                        }
                    }
                }
                Some("pending_remote_init") => {
                    if let Some(fp) = data.get("fingerprint").and_then(|f| f.as_str()) {
                        break fp.to_string();
                    }
                }
                Some("cancel") => {
                    return Err(LoginError::Other(
                        "Login was cancelled on your phone".into(),
                    ));
                }
                _ => {}
            }
        }
    };
    let session_id = Uuid::new_v4().to_string();
    let result = Arc::new(StdMutex::new(QrPollResult::Pending));
    {
        let mut sessions = store.lock().await;
        sessions.retain(|_, state| matches!(*state.lock().unwrap(), QrPollResult::Pending));
        sessions.insert(session_id.clone(), Arc::clone(&result));
    }

    let heartbeat_interval = heartbeat_ms.filter(|ms| *ms > 0).map(Duration::from_millis);
    tokio::spawn(async move {
        let outcome = drive_remote_auth(sink, stream, key, heartbeat_interval).await;
        *result.lock().unwrap() = outcome;
    });

    Ok(QrLoginSession {
        qr_payload: QR_URL_TEMPLATE.replace("{fingerprint}", &fingerprint),
        session_id,
    })
}

pub async fn poll_qr_login(
    store: &QrSessionStore,
    session_id: &str,
) -> Result<QrPollResult, LoginError> {
    let handle = { store.lock().await.get(session_id).cloned() };
    let Some(handle) = handle else {
        return Ok(QrPollResult::Expired);
    };
    let result = handle.lock().unwrap().clone();
    if !matches!(result, QrPollResult::Pending) {
        store.lock().await.remove(session_id);
    }
    Ok(result)
}

async fn drive_remote_auth(
    sink: SplitSink<WsStream, WsMessage>,
    mut stream: SplitStream<WsStream>,
    key: RsaPrivateKey,
    heartbeat_interval: Option<Duration>,
) -> QrPollResult {
    let sink = Arc::new(AsyncMutex::new(sink));
    if let Some(interval) = heartbeat_interval {
        let hb_sink = Arc::clone(&sink);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                ticker.tick().await;
                if hb_sink
                    .lock()
                    .await
                    .send(WsMessage::Text(r#"{"op":"heartbeat"}"#.to_string().into()))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
    }

    let deadline = tokio::time::Instant::now() + QR_SESSION_TIMEOUT;
    loop {
        let read = tokio::time::timeout_at(deadline, stream.next());
        match read.await {
            Err(_) | Ok(None) | Ok(Some(Err(_))) => return QrPollResult::Expired,
            Ok(Some(Ok(WsMessage::Close(_)))) => return QrPollResult::Expired,
            Ok(Some(Ok(WsMessage::Text(text)))) => {
                let data: serde_json::Value = match serde_json::from_str(text.as_str()) {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                match data.get("op").and_then(|o| o.as_str()) {
                    Some("pending_login") => {
                        let Some(ticket) = data.get("ticket").and_then(|t| t.as_str()) else {
                            return QrPollResult::Expired;
                        };
                        let client = match build_http_client() {
                            Ok(c) => c,
                            Err(_) => return QrPollResult::Expired,
                        };
                        let resp = client
                            .post(REMOTE_AUTH_LOGIN_URL)
                            .json(&serde_json::json!({ "ticket": ticket }))
                            .send()
                            .await;
                        let body: serde_json::Value = match resp {
                            Ok(r) => match r.json().await {
                                Ok(v) => v,
                                Err(_) => return QrPollResult::Expired,
                            },
                            Err(_) => return QrPollResult::Expired,
                        };
                        let Some(encrypted) = body.get("encrypted_token").and_then(|t| t.as_str())
                        else {
                            return QrPollResult::Expired;
                        };
                        let ciphertext = match general_purpose::STANDARD.decode(encrypted) {
                            Ok(c) => c,
                            Err(_) => return QrPollResult::Expired,
                        };
                        let plaintext = match key.decrypt(Oaep::new::<Sha256>(), &ciphertext) {
                            Ok(p) => p,
                            Err(_) => return QrPollResult::Expired,
                        };
                        let token = match String::from_utf8(plaintext) {
                            Ok(t) => t,
                            Err(_) => return QrPollResult::Expired,
                        };
                        return QrPollResult::Success { token };
                    }
                    Some("cancel") => return QrPollResult::Cancelled,
                    _ => {}
                }
            }
            Ok(Some(Ok(_))) => {}
        }
    }
}

fn encoded_public_key(key: &RsaPublicKey) -> String {
    let pem = key.to_public_key_pem(LineEnding::LF).unwrap_or_default();
    let mut body = String::new();
    for line in pem.lines().skip(1) {
        if line.starts_with("-----END") {
            break;
        }
        body.push_str(line);
    }
    body
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_credentials_parses_file() {
        let dir =
            std::env::temp_dir().join(format!("fonn-credentials-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("credentials.toml");
        std::fs::write(
            &path,
            "client_id = \"abc\"\nclient_secret = \"def\"\ntoken = \"\"\n",
        )
        .unwrap();

        let creds = load_credentials_from(&path).unwrap();
        assert!(credentials_configured(&creds));
        assert_eq!(creds.client_id.as_deref(), Some("abc"));
        assert_eq!(creds.client_secret.as_deref(), Some("def"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn blank_credentials_are_not_configured() {
        let creds = DiscordCredentials::default();
        assert!(!credentials_configured(&creds));
    }

    #[test]
    fn missing_file_errors() {
        let path = std::env::temp_dir().join("fonn-credentials-does-not-exist.toml");
        assert!(load_credentials_from(&path).is_err());
    }
}
