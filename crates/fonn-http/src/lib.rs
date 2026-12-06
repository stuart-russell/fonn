mod settings_proto;

use std::collections::{HashMap, HashSet};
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

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;
pub type QrSessionStore = AsyncMutex<HashMap<String, Arc<StdMutex<QrPollResult>>>>;

const DISCORD_API: &str = "https://discord.com/api/v9";
const REMOTE_AUTH_WS_URL: &str = "wss://remote-auth-gateway.discord.gg/?v=2";
const REMOTE_AUTH_LOGIN_URL: &str = "https://discord.com/api/v9/users/@me/remote-auth/login";
const QR_URL_TEMPLATE: &str = "https://discordapp.com/ra/{fingerprint}";
const QR_SESSION_TIMEOUT: Duration = Duration::from_secs(120);

const DISCORD_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) discord/1.0.9257 Chrome/148.0.7778.280 Electron/42.11.1 Safari/537.36";
const DISCORD_LOCALE: &str = "en-US";

static FINGERPRINT: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

pub fn official_ua() -> &'static str {
    DISCORD_UA
}

pub fn client_fingerprint() -> serde_json::Value {
    serde_json::json!({
        "os": "Windows",
        "browser": "Discord Client",
        "device": "",
        "release_channel": "stable",
        "client_version": "1.0.9257",
        "os_version": "10.0.20348",
        "os_arch": "x64",
        "app_arch": "x64",
        "system_locale": "en-US",
        "has_client_mods": false,
        "client_launch_id": "3f2c1a9b-5d4e-4f6a-8b7c-9d0e1f2a3b4c",
        "browser_user_agent": DISCORD_UA,
        "browser_version": "42.11.1",
        "os_sdk_version": "20348",
        "client_build_number": 622805,
        "native_build_number": 90413,
        "client_event_source": null,
        "launch_signature": "a1b2c3d4-e5f6-4789-8abc-def012345678",
        "client_app_state": "unfocused"
    })
}

pub fn super_properties() -> String {
    general_purpose::STANDARD.encode(client_fingerprint().to_string())
}

pub fn current_fingerprint() -> Option<String> {
    FINGERPRINT.lock().unwrap().clone()
}

pub fn clear_fingerprint() {
    *FINGERPRINT.lock().unwrap() = None;
}

pub async fn ensure_fingerprint(token: &str) {
    if current_fingerprint().is_some() {
        return;
    }
    if let Ok(fingerprint) = fetch_fingerprint(token).await {
        *FINGERPRINT.lock().unwrap() = Some(fingerprint);
    }
}

async fn fetch_fingerprint(token: &str) -> Result<String, LoginError> {
    let client = http_client()?;
    let resp = client
        .get(format!("{DISCORD_API}/experiments"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    if !resp.status().is_success() {
        return Err(http_error(resp.status().as_u16()));
    }
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    body.get("fingerprint")
        .and_then(|f| f.as_str())
        .map(String::from)
        .ok_or_else(|| LoginError::Other("no fingerprint in experiments response".into()))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CaptchaChallenge {
    pub service: Option<String>,
    pub sitekey: Option<String>,
    pub session_id: Option<String>,
    pub rqdata: Option<String>,
    pub rqtoken: Option<String>,
    pub invisible: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CaptchaSolution {
    pub captcha_key: String,
    pub session_id: Option<String>,
    pub rqtoken: Option<String>,
}

fn captcha_from_body(body: &serde_json::Value) -> Option<CaptchaChallenge> {
    let has_key = body.get("captcha_key").is_some();
    let challenge_code = body.get("code").and_then(|code| code.as_i64()) == Some(-1);
    if !has_key && !challenge_code {
        return None;
    }
    Some(CaptchaChallenge {
        service: body
            .get("captcha_service")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        sitekey: body
            .get("captcha_sitekey")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        session_id: body
            .get("captcha_session_id")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        rqdata: body
            .get("captcha_rqdata")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        rqtoken: body
            .get("captcha_rqtoken")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        invisible: body.get("should_serve_invisible").and_then(|v| v.as_bool()),
    })
}

fn apply_captcha(
    mut request: reqwest::RequestBuilder,
    solution: &Option<CaptchaSolution>,
) -> reqwest::RequestBuilder {
    let Some(solution) = solution else {
        return request;
    };
    request = request.header("x-captcha-key", &solution.captcha_key);
    if let Some(session_id) = &solution.session_id {
        request = request.header("x-captcha-session-id", session_id);
    }
    if let Some(rqtoken) = &solution.rqtoken {
        request = request.header("x-captcha-rqtoken", rqtoken);
    }
    request
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum LoginError {
    InvalidCredentials,
    CaptchaRequired(Box<CaptchaChallenge>),
    MfaRequired,
    CredentialsNotConfigured,
    Network,
    Other(String),
}

impl std::fmt::Display for LoginError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LoginError::InvalidCredentials => write!(f, "invalid credentials"),
            LoginError::CaptchaRequired(_) => write!(f, "captcha required"),
            LoginError::MfaRequired => write!(f, "multi-factor authentication required"),
            LoginError::CredentialsNotConfigured => write!(f, "credentials not configured"),
            LoginError::Network => write!(f, "network error"),
            LoginError::Other(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for LoginError {}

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CurrentUser {
    pub id: String,
    pub name: String,
    pub avatar_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerSummary {
    pub id: String,
    pub name: String,
    pub icon_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HomeData {
    pub user: CurrentUser,
    pub servers: Vec<ServerSummary>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChannelKind {
    Text,
    Voice,
    Category,
    Other,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelSummary {
    pub id: String,
    pub name: String,
    pub kind: ChannelKind,
    pub parent_id: Option<String>,
    pub position: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Author {
    pub id: String,
    pub name: String,
    pub avatar_url: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageKind {
    Default,
    System,
    Hidden,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub id: String,
    pub channel_id: String,
    pub author: Author,
    pub content: String,
    pub timestamp: String,
    pub edited_timestamp: Option<String>,
    pub kind: MessageKind,
}

fn resolve_message(message_type: i64, author: &str, content: String) -> (MessageKind, String) {
    let notice = |text: String| (MessageKind::System, text);
    match message_type {
        0 | 19 | 20 | 22 | 23 | 24 | 25 | 31 => (MessageKind::Default, content),
        1 => notice(format!("{author} added {content} to the group.")),
        2 => notice(format!("{author} removed {content} from the group.")),
        3 => notice(format!("{author} started a call.")),
        4 => notice(format!(
            "{author} changed the channel name to \"{content}\"."
        )),
        5 => notice(format!("{author} changed the channel icon.")),
        6 => notice(format!("{author} pinned a message to this channel.")),
        7 => notice(format!("{author} joined!")),
        8 => notice(format!("{author} boosted the server!")),
        9 => notice(format!("{author} boosted the server to level 1!")),
        10 => notice(format!("{author} boosted the server to level 2!")),
        11 => notice(format!("{author} boosted the server to level 3!")),
        12 => notice(format!("{author} added {content} to this channel.")),
        18 => notice(format!("{author} started a thread: {content}")),
        21 => notice(format!("{author} started a thread.")),
        27 => notice(format!("{author} started a stage.")),
        28 => notice(format!("{author} ended the stage.")),
        29 => notice(format!("{author} is now a speaker.")),
        30 => notice(format!("{author} changed the stage topic.")),
        _ if content.trim().is_empty() => (MessageKind::Hidden, String::new()),
        _ => (MessageKind::Default, content),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Presence {
    Online,
    Idle,
    Dnd,
    Offline,
    Invisible,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FriendSummary {
    pub id: String,
    pub name: String,
    pub avatar_url: Option<String>,
    pub presence: Presence,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DmKind {
    Direct,
    Group,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DmSummary {
    pub id: String,
    pub name: String,
    pub avatar_url: Option<String>,
    pub kind: DmKind,
    pub recipient_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerInvite {
    pub code: String,
    pub url: String,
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

const CDN_BASE: &str = "https://cdn.discordapp.com";

fn guild_icon_url(id: &str, icon: Option<&str>) -> Option<String> {
    icon.map(|icon| format!("{CDN_BASE}/icons/{id}/{icon}.png?size=128"))
}

pub fn avatar_url(id: &str, avatar: Option<&str>) -> Option<String> {
    avatar.map(|avatar| format!("{CDN_BASE}/avatars/{id}/{avatar}.png?size=64"))
}

fn parse_current_user(value: &serde_json::Value) -> CurrentUser {
    let id = value
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let username = value
        .get("username")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let global_name = value.get("global_name").and_then(|v| v.as_str());
    let avatar = value.get("avatar").and_then(|v| v.as_str());
    let name = global_name
        .filter(|s| !s.is_empty())
        .unwrap_or(&username)
        .to_string();
    let avatar_url = avatar_url(&id, avatar);
    CurrentUser {
        id,
        name,
        avatar_url,
    }
}

fn parse_server(value: &serde_json::Value) -> ServerSummary {
    let id = value
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let name = value
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let icon = value.get("icon").and_then(|v| v.as_str());
    let icon_url = guild_icon_url(&id, icon);
    ServerSummary { id, name, icon_url }
}

fn http_error(status: u16) -> LoginError {
    if status == 401 {
        LoginError::Other("Discord session is invalid or expired; log out and log back in".into())
    } else {
        LoginError::Other(format!("Discord request failed (HTTP {status})"))
    }
}

fn discord_error(status: u16, body: &serde_json::Value, fallback: &str) -> LoginError {
    if status == 401 {
        return http_error(status);
    }
    if status == 429 {
        return LoginError::Other(match body.get("retry_after").and_then(|r| r.as_f64()) {
            Some(secs) => format!("You're being rate limited. Try again in {secs:.0}s."),
            None => "You're being rate limited. Try again later.".into(),
        });
    }
    let mut details = Vec::new();
    if let Some(errors) = body.get("errors") {
        flatten_errors(errors, &mut details);
    }
    let message = body
        .get("message")
        .and_then(|m| m.as_str())
        .filter(|message| !message.is_empty());
    if !details.is_empty() {
        return LoginError::Other(details.join("; "));
    }
    if let Some(message) = message {
        return LoginError::Other(message.to_string());
    }
    if !fallback.is_empty() {
        return LoginError::Other(fallback.to_string());
    }
    http_error(status)
}

pub async fn fetch_servers(token: &str) -> Result<Vec<ServerSummary>, LoginError> {
    let client = http_client()?;
    fetch_guilds(&client, token).await
}

async fn fetch_current_user(
    client: &reqwest::Client,
    token: &str,
) -> Result<CurrentUser, LoginError> {
    let resp = client
        .get(format!("{DISCORD_API}/users/@me"))
        // The official client sends user tokens bare; Discord rejects the "Bearer" scheme for them.
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    if !resp.status().is_success() {
        return Err(http_error(resp.status().as_u16()));
    }
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    Ok(parse_current_user(&body))
}

pub async fn fetch_user(token: &str) -> Result<CurrentUser, LoginError> {
    let client = http_client()?;
    fetch_current_user(&client, token).await
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountDetails {
    pub id: String,
    pub username: String,
    pub global_name: Option<String>,
    pub discriminator: Option<String>,
    pub avatar_url: Option<String>,
    pub email: Option<String>,
    pub verified: Option<bool>,
    pub phone: Option<String>,
}

fn parse_account_details(value: &serde_json::Value) -> AccountDetails {
    let id = value
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let username = value
        .get("username")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let global_name = value
        .get("global_name")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    // Current Discord accounts report discriminator "0"; only a non-zero value is meaningful.
    let discriminator = value
        .get("discriminator")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty() && *s != "0")
        .map(str::to_string);
    let avatar = value.get("avatar").and_then(|v| v.as_str());
    let email = value
        .get("email")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let verified = value.get("verified").and_then(|v| v.as_bool());
    let phone = value
        .get("phone")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    AccountDetails {
        avatar_url: avatar_url(&id, avatar),
        id,
        username,
        global_name,
        discriminator,
        email,
        verified,
        phone,
    }
}

pub async fn fetch_account_details(token: &str) -> Result<AccountDetails, LoginError> {
    let client = http_client()?;
    let resp = client
        .get(format!("{DISCORD_API}/users/@me"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    if !resp.status().is_success() {
        return Err(http_error(resp.status().as_u16()));
    }
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    Ok(parse_account_details(&body))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileDetails {
    pub about_me: Option<String>,
    pub accent_color: Option<u32>,
}

fn parse_profile_details(value: &serde_json::Value) -> ProfileDetails {
    let profile = value.get("user_profile").unwrap_or(value);
    let about_me = profile
        .get("bio")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let accent_color = profile
        .get("accent_color")
        .and_then(|v| v.as_u64())
        .map(|v| v as u32);
    ProfileDetails {
        about_me,
        accent_color,
    }
}

pub async fn fetch_profile_details(
    token: &str,
    user_id: &str,
) -> Result<ProfileDetails, LoginError> {
    let client = http_client()?;
    let resp = client
        .get(format!("{DISCORD_API}/users/{user_id}/profile"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    if !resp.status().is_success() {
        return Err(http_error(resp.status().as_u16()));
    }
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    Ok(parse_profile_details(&body))
}

fn profile_name_body(display_name: &str) -> serde_json::Value {
    serde_json::json!({ "global_name": display_name })
}

fn profile_avatar_body(avatar: &IconChange) -> serde_json::Value {
    let mut body = serde_json::Map::new();
    match avatar {
        IconChange::Unchanged => {}
        IconChange::Set(data_uri) => {
            body.insert("avatar".into(), serde_json::Value::String(data_uri.clone()));
        }
        IconChange::Remove => {
            body.insert("avatar".into(), serde_json::Value::Null);
        }
    }
    serde_json::Value::Object(body)
}

fn profile_update_error(status: u16, body: &serde_json::Value) -> LoginError {
    if body.get("captcha_key").is_some() || body.get("captcha_sitekey").is_some() {
        return LoginError::Other(
            "Discord requires a CAPTCHA to change your profile, which Chord cannot solve. Change it in the Discord app instead."
                .into(),
        );
    }
    discord_error(status, body, "Could not save your profile.")
}

pub async fn update_user_name(
    token: &str,
    display_name: &str,
    captcha: Option<CaptchaSolution>,
) -> Result<AccountDetails, LoginError> {
    let client = http_client()?;
    let resp = apply_captcha(
        client
            .patch(format!("{DISCORD_API}/users/@me"))
            .header("Authorization", token)
            .json(&profile_name_body(display_name)),
        &captcha,
    )
    .send()
    .await
    .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        if let Some(challenge) = captcha_from_body(&body) {
            return Err(LoginError::CaptchaRequired(Box::new(challenge)));
        }
        return Err(profile_update_error(status.as_u16(), &body));
    }
    Ok(parse_account_details(&body))
}

pub async fn update_user_avatar(
    token: &str,
    avatar: IconChange,
    captcha: Option<CaptchaSolution>,
) -> Result<AccountDetails, LoginError> {
    let client = http_client()?;
    let resp = apply_captcha(
        client
            .patch(format!("{DISCORD_API}/users/@me"))
            .header("Authorization", token)
            .json(&profile_avatar_body(&avatar)),
        &captcha,
    )
    .send()
    .await
    .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        if let Some(challenge) = captcha_from_body(&body) {
            return Err(LoginError::CaptchaRequired(Box::new(challenge)));
        }
        return Err(profile_update_error(status.as_u16(), &body));
    }
    Ok(parse_account_details(&body))
}

async fn fetch_guilds(
    client: &reqwest::Client,
    token: &str,
) -> Result<Vec<ServerSummary>, LoginError> {
    let resp = client
        .get(format!("{DISCORD_API}/users/@me/guilds"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    if !resp.status().is_success() {
        return Err(http_error(resp.status().as_u16()));
    }
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    let servers = body
        .as_array()
        .map(|arr| arr.iter().map(parse_server).collect())
        .unwrap_or_default();
    Ok(servers)
}

fn channel_kind_from_type(value: i64) -> ChannelKind {
    match value {
        0 => ChannelKind::Text,
        2 => ChannelKind::Voice,
        4 => ChannelKind::Category,
        _ => ChannelKind::Other,
    }
}

fn parse_channel(value: &serde_json::Value) -> ChannelSummary {
    let id = value
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let name = value
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let kind = value
        .get("type")
        .and_then(|v| v.as_i64())
        .map(channel_kind_from_type)
        .unwrap_or(ChannelKind::Other);
    let parent_id = value
        .get("parent_id")
        .and_then(|v| v.as_str())
        .map(String::from);
    let position = value.get("position").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
    ChannelSummary {
        id,
        name,
        kind,
        parent_id,
        position,
    }
}

pub async fn fetch_channels(
    token: &str,
    guild_id: &str,
) -> Result<Vec<ChannelSummary>, LoginError> {
    let client = http_client()?;
    let resp = client
        .get(format!("{DISCORD_API}/guilds/{guild_id}/channels"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    if !resp.status().is_success() {
        return Err(http_error(resp.status().as_u16()));
    }
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    let channels = body
        .as_array()
        .map(|arr| arr.iter().map(parse_channel).collect())
        .unwrap_or_default();
    Ok(channels)
}

fn parse_author(value: &serde_json::Value) -> Author {
    let id = value
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let username = value
        .get("username")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let global_name = value.get("global_name").and_then(|v| v.as_str());
    let avatar = value.get("avatar").and_then(|v| v.as_str());
    let name = global_name
        .filter(|s| !s.is_empty())
        .unwrap_or(&username)
        .to_string();
    let avatar_url = avatar_url(&id, avatar);
    Author {
        id,
        name,
        avatar_url,
    }
}

pub fn parse_message(value: &serde_json::Value) -> Message {
    let id = value
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let channel_id = value
        .get("channel_id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let author = parse_author(value.get("author").unwrap_or(&serde_json::Value::Null));
    let raw_content = value
        .get("content")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let message_type = value.get("type").and_then(|v| v.as_i64()).unwrap_or(0);
    let (kind, content) = resolve_message(message_type, &author.name, raw_content);
    let timestamp = value
        .get("timestamp")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let edited_timestamp = value
        .get("edited_timestamp")
        .and_then(|v| v.as_str())
        .map(String::from);
    Message {
        id,
        channel_id,
        author,
        content,
        timestamp,
        edited_timestamp,
        kind,
    }
}

fn messages_url(channel_id: &str) -> String {
    format!("{DISCORD_API}/channels/{channel_id}/messages")
}

fn message_payload(content: &str) -> serde_json::Value {
    serde_json::json!({ "content": content })
}

pub async fn fetch_messages(token: &str, channel_id: &str) -> Result<Vec<Message>, LoginError> {
    let client = http_client()?;
    let resp = client
        .get(messages_url(channel_id))
        .query(&[("limit", "50")])
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    if !resp.status().is_success() {
        return Err(http_error(resp.status().as_u16()));
    }
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    let messages = body
        .as_array()
        .map(|arr| arr.iter().map(parse_message).collect())
        .unwrap_or_default();
    Ok(messages)
}

pub async fn send_message(
    token: &str,
    channel_id: &str,
    content: &str,
) -> Result<Message, LoginError> {
    let client = http_client()?;
    let resp = client
        .post(messages_url(channel_id))
        .header("Authorization", token)
        .json(&message_payload(content))
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        let message = if status.as_u16() == 401 {
            "Discord session is invalid or expired; log out and log back in".into()
        } else if status.as_u16() == 429 {
            match body.get("retry_after").and_then(|r| r.as_f64()) {
                Some(secs) => format!("Rate limited, retry in {secs:.0}s (HTTP 429)"),
                None => "Rate limited (HTTP 429)".into(),
            }
        } else if let Some(message) = body.get("message").and_then(|m| m.as_str()) {
            format!("Could not send message: {message} (HTTP {status})")
        } else {
            format!("Could not send message (HTTP {status})")
        };
        return Err(LoginError::Other(message));
    }
    Ok(parse_message(&body))
}

pub fn presence_from_status(status: Option<&str>) -> Presence {
    match status {
        Some("online") => Presence::Online,
        Some("idle") => Presence::Idle,
        Some("dnd") => Presence::Dnd,
        _ => Presence::Offline,
    }
}

fn user_name(value: &serde_json::Value) -> String {
    let username = value
        .get("username")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    value
        .get("global_name")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(&username)
        .to_string()
}

fn parse_friend(value: &serde_json::Value) -> FriendSummary {
    let id = value
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let avatar = value.get("avatar").and_then(|v| v.as_str());
    let avatar_url = avatar_url(&id, avatar);
    let presence = value
        .get("presence")
        .and_then(|p| p.get("status"))
        .and_then(|s| s.as_str());
    FriendSummary {
        id,
        name: user_name(value),
        avatar_url,
        presence: presence_from_status(presence),
    }
}

fn channel_icon_url(id: &str, icon: Option<&str>) -> Option<String> {
    icon.map(|icon| format!("{CDN_BASE}/channel-icons/{id}/{icon}.png?size=128"))
}

fn parse_dm_channel(value: &serde_json::Value) -> DmSummary {
    let id = value
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let channel_type = value.get("type").and_then(|v| v.as_i64()).unwrap_or(0);
    let is_group = channel_type == 3;
    let recipient_id = if is_group {
        None
    } else {
        value
            .get("recipients")
            .and_then(|r| r.as_array())
            .and_then(|arr| arr.first())
            .and_then(|r| r.get("id").and_then(|v| v.as_str()))
            .map(String::from)
    };
    let icon = value.get("icon").and_then(|v| v.as_str());
    let avatar_url = if is_group {
        channel_icon_url(&id, icon)
    } else {
        value
            .get("recipients")
            .and_then(|r| r.as_array())
            .and_then(|arr| arr.first())
            .and_then(|recipient| {
                let rid = recipient
                    .get("id")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                let ravat = recipient.get("avatar").and_then(|v| v.as_str());
                avatar_url(rid, ravat)
            })
    };
    let name = if is_group {
        value
            .get("name")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(String::from)
            .or_else(|| {
                value
                    .get("recipients")
                    .and_then(|r| r.as_array())
                    .map(|arr| {
                        arr.iter()
                            .map(user_name)
                            .filter(|s| !s.is_empty())
                            .collect::<Vec<_>>()
                            .join(", ")
                    })
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or_default()
    } else {
        value
            .get("recipients")
            .and_then(|r| r.as_array())
            .and_then(|arr| arr.first())
            .map(user_name)
            .unwrap_or_default()
    };
    DmSummary {
        id,
        name,
        avatar_url,
        kind: if is_group {
            DmKind::Group
        } else {
            DmKind::Direct
        },
        recipient_id,
    }
}

pub async fn fetch_friends(token: &str) -> Result<Vec<FriendSummary>, LoginError> {
    let client = http_client()?;
    let resp = client
        .get(format!("{DISCORD_API}/users/@me/relationships"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    if !resp.status().is_success() {
        return Err(http_error(resp.status().as_u16()));
    }
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    let friends = body
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter(|r| r.get("type").and_then(|t| t.as_i64()) == Some(1))
                .filter_map(|r| r.get("user"))
                .map(parse_friend)
                .collect()
        })
        .unwrap_or_default();
    Ok(friends)
}

pub async fn fetch_dm_channels(token: &str) -> Result<Vec<DmSummary>, LoginError> {
    let client = http_client()?;
    let resp = client
        .get(format!("{DISCORD_API}/users/@me/channels"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    if !resp.status().is_success() {
        return Err(http_error(resp.status().as_u16()));
    }
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    let channels = body
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter(|c| {
                    let t = c.get("type").and_then(|v| v.as_i64()).unwrap_or(0);
                    t == 1 || t == 3
                })
                .map(parse_dm_channel)
                .collect()
        })
        .unwrap_or_default();
    Ok(channels)
}

fn dm_channel_body(recipient_id: &str) -> serde_json::Value {
    serde_json::json!({ "recipient_id": recipient_id })
}

pub async fn create_dm_channel(token: &str, recipient_id: &str) -> Result<DmSummary, LoginError> {
    let client = http_client()?;
    let resp = client
        .post(format!("{DISCORD_API}/users/@me/channels"))
        .header("Authorization", token)
        .json(&dm_channel_body(recipient_id))
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(dm_channel_error(status.as_u16(), &body));
    }
    Ok(parse_dm_channel(&body))
}

fn dm_channel_error(status: u16, body: &serde_json::Value) -> LoginError {
    if status == 401 {
        return http_error(status);
    }
    if let Some(message) = body.get("message").and_then(|m| m.as_str()) {
        return LoginError::Other(message.to_string());
    }
    match status {
        403 => LoginError::Other("You cannot send messages to this user".into()),
        404 => LoginError::Other("That user does not exist".into()),
        429 => LoginError::Other("You're being rate limited. Try again later.".into()),
        _ => http_error(status),
    }
}

pub async fn send_friend_request(
    token: &str,
    username: &str,
    discriminator: Option<&str>,
) -> Result<(), LoginError> {
    let client = http_client()?;
    let resp = client
        .post(format!("{DISCORD_API}/users/@me/relationships"))
        .header("Authorization", token)
        .json(&friend_request_body(username, discriminator))
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    if status.as_u16() == 204 {
        return Ok(());
    }
    let body: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
    Err(friend_request_error(status.as_u16(), &body))
}

fn friend_request_body(username: &str, discriminator: Option<&str>) -> serde_json::Value {
    let mut body = serde_json::json!({ "username": username });
    body["discriminator"] = match discriminator {
        Some(d) => serde_json::Value::String(d.to_string()),
        None => serde_json::Value::Null,
    };
    body
}

fn friend_request_error(status: u16, body: &serde_json::Value) -> LoginError {
    let message = body.get("message").and_then(|m| m.as_str());
    match status {
        400 => {
            if body.get("errors").is_some() {
                return LoginError::Other("Invalid username".into());
            }
            LoginError::Other(message.unwrap_or("Invalid username").to_string())
        }
        403 => LoginError::Other(
            message
                .unwrap_or("You cannot add this user as a friend")
                .to_string(),
        ),
        404 => LoginError::Other(message.unwrap_or("That user does not exist").to_string()),
        429 => LoginError::Other(
            message
                .unwrap_or("You're being rate limited. Try again later.")
                .to_string(),
        ),
        _ => http_error(status),
    }
}

fn first_text_channel(channels: &[ChannelSummary]) -> Option<&ChannelSummary> {
    channels.iter().find(|c| c.kind == ChannelKind::Text)
}

fn invite_body(max_age: u32, max_uses: u32) -> serde_json::Value {
    serde_json::json!({ "max_age": max_age, "max_uses": max_uses })
}

fn invite_url(code: &str) -> String {
    format!("https://discord.gg/{code}")
}

pub async fn create_server_invite(
    token: &str,
    guild_id: &str,
    max_age: u32,
    max_uses: u32,
) -> Result<ServerInvite, LoginError> {
    let channels = fetch_channels(token, guild_id).await?;
    let Some(channel) = first_text_channel(&channels) else {
        return Err(LoginError::Other(
            "This server has no text channels to invite to".into(),
        ));
    };
    let client = http_client()?;
    let resp = client
        .post(format!("{DISCORD_API}/channels/{}/invites", channel.id))
        .header("Authorization", token)
        .json(&invite_body(max_age, max_uses))
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(create_invite_error(status.as_u16(), &body));
    }
    let code = body
        .get("code")
        .and_then(|c| c.as_str())
        .unwrap_or_default()
        .to_string();
    Ok(ServerInvite {
        code: code.clone(),
        url: invite_url(&code),
    })
}

fn create_invite_error(status: u16, body: &serde_json::Value) -> LoginError {
    let message = body.get("message").and_then(|m| m.as_str());
    match status {
        403 => LoginError::Other(
            message
                .unwrap_or("You don't have permission to create an invite")
                .to_string(),
        ),
        429 => LoginError::Other(
            message
                .unwrap_or("You're being rate limited. Try again later.")
                .to_string(),
        ),
        _ => http_error(status),
    }
}

pub async fn invite_friend(token: &str, guild_id: &str, user_id: &str) -> Result<(), LoginError> {
    let invite = create_server_invite(token, guild_id, 604800, 0).await?;
    let dm = create_dm_channel(token, user_id).await?;
    send_message(token, &dm.id, &invite.url).await?;
    Ok(())
}

async fn fetch_member_roles(
    client: &reqwest::Client,
    token: &str,
    guild_id: &str,
) -> Result<Vec<String>, LoginError> {
    let resp = client
        .get(format!("{DISCORD_API}/users/@me/guilds/{guild_id}/member"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not check your permissions in this server.",
        ));
    }
    Ok(body
        .get("roles")
        .and_then(|v| v.as_array())
        .map(|roles| {
            roles
                .iter()
                .filter_map(|role| role.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default())
}

async fn fetch_guild(
    client: &reqwest::Client,
    token: &str,
    guild_id: &str,
    fallback: &str,
) -> Result<serde_json::Value, LoginError> {
    let resp = client
        .get(format!("{DISCORD_API}/guilds/{guild_id}"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(discord_error(status.as_u16(), &body, fallback));
    }
    Ok(body)
}

async fn resolve_user_id(
    client: &reqwest::Client,
    token: &str,
    user_id: Option<&str>,
) -> Option<String> {
    match user_id {
        Some(id) => Some(id.to_string()),
        None => fetch_current_user(client, token)
            .await
            .ok()
            .map(|user| user.id),
    }
}

pub async fn can_create_invites(
    token: &str,
    guild_id: &str,
    user_id: Option<&str>,
) -> Result<bool, LoginError> {
    let client = http_client()?;
    let own_id = resolve_user_id(&client, token, user_id).await;
    let guild = fetch_guild(
        &client,
        token,
        guild_id,
        "Could not check your permissions in this server.",
    )
    .await?;
    let is_owner = owner_id_matches(
        guild.get("owner_id").and_then(|v| v.as_str()),
        own_id.as_deref(),
    );
    if is_owner {
        return Ok(true);
    }
    let member_roles = fetch_member_roles(&client, token, guild_id).await?;
    let permissions = compute_guild_permissions(
        guild.get("roles").unwrap_or(&serde_json::Value::Null),
        &member_roles,
        guild_id,
    );
    Ok(bits_allow(permissions, PERM_CREATE_INSTANT_INVITE))
}

fn parse_invite_code(input: &str) -> Option<&str> {
    let trimmed = input.trim();
    let code = [
        "discord.gg/",
        "discord.com/invite/",
        "discordapp.com/invite/",
    ]
    .iter()
    .find_map(|marker| trimmed.split_once(marker).map(|(_, rest)| rest))
    .unwrap_or(trimmed);
    let code = code
        .split(['?', '#'])
        .next()
        .unwrap_or(code)
        .trim_matches('/');
    let valid = (2..=32).contains(&code.len())
        && code
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    valid.then_some(code)
}

fn create_server_body(name: &str, icon: Option<&str>) -> serde_json::Value {
    let mut body = serde_json::json!({ "name": name });
    if let Some(icon) = icon {
        body["icon"] = serde_json::Value::String(icon.to_string());
    }
    body
}

fn create_server_error(status: u16, body: &serde_json::Value) -> LoginError {
    let message = body.get("message").and_then(|m| m.as_str());
    let captcha = body.get("captcha_key").is_some() || body.get("captcha_sitekey").is_some();
    if captcha {
        return LoginError::Other(
            "Discord requires a CAPTCHA to create a server. Create it in the Discord app instead, then it will appear here."
                .into(),
        );
    }
    match status {
        400 => {
            if body.get("errors").is_some() {
                return LoginError::Other(message.unwrap_or("Invalid server name").to_string());
            }
            LoginError::Other(message.unwrap_or("Could not create the server").to_string())
        }
        403 => LoginError::Other(
            message
                .unwrap_or("You cannot create a server right now")
                .to_string(),
        ),
        429 => LoginError::Other(
            message
                .unwrap_or("You're being rate limited. Try again later.")
                .to_string(),
        ),
        _ => http_error(status),
    }
}

pub async fn create_server(
    token: &str,
    name: &str,
    icon: Option<&str>,
) -> Result<ServerSummary, LoginError> {
    let client = http_client()?;
    let resp = client
        .post(format!("{DISCORD_API}/guilds"))
        .header("Authorization", token)
        .json(&create_server_body(name, icon))
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(create_server_error(status.as_u16(), &body));
    }
    Ok(parse_server(&body))
}

fn join_server_error(status: u16, body: &serde_json::Value) -> LoginError {
    let message = body.get("message").and_then(|m| m.as_str());
    match status {
        400 => LoginError::Other(message.unwrap_or("This invite cannot be used").to_string()),
        403 => LoginError::Other(
            message
                .unwrap_or("You do not have permission to join this server")
                .to_string(),
        ),
        404 => LoginError::Other(
            message
                .unwrap_or(
                    "Invite Invalid. This invite may be expired, or you may not have permission to join.",
                )
                .to_string(),
        ),
        429 => LoginError::Other(
            message
                .unwrap_or("You're being rate limited. Try again later.")
                .to_string(),
        ),
        _ => http_error(status),
    }
}

fn parse_join_response(body: &serde_json::Value) -> Result<ServerSummary, LoginError> {
    let Some(guild) = body.get("guild").filter(|g| g.is_object()) else {
        return Err(LoginError::Other("This invite is not for a server.".into()));
    };
    Ok(parse_server(guild))
}

pub async fn join_server(token: &str, invite: &str) -> Result<ServerSummary, LoginError> {
    let Some(code) = parse_invite_code(invite) else {
        return Err(LoginError::Other(
            "Invite Invalid. Check the link and try again.".into(),
        ));
    };
    let client = http_client()?;
    let resp = client
        .post(format!("{DISCORD_API}/invites/{code}"))
        .header("Authorization", token)
        .json(&serde_json::json!({}))
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
    if !status.is_success() {
        return Err(join_server_error(status.as_u16(), &body));
    }
    parse_join_response(&body)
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

fn build_http_client() -> Result<reqwest::Client, reqwest::Error> {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::USER_AGENT,
        reqwest::header::HeaderValue::from_static(DISCORD_UA),
    );
    headers.insert(
        reqwest::header::HeaderName::from_static("x-super-properties"),
        reqwest::header::HeaderValue::from_str(&super_properties())
            .unwrap_or_else(|_| reqwest::header::HeaderValue::from_static("")),
    );
    headers.insert(
        reqwest::header::HeaderName::from_static("x-discord-locale"),
        reqwest::header::HeaderValue::from_static(DISCORD_LOCALE),
    );
    headers.insert(
        reqwest::header::HeaderName::from_static("x-debug-options"),
        reqwest::header::HeaderValue::from_static("bugReporterEnabled"),
    );
    if let Some(fingerprint) = current_fingerprint() {
        if let Ok(value) = reqwest::header::HeaderValue::from_str(&fingerprint) {
            headers.insert(
                reqwest::header::HeaderName::from_static("x-fingerprint"),
                value,
            );
        }
    }
    reqwest::Client::builder()
        .default_headers(headers)
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(30))
        .build()
}

fn http_client() -> Result<reqwest::Client, LoginError> {
    build_http_client().map_err(|_| LoginError::Network)
}

fn error_message(status: u16, body: &serde_json::Value) -> String {
    if status == 429 {
        let retry = body.get("retry_after").and_then(|r| r.as_f64());
        return match retry {
            Some(secs) => format!("Login failed: rate limited, retry in {secs:.0}s (HTTP 429)"),
            None => "Login failed: rate limited (HTTP 429)".into(),
        };
    }
    if let Some(errors) = body.get("errors") {
        let mut parts = Vec::new();
        flatten_errors(errors, &mut parts);
        if !parts.is_empty() {
            return format!("Login failed: {} (HTTP {status})", parts.join("; "));
        }
    }
    if let Some(message) = body.get("message").and_then(|m| m.as_str()) {
        return format!("Login failed: {message} (HTTP {status})");
    }
    format!("Login failed (HTTP {status})")
}

fn flatten_errors(node: &serde_json::Value, out: &mut Vec<String>) {
    match node {
        serde_json::Value::Object(map) => {
            if let Some(errors) = map.get("_errors").and_then(|e| e.as_array()) {
                for err in errors {
                    if let Some(message) = err.get("message").and_then(|m| m.as_str()) {
                        out.push(message.to_string());
                    }
                }
            }
            for value in map.values() {
                flatten_errors(value, out);
            }
        }
        serde_json::Value::Array(arr) => {
            for item in arr {
                flatten_errors(item, out);
            }
        }
        _ => {}
    }
}

const PERM_CREATE_INSTANT_INVITE: u64 = 1 << 0;
const PERM_ADMINISTRATOR: u64 = 1 << 3;
const PERM_MANAGE_GUILD: u64 = 1 << 5;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerAccess {
    pub can_manage: bool,
    pub is_owner: bool,
    pub highest_role_position: Option<i32>,
}

fn bits_allow(bits: u64, permission: u64) -> bool {
    bits & PERM_ADMINISTRATOR != 0 || bits & permission != 0
}

fn compute_guild_permissions(
    roles: &serde_json::Value,
    member_role_ids: &[String],
    guild_id: &str,
) -> u64 {
    let member_roles: HashSet<&str> = member_role_ids.iter().map(String::as_str).collect();
    let Some(roles) = roles.as_array() else {
        return 0;
    };
    let mut bits = 0_u64;
    for role in roles {
        let id = role.get("id").and_then(|v| v.as_str()).unwrap_or_default();
        if id != guild_id && !member_roles.contains(id) {
            continue;
        }
        if let Some(permissions) = role
            .get("permissions")
            .and_then(|v| v.as_str())
            .and_then(|permissions| permissions.parse::<u64>().ok())
        {
            bits |= permissions;
        }
    }
    bits
}

fn owner_id_matches(owner_id: Option<&str>, user_id: Option<&str>) -> bool {
    matches!(
        (owner_id, user_id),
        (Some(owner), Some(user)) if !owner.is_empty() && owner == user
    )
}

fn highest_role_position(roles: &serde_json::Value, member_role_ids: &[String]) -> Option<i32> {
    let member_roles: HashSet<&str> = member_role_ids.iter().map(String::as_str).collect();
    roles
        .as_array()?
        .iter()
        .filter_map(|role| {
            let id = role.get("id").and_then(|v| v.as_str())?;
            if !member_roles.contains(id) {
                return None;
            }
            Some(role.get("position").and_then(|v| v.as_i64()).unwrap_or(0) as i32)
        })
        .max()
}

pub async fn get_server_access(
    token: &str,
    guild_id: &str,
    user_id: Option<&str>,
) -> Result<ServerAccess, LoginError> {
    let client = http_client()?;
    let own_id = resolve_user_id(&client, token, user_id).await;
    let body = fetch_guild(
        &client,
        token,
        guild_id,
        "Could not check your permissions in this server.",
    )
    .await?;
    let is_owner = owner_id_matches(
        body.get("owner_id").and_then(|v| v.as_str()),
        own_id.as_deref(),
    );
    let roles = body.get("roles").unwrap_or(&serde_json::Value::Null);
    let member_roles = fetch_member_roles(&client, token, guild_id)
        .await
        .unwrap_or_default();
    let permissions = body
        .get("permissions")
        .and_then(|p| p.as_str())
        .and_then(|permissions| permissions.parse::<u64>().ok())
        .unwrap_or_else(|| compute_guild_permissions(roles, &member_roles, guild_id));
    let highest_role_position = if is_owner {
        Some(i32::MAX)
    } else {
        highest_role_position(roles, &member_roles)
    };
    Ok(ServerAccess {
        can_manage: is_owner || bits_allow(permissions, PERM_MANAGE_GUILD),
        is_owner,
        highest_role_position,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerOverview {
    pub name: String,
    pub icon_url: Option<String>,
}

fn parse_server_overview(guild_id: &str, value: &serde_json::Value) -> ServerOverview {
    ServerOverview {
        name: value
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string(),
        icon_url: guild_icon_url(guild_id, value.get("icon").and_then(|v| v.as_str())),
    }
}

pub async fn get_server_settings(
    token: &str,
    guild_id: &str,
) -> Result<ServerOverview, LoginError> {
    let client = http_client()?;
    let body = fetch_guild(
        &client,
        token,
        guild_id,
        "Could not load this server's settings.",
    )
    .await?;
    Ok(parse_server_overview(guild_id, &body))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoleSummary {
    pub id: String,
    pub name: String,
    pub color: Option<u32>,
    pub position: i32,
    pub permissions: String,
    pub managed: bool,
    pub hoist: bool,
    pub mentionable: bool,
}

fn parse_role(value: &serde_json::Value) -> RoleSummary {
    RoleSummary {
        id: value
            .get("id")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string(),
        name: value
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string(),
        color: value
            .get("color")
            .and_then(|v| v.as_u64())
            .filter(|color| *color != 0)
            .map(|color| color as u32),
        position: value.get("position").and_then(|v| v.as_i64()).unwrap_or(0) as i32,
        permissions: value
            .get("permissions")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string(),
        managed: value
            .get("managed")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
        hoist: value
            .get("hoist")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
        mentionable: value
            .get("mentionable")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberSummary {
    pub id: String,
    pub name: String,
    pub avatar_url: Option<String>,
    pub roles: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BanSummary {
    pub id: String,
    pub name: String,
    pub avatar_url: Option<String>,
    pub reason: Option<String>,
}

fn parse_ban(value: &serde_json::Value) -> BanSummary {
    let user = value.get("user").unwrap_or(value);
    let id = user
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let avatar = user.get("avatar").and_then(|v| v.as_str());
    BanSummary {
        avatar_url: avatar_url(&id, avatar),
        id,
        name: user_name(user),
        reason: value
            .get("reason")
            .and_then(|v| v.as_str())
            .filter(|reason| !reason.is_empty())
            .map(String::from),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InviteSummary {
    pub code: String,
    pub url: String,
    pub inviter_name: Option<String>,
    pub channel_name: Option<String>,
    pub uses: u32,
    pub max_uses: u32,
    pub expires_at: Option<String>,
}

fn parse_invite(value: &serde_json::Value) -> InviteSummary {
    let code = value
        .get("code")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    InviteSummary {
        url: invite_url(&code),
        code,
        inviter_name: value
            .get("inviter")
            .map(user_name)
            .filter(|name| !name.is_empty()),
        channel_name: value
            .get("channel")
            .and_then(|channel| channel.get("name"))
            .and_then(|name| name.as_str())
            .filter(|name| !name.is_empty())
            .map(String::from),
        uses: value.get("uses").and_then(|v| v.as_u64()).unwrap_or(0) as u32,
        max_uses: value.get("max_uses").and_then(|v| v.as_u64()).unwrap_or(0) as u32,
        expires_at: value
            .get("expires_at")
            .and_then(|v| v.as_str())
            .map(String::from),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEntry {
    pub id: String,
    pub actor_name: String,
    pub actor_avatar_url: Option<String>,
    pub action: String,
    pub target: Option<String>,
    pub timestamp: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditLogPage {
    pub entries: Vec<AuditEntry>,
    pub has_more: bool,
}

fn audit_action_label(action_type: i64) -> String {
    let label = match action_type {
        1 => "updated the server",
        10 => "created a channel",
        11 => "updated a channel",
        12 => "deleted a channel",
        13 => "created a channel permission overwrite",
        14 => "updated a channel permission overwrite",
        15 => "deleted a channel permission overwrite",
        20 => "kicked a member",
        21 => "pruned members",
        22 => "banned a member",
        23 => "unbanned a member",
        24 => "updated a member",
        25 => "updated member roles",
        26 => "moved a member",
        27 => "disconnected a member",
        28 => "added a bot",
        30 => "created a role",
        31 => "updated a role",
        32 => "deleted a role",
        40 => "created an invite",
        41 => "updated an invite",
        42 => "deleted an invite",
        50 => "created a webhook",
        51 => "updated a webhook",
        52 => "deleted a webhook",
        60 => "created an emoji",
        61 => "updated an emoji",
        62 => "deleted an emoji",
        72 => "deleted a message",
        73 => "bulk-deleted messages",
        74 => "pinned a message",
        75 => "unpinned a message",
        80 => "created an integration",
        81 => "updated an integration",
        82 => "deleted an integration",
        90 => "created a sticker",
        91 => "updated a sticker",
        92 => "deleted a sticker",
        100 => "created a stage",
        101 => "updated a stage",
        102 => "deleted a stage",
        _ => "performed an action",
    };
    label.to_string()
}

fn parse_audit_entry(
    value: &serde_json::Value,
    users: &HashMap<String, serde_json::Value>,
) -> AuditEntry {
    let id = value
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let actor = value
        .get("user_id")
        .and_then(|v| v.as_str())
        .and_then(|id| users.get(id));
    let actor_name = actor
        .map(user_name)
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "Unknown User".to_string());
    let actor_avatar_url = actor.and_then(|user| {
        let id = user.get("id").and_then(|v| v.as_str())?;
        let avatar = user.get("avatar").and_then(|v| v.as_str());
        avatar_url(id, avatar)
    });
    let target = value
        .get("target_id")
        .and_then(|v| v.as_str())
        .filter(|id| !id.is_empty())
        .map(|target_id| {
            users
                .get(target_id)
                .map(user_name)
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| target_id.to_string())
        });
    AuditEntry {
        id,
        actor_name,
        actor_avatar_url,
        action: audit_action_label(
            value
                .get("action_type")
                .and_then(|v| v.as_i64())
                .unwrap_or(0),
        ),
        target,
        timestamp: value
            .get("created_at")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string(),
    }
}

fn parse_audit_log(body: &serde_json::Value, page_size: usize) -> AuditLogPage {
    let users: HashMap<String, serde_json::Value> = body
        .get("users")
        .and_then(|v| v.as_array())
        .map(|users| {
            users
                .iter()
                .filter_map(|user| {
                    user.get("id")
                        .and_then(|id| id.as_str())
                        .map(|id| (id.to_string(), user.clone()))
                })
                .collect()
        })
        .unwrap_or_default();
    let entries: Vec<AuditEntry> = body
        .get("audit_log_entries")
        .and_then(|v| v.as_array())
        .map(|entries| {
            entries
                .iter()
                .map(|entry| parse_audit_entry(entry, &users))
                .collect()
        })
        .unwrap_or_default();
    let has_more = entries.len() >= page_size;
    AuditLogPage { entries, has_more }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum IconChange {
    Unchanged,
    Set(String),
    Remove,
}

fn server_update_body(name: &str, icon: &IconChange) -> serde_json::Value {
    let mut body = serde_json::json!({ "name": name });
    match icon {
        IconChange::Unchanged => {}
        IconChange::Set(data_uri) => body["icon"] = serde_json::Value::String(data_uri.clone()),
        IconChange::Remove => body["icon"] = serde_json::Value::Null,
    }
    body
}

pub async fn update_server_settings(
    token: &str,
    guild_id: &str,
    name: &str,
    icon: IconChange,
) -> Result<ServerSummary, LoginError> {
    let client = http_client()?;
    let resp = client
        .patch(format!("{DISCORD_API}/guilds/{guild_id}"))
        .header("Authorization", token)
        .json(&server_update_body(name, &icon))
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not save the server settings.",
        ));
    }
    Ok(parse_server(&body))
}

const PRELOADED_SETTINGS_URL: &str = "https://discord.com/api/v9/users/@me/settings-proto/1";
pub const FOLDERS_CONFLICT_MESSAGE: &str =
    "Your server folders changed on another client. The change was not saved.";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuildFolder {
    pub id: Option<String>,
    pub name: Option<String>,
    pub color: Option<u32>,
    pub guild_ids: Vec<String>,
}

pub fn guild_folders_from_base64(
    encoded: &str,
) -> Result<Option<Vec<GuildFolder>>, settings_proto::ProtoError> {
    let bytes = settings_proto::decode_base64_settings(encoded)?;
    let folders = settings_proto::decode_guild_folders(&bytes)?
        .map(|folders| folders.into_iter().map(wire_folder_to_ipc).collect());
    Ok(folders)
}

fn wire_folder_to_ipc(folder: settings_proto::GuildFolder) -> GuildFolder {
    GuildFolder {
        id: folder.id.map(|id| id.to_string()),
        name: folder.name,
        color: folder.color,
        guild_ids: folder
            .guild_ids
            .into_iter()
            .map(|id| id.to_string())
            .collect(),
    }
}

fn ipc_folder_to_wire(folder: &GuildFolder) -> Result<settings_proto::GuildFolder, LoginError> {
    let id = match folder.id.as_deref() {
        Some(id) => Some(
            id.parse::<i64>()
                .map_err(|_| LoginError::Other("Invalid folder id.".into()))?,
        ),
        None => None,
    };
    let mut guild_ids = Vec::with_capacity(folder.guild_ids.len());
    for id in &folder.guild_ids {
        guild_ids.push(
            id.parse::<u64>()
                .map_err(|_| LoginError::Other("Invalid server id in folders.".into()))?,
        );
    }
    Ok(settings_proto::GuildFolder {
        id,
        name: folder.name.clone(),
        color: folder.color,
        guild_ids,
    })
}

fn settings_proto_error(error: settings_proto::ProtoError) -> LoginError {
    LoginError::Other(format!("Discord user settings could not be read: {error}"))
}

async fn fetch_preloaded_settings(
    token: &str,
) -> Result<(Option<Vec<GuildFolder>>, Option<u64>), LoginError> {
    let client = http_client()?;
    let resp = client
        .get(PRELOADED_SETTINGS_URL)
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not load your server folders.",
        ));
    }
    let encoded = body
        .get("settings")
        .and_then(|settings| settings.as_str())
        .ok_or_else(|| LoginError::Other("Discord returned no user settings.".into()))?;
    let bytes = settings_proto::decode_base64_settings(encoded).map_err(settings_proto_error)?;
    let folders = settings_proto::decode_guild_folders(&bytes)
        .map_err(settings_proto_error)?
        .map(|folders| folders.into_iter().map(wire_folder_to_ipc).collect());
    let version = settings_proto::data_version(&bytes).map_err(settings_proto_error)?;
    Ok((folders, version))
}

pub async fn get_guild_folders(token: &str) -> Result<Option<Vec<GuildFolder>>, LoginError> {
    let (folders, _) = fetch_preloaded_settings(token).await?;
    Ok(folders)
}

fn settings_patch_body(encoded: &str, version: Option<u64>) -> serde_json::Value {
    let mut body = serde_json::json!({ "settings": encoded });
    if let Some(version) = version {
        body["required_data_version"] = serde_json::Value::from(version);
    }
    body
}

fn canonical_folders(body: &serde_json::Value) -> Result<Vec<GuildFolder>, LoginError> {
    if body
        .get("out_of_date")
        .and_then(|value| value.as_bool())
        .unwrap_or(false)
    {
        return Err(LoginError::Other(FOLDERS_CONFLICT_MESSAGE.into()));
    }
    let encoded = body
        .get("settings")
        .and_then(|settings| settings.as_str())
        .ok_or_else(|| LoginError::Other("Discord returned no user settings.".into()))?;
    let bytes = settings_proto::decode_base64_settings(encoded).map_err(settings_proto_error)?;
    let folders = settings_proto::decode_guild_folders(&bytes)
        .map_err(settings_proto_error)?
        .unwrap_or_default();
    Ok(folders.into_iter().map(wire_folder_to_ipc).collect())
}

pub async fn update_guild_folders(
    token: &str,
    folders: &[GuildFolder],
    sync: &AsyncMutex<()>,
) -> Result<Vec<GuildFolder>, LoginError> {
    let _guard = sync.lock().await;
    let wire = folders
        .iter()
        .map(ipc_folder_to_wire)
        .collect::<Result<Vec<_>, _>>()?;
    let (_, version) = fetch_preloaded_settings(token).await?;
    let patch = settings_proto::encode_guild_folders_patch(&wire);
    let encoded = general_purpose::STANDARD.encode(&patch);
    let body = settings_patch_body(&encoded, version);
    let client = http_client()?;
    let resp = client
        .patch(PRELOADED_SETTINGS_URL)
        .header("Authorization", token)
        .json(&body)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let response_body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(discord_error(
            status.as_u16(),
            &response_body,
            "Could not save your server folders.",
        ));
    }
    canonical_folders(&response_body)
}

pub async fn delete_server(token: &str, guild_id: &str) -> Result<(), LoginError> {
    let client = http_client()?;
    let resp = client
        .delete(format!("{DISCORD_API}/guilds/{guild_id}"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    if !status.is_success() {
        let body: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not delete this server.",
        ));
    }
    Ok(())
}

pub async fn get_guild_roles(token: &str, guild_id: &str) -> Result<Vec<RoleSummary>, LoginError> {
    let client = http_client()?;
    let resp = client
        .get(format!("{DISCORD_API}/guilds/{guild_id}/roles"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not load this server's roles.",
        ));
    }
    Ok(body
        .as_array()
        .map(|roles| roles.iter().map(parse_role).collect())
        .unwrap_or_default())
}

pub async fn create_guild_role(token: &str, guild_id: &str) -> Result<RoleSummary, LoginError> {
    let client = http_client()?;
    let resp = client
        .post(format!("{DISCORD_API}/guilds/{guild_id}/roles"))
        .header("Authorization", token)
        .json(&serde_json::json!({}))
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not create a role.",
        ));
    }
    Ok(parse_role(&body))
}

pub fn role_update_body(
    name: &str,
    color: Option<u32>,
    permissions: &str,
    hoist: bool,
    mentionable: bool,
) -> serde_json::Value {
    serde_json::json!({
        "name": name,
        "color": color.unwrap_or(0),
        "permissions": permissions,
        "hoist": hoist,
        "mentionable": mentionable,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn update_guild_role(
    token: &str,
    guild_id: &str,
    role_id: &str,
    name: &str,
    color: Option<u32>,
    permissions: &str,
    hoist: bool,
    mentionable: bool,
) -> Result<RoleSummary, LoginError> {
    let client = http_client()?;
    let resp = client
        .patch(format!("{DISCORD_API}/guilds/{guild_id}/roles/{role_id}"))
        .header("Authorization", token)
        .json(&role_update_body(
            name,
            color,
            permissions,
            hoist,
            mentionable,
        ))
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not save the role.",
        ));
    }
    Ok(parse_role(&body))
}

pub async fn delete_guild_role(
    token: &str,
    guild_id: &str,
    role_id: &str,
) -> Result<(), LoginError> {
    let client = http_client()?;
    let resp = client
        .delete(format!("{DISCORD_API}/guilds/{guild_id}/roles/{role_id}"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    if !status.is_success() {
        let body: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not delete the role.",
        ));
    }
    Ok(())
}

pub fn member_roles_body(roles: &[String]) -> serde_json::Value {
    serde_json::json!({ "roles": roles })
}

pub async fn set_member_roles(
    token: &str,
    guild_id: &str,
    user_id: &str,
    roles: &[String],
) -> Result<(), LoginError> {
    let client = http_client()?;
    let resp = client
        .patch(format!("{DISCORD_API}/guilds/{guild_id}/members/{user_id}"))
        .header("Authorization", token)
        .json(&member_roles_body(roles))
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    if !status.is_success() {
        let body: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not update this member's roles — they may have a higher role than you.",
        ));
    }
    Ok(())
}

pub async fn kick_member(token: &str, guild_id: &str, user_id: &str) -> Result<(), LoginError> {
    let client = http_client()?;
    let resp = client
        .delete(format!("{DISCORD_API}/guilds/{guild_id}/members/{user_id}"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    if !status.is_success() {
        let body: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not kick this member — they may have a higher role than you.",
        ));
    }
    Ok(())
}

pub async fn ban_member(token: &str, guild_id: &str, user_id: &str) -> Result<(), LoginError> {
    let client = http_client()?;
    let resp = client
        .put(format!("{DISCORD_API}/guilds/{guild_id}/bans/{user_id}"))
        .header("Authorization", token)
        .json(&serde_json::json!({}))
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    if !status.is_success() {
        let body: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not ban this member — they may have a higher role than you.",
        ));
    }
    Ok(())
}

pub async fn get_guild_bans(token: &str, guild_id: &str) -> Result<Vec<BanSummary>, LoginError> {
    let client = http_client()?;
    let resp = client
        .get(format!("{DISCORD_API}/guilds/{guild_id}/bans"))
        .query(&[("limit", "1000")])
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not load this server's bans.",
        ));
    }
    Ok(body
        .as_array()
        .map(|bans| bans.iter().map(parse_ban).collect())
        .unwrap_or_default())
}

pub async fn unban_member(token: &str, guild_id: &str, user_id: &str) -> Result<(), LoginError> {
    let client = http_client()?;
    let resp = client
        .delete(format!("{DISCORD_API}/guilds/{guild_id}/bans/{user_id}"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    if !status.is_success() {
        let body: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not unban this user.",
        ));
    }
    Ok(())
}

pub async fn get_guild_invites(
    token: &str,
    guild_id: &str,
) -> Result<Vec<InviteSummary>, LoginError> {
    let client = http_client()?;
    let resp = client
        .get(format!("{DISCORD_API}/guilds/{guild_id}/invites"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not load this server's invites.",
        ));
    }
    Ok(body
        .as_array()
        .map(|invites| invites.iter().map(parse_invite).collect())
        .unwrap_or_default())
}

pub async fn revoke_invite(token: &str, code: &str) -> Result<(), LoginError> {
    let client = http_client()?;
    let resp = client
        .delete(format!("{DISCORD_API}/invites/{code}"))
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    if !status.is_success() {
        let body: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not revoke the invite.",
        ));
    }
    Ok(())
}

const AUDIT_LOG_PAGE_SIZE: usize = 50;

pub async fn get_guild_audit_log(
    token: &str,
    guild_id: &str,
    before: Option<&str>,
) -> Result<AuditLogPage, LoginError> {
    let mut params = vec![("limit", AUDIT_LOG_PAGE_SIZE.to_string())];
    if let Some(before) = before {
        params.push(("before", before.to_string()));
    }
    let client = http_client()?;
    let resp = client
        .get(format!("{DISCORD_API}/guilds/{guild_id}/audit-logs"))
        .query(&params)
        .header("Authorization", token)
        .send()
        .await
        .map_err(|_| LoginError::Network)?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.map_err(|_| LoginError::Network)?;
    if !status.is_success() {
        return Err(discord_error(
            status.as_u16(),
            &body,
            "Could not load this server's audit log.",
        ));
    }
    Ok(parse_audit_log(&body, AUDIT_LOG_PAGE_SIZE))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_credentials_parses_file() {
        let dir =
            std::env::temp_dir().join(format!("chord-credentials-test-{}", std::process::id()));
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
        let path = std::env::temp_dir().join("chord-credentials-does-not-exist.toml");
        assert!(load_credentials_from(&path).is_err());
    }

    #[test]
    fn captcha_detected_by_code_or_key() {
        let body = serde_json::json!({ "code": -1 });
        assert!(body.get("code").and_then(|c| c.as_i64()) == Some(-1));
        let body = serde_json::json!({ "captcha_key": ["captcha-required"] });
        assert!(body.get("captcha_key").is_some());
    }

    #[test]
    fn error_message_flattens_field_errors() {
        let body = serde_json::json!({
            "errors": {
                "login": {
                    "_errors": [ { "code": "BASE_TYPE_REQUIRED", "message": "This field is required" } ]
                }
            }
        });
        let msg = error_message(400, &body);
        assert!(msg.contains("This field is required"));
    }

    #[test]
    fn guild_icon_url_with_icon() {
        assert_eq!(
            guild_icon_url("123", Some("abc123")),
            Some("https://cdn.discordapp.com/icons/123/abc123.png?size=128".into())
        );
    }

    #[test]
    fn guild_icon_url_without_icon_is_none() {
        assert_eq!(guild_icon_url("123", None), None);
    }

    #[test]
    fn avatar_url_with_avatar() {
        assert_eq!(
            avatar_url("7", Some("d4e5f6")),
            Some("https://cdn.discordapp.com/avatars/7/d4e5f6.png?size=64".into())
        );
    }

    #[test]
    fn avatar_url_without_avatar_is_none() {
        assert_eq!(avatar_url("7", None), None);
    }

    #[test]
    fn parse_server_without_icon_has_no_url() {
        let json = serde_json::json!({ "id": "42", "name": "Example", "icon": null });
        let server = parse_server(&json);
        assert_eq!(server.id, "42");
        assert_eq!(server.name, "Example");
        assert_eq!(server.icon_url, None);
    }

    #[test]
    fn parse_server_with_icon_builds_url() {
        let json = serde_json::json!({ "id": "42", "name": "Example", "icon": "a1b2c3" });
        let server = parse_server(&json);
        assert_eq!(server.id, "42");
        assert_eq!(server.name, "Example");
        assert_eq!(
            server.icon_url.as_deref(),
            Some("https://cdn.discordapp.com/icons/42/a1b2c3.png?size=128")
        );
    }

    #[test]
    fn parse_user_prefers_global_name() {
        let json = serde_json::json!({
            "id": "7", "username": "coolguy", "global_name": "Cool Guy", "avatar": "d4e5f6"
        });
        let user = parse_current_user(&json);
        assert_eq!(user.id, "7");
        assert_eq!(user.name, "Cool Guy");
        assert_eq!(
            user.avatar_url.as_deref(),
            Some("https://cdn.discordapp.com/avatars/7/d4e5f6.png?size=64")
        );
    }

    #[test]
    fn parse_user_falls_back_to_username() {
        let json = serde_json::json!({
            "id": "7", "username": "coolguy", "global_name": null, "avatar": null
        });
        let user = parse_current_user(&json);
        assert_eq!(user.name, "coolguy");
        assert_eq!(user.avatar_url, None);
    }

    #[test]
    fn parse_account_details_keeps_optional_fields() {
        let json = serde_json::json!({
            "id": "7", "username": "coolguy", "global_name": "Cool Guy",
            "discriminator": "1234", "avatar": "d4e5f6",
            "email": "cool@example.com", "verified": true, "phone": "+15551234"
        });
        let account = parse_account_details(&json);
        assert_eq!(account.id, "7");
        assert_eq!(account.username, "coolguy");
        assert_eq!(account.global_name.as_deref(), Some("Cool Guy"));
        assert_eq!(account.discriminator.as_deref(), Some("1234"));
        assert_eq!(
            account.avatar_url.as_deref(),
            Some("https://cdn.discordapp.com/avatars/7/d4e5f6.png?size=64")
        );
        assert_eq!(account.email.as_deref(), Some("cool@example.com"));
        assert_eq!(account.verified, Some(true));
        assert_eq!(account.phone.as_deref(), Some("+15551234"));
    }

    #[test]
    fn parse_account_details_hides_absent_and_zero_discriminator() {
        let json = serde_json::json!({
            "id": "7", "username": "coolguy", "discriminator": "0", "avatar": null
        });
        let account = parse_account_details(&json);
        assert_eq!(account.global_name, None);
        assert_eq!(account.discriminator, None);
        assert_eq!(account.avatar_url, None);
        assert_eq!(account.email, None);
        assert_eq!(account.verified, None);
        assert_eq!(account.phone, None);
    }

    #[test]
    fn parse_profile_details_reads_nested_profile() {
        let json = serde_json::json!({
            "user": { "id": "7" },
            "user_profile": { "bio": "Hello there", "accent_color": 11650815 }
        });
        let profile = parse_profile_details(&json);
        assert_eq!(profile.about_me.as_deref(), Some("Hello there"));
        assert_eq!(profile.accent_color, Some(11650815));
    }

    #[test]
    fn parse_profile_details_hides_absent_fields() {
        let json = serde_json::json!({ "user_profile": { "bio": "", "accent_color": null } });
        let profile = parse_profile_details(&json);
        assert_eq!(profile.about_me, None);
        assert_eq!(profile.accent_color, None);
    }

    #[test]
    fn channel_kind_maps_discord_types() {
        assert_eq!(channel_kind_from_type(0), ChannelKind::Text);
        assert_eq!(channel_kind_from_type(2), ChannelKind::Voice);
        assert_eq!(channel_kind_from_type(4), ChannelKind::Category);
        assert_eq!(channel_kind_from_type(3), ChannelKind::Other);
        assert_eq!(channel_kind_from_type(13), ChannelKind::Other);
    }

    #[test]
    fn parse_channel_keeps_parent_and_position() {
        let json = serde_json::json!({
            "id": "111", "name": "general", "type": 0,
            "parent_id": "99", "position": 3
        });
        let channel = parse_channel(&json);
        assert_eq!(channel.id, "111");
        assert_eq!(channel.name, "general");
        assert_eq!(channel.kind, ChannelKind::Text);
        assert_eq!(channel.parent_id.as_deref(), Some("99"));
        assert_eq!(channel.position, 3);
    }

    #[test]
    fn parse_channel_without_parent_has_none() {
        let json = serde_json::json!({
            "id": "222", "name": "Voice Lounge", "type": 2, "position": 1
        });
        let channel = parse_channel(&json);
        assert_eq!(channel.kind, ChannelKind::Voice);
        assert_eq!(channel.parent_id, None);
        assert_eq!(channel.position, 1);
    }

    #[test]
    fn parse_channel_category_and_missing_position() {
        let json = serde_json::json!({
            "id": "333", "name": "Games", "type": 4, "parent_id": null
        });
        let channel = parse_channel(&json);
        assert_eq!(channel.kind, ChannelKind::Category);
        assert_eq!(channel.parent_id, None);
        assert_eq!(channel.position, 0);
    }

    #[test]
    fn parse_author_prefers_global_name() {
        let json = serde_json::json!({
            "id": "7", "username": "coolguy", "global_name": "Cool Guy", "avatar": "d4e5f6"
        });
        let author = parse_author(&json);
        assert_eq!(author.id, "7");
        assert_eq!(author.name, "Cool Guy");
        assert_eq!(
            author.avatar_url.as_deref(),
            Some("https://cdn.discordapp.com/avatars/7/d4e5f6.png?size=64")
        );
    }

    #[test]
    fn parse_author_without_avatar_has_no_url() {
        let json = serde_json::json!({ "id": "7", "username": "coolguy", "global_name": null });
        let author = parse_author(&json);
        assert_eq!(author.name, "coolguy");
        assert_eq!(author.avatar_url, None);
    }

    #[test]
    fn parse_message_extracts_fields() {
        let json = serde_json::json!({
            "id": "111", "channel_id": "222", "content": "hello world",
            "timestamp": "2024-01-01T12:00:00.000000+00:00",
            "edited_timestamp": "2024-01-01T12:05:00.000000+00:00",
            "author": { "id": "7", "username": "coolguy", "global_name": "Cool Guy", "avatar": null }
        });
        let message = parse_message(&json);
        assert_eq!(message.id, "111");
        assert_eq!(message.channel_id, "222");
        assert_eq!(message.content, "hello world");
        assert_eq!(message.timestamp, "2024-01-01T12:00:00.000000+00:00");
        assert_eq!(
            message.edited_timestamp.as_deref(),
            Some("2024-01-01T12:05:00.000000+00:00")
        );
        assert_eq!(message.author.name, "Cool Guy");
    }

    #[test]
    fn parse_message_without_edit_is_none() {
        let json = serde_json::json!({
            "id": "1", "channel_id": "2", "content": "x", "timestamp": "t", "edited_timestamp": null
        });
        let message = parse_message(&json);
        assert_eq!(message.edited_timestamp, None);
    }

    #[test]
    fn parse_message_without_author_is_empty() {
        let json =
            serde_json::json!({ "id": "1", "channel_id": "2", "content": "x", "timestamp": "t" });
        let message = parse_message(&json);
        assert_eq!(message.author.id, "");
    }

    #[test]
    fn parse_message_defaults_to_default_kind() {
        let json = serde_json::json!({ "id": "1", "channel_id": "2", "content": "x", "type": 0 });
        assert_eq!(parse_message(&json).kind, MessageKind::Default);
        let missing = serde_json::json!({ "id": "1", "channel_id": "2", "content": "x" });
        assert_eq!(parse_message(&missing).kind, MessageKind::Default);
    }

    #[test]
    fn parse_message_member_join_is_system_notice() {
        let json = serde_json::json!({
            "id": "1", "channel_id": "2", "content": "", "type": 7,
            "author": { "id": "9", "username": "newbie" }
        });
        let message = parse_message(&json);
        assert_eq!(message.kind, MessageKind::System);
        assert_eq!(message.author.name, "newbie");
        assert_eq!(message.content, "newbie joined!");
    }

    #[test]
    fn parse_message_channel_name_change_is_system_notice() {
        let json = serde_json::json!({
            "id": "1", "channel_id": "2", "content": "renamed", "type": 4,
            "author": { "id": "9", "username": "admin" }
        });
        let message = parse_message(&json);
        assert_eq!(message.kind, MessageKind::System);
        assert_eq!(
            message.content,
            "admin changed the channel name to \"renamed\"."
        );
    }

    #[test]
    fn parse_message_reply_is_default_kind() {
        let json = serde_json::json!({
            "id": "1", "channel_id": "2", "content": "hi", "type": 19,
            "author": { "id": "9", "username": "coolguy" }
        });
        assert_eq!(parse_message(&json).kind, MessageKind::Default);
    }

    #[test]
    fn parse_message_unknown_contentless_type_is_hidden() {
        let json = serde_json::json!({
            "id": "1", "channel_id": "2", "content": "", "type": 99,
            "author": { "id": "9", "username": "coolguy" }
        });
        assert_eq!(parse_message(&json).kind, MessageKind::Hidden);
    }

    #[test]
    fn messages_url_points_at_channel_messages() {
        assert_eq!(
            messages_url("123"),
            format!("{DISCORD_API}/channels/123/messages")
        );
    }

    #[test]
    fn message_payload_has_content() {
        assert_eq!(
            message_payload("hello **world**"),
            serde_json::json!({ "content": "hello **world**" })
        );
    }

    #[test]
    fn fingerprint_looks_like_official_client() {
        let fp = client_fingerprint();
        assert_eq!(fp.get("os").and_then(|v| v.as_str()), Some("Windows"));
        assert_eq!(
            fp.get("browser").and_then(|v| v.as_str()),
            Some("Discord Client")
        );
        assert!(fp.get("client_build_number").is_some());
    }

    #[test]
    fn super_properties_round_trips_to_fingerprint() {
        let decoded = general_purpose::STANDARD
            .decode(super_properties())
            .expect("super properties must be valid base64");
        let value: serde_json::Value =
            serde_json::from_slice(&decoded).expect("super properties must be JSON");
        assert_eq!(
            value.get("browser").and_then(|v| v.as_str()),
            Some("Discord Client")
        );
    }

    #[test]
    fn official_ua_is_browser_like() {
        assert!(official_ua().starts_with("Mozilla/5.0"));
        assert!(official_ua().contains("discord/"));
    }

    #[test]
    fn fingerprint_cache_clears() {
        clear_fingerprint();
        assert_eq!(current_fingerprint(), None);
        *super::FINGERPRINT.lock().unwrap() = Some("test-fingerprint".into());
        assert_eq!(current_fingerprint().as_deref(), Some("test-fingerprint"));
        clear_fingerprint();
        assert_eq!(current_fingerprint(), None);
    }

    #[test]
    fn presence_maps_known_statuses() {
        assert_eq!(presence_from_status(Some("online")), Presence::Online);
        assert_eq!(presence_from_status(Some("idle")), Presence::Idle);
        assert_eq!(presence_from_status(Some("dnd")), Presence::Dnd);
    }

    #[test]
    fn presence_defaults_to_offline() {
        assert_eq!(presence_from_status(Some("offline")), Presence::Offline);
        assert_eq!(presence_from_status(Some("unknown")), Presence::Offline);
        assert_eq!(presence_from_status(None), Presence::Offline);
    }

    #[test]
    fn parse_friend_extracts_fields() {
        let json = serde_json::json!({
            "id": "7", "username": "coolguy", "global_name": "Cool Guy", "avatar": "d4e5f6",
            "presence": { "status": "online" }
        });
        let friend = parse_friend(&json);
        assert_eq!(friend.id, "7");
        assert_eq!(friend.name, "Cool Guy");
        assert_eq!(friend.presence, Presence::Online);
        assert_eq!(
            friend.avatar_url.as_deref(),
            Some("https://cdn.discordapp.com/avatars/7/d4e5f6.png?size=64")
        );
    }

    #[test]
    fn parse_friend_falls_back_to_username() {
        let json = serde_json::json!({
            "id": "7", "username": "coolguy", "global_name": null, "avatar": null,
            "presence": { "status": "offline" }
        });
        let friend = parse_friend(&json);
        assert_eq!(friend.name, "coolguy");
        assert_eq!(friend.presence, Presence::Offline);
        assert_eq!(friend.avatar_url, None);
    }

    #[test]
    fn parse_friend_offline_without_presence() {
        let json = serde_json::json!({ "id": "7", "username": "coolguy", "avatar": null });
        let friend = parse_friend(&json);
        assert_eq!(friend.presence, Presence::Offline);
        assert_eq!(friend.avatar_url, None);
    }

    #[test]
    fn parse_dm_channel_direct_uses_recipient_name_and_avatar() {
        let json = serde_json::json!({
            "id": "111", "type": 1,
            "recipients": [{ "id": "7", "username": "coolguy", "global_name": "Cool Guy", "avatar": "d4e5f6" }]
        });
        let dm = parse_dm_channel(&json);
        assert_eq!(dm.id, "111");
        assert_eq!(dm.kind, DmKind::Direct);
        assert_eq!(dm.name, "Cool Guy");
        assert_eq!(dm.recipient_id.as_deref(), Some("7"));
        assert_eq!(
            dm.avatar_url.as_deref(),
            Some("https://cdn.discordapp.com/avatars/7/d4e5f6.png?size=64")
        );
    }

    #[test]
    fn create_dm_payload_uses_single_recipient_id() {
        assert_eq!(
            dm_channel_body("7"),
            serde_json::json!({ "recipient_id": "7" })
        );
    }

    #[test]
    fn friend_request_body_with_discriminator() {
        assert_eq!(
            friend_request_body("coolguy", Some("1234")),
            serde_json::json!({ "username": "coolguy", "discriminator": "1234" })
        );
    }

    #[test]
    fn friend_request_body_modern_username_has_null_discriminator() {
        assert_eq!(
            friend_request_body("modernname", None),
            serde_json::json!({ "username": "modernname", "discriminator": null })
        );
    }

    #[test]
    fn friend_request_error_invalid_username_from_validation_body() {
        let body = serde_json::json!({
            "code": 50035,
            "message": "Invalid Form Body",
            "errors": { "username": { "_errors": [{ "code": "USERNAME_INVALID", "message": "Invalid username" }] } }
        });
        assert!(matches!(
            friend_request_error(400, &body),
            LoginError::Other(msg) if msg == "Invalid username"
        ));
    }

    #[test]
    fn friend_request_error_self_add_uses_api_message() {
        let body = serde_json::json!({ "message": "You cannot add yourself as a friend" });
        assert!(matches!(
            friend_request_error(400, &body),
            LoginError::Other(msg) if msg == "You cannot add yourself as a friend"
        ));
    }

    #[test]
    fn friend_request_error_403_passes_api_message_through() {
        let body = serde_json::json!({ "message": "This user has blocked you." });
        assert!(matches!(
            friend_request_error(403, &body),
            LoginError::Other(msg) if msg == "This user has blocked you."
        ));
    }

    #[test]
    fn friend_request_error_403_falls_back_without_message() {
        assert!(matches!(
            friend_request_error(403, &serde_json::Value::Null),
            LoginError::Other(msg) if msg == "You cannot add this user as a friend"
        ));
    }

    #[test]
    fn friend_request_error_404_falls_back_without_message() {
        assert!(matches!(
            friend_request_error(404, &serde_json::Value::Null),
            LoginError::Other(msg) if msg == "That user does not exist"
        ));
    }

    #[test]
    fn friend_request_error_429_falls_back_without_message() {
        assert!(matches!(
            friend_request_error(429, &serde_json::Value::Null),
            LoginError::Other(msg) if msg == "You're being rate limited. Try again later."
        ));
    }

    #[test]
    fn friend_request_error_other_status_uses_http_error() {
        assert!(matches!(
            friend_request_error(500, &serde_json::Value::Null),
            LoginError::Other(msg) if msg == "Discord request failed (HTTP 500)"
        ));
    }

    #[test]
    fn parse_dm_channel_group_uses_icon_and_falls_back_to_recipients() {
        let with_icon = serde_json::json!({
            "id": "222", "type": 3, "name": "Game Night", "icon": "abc123",
            "recipients": [{ "id": "7", "username": "coolguy", "global_name": "Cool Guy" }, { "id": "8", "username": "jane", "global_name": "Jane" }]
        });
        let group = parse_dm_channel(&with_icon);
        assert_eq!(group.kind, DmKind::Group);
        assert_eq!(group.name, "Game Night");
        assert_eq!(
            group.avatar_url.as_deref(),
            Some("https://cdn.discordapp.com/channel-icons/222/abc123.png?size=128")
        );

        let no_icon_no_name = serde_json::json!({
            "id": "333", "type": 3, "name": null, "icon": null,
            "recipients": [{ "id": "7", "username": "coolguy", "global_name": "Cool Guy" }, { "id": "8", "username": "jane", "global_name": null }]
        });
        let fallback = parse_dm_channel(&no_icon_no_name);
        assert_eq!(fallback.kind, DmKind::Group);
        assert_eq!(fallback.name, "Cool Guy, jane");
        assert_eq!(fallback.avatar_url, None);
    }

    #[test]
    fn invite_body_has_max_age_and_max_uses() {
        assert_eq!(
            invite_body(604800, 0),
            serde_json::json!({ "max_age": 604800, "max_uses": 0 })
        );
        assert_eq!(
            invite_body(1800, 25),
            serde_json::json!({ "max_age": 1800, "max_uses": 25 })
        );
    }

    #[test]
    fn invite_url_uses_discord_gg() {
        assert_eq!(
            invite_url("abc123"),
            "https://discord.gg/abc123".to_string()
        );
    }

    #[test]
    fn first_text_channel_picks_first_text_channel_in_order() {
        let channels = vec![
            ChannelSummary {
                id: "cat".into(),
                name: "General".into(),
                kind: ChannelKind::Category,
                parent_id: None,
                position: 0,
            },
            ChannelSummary {
                id: "111".into(),
                name: "general".into(),
                kind: ChannelKind::Text,
                parent_id: None,
                position: 1,
            },
            ChannelSummary {
                id: "222".into(),
                name: "Voice".into(),
                kind: ChannelKind::Voice,
                parent_id: None,
                position: 2,
            },
            ChannelSummary {
                id: "333".into(),
                name: "mod-chat".into(),
                kind: ChannelKind::Text,
                parent_id: None,
                position: 3,
            },
        ];
        assert_eq!(
            first_text_channel(&channels).map(|c| c.id.as_str()),
            Some("111")
        );
    }

    #[test]
    fn first_text_channel_none_without_text_channels() {
        let channels = vec![
            ChannelSummary {
                id: "222".into(),
                name: "Voice".into(),
                kind: ChannelKind::Voice,
                parent_id: None,
                position: 0,
            },
            ChannelSummary {
                id: "cat".into(),
                name: "General".into(),
                kind: ChannelKind::Category,
                parent_id: None,
                position: 1,
            },
        ];
        assert!(first_text_channel(&channels).is_none());
    }

    #[test]
    fn create_invite_error_403_falls_back_without_message() {
        assert!(matches!(
            create_invite_error(403, &serde_json::Value::Null),
            LoginError::Other(msg) if msg == "You don't have permission to create an invite"
        ));
    }

    #[test]
    fn create_invite_error_403_passes_api_message_through() {
        let body = serde_json::json!({ "message": "This server has paused invites" });
        assert!(matches!(
            create_invite_error(403, &body),
            LoginError::Other(msg) if msg == "This server has paused invites"
        ));
    }

    #[test]
    fn create_invite_error_429_falls_back_without_message() {
        assert!(matches!(
            create_invite_error(429, &serde_json::Value::Null),
            LoginError::Other(msg) if msg == "You're being rate limited. Try again later."
        ));
    }

    #[test]
    fn create_invite_error_other_status_uses_http_error() {
        assert!(matches!(
            create_invite_error(500, &serde_json::Value::Null),
            LoginError::Other(msg) if msg == "Discord request failed (HTTP 500)"
        ));
    }

    #[test]
    fn dm_channel_error_prefers_api_message() {
        let body = serde_json::json!({ "message": "Cannot send messages to this user" });
        assert!(matches!(
            dm_channel_error(403, &body),
            LoginError::Other(msg) if msg == "Cannot send messages to this user"
        ));
    }

    #[test]
    fn dm_channel_error_403_falls_back_without_message() {
        assert!(matches!(
            dm_channel_error(403, &serde_json::Value::Null),
            LoginError::Other(msg) if msg == "You cannot send messages to this user"
        ));
    }

    #[test]
    fn dm_channel_error_404_falls_back_without_message() {
        assert!(matches!(
            dm_channel_error(404, &serde_json::Value::Null),
            LoginError::Other(msg) if msg == "That user does not exist"
        ));
    }

    #[test]
    fn dm_channel_error_other_status_uses_http_error() {
        assert!(matches!(
            dm_channel_error(500, &serde_json::Value::Null),
            LoginError::Other(msg) if msg == "Discord request failed (HTTP 500)"
        ));
    }

    #[test]
    fn dm_channel_error_401_keeps_session_message() {
        assert!(matches!(
            dm_channel_error(401, &serde_json::json!({ "message": "ignored" })),
            LoginError::Other(msg) if msg.starts_with("Discord session is invalid")
        ));
    }

    #[test]
    fn create_invite_permission_bit_set_allows_invites() {
        assert!(bits_allow(2748779069441, PERM_CREATE_INSTANT_INVITE));
        assert!(bits_allow(1, PERM_CREATE_INSTANT_INVITE));
        assert!(bits_allow(1 << 3, PERM_CREATE_INSTANT_INVITE));
    }

    #[test]
    fn create_invite_permission_without_bit_rejects() {
        assert!(!bits_allow(2, PERM_CREATE_INSTANT_INVITE));
        assert!(!bits_allow(0, PERM_CREATE_INSTANT_INVITE));
    }

    #[test]
    fn parse_invite_code_accepts_bare_and_link_forms() {
        assert_eq!(parse_invite_code("hTKzmak"), Some("hTKzmak"));
        assert_eq!(parse_invite_code("  hTKzmak  "), Some("hTKzmak"));
        assert_eq!(
            parse_invite_code("https://discord.gg/hTKzmak"),
            Some("hTKzmak")
        );
        assert_eq!(
            parse_invite_code("http://www.discord.gg/hTKzmak"),
            Some("hTKzmak")
        );
        assert_eq!(
            parse_invite_code("https://discord.com/invite/hTKzmak"),
            Some("hTKzmak")
        );
        assert_eq!(
            parse_invite_code("https://discordapp.com/invite/hTKzmak"),
            Some("hTKzmak")
        );
    }

    #[test]
    fn parse_invite_code_strips_query_fragment_and_slashes() {
        assert_eq!(
            parse_invite_code("https://discord.gg/hTKzmak?event=1"),
            Some("hTKzmak")
        );
        assert_eq!(
            parse_invite_code("https://discord.gg/hTKzmak#frag"),
            Some("hTKzmak")
        );
        assert_eq!(
            parse_invite_code("https://discord.gg/hTKzmak/"),
            Some("hTKzmak")
        );
    }

    #[test]
    fn parse_invite_code_rejects_invalid_input() {
        assert_eq!(parse_invite_code(""), None);
        assert_eq!(parse_invite_code("a"), None);
        assert_eq!(parse_invite_code("white space"), None);
        assert_eq!(parse_invite_code("bad/code"), None);
        assert_eq!(parse_invite_code("https://discord.gg/"), None);
        assert_eq!(parse_invite_code(&"a".repeat(33)), None);
    }

    #[test]
    fn create_server_error_detects_captcha() {
        let body = serde_json::json!({
            "captcha_key": ["captcha-required"],
            "captcha_sitekey": "abc"
        });
        assert!(matches!(
            create_server_error(400, &body),
            LoginError::Other(msg) if msg.contains("CAPTCHA")
        ));
    }

    #[test]
    fn create_server_error_maps_statuses() {
        let body = serde_json::json!({ "code": 30001, "message": "Maximum number of guilds reached (100)" });
        assert!(matches!(
            create_server_error(400, &body),
            LoginError::Other(msg) if msg.contains("Maximum number of guilds")
        ));

        let body = serde_json::json!({ "errors": { "name": { "_errors": [] } } });
        assert!(matches!(
            create_server_error(400, &body),
            LoginError::Other(msg) if msg == "Invalid server name"
        ));

        let body = serde_json::json!({ "message": "You are being rate limited." });
        assert!(matches!(
            create_server_error(429, &body),
            LoginError::Other(msg) if msg == "You are being rate limited."
        ));

        let body = serde_json::json!({ "message": "ignored" });
        assert!(matches!(
            create_server_error(401, &body),
            LoginError::Other(msg) if msg.starts_with("Discord session is invalid")
        ));
    }

    #[test]
    fn create_server_body_includes_icon_only_when_present() {
        let body = create_server_body("My Server", None);
        assert_eq!(body.get("name").and_then(|v| v.as_str()), Some("My Server"));
        assert!(body.get("icon").is_none());

        let body = create_server_body("My Server", Some("data:image/png;base64,abc"));
        assert_eq!(
            body.get("icon").and_then(|v| v.as_str()),
            Some("data:image/png;base64,abc")
        );
    }

    #[test]
    fn join_server_error_maps_statuses() {
        let body = serde_json::json!({ "message": "Unknown Invite" });
        assert!(matches!(
            join_server_error(404, &body),
            LoginError::Other(msg) if msg == "Unknown Invite"
        ));

        let body = serde_json::json!({ "message": "The user is banned from this guild." });
        assert!(matches!(
            join_server_error(403, &body),
            LoginError::Other(msg) if msg.contains("banned")
        ));

        let body = serde_json::json!({ "message": "You are being rate limited." });
        assert!(matches!(
            join_server_error(429, &body),
            LoginError::Other(msg) if msg == "You are being rate limited."
        ));

        assert!(matches!(
            join_server_error(404, &serde_json::Value::Null),
            LoginError::Other(msg) if msg.starts_with("Invite Invalid")
        ));

        assert!(matches!(
            join_server_error(401, &serde_json::json!({ "message": "ignored" })),
            LoginError::Other(msg) if msg.starts_with("Discord session is invalid")
        ));
    }

    #[test]
    fn parse_join_response_requires_a_guild() {
        assert!(matches!(
            parse_join_response(&serde_json::json!({ "code": "hTKzmak" })),
            Err(LoginError::Other(msg)) if msg == "This invite is not for a server."
        ));

        let server =
            parse_join_response(&serde_json::json!({ "guild": { "id": "5", "name": "Guild" } }))
                .unwrap();
        assert_eq!(server.id, "5");
        assert_eq!(server.name, "Guild");
    }

    #[test]
    fn discord_error_prefers_message() {
        let body = serde_json::json!({ "message": "Missing Permissions" });
        let err = discord_error(403, &body, "fallback");
        assert!(matches!(err, LoginError::Other(msg) if msg == "Missing Permissions"));
    }

    #[test]
    fn discord_error_uses_field_errors_without_message() {
        let body = serde_json::json!({
            "errors": { "name": { "_errors": [ { "message": "Name is too long" } ] } }
        });
        let err = discord_error(400, &body, "fallback");
        assert!(matches!(err, LoginError::Other(msg) if msg.contains("Name is too long")));
    }

    #[test]
    fn discord_error_falls_back_then_status() {
        let err = discord_error(403, &serde_json::Value::Null, "Custom fallback");
        assert!(matches!(err, LoginError::Other(msg) if msg == "Custom fallback"));
        let err = discord_error(500, &serde_json::Value::Null, "");
        assert!(matches!(err, LoginError::Other(msg) if msg.contains("HTTP 500")));
    }

    #[test]
    fn discord_error_rate_limit_message() {
        let body = serde_json::json!({ "retry_after": 2.5 });
        let err = discord_error(429, &body, "fallback");
        assert!(matches!(err, LoginError::Other(msg) if msg.contains("rate limited")));
    }

    #[test]
    fn discord_error_401_is_session_error() {
        let err = discord_error(
            401,
            &serde_json::json!({ "message": "ignored" }),
            "fallback",
        );
        assert!(
            matches!(err, LoginError::Other(msg) if msg.starts_with("Discord session is invalid"))
        );
    }

    #[test]
    fn manage_permission_bits() {
        assert!(bits_allow(1 << 5, PERM_MANAGE_GUILD));
        assert!(bits_allow(1 << 3, PERM_MANAGE_GUILD));
        assert!(bits_allow((1 << 5) | 1, PERM_MANAGE_GUILD));
        assert!(!bits_allow(1 << 0, PERM_MANAGE_GUILD));
    }

    #[test]
    fn compute_guild_permissions_unions_everyone_and_member_roles() {
        let roles = serde_json::json!([
            { "id": "100", "permissions": "8" },
            { "id": "2", "permissions": "32" },
            { "id": "3", "permissions": "1" },
            { "id": "4", "permissions": "999999" }
        ]);
        let member_roles = vec!["2".to_string(), "4".to_string()];
        assert_eq!(
            compute_guild_permissions(&roles, &member_roles, "100"),
            8 | 32 | 999999
        );
    }

    #[test]
    fn compute_guild_permissions_ignores_unrelated_roles() {
        let roles = serde_json::json!([
            { "id": "100", "permissions": "1" },
            { "id": "2", "permissions": "32" }
        ]);
        assert_eq!(compute_guild_permissions(&roles, &[], "100"), 1);
        assert_eq!(
            compute_guild_permissions(&serde_json::Value::Null, &["2".to_string()], "100"),
            0
        );
    }

    #[test]
    fn owner_id_comparison() {
        assert!(owner_id_matches(Some("1"), Some("1")));
        assert!(!owner_id_matches(Some("1"), Some("2")));
        assert!(!owner_id_matches(Some("1"), None));
        assert!(!owner_id_matches(None, Some("1")));
        assert!(!owner_id_matches(Some(""), Some("")));
    }

    #[test]
    fn highest_role_position_picks_max_member_role() {
        let roles = serde_json::json!([
            { "id": "1", "position": 0 },
            { "id": "2", "position": 5 },
            { "id": "3", "position": 9 }
        ]);
        let member_roles = vec!["1".to_string(), "2".to_string()];
        assert_eq!(highest_role_position(&roles, &member_roles), Some(5));
        assert_eq!(highest_role_position(&roles, &[]), None);
        assert_eq!(
            highest_role_position(&serde_json::Value::Null, &member_roles),
            None
        );
    }

    #[test]
    fn parse_server_overview_reads_name_and_icon() {
        let json = serde_json::json!({ "id": "42", "name": "Example", "icon": "abc" });
        let overview = parse_server_overview("42", &json);
        assert_eq!(overview.name, "Example");
        assert_eq!(
            overview.icon_url.as_deref(),
            Some("https://cdn.discordapp.com/icons/42/abc.png?size=128")
        );

        let json = serde_json::json!({ "name": "No Icon", "icon": null });
        assert_eq!(parse_server_overview("42", &json).icon_url, None);
    }

    #[test]
    fn parse_role_maps_fields_and_zero_color() {
        let json = serde_json::json!({
            "id": "7", "name": "Mod", "color": 15158332, "position": 3,
            "permissions": "8", "managed": false, "hoist": true, "mentionable": true
        });
        let role = parse_role(&json);
        assert_eq!(role.id, "7");
        assert_eq!(role.name, "Mod");
        assert_eq!(role.color, Some(15158332));
        assert_eq!(role.position, 3);
        assert_eq!(role.permissions, "8");
        assert!(role.hoist);
        assert!(role.mentionable);
        assert!(!role.managed);

        let json = serde_json::json!({ "id": "1", "name": "@everyone", "color": 0 });
        assert_eq!(parse_role(&json).color, None);
    }

    #[test]
    fn parse_ban_reads_reason() {
        let json = serde_json::json!({
            "reason": "spam",
            "user": { "id": "7", "username": "coolguy", "global_name": null, "avatar": null }
        });
        let ban = parse_ban(&json);
        assert_eq!(ban.name, "coolguy");
        assert_eq!(ban.reason.as_deref(), Some("spam"));
        assert_eq!(ban.avatar_url, None);

        let json = serde_json::json!({ "reason": null, "user": { "id": "7", "username": "x" } });
        assert_eq!(parse_ban(&json).reason, None);
    }

    #[test]
    fn parse_invite_builds_url_and_counts() {
        let json = serde_json::json!({
            "code": "hTKzmak",
            "uses": 3, "max_uses": 10, "expires_at": "2026-01-01T00:00:00+00:00",
            "inviter": { "id": "7", "username": "coolguy", "global_name": "Cool Guy" },
            "channel": { "id": "9", "name": "general" }
        });
        let invite = parse_invite(&json);
        assert_eq!(invite.url, "https://discord.gg/hTKzmak");
        assert_eq!(invite.code, "hTKzmak");
        assert_eq!(invite.inviter_name.as_deref(), Some("Cool Guy"));
        assert_eq!(invite.channel_name.as_deref(), Some("general"));
        assert_eq!(invite.uses, 3);
        assert_eq!(invite.max_uses, 10);
        assert!(invite.expires_at.is_some());
    }

    #[test]
    fn audit_action_labels_known_and_unknown() {
        assert_eq!(audit_action_label(1), "updated the server");
        assert_eq!(audit_action_label(20), "kicked a member");
        assert_eq!(audit_action_label(9999), "performed an action");
    }

    #[test]
    fn parse_audit_log_resolves_actor_and_target() {
        let body = serde_json::json!({
            "audit_log_entries": [
                { "id": "1", "action_type": 20, "user_id": "7", "target_id": "9",
                  "created_at": "2026-01-01T00:00:00+00:00" },
                { "id": "2", "action_type": 9999, "user_id": "404", "target_id": "9" }
            ],
            "users": [
                { "id": "7", "username": "admin", "global_name": "Admin", "avatar": null },
                { "id": "9", "username": "target", "global_name": "Target", "avatar": null }
            ]
        });
        let page = parse_audit_log(&body, 50);
        assert_eq!(page.entries.len(), 2);
        assert!(!page.has_more);
        assert_eq!(page.entries[0].actor_name, "Admin");
        assert_eq!(page.entries[0].target.as_deref(), Some("Target"));
        assert_eq!(page.entries[0].action, "kicked a member");
        assert_eq!(page.entries[0].timestamp, "2026-01-01T00:00:00+00:00");
        assert_eq!(page.entries[1].actor_name, "Unknown User");
        assert_eq!(page.entries[1].action, "performed an action");
    }

    #[test]
    fn parse_audit_log_reports_more_pages() {
        let entries: Vec<serde_json::Value> = (0..5)
            .map(|i| serde_json::json!({ "id": i.to_string(), "action_type": 1 }))
            .collect();
        let body = serde_json::json!({ "audit_log_entries": entries, "users": [] });
        assert!(parse_audit_log(&body, 5).has_more);
        assert!(!parse_audit_log(&body, 50).has_more);
    }

    #[test]
    fn server_update_body_covers_icon_variants() {
        assert_eq!(
            server_update_body("New Name", &IconChange::Unchanged),
            serde_json::json!({ "name": "New Name" })
        );
        assert_eq!(
            server_update_body(
                "New Name",
                &IconChange::Set("data:image/png;base64,abc".into())
            ),
            serde_json::json!({
                "name": "New Name",
                "icon": "data:image/png;base64,abc"
            })
        );
        assert_eq!(
            server_update_body("New Name", &IconChange::Remove),
            serde_json::json!({ "name": "New Name", "icon": null })
        );
    }

    #[test]
    fn role_update_body_defaults_color_to_zero() {
        assert_eq!(
            role_update_body("Mod", None, "8", true, false),
            serde_json::json!({
                "name": "Mod",
                "color": 0,
                "permissions": "8",
                "hoist": true,
                "mentionable": false
            })
        );
        assert_eq!(
            role_update_body("Mod", Some(15158332), "8", false, true)["color"],
            serde_json::json!(15158332)
        );
    }

    #[test]
    fn member_roles_body_wraps_roles() {
        let roles = vec!["1".to_string(), "2".to_string()];
        assert_eq!(
            member_roles_body(&roles),
            serde_json::json!({ "roles": ["1", "2"] })
        );
        assert_eq!(member_roles_body(&[]), serde_json::json!({ "roles": [] }));
    }
}

#[cfg(test)]
mod folder_tests {
    use super::*;

    fn sample_wire_folders() -> Vec<settings_proto::GuildFolder> {
        vec![
            settings_proto::GuildFolder {
                id: Some(-1),
                name: Some("Work".into()),
                color: Some(0x5865F2),
                guild_ids: vec![100, 200],
            },
            settings_proto::GuildFolder {
                id: None,
                name: None,
                color: None,
                guild_ids: vec![300],
            },
        ]
    }

    #[test]
    fn patch_body_contains_settings_and_version() {
        let body = settings_patch_body("abc", Some(42));
        assert_eq!(body["settings"], "abc");
        assert_eq!(body["required_data_version"], 42);
    }

    #[test]
    fn patch_body_omits_absent_version() {
        let body = settings_patch_body("abc", None);
        assert!(body.get("required_data_version").is_none());
    }

    #[test]
    fn out_of_date_response_is_conflict() {
        let body = serde_json::json!({ "settings": "", "out_of_date": true });
        match canonical_folders(&body).unwrap_err() {
            LoginError::Other(message) => assert_eq!(message, FOLDERS_CONFLICT_MESSAGE),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn canonical_response_decodes_folders() {
        let patch = settings_proto::encode_guild_folders_patch(&sample_wire_folders());
        let body = serde_json::json!({
            "settings": general_purpose::STANDARD.encode(patch),
            "out_of_date": false,
        });
        let folders = canonical_folders(&body).unwrap();
        assert_eq!(folders.len(), 2);
        assert_eq!(folders[0].id.as_deref(), Some("-1"));
        assert_eq!(folders[0].name.as_deref(), Some("Work"));
        assert_eq!(folders[0].color, Some(0x5865F2));
        assert_eq!(folders[0].guild_ids, vec!["100", "200"]);
        assert_eq!(folders[1].guild_ids, vec!["300"]);
    }

    #[test]
    fn ipc_folders_round_trip_through_wire() {
        let folders = [GuildFolder {
            id: Some("42".into()),
            name: Some("Friends".into()),
            color: Some(0x00FF00),
            guild_ids: vec!["9007199254740993".into(), "2".into()],
        }];
        let wire = folders
            .iter()
            .map(ipc_folder_to_wire)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(wire[0].guild_ids, vec![9007199254740993, 2]);
        assert_eq!(wire[0].id, Some(42));
        assert_eq!(
            folders[0],
            wire_folder_to_ipc(wire.into_iter().next().unwrap())
        );
    }

    #[test]
    fn invalid_folder_ids_are_rejected() {
        let folders = [GuildFolder {
            id: None,
            name: None,
            color: None,
            guild_ids: vec!["not-a-number".into()],
        }];
        assert!(folders
            .iter()
            .map(ipc_folder_to_wire)
            .collect::<Result<Vec<_>, _>>()
            .is_err());
    }

    #[test]
    fn absent_settings_field_decodes_to_none() {
        let encoded =
            general_purpose::STANDARD.encode(settings_proto::encode_guild_folders_patch(&[]));
        // An empty folders field still decodes to an empty list, not None.
        assert_eq!(
            guild_folders_from_base64(&encoded).unwrap(),
            Some(Vec::new())
        );
        let empty = general_purpose::STANDARD.encode(Vec::<u8>::new());
        assert_eq!(guild_folders_from_base64(&empty).unwrap(), None);
        assert!(guild_folders_from_base64("!!!").is_err());
    }

    #[test]
    fn profile_name_body_sets_display_name_only() {
        let body = profile_name_body("New Name");
        assert_eq!(body["global_name"], "New Name");
        assert!(body.get("avatar").is_none());
    }

    #[test]
    fn profile_avatar_body_sets_avatar_data_uri_without_name() {
        let body = profile_avatar_body(&IconChange::Set("data:image/png;base64,AAAA".into()));
        assert_eq!(body["avatar"], "data:image/png;base64,AAAA");
        assert!(body.get("global_name").is_none());
    }

    #[test]
    fn profile_avatar_body_removes_avatar_with_null_without_name() {
        let body = profile_avatar_body(&IconChange::Remove);
        assert!(body["avatar"].is_null());
        assert!(body.get("global_name").is_none());
    }

    #[test]
    fn profile_avatar_body_unchanged_is_empty() {
        let body = profile_avatar_body(&IconChange::Unchanged);
        assert!(body.get("avatar").is_none());
        assert!(body.get("global_name").is_none());
    }

    #[test]
    fn profile_update_error_detects_captcha() {
        let body =
            serde_json::json!({ "captcha_key": ["captcha-required"], "captcha_sitekey": "abc" });
        assert!(
            matches!(profile_update_error(400, &body), LoginError::Other(msg) if msg.contains("CAPTCHA"))
        );
    }

    #[test]
    fn profile_update_error_uses_server_message() {
        let body = serde_json::json!({ "message": "Invalid Form Body" });
        assert!(
            matches!(profile_update_error(400, &body), LoginError::Other(msg) if msg == "Invalid Form Body")
        );
    }

    #[test]
    fn captcha_from_body_detects_captcha_key() {
        let body = serde_json::json!({
            "captcha_key": ["captcha-required"],
            "captcha_service": "hcaptcha",
            "captcha_sitekey": "sk",
            "captcha_session_id": "sess",
            "captcha_rqdata": "rqd",
            "captcha_rqtoken": "rqt",
            "should_serve_invisible": true
        });
        let challenge = captcha_from_body(&body).expect("challenge");
        assert_eq!(challenge.service.as_deref(), Some("hcaptcha"));
        assert_eq!(challenge.sitekey.as_deref(), Some("sk"));
        assert_eq!(challenge.session_id.as_deref(), Some("sess"));
        assert_eq!(challenge.rqdata.as_deref(), Some("rqd"));
        assert_eq!(challenge.rqtoken.as_deref(), Some("rqt"));
        assert_eq!(challenge.invisible, Some(true));
    }

    #[test]
    fn captcha_from_body_handles_login_code_and_plain_errors() {
        let login = serde_json::json!({ "code": -1, "captcha_key": ["x"] });
        assert!(captcha_from_body(&login).is_some());
        let plain = serde_json::json!({ "message": "Invalid Form Body", "code": 50035 });
        assert!(captcha_from_body(&plain).is_none());
    }

    #[test]
    fn apply_captcha_sets_solution_headers() {
        let client = reqwest::Client::new();
        let solution = Some(CaptchaSolution {
            captcha_key: "token".into(),
            session_id: Some("sess".into()),
            rqtoken: Some("rqt".into()),
        });
        let request = apply_captcha(client.post("https://example.com"), &solution)
            .build()
            .expect("request builds");
        assert_eq!(request.headers().get("x-captcha-key").unwrap(), "token");
        assert_eq!(
            request.headers().get("x-captcha-session-id").unwrap(),
            "sess"
        );
        assert_eq!(request.headers().get("x-captcha-rqtoken").unwrap(), "rqt");
    }

    #[test]
    fn apply_captcha_without_solution_adds_no_headers() {
        let client = reqwest::Client::new();
        let request = apply_captcha(client.post("https://example.com"), &None)
            .build()
            .expect("request builds");
        assert!(request.headers().get("x-captcha-key").is_none());
    }
}
