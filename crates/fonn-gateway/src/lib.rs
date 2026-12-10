use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde_json::Value;
use tokio::net::TcpStream;
use tokio::sync::Mutex as AsyncMutex;
use tokio_tungstenite::tungstenite::client::ClientRequestBuilder;
use tokio_tungstenite::tungstenite::http::Uri;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

use fonn_http::{
    avatar_url, client_fingerprint, current_fingerprint, guild_folders_from_base64, official_ua,
    presence_from_status, super_properties,
};
use fonn_model::{Message, MessageKind, Presence};
pub use fonn_state::{GatewayState, MemberSummary};

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

const GATEWAY_URL: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
const INTENTS: u64 = 1 << 0 | 1 << 1 | 1 << 7 | 1 << 8 | 1 << 9 | 1 << 15; // GUILDS | GUILD_MEMBERS | GUILD_VOICE_STATES | GUILD_PRESENCES | GUILD_MESSAGES | MESSAGE_CONTENT

const RECONNECT_DELAY: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Serialize)]
pub struct MessageCreatePayload {
    pub channel_id: String,
    pub message: Message,
}

#[derive(Debug, Clone, Serialize)]
pub struct NotificationEvent {
    pub channel_id: String,
    pub guild_id: Option<String>,
    pub message_id: String,
    pub author_name: String,
    pub content: String,
    pub mentions_me: bool,
    pub mentions_everyone: bool,
    pub mentions_my_role: bool,
    pub replies_to_me: bool,
    pub kind: MessageKind,
}

#[derive(Debug, Clone, Serialize)]
pub struct MessageDeletePayload {
    pub channel_id: String,
    pub id: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct MessageDeleteBulkPayload {
    pub channel_id: String,
    pub ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PresenceUpdatePayload {
    pub user_id: String,
    pub presence: Presence,
}

#[derive(Debug, Clone, Serialize)]
pub struct VoiceStateUpdatePayload {
    pub guild_id: String,
    pub user_id: String,
    pub channel_id: Option<String>,
    pub previous_channel_id: Option<String>,
    pub session_id: Option<String>,
    pub self_mute: bool,
    pub self_deaf: bool,
    pub self_stream: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct VoiceServerUpdatePayload {
    pub guild_id: String,
    pub token: String,
    pub endpoint: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamCreatePayload {
    pub stream_key: String,
    pub rtc_server_id: Option<String>,
    pub viewer_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamUpdatePayload {
    pub stream_key: String,
    pub viewer_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamDeletePayload {
    pub stream_key: String,
    pub unavailable: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamServerUpdatePayload {
    pub stream_key: String,
    pub token: String,
    pub endpoint: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct MembersReadyPayload {
    pub guild_id: String,
}

/// Everything the gateway can push towards a frontend.
#[derive(Debug, Clone)]
pub enum GatewayEvent {
    MessageCreate(MessageCreatePayload),
    MessageUpdate(MessageCreatePayload),
    MessageDelete(MessageDeletePayload),
    MessageDeleteBulk(MessageDeleteBulkPayload),
    PresenceInit(Vec<PresenceUpdatePayload>),
    PresenceUpdate(PresenceUpdatePayload),
    VoiceStateUpdate(VoiceStateUpdatePayload),
    VoiceServerUpdate(VoiceServerUpdatePayload),
    StreamCreate(StreamCreatePayload),
    StreamUpdate(StreamUpdatePayload),
    StreamDelete(StreamDeletePayload),
    StreamServerUpdate(StreamServerUpdatePayload),
    MembersReady(MembersReadyPayload),
    GuildFoldersUpdated(Vec<fonn_http::GuildFolder>),
    ActivityJoin(Value),
    ActivityJoinRequest(Value),
    ActivitySpectate(Value),
    ActivityInvite(Value),
    Notification(NotificationEvent),
}

/// Where gateway events go. The Tauri adapter and the engine both implement
/// this; tests can use [`NullEventSink`].
pub trait EventSink: Send + Sync {
    fn emit(&self, event: GatewayEvent);
}

/// Discards every event.
pub struct NullEventSink;

impl EventSink for NullEventSink {
    fn emit(&self, _event: GatewayEvent) {}
}

fn emit_members_ready(inner: &GatewayInner, guild_id: &str) {
    inner
        .sink
        .emit(GatewayEvent::MembersReady(MembersReadyPayload {
            guild_id: guild_id.to_string(),
        }));
}

fn emit_guild_folders(inner: &GatewayInner, encoded: &str, source: &str) {
    match guild_folders_from_base64(encoded) {
        Ok(Some(folders)) => {
            inner.sink.emit(GatewayEvent::GuildFoldersUpdated(folders));
        }
        Ok(None) => {}
        Err(error) => {
            eprintln!("[gateway] {source} folder decode failed: {error}");
        }
    }
}

fn preloaded_settings_proto(data: &Value) -> Option<&str> {
    let settings = data.get("settings")?;
    let kind = settings
        .get("type")
        .and_then(|value| value.as_i64())
        .unwrap_or(1);
    if kind != 1 {
        return None;
    }
    settings.get("proto").and_then(|value| value.as_str())
}

fn handle_user_settings_proto_update(inner: &GatewayInner, data: &Value) {
    if let Some(encoded) = preloaded_settings_proto(data) {
        emit_guild_folders(inner, encoded, "USER_SETTINGS_PROTO_UPDATE");
    }
}

struct GatewayInner {
    sink: Arc<dyn EventSink>,
    state: Arc<GatewayState>,
    open_channel: AsyncMutex<Option<String>>,
    open_guild: AsyncMutex<Option<String>>,
    status: AsyncMutex<Presence>,
    activity: AsyncMutex<Option<Value>>,
    outbound: tokio::sync::mpsc::UnboundedSender<WsMessage>,
    outbound_rx: AsyncMutex<Option<tokio::sync::mpsc::UnboundedReceiver<WsMessage>>>,
    task: AsyncMutex<Option<tokio::task::JoinHandle<()>>>,
    guild_channels: AsyncMutex<HashMap<String, Vec<String>>>,
    subscribed_guilds: AsyncMutex<HashSet<String>>,
}

pub struct Gateway {
    inner: Arc<GatewayInner>,
}

enum ConnectionOutcome {
    Reconnect,
    Retry,
    Fatal,
}

impl Gateway {
    pub fn new(sink: Arc<dyn EventSink>, state: Arc<GatewayState>) -> Gateway {
        let (outbound, outbound_rx) = tokio::sync::mpsc::unbounded_channel();
        Gateway {
            inner: Arc::new(GatewayInner {
                sink,
                state,
                open_channel: AsyncMutex::new(None),
                open_guild: AsyncMutex::new(None),
                status: AsyncMutex::new(Presence::Online),
                activity: AsyncMutex::new(None),
                outbound,
                outbound_rx: AsyncMutex::new(Some(outbound_rx)),
                task: AsyncMutex::new(None),
                guild_channels: AsyncMutex::new(HashMap::new()),
                subscribed_guilds: AsyncMutex::new(HashSet::new()),
            }),
        }
    }

    pub async fn start(&self, token: String) {
        let mut task = self.inner.task.lock().await;
        if task.is_some() {
            return;
        }
        *task = Some(tokio::spawn(run_gateway(Arc::clone(&self.inner), token)));
    }

    pub async fn set_channel(&self, channel_id: Option<String>, guild_id: Option<String>) {
        *self.inner.open_channel.lock().await = channel_id.clone();
        *self.inner.open_guild.lock().await = guild_id.clone();
        if let (Some(guild_id), Some(channel_id)) = (guild_id, channel_id) {
            let _ = self
                .inner
                .outbound
                .send(lazy_request(&guild_id, &channel_id));
        }
    }

    pub async fn set_status(&self, presence: Presence) {
        *self.inner.status.lock().await = presence;
        self.send_presence().await;
    }

    pub async fn set_activity(&self, activity: Option<Value>) {
        *self.inner.activity.lock().await = activity;
        self.send_presence().await;
    }

    async fn send_presence(&self) {
        send_presence(&self.inner).await;
    }

    pub async fn update_voice_state(
        &self,
        guild_id: &str,
        channel_id: Option<&str>,
        self_mute: bool,
        self_deaf: bool,
    ) {
        let request = serde_json::json!({
            "op": 4,
            "d": {
                "guild_id": guild_id,
                "channel_id": channel_id,
                "self_mute": self_mute,
                "self_deaf": self_deaf,
                "self_video": false
            }
        });
        let _ = self
            .inner
            .outbound
            .send(WsMessage::Text(request.to_string().into()));
    }

    /// Starts a Go Live stream in the voice channel this account is in.
    pub async fn create_stream(&self, guild_id: Option<&str>, channel_id: &str) {
        let request = serde_json::json!({
            "op": 18,
            "d": {
                "type": if guild_id.is_some() { "guild" } else { "call" },
                "guild_id": guild_id,
                "channel_id": channel_id,
                "preferred_region": null,
            }
        });
        let _ = self
            .inner
            .outbound
            .send(WsMessage::Text(request.to_string().into()));
    }

    /// Ends this account's stream, or stops watching one.
    pub async fn delete_stream(&self, stream_key: &str) {
        let request = serde_json::json!({ "op": 19, "d": { "stream_key": stream_key } });
        let _ = self
            .inner
            .outbound
            .send(WsMessage::Text(request.to_string().into()));
    }

    /// Starts watching someone else's stream.
    pub async fn watch_stream(&self, stream_key: &str) {
        let request = serde_json::json!({ "op": 20, "d": { "stream_key": stream_key } });
        let _ = self
            .inner
            .outbound
            .send(WsMessage::Text(request.to_string().into()));
    }

    /// Pauses or resumes a stream's delivery.
    pub async fn pause_stream(&self, stream_key: &str, paused: bool) {
        let request = serde_json::json!({
            "op": 22,
            "d": { "stream_key": stream_key, "paused": paused }
        });
        let _ = self
            .inner
            .outbound
            .send(WsMessage::Text(request.to_string().into()));
    }

    pub async fn request_members(&self, guild_id: &str, user_ids: &[String], presences: bool) {
        let mut d = serde_json::json!({
            "guild_id": guild_id,
            "presences": presences
        });
        if user_ids.is_empty() {
            d["query"] = "".into();
            d["limit"] = 0.into();
        } else {
            d["user_ids"] = serde_json::Value::Array(
                user_ids
                    .iter()
                    .map(|id| serde_json::Value::String(id.clone()))
                    .collect(),
            );
        }
        let request = serde_json::json!({ "op": 8, "d": d });
        let _ = self
            .inner
            .outbound
            .send(WsMessage::Text(request.to_string().into()));
    }

    pub async fn request_member_list(&self, guild_id: &str, channel_ids: &[String]) {
        if channel_ids.is_empty() {
            return;
        }
        let channels: serde_json::Map<String, Value> = channel_ids
            .iter()
            .map(|c| (c.clone(), serde_json::json!([[0, 99]])))
            .collect();
        let request = serde_json::json!({
            "op": 14,
            "d": {
                "guild_id": guild_id,
                "channels": channels,
                "activities": false,
                "typing": true
            }
        });
        let _ = self
            .inner
            .outbound
            .send(WsMessage::Text(request.to_string().into()));
    }

    pub async fn stop(&self) {
        let mut task = self.inner.task.lock().await;
        if let Some(task) = task.take() {
            task.abort();
        }
        *self.inner.open_channel.lock().await = None;
        *self.inner.open_guild.lock().await = None;
    }
}

fn lazy_request(guild_id: &str, channel_id: &str) -> WsMessage {
    let request = serde_json::json!({
        "op": 14,
        "d": {
            "guild_id": guild_id,
            "channels": { channel_id: [[0, 99]] },
            "activities": false,
            "typing": true
        }
    });
    WsMessage::Text(request.to_string().into())
}

const SUBSCRIPTION_INTERVAL: Duration = Duration::from_millis(75);

fn parse_guild_channels(data: &Value) -> Vec<String> {
    data.get("channels")
        .and_then(|channels| channels.as_array())
        .map(|channels| {
            channels
                .iter()
                .filter(|channel| {
                    matches!(
                        channel.get("type").and_then(|t| t.as_i64()),
                        Some(0) | Some(5)
                    )
                })
                .filter_map(|channel| {
                    channel
                        .get("id")
                        .and_then(|id| id.as_str())
                        .map(String::from)
                })
                .collect()
        })
        .unwrap_or_default()
}

fn subscription_request(guild_id: &str, channel_ids: &[String]) -> WsMessage {
    let channels: serde_json::Map<String, Value> = channel_ids
        .iter()
        .map(|channel_id| (channel_id.clone(), serde_json::json!([[0, 99]])))
        .collect();
    let request = serde_json::json!({
        "op": 14,
        "d": {
            "guild_id": guild_id,
            "channels": channels,
            "activities": false,
            "typing": true
        }
    });
    WsMessage::Text(request.to_string().into())
}

async fn subscribe_guild(inner: &GatewayInner, guild_id: &str) {
    if inner.subscribed_guilds.lock().await.contains(guild_id) {
        return;
    }
    let channel_ids = inner
        .guild_channels
        .lock()
        .await
        .get(guild_id)
        .cloned()
        .unwrap_or_default();
    if channel_ids.is_empty() {
        return;
    }
    if inner
        .outbound
        .send(subscription_request(guild_id, &channel_ids))
        .is_err()
    {
        return;
    }
    inner
        .subscribed_guilds
        .lock()
        .await
        .insert(guild_id.to_string());
}

async fn subscribe_all_known_guilds(inner: Arc<GatewayInner>) {
    let guild_ids: Vec<String> = inner.guild_channels.lock().await.keys().cloned().collect();
    for guild_id in guild_ids {
        subscribe_guild(&inner, &guild_id).await;
        tokio::time::sleep(SUBSCRIPTION_INTERVAL).await;
    }
}

async fn send_presence(inner: &GatewayInner) {
    let presence = *inner.status.lock().await;
    let activity = inner.activity.lock().await.clone();
    let status = match presence {
        Presence::Online => "online",
        Presence::Idle => "idle",
        Presence::Dnd => "dnd",
        Presence::Offline => "offline",
        Presence::Invisible => "invisible",
    };
    let activities: Vec<Value> = activity.into_iter().collect();
    let request = serde_json::json!({
        "op": 3,
        "d": {
            "status": status,
            "since": 0,
            "activities": activities,
            "afk": false
        }
    });
    let _ = inner
        .outbound
        .send(WsMessage::Text(request.to_string().into()));
}

async fn run_gateway(inner: Arc<GatewayInner>, token: String) {
    let mut outbound_rx = inner.outbound_rx.lock().await.take();
    let mut backoff = RECONNECT_DELAY;
    while let ConnectionOutcome::Reconnect | ConnectionOutcome::Retry =
        run_connection(Arc::clone(&inner), &token, outbound_rx.as_mut()).await
    {
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn run_connection(
    inner: Arc<GatewayInner>,
    token: &str,
    mut outbound_rx: Option<&mut tokio::sync::mpsc::UnboundedReceiver<WsMessage>>,
) -> ConnectionOutcome {
    let mut request = ClientRequestBuilder::new(
        GATEWAY_URL
            .parse::<Uri>()
            .expect("gateway URL is static and valid"),
    )
    .with_header("User-Agent", official_ua())
    .with_header("X-Super-Properties", super_properties());
    if let Some(fingerprint) = current_fingerprint() {
        request = request.with_header("X-Fingerprint", fingerprint);
    }
    let (ws, _resp) =
        match tokio::time::timeout(Duration::from_secs(15), connect_async(request)).await {
            Ok(Ok(connected)) => connected,
            Ok(Err(error)) => {
                eprintln!("[gateway] connect failed: {error:?}, will retry");
                return ConnectionOutcome::Retry;
            }
            Err(_) => {
                eprintln!("[gateway] connect timed out, will retry");
                return ConnectionOutcome::Retry;
            }
        };
    let (sink, stream) = ws.split();

    let sink = Arc::new(AsyncMutex::new(sink));
    let last_seq = Arc::new(AsyncMutex::new(None));
    let last_ack = Arc::new(AtomicU64::new(now_ms()));

    let (heartbeat_interval, mut stream) = match await_hello(stream).await {
        Ok(pair) => pair,
        Err(outcome) => return outcome,
    };

    let identify = serde_json::json!({
        "op": 2,
        "d": {
            "token": token,
            "intents": INTENTS,
            "capabilities": 509,
            "compress": false,
            "guild_subscriptions": true,
            "properties": client_fingerprint(),
            "client_state": {
                "guild_hashes": {},
                "highest_last_message_id": "0",
                "read_state_version": 0,
                "user_guild_settings_version": -1,
                "user_settings_version": -1
            },
            "presence": { "status": "online", "since": 0, "activities": [], "afk": false }
        }
    });
    if sink
        .lock()
        .await
        .send(WsMessage::Text(identify.to_string().into()))
        .await
        .is_err()
    {
        return ConnectionOutcome::Retry;
    }

    spawn_heartbeat(
        Arc::clone(&sink),
        Arc::clone(&last_seq),
        Arc::clone(&last_ack),
        heartbeat_interval,
    );

    loop {
        let next = if let Some(rx) = outbound_rx.as_mut() {
            tokio::select! {
                out = rx.recv() => match out {
                    Some(message) => {
                        let _ = sink.lock().await.send(message).await;
                        continue;
                    }
                    None => return ConnectionOutcome::Reconnect,
                },
                next = tokio::time::timeout(Duration::from_secs(90), stream.next()) => {
                    match next {
                        Err(_) => return ConnectionOutcome::Reconnect,
                        Ok(None) => return ConnectionOutcome::Reconnect,
                        Ok(Some(Err(_))) => {
                            return ConnectionOutcome::Reconnect
                        }
                        Ok(Some(Ok(message))) => message,
                    }
                }
            }
        } else {
            match tokio::time::timeout(Duration::from_secs(90), stream.next()).await {
                Err(_) => return ConnectionOutcome::Reconnect,
                Ok(None) => return ConnectionOutcome::Reconnect,
                Ok(Some(Err(_))) => return ConnectionOutcome::Reconnect,
                Ok(Some(Ok(message))) => message,
            }
        };
        match next {
            WsMessage::Text(text) => {
                let data: Value = match serde_json::from_str(text.as_str()) {
                    Ok(value) => value,
                    Err(_) => continue,
                };
                match data.get("op").and_then(|op| op.as_i64()) {
                    Some(0) => {
                        if let Some(sequence) = data.get("s").and_then(|s| s.as_u64()) {
                            *last_seq.lock().await = Some(sequence);
                        }
                        match data.get("t").and_then(|t| t.as_str()) {
                            Some("READY") => {
                                let ready = data.get("d").unwrap_or(&Value::Null);
                                if let Some(user_id) = ready
                                    .get("user")
                                    .and_then(|user| user.get("id"))
                                    .and_then(|id| id.as_str())
                                {
                                    *inner.state.user_id.lock().unwrap() =
                                        Some(user_id.to_string());
                                }
                                record_merged_members(&inner, ready);
                                record_supplemental_voice_states(&inner, ready);
                                record_user_summaries(&inner, ready);
                                request_voice_member_lists(&inner, ready);
                                if let Some(encoded) =
                                    ready.get("user_settings_proto").and_then(|v| v.as_str())
                                {
                                    emit_guild_folders(&inner, encoded, "READY");
                                }
                                let presences = parse_ready_presences(ready);
                                if !presences.is_empty() {
                                    record_presences(&inner, &presences);
                                    inner.sink.emit(GatewayEvent::PresenceInit(presences));
                                }
                                resubscribe_open_channel(&inner, &sink).await;
                                send_presence(&inner).await;
                                inner.subscribed_guilds.lock().await.clear();
                                let subscribe_inner = Arc::clone(&inner);
                                tokio::spawn(async move {
                                    subscribe_all_known_guilds(subscribe_inner).await;
                                });
                            }
                            Some("READY_SUPPLEMENTAL") => {
                                let supplemental = data.get("d").unwrap_or(&Value::Null);
                                record_merged_members(&inner, supplemental);
                                record_supplemental_voice_states(&inner, supplemental);
                                record_user_summaries(&inner, supplemental);
                                request_voice_member_lists(&inner, supplemental);
                                let presences = parse_ready_presences(supplemental);
                                if !presences.is_empty() {
                                    record_presences(&inner, &presences);
                                    inner.sink.emit(GatewayEvent::PresenceInit(presences));
                                }
                                let guild_presences = parse_guild_presences(supplemental);
                                if !guild_presences.is_empty() {
                                    record_presences(&inner, &guild_presences);
                                    inner.sink.emit(GatewayEvent::PresenceInit(guild_presences));
                                }
                            }
                            Some("USER_SETTINGS_PROTO_UPDATE") => {
                                handle_user_settings_proto_update(
                                    &inner,
                                    data.get("d").unwrap_or(&Value::Null),
                                );
                            }
                            Some("GUILD_CREATE") => {
                                handle_guild_create(&inner, data.get("d").unwrap_or(&Value::Null))
                                    .await;
                            }
                            Some("GUILD_MEMBER_LIST_UPDATE") => {
                                handle_member_list_update(
                                    &inner,
                                    data.get("d").unwrap_or(&Value::Null),
                                )
                                .await;
                            }
                            Some("GUILD_MEMBERS_CHUNK") => {
                                handle_guild_members_chunk(
                                    &inner,
                                    data.get("d").unwrap_or(&Value::Null),
                                )
                                .await;
                            }
                            Some("MESSAGE_CREATE") => {
                                handle_message_create(
                                    &inner,
                                    data.get("d").unwrap_or(&Value::Null),
                                )
                                .await;
                            }
                            Some("PRESENCE_UPDATE") => {
                                handle_presence_update(
                                    &inner,
                                    data.get("d").unwrap_or(&Value::Null),
                                )
                                .await;
                            }
                            Some("VOICE_STATE_UPDATE") => {
                                handle_voice_state_update(
                                    &inner,
                                    data.get("d").unwrap_or(&Value::Null),
                                );
                            }
                            Some("VOICE_SERVER_UPDATE") => {
                                if let Some(payload) =
                                    parse_voice_server_update(data.get("d").unwrap_or(&Value::Null))
                                {
                                    inner.sink.emit(GatewayEvent::VoiceServerUpdate(payload));
                                }
                            }
                            Some("STREAM_CREATE") => {
                                if let Some(payload) =
                                    parse_stream_create(data.get("d").unwrap_or(&Value::Null))
                                {
                                    inner.sink.emit(GatewayEvent::StreamCreate(payload));
                                }
                            }
                            Some("STREAM_UPDATE") => {
                                if let Some(payload) =
                                    parse_stream_update(data.get("d").unwrap_or(&Value::Null))
                                {
                                    inner.sink.emit(GatewayEvent::StreamUpdate(payload));
                                }
                            }
                            Some("STREAM_DELETE") => {
                                if let Some(payload) =
                                    parse_stream_delete(data.get("d").unwrap_or(&Value::Null))
                                {
                                    inner.sink.emit(GatewayEvent::StreamDelete(payload));
                                }
                            }
                            Some("STREAM_SERVER_UPDATE") => {
                                if let Some(payload) = parse_stream_server_update(
                                    data.get("d").unwrap_or(&Value::Null),
                                ) {
                                    inner.sink.emit(GatewayEvent::StreamServerUpdate(payload));
                                }
                            }
                            Some("ACTIVITY_JOIN") => {
                                inner.sink.emit(GatewayEvent::ActivityJoin(
                                    data.get("d").cloned().unwrap_or(Value::Null),
                                ));
                            }
                            Some("ACTIVITY_JOIN_REQUEST") => {
                                inner.sink.emit(GatewayEvent::ActivityJoinRequest(
                                    data.get("d").cloned().unwrap_or(Value::Null),
                                ));
                            }
                            Some("ACTIVITY_SPECTATE") => {
                                inner.sink.emit(GatewayEvent::ActivitySpectate(
                                    data.get("d").cloned().unwrap_or(Value::Null),
                                ));
                            }
                            Some("ACTIVITY_INVITE") => {
                                inner.sink.emit(GatewayEvent::ActivityInvite(
                                    data.get("d").cloned().unwrap_or(Value::Null),
                                ));
                            }
                            Some("MESSAGE_UPDATE") => {
                                handle_message_update(
                                    &inner,
                                    data.get("d").unwrap_or(&Value::Null),
                                )
                                .await;
                            }
                            Some("MESSAGE_DELETE") => {
                                handle_message_delete(
                                    &inner,
                                    data.get("d").unwrap_or(&Value::Null),
                                )
                                .await;
                            }
                            Some("MESSAGE_DELETE_BULK") => {
                                handle_message_delete_bulk(
                                    &inner,
                                    data.get("d").unwrap_or(&Value::Null),
                                )
                                .await;
                            }
                            Some("CHANNEL_CREATE") => {
                                handle_channel_create(
                                    &inner,
                                    data.get("d").unwrap_or(&Value::Null),
                                )
                                .await;
                            }
                            Some("CHANNEL_DELETE") => {
                                handle_channel_delete(
                                    &inner,
                                    data.get("d").unwrap_or(&Value::Null),
                                )
                                .await;
                            }
                            _ => {}
                        }
                    }
                    Some(7) => return ConnectionOutcome::Reconnect, // RECONNECT
                    Some(9) => {
                        eprintln!("[gateway] invalid session, will re-identify");
                        return ConnectionOutcome::Reconnect;
                    }
                    Some(11) => {
                        last_ack.store(now_ms(), Ordering::Relaxed);
                    }
                    _ => {}
                }
            }
            WsMessage::Close(frame) => {
                let code: u16 = frame.map(|f| f.code.into()).unwrap_or(1006);
                if code == 4004 {
                    return ConnectionOutcome::Fatal;
                }
                return ConnectionOutcome::Reconnect;
            }
            WsMessage::Ping(payload) => {
                let _ = sink.lock().await.send(WsMessage::Pong(payload)).await;
            }
            _ => {}
        }
    }
}

async fn resubscribe_open_channel(
    inner: &GatewayInner,
    sink: &AsyncMutex<SplitSink<WsStream, WsMessage>>,
) {
    let open_channel = inner.open_channel.lock().await.clone();
    let open_guild = inner.open_guild.lock().await.clone();
    if let (Some(guild_id), Some(channel_id)) = (open_guild, open_channel) {
        let _ = sink
            .lock()
            .await
            .send(lazy_request(&guild_id, &channel_id))
            .await;
    }
}

fn record_supplemental_voice_states(inner: &GatewayInner, data: &Value) {
    let Some(guilds) = data.get("guilds").and_then(|g| g.as_array()) else {
        return;
    };
    let state = &inner.state;
    let mut map = state.voice_channels.write().unwrap();
    let mut streams = state.voice_streams.write().unwrap();
    for guild in guilds {
        let Some(guild_id) = guild.get("id").and_then(|v| v.as_str()) else {
            continue;
        };
        let Some(states) = guild.get("voice_states").and_then(|v| v.as_array()) else {
            continue;
        };
        let voice: HashMap<String, String> = states
            .iter()
            .filter_map(|entry| {
                let user_id = entry.get("user_id").and_then(|v| v.as_str())?;
                let channel_id = entry.get("channel_id").and_then(|v| v.as_str())?;
                Some((user_id.to_string(), channel_id.to_string()))
            })
            .collect();
        let live: HashMap<String, bool> = states
            .iter()
            .filter(|entry| {
                entry
                    .get("self_stream")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                    && entry.get("channel_id").and_then(Value::as_str).is_some()
            })
            .filter_map(|entry| {
                let user_id = entry.get("user_id").and_then(Value::as_str)?;
                Some((user_id.to_string(), true))
            })
            .collect();
        if !voice.is_empty() {
            map.insert(guild_id.to_string(), voice);
        }
        if live.is_empty() {
            streams.remove(guild_id);
        } else {
            streams.insert(guild_id.to_string(), live);
        }
    }
}

fn request_voice_member_lists(inner: &GatewayInner, data: &Value) {
    let Some(guilds) = data.get("guilds").and_then(|g| g.as_array()) else {
        return;
    };
    for guild in guilds {
        let Some(guild_id) = guild.get("id").and_then(|v| v.as_str()) else {
            continue;
        };
        let Some(states) = guild.get("voice_states").and_then(|v| v.as_array()) else {
            continue;
        };
        let mut channel_ids: Vec<String> = Vec::new();
        for entry in states {
            let Some(channel_id) = entry.get("channel_id").and_then(|v| v.as_str()) else {
                continue;
            };
            if !channel_ids.iter().any(|c| c == channel_id) {
                channel_ids.push(channel_id.to_string());
            }
        }
        if channel_ids.is_empty() {
            continue;
        }
        let channels: serde_json::Map<String, Value> = channel_ids
            .iter()
            .map(|c| (c.clone(), serde_json::json!([[0, 99]])))
            .collect();
        let request = serde_json::json!({
            "op": 14,
            "d": {
                "guild_id": guild_id,
                "channels": channels,
                "activities": false,
                "typing": true
            }
        });
        let _ = inner
            .outbound
            .send(WsMessage::Text(request.to_string().into()));
    }
}

fn parse_guild_presences(data: &Value) -> Vec<PresenceUpdatePayload> {
    data.get("merged_presences")
        .and_then(|m| m.get("guilds"))
        .and_then(|g| g.as_array())
        .map(|guilds| {
            guilds
                .iter()
                .flat_map(|g| g.as_array().into_iter().flatten())
                .filter_map(parse_presence_update)
                .collect()
        })
        .unwrap_or_default()
}

async fn await_hello(
    mut stream: SplitStream<WsStream>,
) -> Result<(Duration, SplitStream<WsStream>), ConnectionOutcome> {
    loop {
        let next = match stream.next().await {
            Some(Ok(message)) => message,
            Some(Err(_)) | None => return Err(ConnectionOutcome::Retry),
        };
        if let WsMessage::Text(text) = next {
            let data: Value = match serde_json::from_str(text.as_str()) {
                Ok(value) => value,
                Err(_) => continue,
            };
            if data.get("op").and_then(|op| op.as_i64()) == Some(10) {
                let heartbeat_ms = data
                    .get("d")
                    .and_then(|d| d.get("heartbeat_interval"))
                    .and_then(|i| i.as_u64());
                let interval =
                    Duration::from_millis(heartbeat_ms.filter(|ms| *ms > 0).unwrap_or(41_250));
                return Ok((interval, stream));
            }
        }
    }
}

fn spawn_heartbeat(
    sink: Arc<AsyncMutex<SplitSink<WsStream, WsMessage>>>,
    last_seq: Arc<AsyncMutex<Option<u64>>>,
    last_ack: Arc<AtomicU64>,
    interval: Duration,
) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.tick().await;
        loop {
            ticker.tick().await;
            let stale = now_ms().saturating_sub(last_ack.load(Ordering::Relaxed))
                > 2 * interval.as_millis() as u64;
            if stale {
                let _ = sink.lock().await.send(WsMessage::Close(None)).await;
                break;
            }
            let seq = *last_seq.lock().await;
            let payload = serde_json::json!({ "op": 1, "d": seq });
            if sink
                .lock()
                .await
                .send(WsMessage::Text(payload.to_string().into()))
                .await
                .is_err()
            {
                break;
            }
        }
    });
}

fn parse_member_id(member: &Value) -> Option<String> {
    member
        .get("user_id")
        .and_then(|v| v.as_str())
        .map(String::from)
        .or_else(|| {
            member
                .get("user")
                .and_then(|u| u.get("id"))
                .and_then(|v| v.as_str())
                .map(String::from)
        })
}

fn parse_member_ids(data: &Value) -> HashSet<String> {
    data.get("members")
        .and_then(|m| m.as_array())
        .map(|arr| arr.iter().filter_map(parse_member_id).collect())
        .unwrap_or_default()
}

fn parse_member_roles(member: &Value) -> Vec<String> {
    member
        .get("roles")
        .and_then(|r| r.as_array())
        .map(|roles| {
            roles
                .iter()
                .filter_map(|role| role.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

fn record_member_roles<'a, I>(inner: &GatewayInner, guild_id: &str, members: I)
where
    I: IntoIterator<Item = &'a Value>,
{
    let state = &inner.state;
    let mut roles = state.roles.write().unwrap();
    let guild_roles = roles.entry(guild_id.to_string()).or_default();
    for member in members {
        let Some(id) = parse_member_id(member) else {
            continue;
        };
        let member_roles = parse_member_roles(member);
        if !member_roles.is_empty() {
            guild_roles.insert(id, member_roles);
        }
    }
}

fn parse_member_summary(member: &Value) -> Option<MemberSummary> {
    let user = member.get("user")?;
    parse_user_summary(user)
}

fn parse_user_summary(user: &Value) -> Option<MemberSummary> {
    let id = user.get("id").and_then(|v| v.as_str())?.to_string();
    let username = user.get("username").and_then(|v| v.as_str())?;
    if username.is_empty() {
        return None;
    }
    let global_name = user.get("global_name").and_then(|v| v.as_str());
    let name = match global_name {
        Some(global) if !global.is_empty() => global.to_string(),
        _ => username.to_string(),
    };
    let avatar = user.get("avatar").and_then(|v| v.as_str());
    let avatar_url = avatar_url(&id, avatar);
    Some(MemberSummary {
        id,
        name,
        avatar_url,
    })
}

fn parse_user_summaries(data: &Value) -> HashMap<String, MemberSummary> {
    data.get("users")
        .and_then(|u| u.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(parse_user_summary)
                .map(|summary| (summary.id.clone(), summary))
                .collect()
        })
        .unwrap_or_default()
}

fn record_user_summaries(inner: &GatewayInner, data: &Value) {
    let users = parse_user_summaries(data);
    if users.is_empty() {
        return;
    }
    inner.state.users.write().unwrap().extend(users);
}

fn parse_member_summaries(data: &Value) -> HashMap<String, MemberSummary> {
    data.get("members")
        .and_then(|m| m.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(parse_member_summary)
                .map(|summary| (summary.id.clone(), summary))
                .collect()
        })
        .unwrap_or_default()
}

fn record_merged_members(inner: &GatewayInner, data: &Value) {
    let Some(entries) = data.get("merged_members").and_then(|m| m.as_array()) else {
        return;
    };
    let state = &inner.state;
    let mut map = state.members.write().unwrap();
    for entry in entries {
        let Some(guild_id) = entry.get("guild_id").and_then(|v| v.as_str()) else {
            continue;
        };
        let ids = parse_member_ids(entry);
        if ids.is_empty() {
            continue;
        }
        map.entry(guild_id.to_string()).or_default().extend(ids);
        if let Some(members) = entry.get("members").and_then(|m| m.as_array()) {
            record_member_roles(inner, guild_id, members);
        }
    }
}

async fn handle_guild_create(inner: &GatewayInner, data: &Value) {
    let Some(guild_id) = data.get("id").and_then(|v| v.as_str()) else {
        return;
    };
    let channels = parse_guild_channels(data);
    if !channels.is_empty() {
        inner
            .guild_channels
            .lock()
            .await
            .insert(guild_id.to_string(), channels);
        inner.subscribed_guilds.lock().await.remove(guild_id);
        subscribe_guild(inner, guild_id).await;
    }
    let app = inner;
    let member_ids = parse_member_ids(data);
    let summaries = parse_member_summaries(data);
    let voice = parse_voice_states(data);
    let presences: Vec<PresenceUpdatePayload> = data
        .get("presences")
        .and_then(|p| p.as_array())
        .map(|arr| arr.iter().filter_map(parse_presence_update).collect())
        .unwrap_or_default();
    if !voice.is_empty() {
        inner
            .state
            .voice_channels
            .write()
            .unwrap()
            .insert(guild_id.to_string(), voice);
    }
    if !presences.is_empty() {
        record_presences(app, &presences);
        inner.sink.emit(GatewayEvent::PresenceInit(presences));
    }
    if member_ids.is_empty() && summaries.is_empty() {
        return;
    }
    if let Some(members) = data.get("members").and_then(|m| m.as_array()) {
        record_member_roles(app, guild_id, members);
    }
    let state = &inner.state;
    state
        .members
        .write()
        .unwrap()
        .insert(guild_id.to_string(), member_ids);
    if !summaries.is_empty() {
        state
            .summaries
            .write()
            .unwrap()
            .insert(guild_id.to_string(), summaries);
    }
}

fn parse_voice_states(data: &Value) -> HashMap<String, String> {
    data.get("voice_states")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|entry| {
                    let user_id = entry.get("user_id").and_then(|v| v.as_str())?;
                    let channel_id = entry.get("channel_id").and_then(|v| v.as_str())?;
                    Some((user_id.to_string(), channel_id.to_string()))
                })
                .collect()
        })
        .unwrap_or_default()
}

fn parse_voice_state_update(data: &Value) -> Option<VoiceStateUpdatePayload> {
    let guild_id = data.get("guild_id").and_then(|v| v.as_str())?;
    let user_id = data.get("user_id").and_then(|v| v.as_str())?;
    Some(VoiceStateUpdatePayload {
        guild_id: guild_id.to_string(),
        user_id: user_id.to_string(),
        channel_id: data
            .get("channel_id")
            .and_then(|v| v.as_str())
            .map(String::from),
        previous_channel_id: None,
        session_id: data
            .get("session_id")
            .and_then(|v| v.as_str())
            .map(String::from),
        self_mute: data
            .get("self_mute")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        self_deaf: data
            .get("self_deaf")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        self_stream: data
            .get("self_stream")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    })
}

fn parse_voice_server_update(data: &Value) -> Option<VoiceServerUpdatePayload> {
    Some(VoiceServerUpdatePayload {
        guild_id: data.get("guild_id")?.as_str()?.to_string(),
        token: data.get("token")?.as_str()?.to_string(),
        endpoint: data.get("endpoint")?.as_str()?.to_string(),
    })
}

fn parse_string_array(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

fn parse_stream_create(data: &Value) -> Option<StreamCreatePayload> {
    Some(StreamCreatePayload {
        stream_key: data.get("stream_key")?.as_str()?.to_string(),
        rtc_server_id: data
            .get("rtc_server_id")
            .and_then(Value::as_str)
            .map(String::from),
        viewer_ids: parse_string_array(data.get("viewer_ids")),
    })
}

fn parse_stream_update(data: &Value) -> Option<StreamUpdatePayload> {
    Some(StreamUpdatePayload {
        stream_key: data.get("stream_key")?.as_str()?.to_string(),
        viewer_ids: parse_string_array(data.get("viewer_ids")),
    })
}

fn parse_stream_delete(data: &Value) -> Option<StreamDeletePayload> {
    Some(StreamDeletePayload {
        stream_key: data.get("stream_key")?.as_str()?.to_string(),
        unavailable: data
            .get("unavailable")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    })
}

fn parse_stream_server_update(data: &Value) -> Option<StreamServerUpdatePayload> {
    Some(StreamServerUpdatePayload {
        stream_key: data.get("stream_key")?.as_str()?.to_string(),
        token: data.get("token")?.as_str()?.to_string(),
        endpoint: data.get("endpoint")?.as_str()?.to_string(),
    })
}

fn handle_voice_state_update(inner: &GatewayInner, data: &Value) {
    let Some(mut payload) = parse_voice_state_update(data) else {
        return;
    };
    let state = &inner.state;
    payload.previous_channel_id = state
        .voice_channels
        .read()
        .unwrap()
        .get(&payload.guild_id)
        .and_then(|guild| guild.get(&payload.user_id))
        .cloned();
    {
        let mut channels = state.voice_channels.write().unwrap();
        let guild = channels.entry(payload.guild_id.clone()).or_default();
        match &payload.channel_id {
            Some(channel_id) => {
                guild.insert(payload.user_id.clone(), channel_id.clone());
            }
            None => {
                guild.remove(&payload.user_id);
            }
        }
    }
    {
        let mut streams = state.voice_streams.write().unwrap();
        let guild = streams.entry(payload.guild_id.clone()).or_default();
        if payload.channel_id.is_some() && payload.self_stream {
            guild.insert(payload.user_id.clone(), true);
        } else {
            guild.remove(&payload.user_id);
        }
    }
    emit_members_ready(inner, &payload.guild_id);
    inner.sink.emit(GatewayEvent::VoiceStateUpdate(payload));
}

fn parse_presence_update(data: &Value) -> Option<PresenceUpdatePayload> {
    let user_id = data
        .get("user")
        .and_then(|u| u.get("id"))
        .and_then(|v| v.as_str())
        .or_else(|| data.get("user_id").and_then(|v| v.as_str()))?;
    let status = data.get("status").and_then(|v| v.as_str());
    Some(PresenceUpdatePayload {
        user_id: user_id.to_string(),
        presence: presence_from_status(status),
    })
}

fn parse_ready_presences(data: &Value) -> Vec<PresenceUpdatePayload> {
    let candidates = [
        data.get("presences"),
        data.get("ready_supplemental")
            .and_then(|r| r.get("presences")),
        data.get("ready_supplemental")
            .and_then(|r| r.get("merged_presences"))
            .and_then(|m| m.get("friends")),
        data.get("merged_presences").and_then(|m| m.get("friends")),
    ];
    for candidate in candidates.into_iter().flatten() {
        if let Some(arr) = candidate.as_array() {
            let parsed: Vec<PresenceUpdatePayload> =
                arr.iter().filter_map(parse_presence_update).collect();
            if !parsed.is_empty() {
                return parsed;
            }
        }
    }
    Vec::new()
}

async fn handle_message_create(inner: &GatewayInner, data: &Value) {
    let message = fonn_http::parse_message(data);
    let open = inner.open_channel.lock().await.clone();
    if open.as_deref() == Some(message.channel_id.as_str()) {
        let payload = MessageCreatePayload {
            channel_id: message.channel_id.clone(),
            message,
        };
        inner.sink.emit(GatewayEvent::MessageCreate(payload));
        return;
    }
    let user_id = inner.state.user_id.lock().unwrap().clone();
    let Some(user_id) = user_id else {
        return;
    };
    let my_roles = data
        .get("guild_id")
        .and_then(|id| id.as_str())
        .map(|guild_id| {
            inner
                .state
                .roles
                .read()
                .unwrap()
                .get(guild_id)
                .and_then(|members| members.get(&user_id))
                .cloned()
                .unwrap_or_default()
        })
        .unwrap_or_default();
    if let Some(event) = build_notification_event(data, &message, &user_id, &my_roles) {
        inner.sink.emit(GatewayEvent::Notification(event));
    }
}

fn build_notification_event(
    data: &Value,
    message: &Message,
    user_id: &str,
    my_roles: &[String],
) -> Option<NotificationEvent> {
    if message.kind != MessageKind::Default || message.author.id == user_id {
        return None;
    }
    let mentions_me = data
        .get("mentions")
        .and_then(|mentions| mentions.as_array())
        .map(|mentions| {
            mentions
                .iter()
                .any(|mention| mention.get("id").and_then(|id| id.as_str()) == Some(user_id))
        })
        .unwrap_or(false);
    let mentions_everyone = data
        .get("mention_everyone")
        .and_then(|value| value.as_bool())
        .unwrap_or(false);
    let mentions_my_role = data
        .get("mention_roles")
        .and_then(|roles| roles.as_array())
        .map(|roles| {
            roles.iter().any(|role| {
                role.as_str()
                    .map(|role_id| my_roles.iter().any(|held| held == role_id))
                    .unwrap_or(false)
            })
        })
        .unwrap_or(false);
    let referenced_me = data
        .get("referenced_message")
        .and_then(|referenced| referenced.get("author"))
        .and_then(|author| author.get("id"))
        .and_then(|id| id.as_str())
        == Some(user_id);
    let is_reply = data.get("type").and_then(|value| value.as_i64()) == Some(19);
    Some(NotificationEvent {
        channel_id: message.channel_id.clone(),
        guild_id: data
            .get("guild_id")
            .and_then(|id| id.as_str())
            .map(String::from),
        message_id: message.id.clone(),
        author_name: message.author.name.clone(),
        content: message.content.clone(),
        mentions_me,
        mentions_everyone,
        mentions_my_role,
        replies_to_me: referenced_me || (is_reply && mentions_me),
        kind: message.kind,
    })
}

async fn handle_channel_create(inner: &GatewayInner, data: &Value) {
    let Some(channel_id) = data.get("id").and_then(|id| id.as_str()) else {
        return;
    };
    let Some(guild_id) = data.get("guild_id").and_then(|id| id.as_str()) else {
        return;
    };
    if !matches!(
        data.get("type").and_then(|value| value.as_i64()),
        Some(0) | Some(5)
    ) {
        return;
    }
    {
        let mut channels = inner.guild_channels.lock().await;
        let entry = channels.entry(guild_id.to_string()).or_default();
        if entry.iter().any(|id| id == channel_id) {
            return;
        }
        entry.push(channel_id.to_string());
    }
    inner.subscribed_guilds.lock().await.remove(guild_id);
    subscribe_guild(inner, guild_id).await;
}

async fn handle_channel_delete(inner: &GatewayInner, data: &Value) {
    let Some(channel_id) = data.get("id").and_then(|id| id.as_str()) else {
        return;
    };
    let Some(guild_id) = data.get("guild_id").and_then(|id| id.as_str()) else {
        return;
    };
    let mut channels = inner.guild_channels.lock().await;
    if let Some(entry) = channels.get_mut(guild_id) {
        entry.retain(|id| id != channel_id);
    }
}

async fn handle_message_update(inner: &GatewayInner, data: &Value) {
    // Partial payloads (pins, embeds, reaction metadata) carry no content;
    // only emit when the text actually changed so the view never blanks.
    if data.get("content").and_then(|v| v.as_str()).is_none() {
        return;
    }
    let message = fonn_http::parse_message(data);
    let open = inner.open_channel.lock().await.clone();
    if open.as_deref() == Some(message.channel_id.as_str()) {
        let payload = MessageCreatePayload {
            channel_id: message.channel_id.clone(),
            message,
        };
        inner.sink.emit(GatewayEvent::MessageUpdate(payload));
    }
}

async fn handle_message_delete(inner: &GatewayInner, data: &Value) {
    let channel_id = data
        .get("channel_id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let id = data
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let open = inner.open_channel.lock().await.clone();
    if open.as_deref() == Some(channel_id.as_str()) {
        let payload = MessageDeletePayload { channel_id, id };
        inner.sink.emit(GatewayEvent::MessageDelete(payload));
    }
}

async fn handle_message_delete_bulk(inner: &GatewayInner, data: &Value) {
    let channel_id = data
        .get("channel_id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let ids: Vec<String> = data
        .get("ids")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|i| i.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let open = inner.open_channel.lock().await.clone();
    if open.as_deref() == Some(channel_id.as_str()) {
        let payload = MessageDeleteBulkPayload { channel_id, ids };
        inner.sink.emit(GatewayEvent::MessageDeleteBulk(payload));
    }
}

fn merge_presences(map: &mut HashMap<String, Presence>, presences: &[PresenceUpdatePayload]) {
    for entry in presences {
        map.insert(entry.user_id.clone(), entry.presence);
    }
}

fn record_presences(inner: &GatewayInner, presences: &[PresenceUpdatePayload]) {
    let state = &inner.state;
    let mut map = state.presences.write().unwrap();
    merge_presences(&mut map, presences);
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn parse_chunk_presences(data: &Value) -> Vec<PresenceUpdatePayload> {
    let mut out = Vec::new();
    if let Some(arr) = data.get("presences").and_then(|p| p.as_array()) {
        out.extend(arr.iter().filter_map(parse_presence_update));
    }
    if let Some(members) = data.get("members").and_then(|m| m.as_array()) {
        for member in members {
            let user_id = member
                .get("user")
                .and_then(|u| u.get("id"))
                .and_then(|v| v.as_str());
            let status = member
                .get("presence")
                .and_then(|p| p.get("status"))
                .and_then(|s| s.as_str());
            if let (Some(user_id), Some(status)) = (user_id, status) {
                out.push(PresenceUpdatePayload {
                    user_id: user_id.to_string(),
                    presence: presence_from_status(Some(status)),
                });
            }
        }
    }
    out
}

async fn handle_guild_members_chunk(inner: &GatewayInner, data: &Value) {
    let presences = parse_chunk_presences(data);
    if !presences.is_empty() {
        record_presences(inner, &presences);
        inner.sink.emit(GatewayEvent::PresenceInit(presences));
    }
    record_user_summaries(inner, data);
    let Some(guild_id) = data.get("guild_id").and_then(|v| v.as_str()) else {
        return;
    };
    let member_ids = parse_member_ids(data);
    let summaries = parse_member_summaries(data);
    if member_ids.is_empty() && summaries.is_empty() {
        return;
    }
    if let Some(members) = data.get("members").and_then(|m| m.as_array()) {
        record_member_roles(inner, guild_id, members);
    }
    let state = &inner.state;
    state
        .members
        .write()
        .unwrap()
        .entry(guild_id.to_string())
        .or_default()
        .extend(member_ids);
    if !summaries.is_empty() {
        state
            .summaries
            .write()
            .unwrap()
            .entry(guild_id.to_string())
            .or_default()
            .extend(summaries);
    }
    emit_members_ready(inner, guild_id);
}

fn member_list_items(op: &Value) -> Vec<&Value> {
    match op.get("op").and_then(|o| o.as_str()) {
        Some("SYNC") => op
            .get("items")
            .and_then(|i| i.as_array())
            .map(|arr| arr.iter().collect())
            .unwrap_or_default(),
        Some("UPDATE") | Some("INSERT") => {
            op.get("item").map(|item| vec![item]).unwrap_or_default()
        }
        _ => Vec::new(),
    }
}

fn parse_member_list_presences(data: &Value) -> Vec<PresenceUpdatePayload> {
    let mut out = Vec::new();
    let Some(ops) = data.get("ops").and_then(|o| o.as_array()) else {
        return out;
    };
    for op in ops {
        for item in member_list_items(op) {
            let Some(member) = item.get("member") else {
                continue;
            };
            let user_id = member
                .get("user")
                .and_then(|u| u.get("id"))
                .and_then(|v| v.as_str())
                .or_else(|| member.get("user_id").and_then(|v| v.as_str()));
            let status = member
                .get("presence")
                .and_then(|p| p.get("status"))
                .and_then(|s| s.as_str());
            if let (Some(user_id), Some(status)) = (user_id, status) {
                out.push(PresenceUpdatePayload {
                    user_id: user_id.to_string(),
                    presence: presence_from_status(Some(status)),
                });
            }
        }
    }
    out
}

fn parse_member_list_summaries(data: &Value) -> Option<(String, HashMap<String, MemberSummary>)> {
    let guild_id = data.get("guild_id").and_then(|v| v.as_str())?.to_string();
    let ops = data.get("ops").and_then(|o| o.as_array())?;
    let mut summaries = HashMap::new();
    for op in ops {
        for item in member_list_items(op) {
            let Some(member) = item.get("member") else {
                continue;
            };
            if let Some(summary) = parse_member_summary(member) {
                summaries.insert(summary.id.clone(), summary);
            }
        }
    }
    if summaries.is_empty() {
        None
    } else {
        Some((guild_id, summaries))
    }
}

async fn handle_member_list_update(inner: &GatewayInner, data: &Value) {
    let presences = parse_member_list_presences(data);
    if !presences.is_empty() {
        record_presences(inner, &presences);
        inner.sink.emit(GatewayEvent::PresenceInit(presences));
    }
    record_user_summaries(inner, data);
    if let Some(guild_id) = data.get("guild_id").and_then(|v| v.as_str()) {
        if let Some(ops) = data.get("ops").and_then(|o| o.as_array()) {
            let members: Vec<&Value> = ops
                .iter()
                .flat_map(member_list_items)
                .filter_map(|item| item.get("member"))
                .collect();
            record_member_roles(inner, guild_id, members);
        }
    }
    if let Some((guild_id, summaries)) = parse_member_list_summaries(data) {
        inner
            .state
            .summaries
            .write()
            .unwrap()
            .entry(guild_id.clone())
            .or_default()
            .extend(summaries);
        emit_members_ready(inner, &guild_id);
    }
}

async fn handle_presence_update(inner: &GatewayInner, data: &Value) {
    if let Some(payload) = parse_presence_update(data) {
        record_presences(inner, std::slice::from_ref(&payload));
        inner.sink.emit(GatewayEvent::PresenceUpdate(payload));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn activity_is_sent_with_status_and_preserved_on_status_change() {
        let gateway = Gateway::new(Arc::new(NullEventSink), Arc::new(GatewayState::new()));
        let mut outbound = gateway.inner.outbound_rx.lock().await.take().unwrap();

        gateway
            .set_activity(Some(serde_json::json!({ "name": "Test App" })))
            .await;
        let message = outbound.recv().await.unwrap();
        let WsMessage::Text(text) = message else {
            panic!("expected a text frame");
        };
        let payload: Value = serde_json::from_str(text.as_ref()).unwrap();
        assert_eq!(payload["op"], 3);
        assert_eq!(payload["d"]["status"], "online");
        assert_eq!(payload["d"]["activities"][0]["name"], "Test App");

        gateway.set_status(Presence::Idle).await;
        let message = outbound.recv().await.unwrap();
        let WsMessage::Text(text) = message else {
            panic!("expected a text frame");
        };
        let payload: Value = serde_json::from_str(text.as_ref()).unwrap();
        assert_eq!(payload["d"]["status"], "idle");
        assert_eq!(payload["d"]["activities"][0]["name"], "Test App");
    }

    #[test]
    fn parse_presence_update_maps_known_statuses() {
        for (status, expected) in [
            ("online", Presence::Online),
            ("idle", Presence::Idle),
            ("dnd", Presence::Dnd),
            ("offline", Presence::Offline),
        ] {
            let value = serde_json::json!({ "user": { "id": "123" }, "status": status });
            let payload = parse_presence_update(&value).unwrap();
            assert_eq!(payload.user_id, "123");
            assert_eq!(payload.presence, expected);
        }
    }

    #[test]
    fn parse_presence_update_maps_unknown_and_missing_status_to_offline() {
        for value in [
            serde_json::json!({ "user": { "id": "1" }, "status": "invisible" }),
            serde_json::json!({ "user": { "id": "2" } }),
        ] {
            let payload = parse_presence_update(&value).unwrap();
            assert_eq!(payload.presence, Presence::Offline);
        }
    }

    #[test]
    fn parse_presence_update_ignores_payload_without_user() {
        assert!(parse_presence_update(&serde_json::json!({ "status": "online" })).is_none());
    }

    #[test]
    fn parse_presence_update_reads_flat_user_id() {
        let value = serde_json::json!({ "user_id": "42", "status": "online" });
        let payload = parse_presence_update(&value).unwrap();
        assert_eq!(payload.user_id, "42");
        assert_eq!(payload.presence, Presence::Online);
    }

    #[test]
    fn parse_ready_presences_reads_ready_supplemental() {
        let data = serde_json::json!({
            "session_id": "abc",
            "ready_supplemental": {
                "presences": [
                    { "user": { "id": "1" }, "status": "online" },
                    { "user": { "id": "2" }, "status": "idle" }
                ]
            }
        });
        let presences = parse_ready_presences(&data);
        assert_eq!(presences.len(), 2);
        assert_eq!(presences[0].user_id, "1");
        assert_eq!(presences[0].presence, Presence::Online);
        assert_eq!(presences[1].presence, Presence::Idle);
    }

    #[test]
    fn parse_ready_presences_reads_merged_presences_friends() {
        let data = serde_json::json!({
            "session_id": "abc",
            "ready_supplemental": {
                "merged_presences": {
                    "guilds": [],
                    "friends": [ { "user": { "id": "3" }, "status": "dnd" } ]
                }
            }
        });
        let presences = parse_ready_presences(&data);
        assert_eq!(presences.len(), 1);
        assert_eq!(presences[0].user_id, "3");
        assert_eq!(presences[0].presence, Presence::Dnd);
    }

    #[test]
    fn parse_ready_presences_reads_top_level_merged_presences_friends() {
        let data = serde_json::json!({
            "merged_presences": {
                "friends": [
                    {
                        "activities": [],
                        "client_status": { "desktop": "online" },
                        "status": "online",
                        "user_id": "163073552352935937"
                    }
                ],
                "guilds": []
            }
        });
        let presences = parse_ready_presences(&data);
        assert_eq!(presences.len(), 1);
        assert_eq!(presences[0].user_id, "163073552352935937");
        assert_eq!(presences[0].presence, Presence::Online);
    }

    #[test]
    fn parse_ready_presences_falls_back_to_top_level_presences() {
        let data = serde_json::json!({
            "session_id": "abc",
            "presences": [ { "user": { "id": "4" }, "status": "offline" } ]
        });
        let presences = parse_ready_presences(&data);
        assert_eq!(presences.len(), 1);
        assert_eq!(presences[0].presence, Presence::Offline);
    }

    #[test]
    fn parse_ready_presences_empty_when_absent() {
        let data = serde_json::json!({ "session_id": "abc" });
        assert!(parse_ready_presences(&data).is_empty());
    }

    fn payload(user_id: &str, presence: Presence) -> PresenceUpdatePayload {
        PresenceUpdatePayload {
            user_id: user_id.to_string(),
            presence,
        }
    }

    #[test]
    fn merge_presences_inserts_each_user() {
        let mut map = HashMap::new();
        merge_presences(
            &mut map,
            &[payload("1", Presence::Online), payload("2", Presence::Idle)],
        );
        assert_eq!(map.len(), 2);
        assert_eq!(map.get("1"), Some(&Presence::Online));
        assert_eq!(map.get("2"), Some(&Presence::Idle));
    }

    #[test]
    fn merge_presences_later_entries_overwrite() {
        let mut map = HashMap::new();
        merge_presences(&mut map, &[payload("1", Presence::Online)]);
        merge_presences(&mut map, &[payload("1", Presence::Offline)]);
        assert_eq!(map.get("1"), Some(&Presence::Offline));
    }

    #[test]
    fn merge_presences_keeps_unrelated_entries() {
        let mut map = HashMap::new();
        merge_presences(&mut map, &[payload("1", Presence::Online)]);
        merge_presences(&mut map, &[payload("2", Presence::Dnd)]);
        assert_eq!(map.len(), 2);
        assert_eq!(map.get("1"), Some(&Presence::Online));
        assert_eq!(map.get("2"), Some(&Presence::Dnd));
    }

    #[test]
    fn parse_member_list_presences_reads_sync_items() {
        let data = serde_json::json!({
            "ops": [
                {
                    "op": "SYNC",
                    "items": [
                        { "member": { "user": { "id": "10" }, "presence": { "status": "online" } } },
                        { "member": { "user": { "id": "11" }, "presence": { "status": "idle" } } },
                        { "placeholder": true }
                    ]
                }
            ]
        });
        let presences = parse_member_list_presences(&data);
        assert_eq!(presences.len(), 2);
        assert_eq!(presences[0].user_id, "10");
        assert_eq!(presences[0].presence, Presence::Online);
        assert_eq!(presences[1].user_id, "11");
        assert_eq!(presences[1].presence, Presence::Idle);
    }

    #[test]
    fn parse_member_list_presences_reads_update_and_insert_items() {
        let data = serde_json::json!({
            "ops": [
                { "op": "UPDATE", "item": { "member": { "user": { "id": "1" }, "presence": { "status": "online" } } } },
                { "op": "INSERT", "item": { "member": { "user": { "id": "2" }, "presence": { "status": "idle" } } } },
                { "op": "DELETE", "index": 0 }
            ]
        });
        let presences = parse_member_list_presences(&data);
        assert_eq!(presences.len(), 2);
        assert_eq!(presences[0].user_id, "1");
        assert_eq!(presences[1].presence, Presence::Idle);
    }

    #[test]
    fn parse_member_list_summaries_reads_sync_and_update() {
        let data = serde_json::json!({
            "guild_id": "42",
            "ops": [
                { "op": "SYNC", "items": [{ "member": { "user": { "id": "1", "username": "a" } } }] },
                { "op": "UPDATE", "item": { "member": { "user": { "id": "2", "username": "b", "avatar": "abc" } } } }
            ]
        });
        let (guild_id, summaries) = parse_member_list_summaries(&data).unwrap();
        assert_eq!(guild_id, "42");
        assert_eq!(summaries.len(), 2);
        assert!(summaries.contains_key("1"));
        assert!(summaries.contains_key("2"));
    }

    #[test]
    fn parse_member_list_summaries_none_when_absent() {
        assert!(parse_member_list_summaries(&serde_json::json!({})).is_none());
        assert!(
            parse_member_list_summaries(&serde_json::json!({ "guild_id": "42", "ops": [] }))
                .is_none()
        );
    }

    #[test]
    fn parse_member_list_presences_empty_when_absent() {
        assert!(parse_member_list_presences(&serde_json::json!({})).is_empty());
    }

    #[test]
    fn parse_member_list_presences_skips_members_without_status() {
        let data = serde_json::json!({
            "ops": [
                {
                    "op": "SYNC",
                    "items": [
                        { "member": { "user": { "id": "1" } } },
                        { "member": { "user": { "id": "2" }, "presence": { "status": "dnd" } } }
                    ]
                }
            ]
        });
        let presences = parse_member_list_presences(&data);
        assert_eq!(presences.len(), 1);
        assert_eq!(presences[0].user_id, "2");
        assert_eq!(presences[0].presence, Presence::Dnd);
    }

    #[test]
    fn parse_chunk_presences_reads_presences_array() {
        let data = serde_json::json!({
            "guild_id": "1",
            "presences": [
                { "user": { "id": "20" }, "status": "online" },
                { "user": { "id": "21" }, "status": "offline" }
            ]
        });
        let presences = parse_chunk_presences(&data);
        assert_eq!(presences.len(), 2);
        assert_eq!(presences[0].user_id, "20");
        assert_eq!(presences[0].presence, Presence::Online);
        assert_eq!(presences[1].presence, Presence::Offline);
    }

    #[test]
    fn parse_chunk_presences_reads_member_presence_fallback() {
        let data = serde_json::json!({
            "guild_id": "1",
            "members": [
                { "user": { "id": "30" }, "presence": { "status": "online" } },
                { "user": { "id": "31" } }
            ]
        });
        let presences = parse_chunk_presences(&data);
        assert_eq!(presences.len(), 1);
        assert_eq!(presences[0].user_id, "30");
        assert_eq!(presences[0].presence, Presence::Online);
    }

    #[test]
    fn parse_chunk_presences_empty_when_absent() {
        assert!(parse_chunk_presences(&serde_json::json!({})).is_empty());
    }

    #[test]
    fn parse_member_ids_extracts_user_ids() {
        let data = serde_json::json!({
            "id": "42",
            "members": [
                { "user": { "id": "1", "username": "a" }, "roles": [] },
                { "user": { "id": "2", "username": "b" }, "roles": [] }
            ]
        });
        let ids = parse_member_ids(&data);
        assert_eq!(ids.len(), 2);
        assert!(ids.contains("1"));
        assert!(ids.contains("2"));
    }

    #[test]
    fn parse_member_ids_skips_members_without_user() {
        let data = serde_json::json!({
            "id": "42",
            "members": [
                { "user": { "id": "1" } },
                { "roles": [] },
                { "user": { "id": "3" } }
            ]
        });
        let ids = parse_member_ids(&data);
        assert_eq!(ids.len(), 2);
        assert!(ids.contains("1"));
        assert!(ids.contains("3"));
    }

    #[test]
    fn parse_member_ids_empty_when_absent() {
        assert!(parse_member_ids(&serde_json::json!({ "id": "42" })).is_empty());
    }

    #[test]
    fn parse_member_ids_empty_for_large_guild_without_members() {
        let data = serde_json::json!({ "id": "42", "members": [] });
        assert!(parse_member_ids(&data).is_empty());
    }

    #[test]
    fn parse_member_ids_reads_members_chunk_payload() {
        let data = serde_json::json!({
            "guild_id": "42",
            "presences": [],
            "members": [{ "user": { "id": "1" } }, { "user": { "id": "2" } }]
        });
        let ids = parse_member_ids(&data);
        assert_eq!(ids.len(), 2);
        assert!(ids.contains("1"));
        assert!(ids.contains("2"));
    }

    #[test]
    fn parse_member_ids_reads_deduped_user_id_field() {
        let data = serde_json::json!({
            "guild_id": "42",
            "members": [
                { "user_id": "1", "roles": [] },
                { "user_id": "2", "roles": [] }
            ]
        });
        let ids = parse_member_ids(&data);
        assert_eq!(ids.len(), 2);
        assert!(ids.contains("1"));
        assert!(ids.contains("2"));
    }

    #[test]
    fn parse_member_id_prefers_user_id_over_user_object() {
        let member = serde_json::json!({ "user_id": "9", "user": { "id": "8" } });
        assert_eq!(parse_member_id(&member).as_deref(), Some("9"));
    }

    #[test]
    fn parse_member_id_none_without_any_id() {
        assert!(parse_member_id(&serde_json::json!({ "roles": [] })).is_none());
    }

    #[test]
    fn parse_member_roles_reads_role_ids() {
        let member = serde_json::json!({ "user_id": "1", "roles": ["10", "11"] });
        assert_eq!(
            parse_member_roles(&member),
            vec!["10".to_string(), "11".to_string()]
        );
    }

    #[test]
    fn parse_member_roles_empty_when_absent() {
        assert!(parse_member_roles(&serde_json::json!({ "user_id": "1" })).is_empty());
    }

    #[test]
    fn parse_member_summary_reads_full_user_object() {
        let member = serde_json::json!({
            "user": { "id": "7", "username": "coolguy", "global_name": "Cool Guy", "avatar": "d4e5f6" },
            "roles": []
        });
        let summary = parse_member_summary(&member).unwrap();
        assert_eq!(summary.id, "7");
        assert_eq!(summary.name, "Cool Guy");
        assert_eq!(
            summary.avatar_url.as_deref(),
            Some("https://cdn.discordapp.com/avatars/7/d4e5f6.png?size=64")
        );
    }

    #[test]
    fn parse_member_summary_falls_back_to_username() {
        for user in [
            serde_json::json!({ "id": "7", "username": "coolguy", "global_name": null, "avatar": "d4e5f6" }),
            serde_json::json!({ "id": "7", "username": "coolguy", "global_name": "", "avatar": "d4e5f6" }),
            serde_json::json!({ "id": "7", "username": "coolguy", "avatar": "d4e5f6" }),
        ] {
            let member = serde_json::json!({ "user": user });
            let summary = parse_member_summary(&member).unwrap();
            assert_eq!(summary.name, "coolguy");
        }
    }

    #[test]
    fn parse_member_summary_without_avatar_has_no_url() {
        let member =
            serde_json::json!({ "user": { "id": "7", "username": "coolguy", "avatar": null } });
        let summary = parse_member_summary(&member).unwrap();
        assert_eq!(summary.name, "coolguy");
        assert_eq!(summary.avatar_url, None);
    }

    #[test]
    fn parse_member_summary_none_without_user_object() {
        assert!(parse_member_summary(&serde_json::json!({ "roles": [] })).is_none());
    }

    #[test]
    fn parse_member_summary_none_without_username() {
        for user in [
            serde_json::json!({ "id": "7" }),
            serde_json::json!({ "id": "7", "username": "" }),
        ] {
            let member = serde_json::json!({ "user": user });
            assert!(parse_member_summary(&member).is_none());
        }
    }

    #[test]
    fn parse_member_summaries_keys_by_user_id() {
        let data = serde_json::json!({
            "members": [
                { "user": { "id": "1", "username": "a" } },
                { "user": { "id": "2", "username": "b", "avatar": "abc" } },
                { "user_id": "3" }
            ]
        });
        let summaries = parse_member_summaries(&data);
        assert_eq!(summaries.len(), 2);
        assert!(summaries.contains_key("1"));
        assert!(summaries.contains_key("2"));
    }

    #[test]
    fn parse_member_summaries_empty_when_absent() {
        assert!(parse_member_summaries(&serde_json::json!({ "id": "42" })).is_empty());
    }

    #[test]
    fn parse_user_summary_reads_deduped_user_object() {
        let user = serde_json::json!({ "id": "7", "username": "coolguy", "global_name": "Cool Guy", "avatar": "d4e5f6" });
        let summary = parse_user_summary(&user).unwrap();
        assert_eq!(summary.id, "7");
        assert_eq!(summary.name, "Cool Guy");
        assert_eq!(
            summary.avatar_url.as_deref(),
            Some("https://cdn.discordapp.com/avatars/7/d4e5f6.png?size=64")
        );
    }

    #[test]
    fn parse_user_summary_falls_back_to_username() {
        let user = serde_json::json!({ "id": "7", "username": "coolguy", "global_name": "", "avatar": "d4e5f6" });
        let summary = parse_user_summary(&user).unwrap();
        assert_eq!(summary.name, "coolguy");
    }

    #[test]
    fn parse_user_summary_none_without_username() {
        assert!(parse_user_summary(&serde_json::json!({ "id": "7" })).is_none());
    }

    #[test]
    fn parse_user_summaries_reads_users_array() {
        let data = serde_json::json!({
            "users": [
                { "id": "1", "username": "a" },
                { "id": "2", "username": "b" }
            ]
        });
        let users = parse_user_summaries(&data);
        assert_eq!(users.len(), 2);
        assert!(users.contains_key("1"));
        assert!(users.contains_key("2"));
    }

    #[test]
    fn parse_user_summaries_empty_when_absent() {
        assert!(parse_user_summaries(&serde_json::json!({})).is_empty());
    }

    #[test]
    fn parse_member_list_presences_reads_deduped_user_id() {
        let data = serde_json::json!({
            "guild_id": "42",
            "ops": [{
                "op": "SYNC",
                "items": [
                    { "member": { "user_id": "1", "presence": { "status": "online" } } }
                ]
            }]
        });
        let presences = parse_member_list_presences(&data);
        assert_eq!(presences.len(), 1);
        assert_eq!(presences[0].user_id, "1");
    }

    #[test]
    fn parse_voice_states_reads_connected_entries() {
        let data = serde_json::json!({
            "id": "42",
            "voice_states": [
                { "user_id": "1", "channel_id": "10" },
                { "user_id": "2", "channel_id": "11" }
            ]
        });
        let voice = parse_voice_states(&data);
        assert_eq!(voice.get("1").map(String::as_str), Some("10"));
        assert_eq!(voice.get("2").map(String::as_str), Some("11"));
    }

    #[test]
    fn parse_voice_states_skips_disconnected_entries() {
        let data = serde_json::json!({
            "id": "42",
            "voice_states": [
                { "user_id": "1", "channel_id": "10" },
                { "user_id": "2", "channel_id": null },
                { "user_id": "3" }
            ]
        });
        let voice = parse_voice_states(&data);
        assert_eq!(voice.len(), 1);
        assert!(voice.contains_key("1"));
    }

    #[test]
    fn parse_voice_states_empty_when_absent() {
        assert!(parse_voice_states(&serde_json::json!({ "id": "42" })).is_empty());
    }

    #[test]
    fn parse_voice_state_update_reads_join_and_leave() {
        let join = serde_json::json!({
            "guild_id": "42",
            "user_id": "1",
            "channel_id": "10",
            "session_id": "session"
        });
        let payload = parse_voice_state_update(&join).unwrap();
        assert_eq!(payload.guild_id, "42");
        assert_eq!(payload.user_id, "1");
        assert_eq!(payload.channel_id.as_deref(), Some("10"));
        assert_eq!(payload.session_id.as_deref(), Some("session"));
        let leave = serde_json::json!({ "guild_id": "42", "user_id": "1", "channel_id": null });
        let payload = parse_voice_state_update(&leave).unwrap();
        assert_eq!(payload.channel_id, None);
    }

    #[test]
    fn parse_voice_server_update_reads_token_and_endpoint() {
        let data = serde_json::json!({
            "guild_id": "42",
            "token": "voice-token",
            "endpoint": "wss://voice.example"
        });
        let payload = parse_voice_server_update(&data).unwrap();
        assert_eq!(payload.guild_id, "42");
        assert_eq!(payload.token, "voice-token");
        assert_eq!(payload.endpoint, "wss://voice.example");
    }

    #[test]
    fn parse_voice_state_update_none_without_user() {
        assert!(parse_voice_state_update(&serde_json::json!({ "guild_id": "42" })).is_none());
    }

    #[test]
    fn parse_voice_state_update_reads_self_stream() {
        let data = serde_json::json!({
            "guild_id": "42",
            "user_id": "7",
            "channel_id": "9",
            "self_stream": true
        });
        let payload = parse_voice_state_update(&data).unwrap();
        assert!(payload.self_stream);
    }

    #[test]
    fn parse_stream_events_read_keys_and_viewers() {
        let create = parse_stream_create(&serde_json::json!({
            "stream_key": "guild:1:2:3",
            "rtc_server_id": "55",
            "viewer_ids": ["4", "5"]
        }))
        .unwrap();
        assert_eq!(create.stream_key, "guild:1:2:3");
        assert_eq!(create.rtc_server_id.as_deref(), Some("55"));
        assert_eq!(create.viewer_ids, vec!["4", "5"]);

        let update = parse_stream_update(&serde_json::json!({
            "stream_key": "guild:1:2:3",
            "viewer_ids": ["6"]
        }))
        .unwrap();
        assert_eq!(update.viewer_ids, vec!["6"]);

        let deleted = parse_stream_delete(&serde_json::json!({
            "stream_key": "guild:1:2:3",
            "unavailable": true
        }))
        .unwrap();
        assert!(deleted.unavailable);

        let server = parse_stream_server_update(&serde_json::json!({
            "stream_key": "guild:1:2:3",
            "token": "t",
            "endpoint": "e:443"
        }))
        .unwrap();
        assert_eq!(server.endpoint, "e:443");
    }

    #[test]
    fn parse_guild_presences_reads_merged_guild_arrays() {
        let data = serde_json::json!({
            "merged_presences": {
                "friends": [{ "user": { "id": "1" }, "status": "online" }],
                "guilds": [
                    [{ "user": { "id": "2" }, "status": "idle" }],
                    [{ "user": { "id": "3" }, "status": "dnd" }, { "user": { "id": "4" }, "status": "offline" }]
                ]
            }
        });
        let presences = parse_guild_presences(&data);
        assert_eq!(presences.len(), 3);
        assert_eq!(presences[0].user_id, "2");
        assert_eq!(presences[0].presence, Presence::Idle);
        assert_eq!(presences[2].user_id, "4");
    }

    #[test]
    fn parse_guild_presences_empty_when_absent() {
        assert!(parse_guild_presences(&serde_json::json!({})).is_empty());
    }

    #[test]
    fn record_merged_members_reads_supplemental_entries() {
        let data = serde_json::json!({
            "merged_members": [
                {
                    "guild_id": "42",
                    "members": [
                        { "user_id": "1", "roles": [] },
                        { "user_id": "2", "roles": [] }
                    ]
                },
                {
                    "guild_id": "43",
                    "members": [{ "user": { "id": "3" } }]
                },
                {
                    "guild_id": "44",
                    "members": []
                }
            ]
        });
        let ids42: HashSet<String> = data
            .get("merged_members")
            .and_then(|m| m.as_array())
            .and_then(|arr| arr.first())
            .map(parse_member_ids)
            .unwrap_or_default();
        assert_eq!(ids42.len(), 2);
        assert!(ids42.contains("1"));
        assert!(ids42.contains("2"));
        assert!(parse_member_ids(
            data.get("merged_members")
                .and_then(|m| m.as_array())
                .and_then(|arr| arr.get(2))
                .unwrap()
        )
        .is_empty());
    }

    #[test]
    fn parse_guild_channels_keeps_text_and_announcement_only() {
        let data = serde_json::json!({
            "channels": [
                { "id": "1", "type": 0 },
                { "id": "2", "type": 5 },
                { "id": "3", "type": 2 },
                { "id": "4", "type": 4 },
                { "id": "5", "type": 0 }
            ]
        });
        assert_eq!(parse_guild_channels(&data), vec!["1", "2", "5"]);
    }

    #[test]
    fn parse_guild_channels_empty_without_channels() {
        assert!(parse_guild_channels(&serde_json::json!({})).is_empty());
    }

    #[test]
    fn subscription_request_covers_every_channel_with_ranges() {
        let message = subscription_request("42", &["1".to_string(), "2".to_string()]);
        let WsMessage::Text(text) = message else {
            panic!("subscription must be a text frame");
        };
        let value: Value = serde_json::from_str(text.as_str()).unwrap();
        assert_eq!(value["op"], 14);
        assert_eq!(value["d"]["guild_id"], "42");
        assert_eq!(value["d"]["channels"]["1"], serde_json::json!([[0, 99]]));
        assert_eq!(value["d"]["channels"]["2"], serde_json::json!([[0, 99]]));
        assert_eq!(value["d"]["typing"], true);
        assert_eq!(value["d"]["activities"], false);
    }

    fn message_from(data: &Value) -> Message {
        fonn_http::parse_message(data)
    }

    #[test]
    fn notification_event_reports_a_direct_mention() {
        let data = serde_json::json!({
            "id": "10",
            "channel_id": "20",
            "guild_id": "30",
            "author": { "id": "40", "username": "sam" },
            "content": "hey <@me>",
            "mentions": [{ "id": "me" }]
        });
        let event = build_notification_event(&data, &message_from(&data), "me", &[]).unwrap();
        assert_eq!(event.channel_id, "20");
        assert_eq!(event.guild_id.as_deref(), Some("30"));
        assert!(event.mentions_me);
        assert!(!event.mentions_everyone);
        assert!(!event.mentions_my_role);
        assert!(!event.replies_to_me);
        assert_eq!(event.author_name, "sam");
    }

    #[test]
    fn notification_event_reports_everyone_and_a_held_role() {
        let data = serde_json::json!({
            "id": "10",
            "channel_id": "20",
            "guild_id": "30",
            "author": { "id": "40", "username": "sam" },
            "content": "@everyone",
            "mention_everyone": true,
            "mention_roles": ["50", "60"]
        });
        let event =
            build_notification_event(&data, &message_from(&data), "me", &["60".to_string()])
                .unwrap();
        assert!(event.mentions_everyone);
        assert!(event.mentions_my_role);
        assert!(!event.mentions_me);
    }

    #[test]
    fn notification_event_reports_a_role_mention_only_when_held() {
        let data = serde_json::json!({
            "id": "10",
            "channel_id": "20",
            "guild_id": "30",
            "author": { "id": "40", "username": "sam" },
            "content": "ping",
            "mention_roles": ["60"]
        });
        let event =
            build_notification_event(&data, &message_from(&data), "me", &["70".to_string()])
                .unwrap();
        assert!(!event.mentions_my_role);
    }

    #[test]
    fn notification_event_reports_a_reply_to_the_user() {
        let data = serde_json::json!({
            "id": "10",
            "channel_id": "20",
            "guild_id": "30",
            "type": 19,
            "author": { "id": "40", "username": "sam" },
            "content": "replying",
            "referenced_message": { "author": { "id": "me" } }
        });
        let event = build_notification_event(&data, &message_from(&data), "me", &[]).unwrap();
        assert!(event.replies_to_me);
    }

    #[test]
    fn notification_event_reports_a_reply_type_without_referenced_message() {
        let data = serde_json::json!({
            "id": "10",
            "channel_id": "20",
            "guild_id": "30",
            "type": 19,
            "author": { "id": "40", "username": "sam" },
            "content": "replying",
            "mentions": [{ "id": "me" }]
        });
        let event = build_notification_event(&data, &message_from(&data), "me", &[]).unwrap();
        assert!(event.replies_to_me);
    }

    #[test]
    fn notification_event_without_mentions_still_carries_flags() {
        let data = serde_json::json!({
            "id": "10",
            "channel_id": "20",
            "guild_id": "30",
            "author": { "id": "40", "username": "sam" },
            "content": "plain message"
        });
        let event = build_notification_event(&data, &message_from(&data), "me", &[]).unwrap();
        assert!(!event.mentions_me);
        assert!(!event.mentions_everyone);
        assert!(!event.mentions_my_role);
        assert!(!event.replies_to_me);
    }

    #[test]
    fn notification_event_is_none_for_own_messages() {
        let data = serde_json::json!({
            "id": "10",
            "channel_id": "20",
            "guild_id": "30",
            "author": { "id": "me", "username": "sam" },
            "content": "my message"
        });
        assert!(build_notification_event(&data, &message_from(&data), "me", &[]).is_none());
    }

    #[test]
    fn notification_event_is_none_for_system_messages() {
        let data = serde_json::json!({
            "id": "10",
            "channel_id": "20",
            "guild_id": "30",
            "type": 7,
            "author": { "id": "40", "username": "sam" },
            "content": ""
        });
        assert!(build_notification_event(&data, &message_from(&data), "me", &[]).is_none());
    }

    #[test]
    fn notification_event_marks_direct_messages_without_guild() {
        let data = serde_json::json!({
            "id": "10",
            "channel_id": "20",
            "author": { "id": "40", "username": "sam" },
            "content": "dm"
        });
        let event = build_notification_event(&data, &message_from(&data), "me", &[]).unwrap();
        assert!(event.guild_id.is_none());
    }
}

#[cfg(test)]
mod user_settings_tests {
    use super::*;
    use base64::{engine::general_purpose, Engine as _};

    #[test]
    fn extracts_preloaded_proto_when_present() {
        let data = serde_json::json!({
            "settings": { "type": 1, "proto": "abc" },
            "partial": true,
        });
        assert_eq!(preloaded_settings_proto(&data), Some("abc"));
    }

    #[test]
    fn missing_settings_or_proto_is_none() {
        assert_eq!(preloaded_settings_proto(&serde_json::json!({})), None);
        assert_eq!(
            preloaded_settings_proto(&serde_json::json!({ "settings": { "type": 1 } })),
            None
        );
        assert_eq!(
            preloaded_settings_proto(&serde_json::json!({ "settings": { "type": 1, "proto": 7 } })),
            None
        );
    }

    #[test]
    fn non_preloaded_type_is_ignored() {
        let data = serde_json::json!({ "settings": { "type": 2, "proto": "abc" } });
        assert_eq!(preloaded_settings_proto(&data), None);
    }

    #[test]
    fn partial_update_without_folders_decodes_to_none() {
        let encoded = general_purpose::STANDARD.encode(Vec::<u8>::new());
        assert_eq!(guild_folders_from_base64(&encoded).unwrap(), None);
    }

    #[test]
    fn invalid_proto_is_an_error() {
        assert!(guild_folders_from_base64("!!!").is_err());
    }
}
