use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use keyring::Entry;
use serde_json::{json, Value};
use tokio::sync::Mutex as AsyncMutex;

use fonn_auth::{
    login_with_password, poll_qr_login, start_qr_login, CaptchaSolution, LoginError,
    QrLoginSession, QrPollResult, QrSessionStore, SessionInfo,
};
use fonn_gateway::{Gateway, GatewayEvent, GatewayState};
use fonn_http::{
    clear_fingerprint, create_dm_channel, ensure_fingerprint, fetch_dm_channels, fetch_friends,
    fetch_messages, fetch_oauth_info, fetch_oauth_user, fetch_rpc_application, fetch_user,
    send_message,
};
use fonn_model::{
    ChannelKind, ChannelSummary, DmSummary, FriendSummary, HomeData, Message, Presence,
    ServerSummary,
};
use fonn_rpc::{
    RpcApplication, RpcApplicationInfo, RpcAuthentication, RpcChannel, RpcError, RpcEvent,
    RpcGuild, RpcHandle, RpcHost, RpcServer, RpcUser, RpcVoiceDevice, RpcVoiceIo, RpcVoiceSettings,
    RpcVoiceSettingsUpdate,
};
use fonn_store::Cache;
use fonn_stream::{
    ShareContext, ShareOptions, ShareSource, StreamEvent as FonnStreamEvent, StreamManager,
    StreamSignal, StreamUpdate, WatchContext,
};
pub use fonn_stream::{ShareOptions as StreamShareOptions, ShareSource as StreamSource};
pub use fonn_voice::VoiceDevices;
use fonn_voice::{VoiceConnectionInfo, VoiceEvent, VoiceManager};

const SESSION_ACCOUNT: &str = "discord-token";

/// Events emitted by the runtime. The Tauri adapter maps these back to the
/// legacy event names, and the engine serializes them for other frontends.
#[derive(Debug, Clone, serde::Serialize)]
pub enum RuntimeEvent {
    MessageCreate(fonn_gateway::MessageCreatePayload),
    MessageUpdate(fonn_gateway::MessageCreatePayload),
    MessageDelete(fonn_gateway::MessageDeletePayload),
    MessageDeleteBulk(fonn_gateway::MessageDeleteBulkPayload),
    PresenceInit(Vec<fonn_gateway::PresenceUpdatePayload>),
    PresenceUpdate(fonn_gateway::PresenceUpdatePayload),
    VoiceStateUpdate(fonn_gateway::VoiceStateUpdatePayload),
    VoiceServerUpdate(fonn_gateway::VoiceServerUpdatePayload),
    StreamCreate(fonn_gateway::StreamCreatePayload),
    StreamUpdate(fonn_gateway::StreamUpdatePayload),
    StreamDelete(fonn_gateway::StreamDeletePayload),
    StreamServerUpdate(fonn_gateway::StreamServerUpdatePayload),
    StreamShareStarted {
        stream_key: String,
        source: String,
        width: u32,
        height: u32,
        fps: u32,
    },
    StreamShareStopped {
        stream_key: String,
    },
    StreamViewers {
        stream_key: String,
        viewers: u32,
    },
    StreamWatchStarted {
        stream_key: String,
        user_id: String,
        codec: String,
    },
    StreamWatchStopped {
        stream_key: String,
    },
    StreamFrame {
        stream_key: String,
        user_id: String,
        width: u32,
        height: u32,
        fps: u32,
        jpeg_base64: String,
    },
    StreamError {
        stream_key: Option<String>,
        message: String,
    },
    VoiceConnected {
        guild_id: String,
        channel_id: String,
    },
    VoiceDisconnected {
        guild_id: String,
    },
    VoiceError {
        guild_id: String,
        message: String,
    },
    VoiceSelfState {
        guild_id: Option<String>,
        channel_id: Option<String>,
        muted: bool,
        deafened: bool,
    },
    VoiceMicLevel {
        level: f32,
        muted: bool,
        deafened: bool,
    },
    RpcStatus {
        enabled: bool,
        path: Option<String>,
        error: Option<String>,
    },
    RpcActivity {
        activity: Option<Value>,
    },
    MembersReady(fonn_gateway::MembersReadyPayload),
    GuildFoldersUpdated(Vec<fonn_http::GuildFolder>),
    ServersUpdated(Vec<ServerSummary>),
    Notification(fonn_gateway::NotificationEvent),
}

/// Where runtime events go.
pub trait EventSink: Send + Sync {
    fn emit(&self, event: RuntimeEvent);
}

/// Discards every event.
pub struct NullEventSink;

impl EventSink for NullEventSink {
    fn emit(&self, _event: RuntimeEvent) {}
}

pub struct RuntimeConfig {
    pub data_dir: PathBuf,
    pub session_service: String,
    pub event_sink: Arc<dyn EventSink>,
}

enum VoiceSignal {
    Join {
        guild_id: String,
        channel_id: String,
        user_id: String,
    },
    State(fonn_gateway::VoiceStateUpdatePayload),
    Server(fonn_gateway::VoiceServerUpdatePayload),
    Leave {
        guild_id: String,
    },
}

struct PendingVoice {
    guild_id: String,
    channel_id: String,
    user_id: String,
    session_id: Option<String>,
    token: Option<String>,
    endpoint: Option<String>,
}

#[derive(Debug, Clone, Default)]
struct VoiceSelfState {
    guild_id: Option<String>,
    channel_id: Option<String>,
    session_id: Option<String>,
    user_id: Option<String>,
    muted: bool,
    deafened: bool,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct RpcStatus {
    pub enabled: bool,
    pub path: Option<String>,
    pub error: Option<String>,
}

#[derive(Default)]
struct RpcActivities {
    next_sequence: u64,
    entries: HashMap<u64, (u64, Value)>,
}

impl RpcActivities {
    fn set(&mut self, connection: u64, activity: Option<Value>) -> Option<Value> {
        match activity {
            Some(activity) => {
                self.next_sequence += 1;
                self.entries
                    .insert(connection, (self.next_sequence, activity));
            }
            None => {
                self.entries.remove(&connection);
            }
        }
        self.active()
    }

    fn remove(&mut self, connection: u64) -> Option<Value> {
        self.entries.remove(&connection);
        self.active()
    }

    fn active(&self) -> Option<Value> {
        self.entries
            .values()
            .max_by_key(|(sequence, _)| *sequence)
            .map(|(_, activity)| activity.clone())
    }
}

struct Session {
    token: String,
    user_id: Option<String>,
}

struct RuntimeInner {
    config: RuntimeConfig,
    token_path: PathBuf,
    session: Mutex<Option<Session>>,
    qr_sessions: QrSessionStore,
    state: Arc<GatewayState>,
    gateway: AsyncMutex<Option<Arc<Gateway>>>,
    cache: Cache,
    folders_sync: AsyncMutex<()>,
    voice_tx: tokio::sync::mpsc::UnboundedSender<VoiceSignal>,
    voice: Arc<VoiceManager>,
    voice_state: Arc<Mutex<VoiceSelfState>>,
    runtime_sink: Arc<dyn EventSink>,
    sink: Arc<dyn fonn_gateway::EventSink>,
    store_sink: Arc<dyn fonn_store::EventSink>,
    rpc: AsyncMutex<Option<RpcHandle>>,
    rpc_status: Mutex<RpcStatus>,
    rpc_activities: Mutex<RpcActivities>,
    rpc_apps: Mutex<HashMap<String, RpcApplication>>,
    rpc_user: Mutex<Option<RpcUser>>,
    rpc_channels: Mutex<HashMap<String, (String, ChannelSummary)>>,
    rpc_events: tokio::sync::broadcast::Sender<RpcEvent>,
    streams: Arc<StreamManager>,
}

/// A single-account Discord session plus the state and gateway it owns.
pub struct Runtime {
    inner: Arc<RuntimeInner>,
}

impl Runtime {
    pub async fn new(config: RuntimeConfig) -> Result<Runtime, LoginError> {
        let cache = Cache::open(&config.data_dir.join("cache.db"))
            .await
            .map_err(|e| LoginError::Other(format!("cache open failed: {e}")))?;
        let state = Arc::new(GatewayState::new());
        let (rpc_events, _) = tokio::sync::broadcast::channel(512);
        let (voice_tx, voice_rx) = tokio::sync::mpsc::unbounded_channel();
        let voice = Arc::new(VoiceManager::new());
        let voice_state = Arc::new(Mutex::new(VoiceSelfState::default()));
        let runtime_sink = Arc::clone(&config.event_sink);
        let streams = Arc::new(StreamManager::new());
        {
            let voice_for_stream_audio = Arc::clone(&voice);
            streams.set_audio_sink(Arc::new(move |samples: &[i16]| {
                voice_for_stream_audio.play_stream_audio(samples);
            }));
        }
        let mut stream_events = streams.subscribe();
        let stream_sink = Arc::clone(&config.event_sink);
        tokio::spawn(async move {
            loop {
                match stream_events.recv().await {
                    Ok(event) => stream_sink.emit(stream_runtime_event(event)),
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(_) => break,
                }
            }
        });
        let events = Arc::new(RuntimeEventSink {
            sink: Arc::clone(&config.event_sink),
            voice_tx: voice_tx.clone(),
            state: Arc::clone(&state),
            rpc_events: rpc_events.clone(),
            streams: Arc::clone(&streams),
        });
        tokio::spawn(voice_task(
            voice_rx,
            Arc::clone(&voice),
            Arc::clone(&voice_state),
            rpc_events.clone(),
            Arc::clone(&config.event_sink),
        ));
        tokio::spawn(voice_level_task(
            Arc::clone(&voice),
            Arc::clone(&config.event_sink),
        ));
        tokio::spawn(voice_speaking_task(
            voice.subscribe(),
            Arc::clone(&voice_state),
            rpc_events.clone(),
        ));
        let token_path = config.data_dir.join("session.token");
        let runtime = Runtime {
            inner: Arc::new(RuntimeInner {
                config,
                token_path,
                session: Mutex::new(None),
                qr_sessions: QrSessionStore::default(),
                state,
                gateway: AsyncMutex::new(None),
                cache,
                folders_sync: AsyncMutex::new(()),
                voice_tx,
                voice,
                voice_state,
                runtime_sink,
                sink: events.clone(),
                store_sink: events,
                rpc: AsyncMutex::new(None),
                rpc_status: Mutex::new(RpcStatus::default()),
                rpc_activities: Mutex::new(RpcActivities::default()),
                rpc_apps: Mutex::new(HashMap::new()),
                rpc_user: Mutex::new(None),
                rpc_channels: Mutex::new(HashMap::new()),
                rpc_events,
                streams,
            }),
        };
        runtime.start_rpc().await;
        Ok(runtime)
    }

    pub fn state(&self) -> Arc<GatewayState> {
        Arc::clone(&self.inner.state)
    }

    pub fn cache(&self) -> &Cache {
        &self.inner.cache
    }

    pub fn folders_sync(&self) -> &AsyncMutex<()> {
        &self.inner.folders_sync
    }

    pub fn token(&self) -> Result<String, LoginError> {
        self.inner
            .session
            .lock()
            .unwrap()
            .as_ref()
            .map(|session| session.token.clone())
            .ok_or_else(|| LoginError::Other("not logged in".into()))
    }

    pub fn session_status(&self) -> bool {
        self.inner.session.lock().unwrap().is_some()
    }

    pub async fn restore(&self) -> bool {
        let Some(token) = load_token(&self.inner.config.session_service, &self.inner.token_path)
        else {
            return false;
        };
        self.adopt_token(&token).await;
        true
    }

    pub async fn login_with_password(
        &self,
        username: &str,
        password: &str,
        captcha: Option<CaptchaSolution>,
    ) -> Result<SessionInfo, LoginError> {
        let session = login_with_password(username, password, captcha).await?;
        save_token(
            &self.inner.config.session_service,
            &self.inner.token_path,
            &session.token,
        );
        self.adopt_token(&session.token).await;
        Ok(session)
    }

    pub async fn qr_start(&self) -> Result<QrLoginSession, LoginError> {
        start_qr_login(&self.inner.qr_sessions).await
    }

    pub async fn qr_poll(&self, session_id: &str) -> Result<QrPollResult, LoginError> {
        let result = poll_qr_login(&self.inner.qr_sessions, session_id).await?;
        if let QrPollResult::Success { token } = &result {
            save_token(
                &self.inner.config.session_service,
                &self.inner.token_path,
                token,
            );
            self.adopt_token(token).await;
        }
        Ok(result)
    }

    async fn adopt_token(&self, token: &str) {
        {
            let mut session = self.inner.session.lock().unwrap();
            *session = Some(Session {
                token: token.to_string(),
                user_id: None,
            });
        }
        ensure_fingerprint(token).await;
        start_gateway(&self.inner, token).await;
    }

    pub async fn logout(&self) {
        {
            let mut session = self.inner.session.lock().unwrap();
            *session = None;
        }
        delete_token(&self.inner.config.session_service, &self.inner.token_path);
        clear_fingerprint();
        self.inner.cache.clear().await;
        *self.inner.rpc_user.lock().unwrap() = None;
        self.inner.rpc_channels.lock().unwrap().clear();
        *self.inner.rpc_activities.lock().unwrap() = RpcActivities::default();
        self.publish_rpc_activity(None).await;
        if let Some(gateway) = self.inner.gateway.lock().await.take() {
            gateway.stop().await;
        }
    }

    pub async fn ensure_user_id(&self) -> Option<String> {
        if let Some(user_id) = self
            .inner
            .session
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|session| session.user_id.clone())
        {
            return Some(user_id);
        }
        let token = self.token().ok()?;
        match fetch_user(&token).await {
            Ok(user) => {
                if let Some(session) = self.inner.session.lock().unwrap().as_mut() {
                    session.user_id = Some(user.id.clone());
                }
                Some(user.id)
            }
            Err(_) => None,
        }
    }

    pub async fn home(&self) -> Result<HomeData, LoginError> {
        let token = self.token()?;
        ensure_fingerprint(&token).await;
        let user = fetch_user(&token).await?;
        let servers =
            fonn_store::get_servers(&self.inner.cache, &self.inner.store_sink, &token).await?;
        Ok(HomeData { user, servers })
    }

    pub async fn channels(&self, guild_id: &str) -> Result<Vec<ChannelSummary>, LoginError> {
        let token = self.token()?;
        ensure_fingerprint(&token).await;
        fonn_store::get_channels(&self.inner.cache, &token, guild_id).await
    }

    pub async fn messages(&self, channel_id: &str) -> Result<Vec<Message>, LoginError> {
        let token = self.token()?;
        ensure_fingerprint(&token).await;
        fetch_messages(&token, channel_id).await
    }

    pub async fn send_message(
        &self,
        channel_id: &str,
        content: &str,
    ) -> Result<Message, LoginError> {
        let token = self.token()?;
        ensure_fingerprint(&token).await;
        send_message(&token, channel_id, content).await
    }

    /// Raw REST escape hatch for endpoints without a dedicated runtime method.
    pub async fn rest_request(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<serde_json::Value, LoginError> {
        let token = self.token()?;
        ensure_fingerprint(&token).await;
        fonn_http::rest_request(&token, method, path, body).await
    }

    pub async fn friends(&self) -> Result<Vec<FriendSummary>, LoginError> {
        let token = self.token()?;
        ensure_fingerprint(&token).await;
        fetch_friends(&token).await
    }

    pub fn presences(&self) -> HashMap<String, Presence> {
        self.inner.state.presences.read().unwrap().clone()
    }

    pub async fn dm_channels(&self) -> Result<Vec<DmSummary>, LoginError> {
        let token = self.token()?;
        ensure_fingerprint(&token).await;
        fetch_dm_channels(&token).await
    }

    pub async fn create_dm(&self, recipient_id: &str) -> Result<DmSummary, LoginError> {
        let token = self.token()?;
        ensure_fingerprint(&token).await;
        create_dm_channel(&token, recipient_id).await
    }

    pub async fn set_status(&self, presence: Presence) {
        if let Some(gateway) = self.inner.gateway.lock().await.as_ref() {
            gateway.set_status(presence).await;
        }
    }

    pub async fn set_rpc_enabled(&self, enabled: bool) -> bool {
        if enabled {
            self.start_rpc().await
        } else {
            self.stop_rpc().await;
            true
        }
    }

    pub async fn start_rpc(&self) -> bool {
        let mut slot = self.inner.rpc.lock().await;
        if slot.is_some() {
            return true;
        }
        let host = Arc::new(RuntimeRpcHost {
            inner: Arc::clone(&self.inner),
        });
        match RpcServer::bind(host, self.inner.rpc_events.clone()).await {
            Ok(server) => {
                let path = server.path().to_string();
                eprintln!("[rpc] listening on {path}");
                let handle = server.spawn();
                *slot = Some(handle);
                drop(slot);
                self.publish_rpc_status(RpcStatus {
                    enabled: true,
                    path: Some(path),
                    error: None,
                });
                true
            }
            Err(error) => {
                eprintln!("[rpc] unavailable: {error}");
                drop(slot);
                self.publish_rpc_status(RpcStatus {
                    enabled: false,
                    path: None,
                    error: Some(error.to_string()),
                });
                false
            }
        }
    }

    pub async fn stop_rpc(&self) {
        if let Some(handle) = self.inner.rpc.lock().await.take() {
            handle.stop();
        }
        *self.inner.rpc_activities.lock().unwrap() = RpcActivities::default();
        self.publish_rpc_activity(None).await;
        self.publish_rpc_status(RpcStatus::default());
    }

    pub fn rpc_status(&self) -> RpcStatus {
        self.inner.rpc_status.lock().unwrap().clone()
    }

    pub fn rpc_activity(&self) -> Option<Value> {
        self.inner.rpc_activities.lock().unwrap().active()
    }

    fn publish_rpc_status(&self, status: RpcStatus) {
        *self.inner.rpc_status.lock().unwrap() = status.clone();
        self.inner.runtime_sink.emit(RuntimeEvent::RpcStatus {
            enabled: status.enabled,
            path: status.path,
            error: status.error,
        });
    }

    async fn publish_rpc_activity(&self, activity: Option<Value>) {
        publish_rpc_activity(&self.inner, activity).await;
    }

    pub async fn join_voice(&self, guild_id: &str, channel_id: &str) -> Result<(), String> {
        self.inner.streams.stop_all().await;
        let user_id = self
            .ensure_user_id()
            .await
            .ok_or_else(|| "not logged in".to_string())?;
        let gateway = self.inner.gateway.lock().await;
        let Some(gateway) = gateway.as_ref() else {
            eprintln!("[voice] cannot join {guild_id}/{channel_id}: gateway is not connected");
            return Err("gateway is not connected".to_string());
        };
        let (previous_guild, muted, deafened) = {
            let state = self.inner.voice_state.lock().unwrap();
            (state.guild_id.clone(), state.muted, state.deafened)
        };
        if let Some(previous_guild) = previous_guild {
            if previous_guild != guild_id {
                gateway
                    .update_voice_state(&previous_guild, None, muted || deafened, deafened)
                    .await;
            }
        }
        // If the gateway already has us in this channel (e.g. a previous
        // transport connect failed after Discord recorded the join), a
        // same-channel voice-state update is a no-op server-side: Discord
        // never re-sends the session/endpoint events the pending join waits
        // for, and reconnect stalls forever. Cycle out and back in to force
        // a fresh session.
        let already_in_channel = {
            let channels = self.inner.state.voice_channels.read().unwrap();
            channels
                .get(guild_id)
                .and_then(|guild| guild.get(&user_id))
                .map(|current| current == channel_id)
                .unwrap_or(false)
        };
        if already_in_channel {
            gateway
                .update_voice_state(guild_id, None, muted || deafened, deafened)
                .await;
        }
        let state = {
            let mut state = self.inner.voice_state.lock().unwrap();
            state.guild_id = Some(guild_id.to_string());
            state.channel_id = Some(channel_id.to_string());
            state.clone()
        };
        let _ = self.inner.voice_tx.send(VoiceSignal::Join {
            guild_id: guild_id.to_string(),
            channel_id: channel_id.to_string(),
            user_id,
        });
        eprintln!("[voice] joining {guild_id}/{channel_id}");
        gateway
            .update_voice_state(
                guild_id,
                Some(channel_id),
                state.muted || state.deafened,
                state.deafened,
            )
            .await;
        // Publish the requested connection immediately so frontends can show
        // the voice panel (and mute/deafen state) while the voice transport
        // is still connecting; a failed connect clears it again via
        // `clear_voice_state` in `try_voice_connect`.
        emit_self_state(self.inner.runtime_sink.as_ref(), &state);
        send_rpc_event(
            &self.inner,
            "VOICE_CHANNEL_SELECT",
            json!({ "channel_id": channel_id, "guild_id": guild_id }),
        );
        Ok(())
    }

    pub async fn leave_voice(&self, guild_id: &str) -> Result<(), String> {
        self.inner.streams.stop_all().await;
        let state = {
            let mut state = self.inner.voice_state.lock().unwrap();
            let flags = state.clone();
            state.guild_id = None;
            state.channel_id = None;
            state.session_id = None;
            flags
        };
        if let Some(gateway) = self.inner.gateway.lock().await.as_ref() {
            gateway
                .update_voice_state(
                    guild_id,
                    None,
                    state.muted || state.deafened,
                    state.deafened,
                )
                .await;
        }
        let _ = self.inner.voice_tx.send(VoiceSignal::Leave {
            guild_id: guild_id.to_string(),
        });
        emit_self_state(
            self.inner.runtime_sink.as_ref(),
            &self.inner.voice_state.lock().unwrap(),
        );
        send_rpc_event(
            &self.inner,
            "VOICE_CHANNEL_SELECT",
            json!({ "channel_id": null, "guild_id": guild_id }),
        );
        Ok(())
    }

    pub fn stream_sources(&self) -> Vec<ShareSource> {
        self.inner.streams.sources()
    }

    pub async fn start_share(&self, options: ShareOptions) -> Result<(), String> {
        let (guild_id, channel_id, session_id, user_id) = self.call_context()?;
        let signal = self.stream_signal().await?;
        self.inner
            .streams
            .start_share(
                signal,
                ShareContext {
                    guild_id,
                    channel_id,
                    user_id,
                    session_id,
                },
                options,
            )
            .await
    }

    pub async fn stop_share(&self) {
        self.inner.streams.stop_share().await;
    }

    pub async fn watch_stream(&self, key: &str) -> Result<(), String> {
        let (guild_id, channel_id, session_id, user_id) = self.call_context()?;
        let signal = self.stream_signal().await?;
        self.inner
            .streams
            .watch(
                signal,
                WatchContext {
                    guild_id,
                    channel_id,
                    user_id,
                    session_id,
                },
                key,
            )
            .await
    }

    pub async fn stop_watching(&self, key: &str) {
        self.inner.streams.stop_watching(key).await;
    }

    pub async fn set_stream_paused(&self, key: &str, paused: bool) {
        self.inner.streams.set_paused(key, paused).await;
    }

    fn call_context(&self) -> Result<(Option<String>, String, String, String), String> {
        let state = self.inner.voice_state.lock().unwrap();
        let channel_id = state
            .channel_id
            .clone()
            .ok_or_else(|| "not in a voice channel".to_string())?;
        let session_id = state
            .session_id
            .clone()
            .ok_or_else(|| "the voice session is not ready".to_string())?;
        let user_id = state
            .user_id
            .clone()
            .or_else(|| self.inner.state.user_id.lock().unwrap().clone())
            .ok_or_else(|| "not logged in".to_string())?;
        Ok((state.guild_id.clone(), channel_id, session_id, user_id))
    }

    async fn stream_signal(&self) -> Result<Arc<dyn StreamSignal>, String> {
        let gateway = self.inner.gateway.lock().await.as_ref().cloned();
        gateway
            .map(|gateway| Arc::new(GatewaySignal { gateway }) as Arc<dyn StreamSignal>)
            .ok_or_else(|| "gateway is not connected".to_string())
    }

    pub async fn set_voice_mute(&self, muted: bool) -> Result<(), String> {
        self.inner.voice.set_muted(muted).await;
        let state = {
            let mut state = self.inner.voice_state.lock().unwrap();
            state.muted = muted;
            state.clone()
        };
        self.sync_voice_flags(&state).await;
        let published = self.published_voice_state();
        emit_self_state(self.inner.runtime_sink.as_ref(), &published);
        let settings =
            serde_json::to_value(rpc_voice_settings(&self.inner.voice)).unwrap_or(Value::Null);
        send_rpc_event(&self.inner, "VOICE_SETTINGS_UPDATE", settings);
        Ok(())
    }

    pub async fn set_voice_deafen(&self, deafened: bool) -> Result<(), String> {
        self.inner.voice.set_deafened(deafened).await;
        let state = {
            let mut state = self.inner.voice_state.lock().unwrap();
            state.deafened = deafened;
            state.clone()
        };
        self.sync_voice_flags(&state).await;
        let published = self.published_voice_state();
        emit_self_state(self.inner.runtime_sink.as_ref(), &published);
        let settings =
            serde_json::to_value(rpc_voice_settings(&self.inner.voice)).unwrap_or(Value::Null);
        send_rpc_event(&self.inner, "VOICE_SETTINGS_UPDATE", settings);
        Ok(())
    }

    fn published_voice_state(&self) -> VoiceSelfState {
        let state = self.inner.voice_state.lock().unwrap().clone();
        if self.inner.voice.connected().is_some() {
            state
        } else {
            VoiceSelfState {
                guild_id: None,
                channel_id: None,
                muted: state.muted,
                deafened: state.deafened,
                ..state
            }
        }
    }

    pub fn voice_devices(&self) -> VoiceDevices {
        self.inner.voice.devices()
    }

    pub async fn set_voice_input_device(&self, device: Option<String>) -> Result<(), String> {
        self.inner.voice.set_devices(Some(device), None).await?;
        let settings =
            serde_json::to_value(rpc_voice_settings(&self.inner.voice)).unwrap_or(Value::Null);
        send_rpc_event(&self.inner, "VOICE_SETTINGS_UPDATE", settings);
        Ok(())
    }

    pub async fn set_voice_output_device(&self, device: Option<String>) -> Result<(), String> {
        self.inner.voice.set_devices(None, Some(device)).await?;
        let settings =
            serde_json::to_value(rpc_voice_settings(&self.inner.voice)).unwrap_or(Value::Null);
        send_rpc_event(&self.inner, "VOICE_SETTINGS_UPDATE", settings);
        Ok(())
    }

    async fn sync_voice_flags(&self, state: &VoiceSelfState) {
        let (Some(guild_id), Some(channel_id)) = (&state.guild_id, &state.channel_id) else {
            return;
        };
        if let Some(gateway) = self.inner.gateway.lock().await.as_ref() {
            gateway
                .update_voice_state(
                    guild_id,
                    Some(channel_id),
                    state.muted || state.deafened,
                    state.deafened,
                )
                .await;
        }
    }

    pub async fn set_channel(
        &self,
        channel_id: Option<String>,
        guild_id: Option<String>,
    ) -> Result<(), String> {
        if channel_id.is_none() {
            if let Some(gateway) = self.inner.gateway.lock().await.as_ref() {
                gateway.set_channel(None, None).await;
            }
            return Ok(());
        }
        let token = self.token().map_err(|error| error.to_string())?;
        ensure_fingerprint(&token).await;
        let mut slot = self.inner.gateway.lock().await;
        let gateway = match slot.as_ref() {
            Some(gateway) => Arc::clone(gateway),
            None => {
                let gateway = Arc::new(Gateway::new(
                    Arc::clone(&self.inner.sink),
                    Arc::clone(&self.inner.state),
                ));
                gateway.start(token).await;
                *slot = Some(Arc::clone(&gateway));
                gateway
            }
        };
        gateway.set_channel(channel_id, guild_id).await;
        Ok(())
    }

    pub async fn request_members(&self, guild_id: &str, user_ids: &[String], presences: bool) {
        if let Some(gateway) = self.inner.gateway.lock().await.as_ref() {
            gateway.request_members(guild_id, user_ids, presences).await;
        }
    }

    pub async fn request_member_list(&self, guild_id: &str, channel_ids: &[String]) {
        if let Some(gateway) = self.inner.gateway.lock().await.as_ref() {
            gateway.request_member_list(guild_id, channel_ids).await;
        }
    }
}

async fn start_gateway(inner: &Arc<RuntimeInner>, token: &str) {
    let mut slot = inner.gateway.lock().await;
    if slot.is_none() {
        let gateway = Arc::new(Gateway::new(
            Arc::clone(&inner.sink),
            Arc::clone(&inner.state),
        ));
        gateway.start(token.to_string()).await;
        *slot = Some(gateway);
    }
}

struct RuntimeEventSink {
    sink: Arc<dyn EventSink>,
    voice_tx: tokio::sync::mpsc::UnboundedSender<VoiceSignal>,
    state: Arc<GatewayState>,
    rpc_events: tokio::sync::broadcast::Sender<RpcEvent>,
    streams: Arc<StreamManager>,
}

impl RuntimeEventSink {
    fn rpc_event(&self, event: &GatewayEvent) -> Option<(String, Value)> {
        match event {
            GatewayEvent::VoiceStateUpdate(payload) => {
                let evt = match (&payload.previous_channel_id, &payload.channel_id) {
                    (None, Some(_)) => "VOICE_STATE_CREATE",
                    (Some(_), Some(_)) => "VOICE_STATE_UPDATE",
                    (Some(_), None) => "VOICE_STATE_DELETE",
                    (None, None) => return None,
                };
                let user = self
                    .state
                    .users
                    .read()
                    .unwrap()
                    .get(&payload.user_id)
                    .cloned();
                let name = user
                    .as_ref()
                    .map(|user| user.name.clone())
                    .unwrap_or_default();
                let user_json = user
                    .map(|user| {
                        json!({
                            "id": user.id,
                            "username": user.name,
                            "discriminator": "0",
                            "avatar": null,
                            "bot": false,
                        })
                    })
                    .unwrap_or_else(|| {
                        json!({
                            "id": payload.user_id,
                            "username": payload.user_id,
                            "discriminator": "0",
                            "avatar": null,
                            "bot": false,
                        })
                    });
                let channel_id = payload
                    .channel_id
                    .clone()
                    .or_else(|| payload.previous_channel_id.clone());
                Some((
                    evt.to_string(),
                    json!({
                        "channel_id": channel_id,
                        "user": user_json,
                        "nick": name,
                        "voice_state": {
                            "self_mute": payload.self_mute,
                            "self_deaf": payload.self_deaf,
                            "mute": false,
                            "deaf": false,
                            "suppress": false,
                        },
                        "volume": 100,
                        "mute": false,
                        "pan": { "left": 1.0, "right": 1.0 },
                    }),
                ))
            }
            GatewayEvent::MessageCreate(payload) => Some((
                "MESSAGE_CREATE".to_string(),
                json!({ "channel_id": payload.channel_id, "message": payload.message }),
            )),
            GatewayEvent::MessageUpdate(payload) => Some((
                "MESSAGE_UPDATE".to_string(),
                json!({ "channel_id": payload.channel_id, "message": payload.message }),
            )),
            GatewayEvent::MessageDelete(payload) => Some((
                "MESSAGE_DELETE".to_string(),
                json!({
                    "channel_id": payload.channel_id,
                    "message": { "id": payload.id },
                }),
            )),
            GatewayEvent::ActivityJoin(data) => Some(("ACTIVITY_JOIN".to_string(), data.clone())),
            GatewayEvent::ActivityJoinRequest(data) => {
                Some(("ACTIVITY_JOIN_REQUEST".to_string(), data.clone()))
            }
            GatewayEvent::ActivitySpectate(data) => {
                Some(("ACTIVITY_SPECTATE".to_string(), data.clone()))
            }
            GatewayEvent::ActivityInvite(data) => {
                Some(("ACTIVITY_INVITE".to_string(), data.clone()))
            }
            _ => None,
        }
    }
}

impl fonn_gateway::EventSink for RuntimeEventSink {
    fn emit(&self, event: GatewayEvent) {
        if let Some((evt, data)) = self.rpc_event(&event) {
            let _ = self.rpc_events.send(RpcEvent { evt, data });
        }
        let event = match event {
            GatewayEvent::ActivityJoin(_)
            | GatewayEvent::ActivityJoinRequest(_)
            | GatewayEvent::ActivitySpectate(_)
            | GatewayEvent::ActivityInvite(_) => return,
            GatewayEvent::MessageCreate(payload) => RuntimeEvent::MessageCreate(payload),
            GatewayEvent::MessageUpdate(payload) => RuntimeEvent::MessageUpdate(payload),
            GatewayEvent::MessageDelete(payload) => RuntimeEvent::MessageDelete(payload),
            GatewayEvent::MessageDeleteBulk(payload) => RuntimeEvent::MessageDeleteBulk(payload),
            GatewayEvent::PresenceInit(payload) => RuntimeEvent::PresenceInit(payload),
            GatewayEvent::PresenceUpdate(payload) => RuntimeEvent::PresenceUpdate(payload),
            GatewayEvent::VoiceStateUpdate(payload) => {
                let _ = self.voice_tx.send(VoiceSignal::State(payload.clone()));
                RuntimeEvent::VoiceStateUpdate(payload)
            }
            GatewayEvent::VoiceServerUpdate(payload) => {
                let _ = self.voice_tx.send(VoiceSignal::Server(payload.clone()));
                RuntimeEvent::VoiceServerUpdate(payload)
            }
            GatewayEvent::StreamCreate(payload) => {
                self.streams.on_signal(StreamUpdate::Created {
                    stream_key: payload.stream_key.clone(),
                    rtc_server_id: payload.rtc_server_id.clone(),
                    viewer_ids: payload.viewer_ids.clone(),
                });
                RuntimeEvent::StreamCreate(payload)
            }
            GatewayEvent::StreamUpdate(payload) => {
                self.streams.on_signal(StreamUpdate::Updated {
                    stream_key: payload.stream_key.clone(),
                    viewer_ids: payload.viewer_ids.clone(),
                });
                RuntimeEvent::StreamUpdate(payload)
            }
            GatewayEvent::StreamDelete(payload) => {
                self.streams.on_signal(StreamUpdate::Deleted {
                    stream_key: payload.stream_key.clone(),
                    unavailable: payload.unavailable,
                });
                RuntimeEvent::StreamDelete(payload)
            }
            GatewayEvent::StreamServerUpdate(payload) => {
                self.streams.on_signal(StreamUpdate::Server {
                    stream_key: payload.stream_key.clone(),
                    token: payload.token.clone(),
                    endpoint: payload.endpoint.clone(),
                });
                RuntimeEvent::StreamServerUpdate(payload)
            }
            GatewayEvent::MembersReady(payload) => RuntimeEvent::MembersReady(payload),
            GatewayEvent::GuildFoldersUpdated(payload) => {
                RuntimeEvent::GuildFoldersUpdated(payload)
            }
            GatewayEvent::Notification(payload) => RuntimeEvent::Notification(payload),
        };
        self.sink.emit(event);
    }
}

fn stream_runtime_event(event: FonnStreamEvent) -> RuntimeEvent {
    match event {
        FonnStreamEvent::ShareStarted {
            stream_key,
            source,
            width,
            height,
            fps,
        } => RuntimeEvent::StreamShareStarted {
            stream_key,
            source,
            width,
            height,
            fps,
        },
        FonnStreamEvent::ShareStopped { stream_key } => {
            RuntimeEvent::StreamShareStopped { stream_key }
        }
        FonnStreamEvent::Viewers {
            stream_key,
            viewers,
        } => RuntimeEvent::StreamViewers {
            stream_key,
            viewers,
        },
        FonnStreamEvent::WatchStarted {
            stream_key,
            user_id,
            codec,
        } => RuntimeEvent::StreamWatchStarted {
            stream_key,
            user_id,
            codec,
        },
        FonnStreamEvent::WatchStopped { stream_key } => {
            RuntimeEvent::StreamWatchStopped { stream_key }
        }
        FonnStreamEvent::Frame {
            stream_key,
            user_id,
            width,
            height,
            fps,
            jpeg_base64,
        } => RuntimeEvent::StreamFrame {
            stream_key,
            user_id,
            width,
            height,
            fps,
            jpeg_base64,
        },
        FonnStreamEvent::Error {
            stream_key,
            message,
        } => RuntimeEvent::StreamError {
            stream_key,
            message,
        },
    }
}

struct GatewaySignal {
    gateway: Arc<Gateway>,
}

#[async_trait]
impl StreamSignal for GatewaySignal {
    async fn create_stream(&self, guild_id: Option<&str>, channel_id: &str) -> Result<(), String> {
        self.gateway.create_stream(guild_id, channel_id).await;
        Ok(())
    }

    async fn delete_stream(&self, stream_key: &str) -> Result<(), String> {
        self.gateway.delete_stream(stream_key).await;
        Ok(())
    }

    async fn watch_stream(&self, stream_key: &str) -> Result<(), String> {
        self.gateway.watch_stream(stream_key).await;
        Ok(())
    }

    async fn pause_stream(&self, stream_key: &str, paused: bool) -> Result<(), String> {
        self.gateway.pause_stream(stream_key, paused).await;
        Ok(())
    }
}

async fn voice_task(
    mut signals: tokio::sync::mpsc::UnboundedReceiver<VoiceSignal>,
    voice: Arc<VoiceManager>,
    voice_state: Arc<Mutex<VoiceSelfState>>,
    rpc_events: tokio::sync::broadcast::Sender<RpcEvent>,
    sink: Arc<dyn EventSink>,
) {
    let mut pending: Option<PendingVoice> = None;
    while let Some(signal) = signals.recv().await {
        match signal {
            VoiceSignal::Join {
                guild_id,
                channel_id,
                user_id,
            } => {
                {
                    let mut state = voice_state.lock().unwrap();
                    state.user_id = Some(user_id.clone());
                    state.session_id = None;
                }
                pending = Some(PendingVoice {
                    guild_id,
                    channel_id,
                    user_id,
                    session_id: None,
                    token: None,
                    endpoint: None,
                });
            }
            VoiceSignal::State(payload) => {
                if let Some(pending) = pending.as_mut() {
                    if pending.guild_id == payload.guild_id && pending.user_id == payload.user_id {
                        if let Some(session_id) = payload.session_id {
                            pending.session_id = Some(session_id.clone());
                            voice_state.lock().unwrap().session_id = Some(session_id);
                        }
                        if let Some(channel_id) = payload.channel_id {
                            pending.channel_id = channel_id;
                        }
                    }
                }
                try_voice_connect(&mut pending, &voice, &voice_state, &rpc_events, &sink).await;
            }
            VoiceSignal::Server(payload) => {
                if let Some(pending) = pending.as_mut() {
                    if pending.guild_id == payload.guild_id {
                        pending.token = Some(payload.token);
                        pending.endpoint = Some(payload.endpoint);
                    }
                }
                try_voice_connect(&mut pending, &voice, &voice_state, &rpc_events, &sink).await;
            }
            VoiceSignal::Leave { guild_id } => {
                if pending
                    .as_ref()
                    .map(|pending| pending.guild_id == guild_id)
                    .unwrap_or(false)
                {
                    pending = None;
                }
                voice.leave().await;
                let _ = rpc_events.send(RpcEvent {
                    evt: "VOICE_CONNECTION_STATUS".to_string(),
                    data: json!({
                        "state": "DISCONNECTED",
                        "hostname": "",
                        "pings": [],
                        "average_ping": 0,
                        "last_ping": 0,
                    }),
                });
                sink.emit(RuntimeEvent::VoiceDisconnected { guild_id });
            }
        }
    }
}

async fn voice_level_task(voice: Arc<VoiceManager>, sink: Arc<dyn EventSink>) {
    let mut interval = tokio::time::interval(Duration::from_millis(100));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        if voice.connected().is_some() {
            sink.emit(RuntimeEvent::VoiceMicLevel {
                level: voice.mic_level(),
                muted: voice.is_muted(),
                deafened: voice.is_deafened(),
            });
        }
    }
}

async fn voice_speaking_task(
    mut events: tokio::sync::broadcast::Receiver<VoiceEvent>,
    voice_state: Arc<Mutex<VoiceSelfState>>,
    rpc_events: tokio::sync::broadcast::Sender<RpcEvent>,
) {
    loop {
        match events.recv().await {
            Ok(VoiceEvent::Speaking {
                user_id,
                ssrc,
                speaking,
            }) => {
                let channel_id = voice_state.lock().unwrap().channel_id.clone();
                let Some(channel_id) = channel_id else {
                    continue;
                };
                let user_id = user_id
                    .map(|id| id.to_string())
                    .unwrap_or_else(|| ssrc.to_string());
                let _ = rpc_events.send(RpcEvent {
                    evt: if speaking {
                        "SPEAKING_START".to_string()
                    } else {
                        "SPEAKING_STOP".to_string()
                    },
                    data: json!({ "channel_id": channel_id, "user_id": user_id }),
                });
            }
            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
            Err(_) => break,
        }
    }
}

async fn try_voice_connect(
    pending: &mut Option<PendingVoice>,
    voice: &VoiceManager,
    voice_state: &Arc<Mutex<VoiceSelfState>>,
    rpc_events: &tokio::sync::broadcast::Sender<RpcEvent>,
    sink: &Arc<dyn EventSink>,
) {
    let Some(pending_voice) = pending.as_ref() else {
        return;
    };
    let (Some(session_id), Some(token), Some(endpoint)) = (
        pending_voice.session_id.clone(),
        pending_voice.token.clone(),
        pending_voice.endpoint.clone(),
    ) else {
        return;
    };
    let guild_id = pending_voice.guild_id.clone();
    let channel_id = pending_voice.channel_id.clone();
    let user_id = pending_voice.user_id.clone();
    let (Ok(guild), Ok(channel), Ok(user)) = (
        guild_id.parse::<u64>(),
        channel_id.parse::<u64>(),
        user_id.parse::<u64>(),
    ) else {
        sink.emit(RuntimeEvent::VoiceError {
            guild_id,
            message: "voice ids were not snowflakes".to_string(),
        });
        clear_voice_state(voice_state, sink);
        *pending = None;
        return;
    };

    let info = VoiceConnectionInfo {
        guild_id: guild,
        channel_id: channel,
        session_id,
        token,
        endpoint,
        user_id: user,
    };
    eprintln!("[voice] connecting to guild {guild_id} channel {channel_id}");
    let result = voice.join(info).await;
    match result {
        Ok(()) => {
            eprintln!("[voice] connected to guild {guild_id} channel {channel_id}");
            let state = voice_state.lock().unwrap().clone();
            emit_self_state(sink.as_ref(), &state);
            let _ = rpc_events.send(RpcEvent {
                evt: "VOICE_CONNECTION_STATUS".to_string(),
                data: json!({
                    "state": "VOICE_CONNECTED",
                    "hostname": "",
                    "pings": [],
                    "average_ping": 0,
                    "last_ping": 0,
                }),
            });
            sink.emit(RuntimeEvent::VoiceConnected {
                guild_id,
                channel_id,
            });
        }
        Err(message) => {
            eprintln!("[voice] connection failed for guild {guild_id}: {message}");
            let _ = rpc_events.send(RpcEvent {
                evt: "VOICE_CONNECTION_STATUS".to_string(),
                data: json!({
                    "state": "DISCONNECTED",
                    "hostname": "",
                    "pings": [],
                    "average_ping": 0,
                    "last_ping": 0,
                }),
            });
            sink.emit(RuntimeEvent::VoiceError { guild_id, message });
            clear_voice_state(voice_state, sink);
        }
    }
    *pending = None;
}

fn clear_voice_state(voice_state: &Arc<Mutex<VoiceSelfState>>, sink: &Arc<dyn EventSink>) {
    let state = {
        let mut state = voice_state.lock().unwrap();
        state.guild_id = None;
        state.channel_id = None;
        state.clone()
    };
    emit_self_state(sink.as_ref(), &state);
}

fn emit_self_state(sink: &dyn EventSink, state: &VoiceSelfState) {
    sink.emit(RuntimeEvent::VoiceSelfState {
        guild_id: state.guild_id.clone(),
        channel_id: state.channel_id.clone(),
        muted: state.muted,
        deafened: state.deafened,
    });
}

impl fonn_store::EventSink for RuntimeEventSink {
    fn servers_updated(&self, servers: Vec<ServerSummary>) {
        self.sink.emit(RuntimeEvent::ServersUpdated(servers));
    }
}

fn save_token(service: &str, path: &Path, token: &str) {
    match Entry::new(service, SESSION_ACCOUNT) {
        Ok(entry) => match entry.set_password(token) {
            Ok(()) => return,
            Err(error) => eprintln!("[session] keyring save failed, using file fallback: {error}"),
        },
        Err(error) => eprintln!("[session] keyring unavailable, using file fallback: {error}"),
    }

    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    match std::fs::write(path, token) {
        Ok(()) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
            }
        }
        Err(error) => eprintln!("[session] token file save failed: {error}"),
    }
}

fn load_token(service: &str, path: &Path) -> Option<String> {
    if let Ok(entry) = Entry::new(service, SESSION_ACCOUNT) {
        match entry.get_password() {
            Ok(token) => return Some(token),
            Err(keyring::Error::NoEntry) => {}
            Err(error) => eprintln!("[session] keyring load failed, trying file: {error}"),
        }
    }
    std::fs::read_to_string(path)
        .ok()
        .map(|token| token.trim().to_string())
        .filter(|token| !token.is_empty())
}

fn delete_token(service: &str, path: &Path) {
    if let Ok(entry) = Entry::new(service, SESSION_ACCOUNT) {
        if let Err(error) = entry.delete_credential() {
            if !matches!(error, keyring::Error::NoEntry) {
                eprintln!("[session] token delete failed: {error}");
            }
        }
    }
    if let Err(error) = std::fs::remove_file(path) {
        if error.kind() != std::io::ErrorKind::NotFound {
            eprintln!("[session] token file delete failed: {error}");
        }
    }
}

fn send_rpc_event(inner: &RuntimeInner, evt: impl Into<String>, data: Value) {
    let _ = inner.rpc_events.send(RpcEvent {
        evt: evt.into(),
        data,
    });
}

fn rpc_voice_settings(voice: &VoiceManager) -> RpcVoiceSettings {
    let devices = voice.devices();
    let default = RpcVoiceDevice {
        id: "default".to_string(),
        name: "Default".to_string(),
    };
    let input_devices = std::iter::once(default.clone())
        .chain(devices.input.iter().map(|name| RpcVoiceDevice {
            id: name.clone(),
            name: name.clone(),
        }))
        .collect();
    let output_devices = std::iter::once(default)
        .chain(devices.output.iter().map(|name| RpcVoiceDevice {
            id: name.clone(),
            name: name.clone(),
        }))
        .collect();
    let mut settings = RpcVoiceSettings::empty();
    settings.input = RpcVoiceIo {
        device_id: devices
            .input_selected
            .unwrap_or_else(|| "default".to_string()),
        volume: 100.0,
        available_devices: input_devices,
    };
    settings.output = RpcVoiceIo {
        device_id: devices
            .output_selected
            .unwrap_or_else(|| "default".to_string()),
        volume: 100.0,
        available_devices: output_devices,
    };
    settings.mute = voice.is_muted();
    settings.deaf = voice.is_deafened();
    settings
}

async fn publish_rpc_activity(inner: &Arc<RuntimeInner>, activity: Option<Value>) {
    if let Some(gateway) = inner.gateway.lock().await.as_ref() {
        gateway.set_activity(activity.clone()).await;
    }
    inner
        .runtime_sink
        .emit(RuntimeEvent::RpcActivity { activity });
}

struct RuntimeRpcHost {
    inner: Arc<RuntimeInner>,
}

impl RuntimeRpcHost {
    fn runtime(&self) -> Runtime {
        Runtime {
            inner: Arc::clone(&self.inner),
        }
    }

    async fn find_channel(&self, channel_id: &str) -> Result<(String, ChannelSummary), RpcError> {
        if let Some(found) = self
            .inner
            .rpc_channels
            .lock()
            .unwrap()
            .get(channel_id)
            .cloned()
        {
            return Ok(found);
        }
        let runtime = self.runtime();
        let home = runtime
            .home()
            .await
            .map_err(|error| RpcError::new(1000, error.to_string()))?;
        for server in home.servers {
            let channels = runtime
                .channels(&server.id)
                .await
                .map_err(|error| RpcError::new(4003, error.to_string()))?;
            for channel in channels {
                let found = (server.id.clone(), channel.clone());
                self.inner
                    .rpc_channels
                    .lock()
                    .unwrap()
                    .insert(channel.id.clone(), found.clone());
                if channel.id == channel_id {
                    return Ok(found);
                }
            }
        }
        Err(RpcError::new(4005, "unknown channel"))
    }

    fn voice_settings_now(&self) -> RpcVoiceSettings {
        rpc_voice_settings(&self.inner.voice)
    }
}

fn rpc_channel_kind(kind: ChannelKind) -> u32 {
    match kind {
        ChannelKind::Text => 0,
        ChannelKind::Voice => 2,
        ChannelKind::Category => 4,
        ChannelKind::Other => 0,
    }
}

fn rpc_channel(summary: ChannelSummary, guild_id: &str) -> RpcChannel {
    RpcChannel {
        id: summary.id,
        name: summary.name,
        kind: rpc_channel_kind(summary.kind),
        guild_id: Some(guild_id.to_string()),
        position: summary.position,
    }
}

#[async_trait]
impl RpcHost for RuntimeRpcHost {
    async fn ready_user(&self) -> Option<RpcUser> {
        if let Some(user) = self.inner.rpc_user.lock().unwrap().clone() {
            return Some(user);
        }
        let token = {
            self.inner
                .session
                .lock()
                .unwrap()
                .as_ref()
                .map(|session| session.token.clone())
        }?;
        ensure_fingerprint(&token).await;
        let user = fetch_user(&token).await.ok()?;
        let rpc_user = RpcUser {
            id: user.id,
            username: user.name.clone(),
            discriminator: "0".to_string(),
            global_name: Some(user.name),
            avatar: None,
            bot: false,
        };
        *self.inner.rpc_user.lock().unwrap() = Some(rpc_user.clone());
        Some(rpc_user)
    }

    async fn resolve_application(&self, client_id: &str) -> RpcApplication {
        if let Some(application) = self.inner.rpc_apps.lock().unwrap().get(client_id).cloned() {
            return application;
        }
        let application = match fetch_rpc_application(client_id).await {
            Ok(Some(value)) => RpcApplication {
                id: value
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or(client_id)
                    .to_string(),
                name: value
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty())
                    .unwrap_or("Unknown application")
                    .to_string(),
                icon: value
                    .get("icon")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            },
            _ => RpcApplication {
                id: client_id.to_string(),
                name: format!("Application {client_id}"),
                icon: None,
            },
        };
        self.inner
            .rpc_apps
            .lock()
            .unwrap()
            .insert(client_id.to_string(), application.clone());
        application
    }

    async fn authenticate(
        &self,
        _connection: u64,
        access_token: &str,
    ) -> Result<RpcAuthentication, RpcError> {
        let info = fetch_oauth_info(access_token)
            .await
            .map_err(|error| RpcError::new(4009, error.to_string()))?;
        let oauth_user = match info.user {
            Some(user) => user,
            None => fetch_oauth_user(access_token)
                .await
                .map_err(|error| RpcError::new(4009, error.to_string()))?,
        };
        let session_user = self
            .ready_user()
            .await
            .ok_or_else(|| RpcError::new(4009, "not logged in"))?;
        if oauth_user.id != session_user.id {
            return Err(RpcError::new(4009, "token belongs to a different user"));
        }
        let application_value = &info.application;
        let application = RpcApplicationInfo {
            id: application_value
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            name: application_value
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("Unknown application")
                .to_string(),
            icon: application_value
                .get("icon")
                .and_then(Value::as_str)
                .map(str::to_string),
            description: application_value
                .get("description")
                .and_then(Value::as_str)
                .map(str::to_string),
            rpc_origins: application_value
                .get("rpc_origins")
                .and_then(Value::as_array)
                .map(|origins| {
                    origins
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default(),
        };
        if application.id.is_empty() {
            return Err(RpcError::new(5000, "invalid application authorization"));
        }
        let scopes = info.scopes;
        Ok(RpcAuthentication {
            access_token: access_token.to_string(),
            user: RpcUser {
                id: oauth_user.id,
                username: oauth_user.username,
                discriminator: oauth_user.discriminator.unwrap_or_else(|| "0".to_string()),
                global_name: oauth_user.global_name,
                avatar: oauth_user.avatar,
                bot: false,
            },
            scopes,
            expires: info.expires,
            application,
        })
    }

    async fn guilds(&self) -> Result<Vec<RpcGuild>, RpcError> {
        let runtime = self.runtime();
        let home = runtime
            .home()
            .await
            .map_err(|error| RpcError::new(1000, error.to_string()))?;
        Ok(home
            .servers
            .into_iter()
            .map(|server| RpcGuild {
                id: server.id,
                name: server.name,
                icon_url: server.icon_url,
            })
            .collect())
    }

    async fn guild(&self, guild_id: &str) -> Result<RpcGuild, RpcError> {
        self.guilds()
            .await?
            .into_iter()
            .find(|guild| guild.id == guild_id)
            .ok_or_else(|| RpcError::new(4003, "unknown guild"))
    }

    async fn channels(&self, guild_id: &str) -> Result<Vec<RpcChannel>, RpcError> {
        let runtime = self.runtime();
        let channels = runtime
            .channels(guild_id)
            .await
            .map_err(|error| RpcError::new(4003, error.to_string()))?;
        let mut result = Vec::with_capacity(channels.len());
        for channel in channels {
            let object = rpc_channel(channel.clone(), guild_id);
            self.inner
                .rpc_channels
                .lock()
                .unwrap()
                .insert(channel.id.clone(), (guild_id.to_string(), channel));
            result.push(object);
        }
        Ok(result)
    }

    async fn channel(&self, channel_id: &str) -> Result<RpcChannel, RpcError> {
        self.find_channel(channel_id)
            .await
            .map(|(guild, channel)| rpc_channel(channel, &guild))
    }

    async fn voice_settings(&self) -> Result<RpcVoiceSettings, RpcError> {
        Ok(self.voice_settings_now())
    }

    async fn set_voice_settings(
        &self,
        settings: RpcVoiceSettingsUpdate,
    ) -> Result<RpcVoiceSettings, RpcError> {
        let runtime = self.runtime();
        if let Some(mute) = settings.mute {
            runtime
                .set_voice_mute(mute)
                .await
                .map_err(|error| RpcError::new(1000, error))?;
        }
        if let Some(deaf) = settings.deaf {
            runtime
                .set_voice_deafen(deaf)
                .await
                .map_err(|error| RpcError::new(1000, error))?;
        }
        if let Some(device) = settings.input.and_then(|input| input.device_id) {
            let device = if device == "default" {
                None
            } else {
                Some(device)
            };
            runtime
                .set_voice_input_device(device)
                .await
                .map_err(|error| RpcError::new(1000, error))?;
        }
        if let Some(device) = settings.output.and_then(|output| output.device_id) {
            let device = if device == "default" {
                None
            } else {
                Some(device)
            };
            runtime
                .set_voice_output_device(device)
                .await
                .map_err(|error| RpcError::new(1000, error))?;
        }
        Ok(self.voice_settings_now())
    }

    async fn selected_voice_channel(&self) -> Result<Option<RpcChannel>, RpcError> {
        let (guild, channel) = {
            let state = self.inner.voice_state.lock().unwrap();
            (state.guild_id.clone(), state.channel_id.clone())
        };
        let (Some(guild), Some(channel_id)) = (guild, channel) else {
            return Ok(None);
        };
        Ok(self
            .channels(&guild)
            .await?
            .into_iter()
            .find(|channel| channel.id == channel_id))
    }

    async fn select_voice_channel(
        &self,
        channel_id: Option<&str>,
        force: bool,
    ) -> Result<Option<RpcChannel>, RpcError> {
        let runtime = self.runtime();
        match channel_id {
            Some(channel_id) => {
                let (guild, summary) = self.find_channel(channel_id).await?;
                if summary.kind != ChannelKind::Voice {
                    return Err(RpcError::new(4005, "channel is not a voice channel"));
                }
                {
                    let state = self.inner.voice_state.lock().unwrap();
                    if let Some(active) = &state.channel_id {
                        if active != channel_id && !force {
                            return Err(RpcError::new(
                                5003,
                                "force is required to move voice channels",
                            ));
                        }
                    }
                }
                runtime
                    .join_voice(&guild, channel_id)
                    .await
                    .map_err(|error| RpcError::new(1000, error))?;
                Ok(Some(rpc_channel(summary, &guild)))
            }
            None => {
                let guild = self.inner.voice_state.lock().unwrap().guild_id.clone();
                if let Some(guild) = guild {
                    runtime
                        .leave_voice(&guild)
                        .await
                        .map_err(|error| RpcError::new(1000, error))?;
                }
                Ok(None)
            }
        }
    }

    async fn select_text_channel(
        &self,
        channel_id: Option<&str>,
    ) -> Result<Option<RpcChannel>, RpcError> {
        let runtime = self.runtime();
        match channel_id {
            Some(channel_id) => {
                let (guild, summary) = self.find_channel(channel_id).await?;
                runtime
                    .set_channel(Some(channel_id.to_string()), Some(guild.clone()))
                    .await
                    .map_err(|error| RpcError::new(1000, error))?;
                Ok(Some(rpc_channel(summary, &guild)))
            }
            None => {
                runtime
                    .set_channel(None, None)
                    .await
                    .map_err(|error| RpcError::new(1000, error))?;
                Ok(None)
            }
        }
    }

    async fn set_activity(
        &self,
        connection: u64,
        _pid: u32,
        application: RpcApplication,
        activity: Option<Value>,
    ) -> Result<Option<Value>, RpcError> {
        if self.inner.session.lock().unwrap().is_none() {
            return Err(RpcError::new(4009, "invalid token"));
        }
        let resolved = match activity {
            None => None,
            Some(mut activity) => {
                let Some(object) = activity.as_object_mut() else {
                    return Err(RpcError::new(4000, "activity must be an object"));
                };
                let activity_type = object.get("type").and_then(Value::as_u64).unwrap_or(0);
                if !matches!(activity_type, 0 | 2 | 3 | 5) {
                    return Err(RpcError::new(4000, "unsupported activity type"));
                }
                object.insert("type".to_string(), Value::from(activity_type));
                object.insert("name".to_string(), Value::String(application.name));
                object.insert("application_id".to_string(), Value::String(application.id));
                Some(activity)
            }
        };
        let active = {
            let mut activities = self.inner.rpc_activities.lock().unwrap();
            activities.set(connection, resolved.clone())
        };
        publish_rpc_activity(&self.inner, active).await;
        Ok(resolved)
    }

    async fn connection_closed(&self, connection: u64) {
        let active = {
            let mut activities = self.inner.rpc_activities.lock().unwrap();
            activities.remove(connection)
        };
        publish_rpc_activity(&self.inner, active).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct RecordingSink {
        events: Mutex<Vec<RuntimeEvent>>,
    }

    impl EventSink for RecordingSink {
        fn emit(&self, event: RuntimeEvent) {
            self.events.lock().unwrap().push(event);
        }
    }

    fn last_flags(sink: &RecordingSink) -> Option<(bool, bool)> {
        sink.events.lock().unwrap().iter().rev().find_map(|event| {
            if let RuntimeEvent::VoiceSelfState {
                muted, deafened, ..
            } = event
            {
                Some((*muted, *deafened))
            } else {
                None
            }
        })
    }

    #[test]
    fn rpc_activities_are_last_writer_and_fall_back_on_disconnect() {
        let mut activities = RpcActivities::default();
        let first = serde_json::json!({ "name": "First" });
        let second = serde_json::json!({ "name": "Second" });

        assert_eq!(activities.set(1, Some(first.clone())), Some(first.clone()));
        assert_eq!(activities.set(2, Some(second.clone())), Some(second));
        assert_eq!(activities.set(2, None), Some(first.clone()));
        assert_eq!(activities.remove(1), None);
    }

    #[tokio::test]
    async fn mute_and_deafen_publish_self_state() {
        let sink = Arc::new(RecordingSink::default());
        let dir = std::env::temp_dir().join(format!(
            "fonn-runtime-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let runtime = Runtime::new(RuntimeConfig {
            data_dir: dir.clone(),
            session_service: "dev.fonn.test".to_string(),
            event_sink: Arc::clone(&sink) as Arc<dyn EventSink>,
        })
        .await
        .unwrap();

        runtime.set_voice_mute(true).await.unwrap();
        assert_eq!(last_flags(&sink), Some((true, false)));

        runtime.set_voice_deafen(true).await.unwrap();
        assert_eq!(last_flags(&sink), Some((true, true)));

        runtime.set_voice_mute(false).await.unwrap();
        assert_eq!(last_flags(&sink), Some((false, true)));

        runtime.set_voice_deafen(false).await.unwrap();
        assert_eq!(last_flags(&sink), Some((false, false)));

        drop(runtime);
        let _ = std::fs::remove_dir_all(dir);
    }
}
