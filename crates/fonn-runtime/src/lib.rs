use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use keyring::Entry;
use tokio::sync::Mutex as AsyncMutex;

use fonn_auth::{
    login_with_password, poll_qr_login, start_qr_login, CaptchaSolution, LoginError,
    QrLoginSession, QrPollResult, QrSessionStore, SessionInfo,
};
use fonn_gateway::{Gateway, GatewayEvent, GatewayState};
use fonn_http::{
    clear_fingerprint, create_dm_channel, ensure_fingerprint, fetch_dm_channels, fetch_friends,
    fetch_messages, fetch_user, send_message,
};
use fonn_model::{
    ChannelSummary, DmSummary, FriendSummary, HomeData, Message, Presence, ServerSummary,
};
use fonn_store::Cache;
use fonn_voice::{VoiceConnectionInfo, VoiceManager};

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
    sink: Arc<dyn fonn_gateway::EventSink>,
    store_sink: Arc<dyn fonn_store::EventSink>,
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
        let (voice_tx, voice_rx) = tokio::sync::mpsc::unbounded_channel();
        let voice = Arc::new(VoiceManager::new());
        let events = Arc::new(RuntimeEventSink {
            sink: Arc::clone(&config.event_sink),
            voice_tx: voice_tx.clone(),
        });
        tokio::spawn(voice_task(
            voice_rx,
            Arc::clone(&voice),
            Arc::clone(&config.event_sink),
        ));
        let token_path = config.data_dir.join("session.token");
        Ok(Runtime {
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
                sink: events.clone(),
                store_sink: events,
            }),
        })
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

    pub async fn join_voice(&self, guild_id: &str, channel_id: &str) -> Result<(), String> {
        let user_id = self
            .ensure_user_id()
            .await
            .ok_or_else(|| "not logged in".to_string())?;
        let _ = self.inner.voice_tx.send(VoiceSignal::Join {
            guild_id: guild_id.to_string(),
            channel_id: channel_id.to_string(),
            user_id,
        });
        let gateway = self.inner.gateway.lock().await;
        let Some(gateway) = gateway.as_ref() else {
            eprintln!("[voice] cannot join {guild_id}/{channel_id}: gateway is not connected");
            return Err("gateway is not connected".to_string());
        };
        eprintln!("[voice] joining {guild_id}/{channel_id}");
        gateway
            .update_voice_state(guild_id, Some(channel_id), false, false)
            .await;
        Ok(())
    }

    pub async fn leave_voice(&self, guild_id: &str) -> Result<(), String> {
        let gateway = self.inner.gateway.lock().await;
        if let Some(gateway) = gateway.as_ref() {
            gateway
                .update_voice_state(guild_id, None, false, false)
                .await;
        }
        let _ = self.inner.voice_tx.send(VoiceSignal::Leave {
            guild_id: guild_id.to_string(),
        });
        Ok(())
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
}

impl fonn_gateway::EventSink for RuntimeEventSink {
    fn emit(&self, event: GatewayEvent) {
        let event = match event {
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
            GatewayEvent::MembersReady(payload) => RuntimeEvent::MembersReady(payload),
            GatewayEvent::GuildFoldersUpdated(payload) => {
                RuntimeEvent::GuildFoldersUpdated(payload)
            }
            GatewayEvent::Notification(payload) => RuntimeEvent::Notification(payload),
        };
        self.sink.emit(event);
    }
}

async fn voice_task(
    mut signals: tokio::sync::mpsc::UnboundedReceiver<VoiceSignal>,
    voice: Arc<VoiceManager>,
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
                            pending.session_id = Some(session_id);
                        }
                        if let Some(channel_id) = payload.channel_id {
                            pending.channel_id = channel_id;
                        }
                    }
                }
                try_voice_connect(&mut pending, &voice, &sink).await;
            }
            VoiceSignal::Server(payload) => {
                if let Some(pending) = pending.as_mut() {
                    if pending.guild_id == payload.guild_id {
                        pending.token = Some(payload.token);
                        pending.endpoint = Some(payload.endpoint);
                    }
                }
                try_voice_connect(&mut pending, &voice, &sink).await;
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
                sink.emit(RuntimeEvent::VoiceDisconnected { guild_id });
            }
        }
    }
}

async fn try_voice_connect(
    pending: &mut Option<PendingVoice>,
    voice: &VoiceManager,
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
            sink.emit(RuntimeEvent::VoiceConnected {
                guild_id,
                channel_id,
            });
        }
        Err(message) => {
            eprintln!("[voice] connection failed for guild {guild_id}: {message}");
            sink.emit(RuntimeEvent::VoiceError { guild_id, message });
        }
    }
    *pending = None;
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
