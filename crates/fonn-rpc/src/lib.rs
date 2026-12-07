//! Local Discord-compatible RPC transport for Fonn.
//!
//! This crate implements the IPC wire format, handshake, and the Rich Presence
//! command slice (`SET_ACTIVITY`, `GET_USER`). The host side (session state,
//! gateway presence, application lookup) is supplied by the embedding runtime.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const OP_HANDSHAKE: u32 = 0;
pub const OP_FRAME: u32 = 1;
pub const OP_CLOSE: u32 = 2;
pub const OP_PING: u32 = 3;
pub const OP_PONG: u32 = 4;

/// Maximum accepted JSON payload size.
pub const MAX_FRAME: usize = 1024 * 1024;

static NEXT_CONNECTION: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcUser {
    pub id: String,
    pub username: String,
    pub discriminator: String,
    pub global_name: Option<String>,
    pub avatar: Option<String>,
    pub bot: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcApplication {
    pub id: String,
    pub name: String,
    pub icon: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcApplicationInfo {
    pub id: String,
    pub name: String,
    pub icon: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub rpc_origins: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcAuthentication {
    pub access_token: String,
    pub user: RpcUser,
    pub scopes: Vec<String>,
    pub expires: Option<String>,
    pub application: RpcApplicationInfo,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcGuild {
    pub id: String,
    pub name: String,
    pub icon_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcChannel {
    pub id: String,
    pub name: String,
    #[serde(rename = "type")]
    pub kind: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub guild_id: Option<String>,
    #[serde(default)]
    pub position: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcVoiceDevice {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcVoiceIo {
    pub device_id: String,
    pub volume: f64,
    pub available_devices: Vec<RpcVoiceDevice>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcVoiceMode {
    #[serde(rename = "type")]
    pub kind: String,
    pub auto_threshold: bool,
    pub threshold: f64,
    pub shortcut: Vec<Value>,
    pub delay: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcVoiceSettings {
    pub input: RpcVoiceIo,
    pub output: RpcVoiceIo,
    pub mode: RpcVoiceMode,
    pub automatic_gain_control: bool,
    pub echo_cancellation: bool,
    pub noise_suppression: bool,
    pub qos: bool,
    pub silence_warning: bool,
    pub deaf: bool,
    pub mute: bool,
}

impl RpcVoiceSettings {
    pub fn empty() -> Self {
        Self {
            input: RpcVoiceIo {
                device_id: "default".to_string(),
                volume: 100.0,
                available_devices: Vec::new(),
            },
            output: RpcVoiceIo {
                device_id: "default".to_string(),
                volume: 100.0,
                available_devices: Vec::new(),
            },
            mode: RpcVoiceMode {
                kind: "VOICE_ACTIVITY".to_string(),
                auto_threshold: true,
                threshold: -50.0,
                shortcut: Vec::new(),
                delay: 0.0,
            },
            automatic_gain_control: false,
            echo_cancellation: false,
            noise_suppression: false,
            qos: false,
            silence_warning: false,
            deaf: false,
            mute: false,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct RpcVoiceIoUpdate {
    #[serde(default)]
    pub device_id: Option<String>,
    #[serde(default)]
    pub volume: Option<f64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct RpcVoiceSettingsUpdate {
    #[serde(default)]
    pub input: Option<RpcVoiceIoUpdate>,
    #[serde(default)]
    pub output: Option<RpcVoiceIoUpdate>,
    #[serde(default)]
    pub mute: Option<bool>,
    #[serde(default)]
    pub deaf: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct RpcError {
    pub code: u32,
    pub message: String,
}

impl RpcError {
    pub fn new(code: u32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for RpcError {}

/// Host callbacks for the RPC server.
#[async_trait]
pub trait RpcHost: Send + Sync {
    /// The currently logged-in user, or `None` when no session is active.
    async fn ready_user(&self) -> Option<RpcUser>;

    /// Resolve a client ID to an application name/icon. Implementations must
    /// return a safe fallback rather than failing.
    async fn resolve_application(&self, client_id: &str) -> RpcApplication;

    /// Apply (or clear, when `activity` is `None`) the activity for a
    /// connection. Returns the resolved activity.
    async fn set_activity(
        &self,
        connection: u64,
        pid: u32,
        application: RpcApplication,
        activity: Option<Value>,
    ) -> Result<Option<Value>, RpcError>;

    /// Validate an OAuth2 access token and return its RPC authorization data.
    async fn authenticate(
        &self,
        connection: u64,
        access_token: &str,
    ) -> Result<RpcAuthentication, RpcError> {
        let _ = (connection, access_token);
        Err(RpcError::new(4009, "authentication is not supported"))
    }

    async fn guilds(&self) -> Result<Vec<RpcGuild>, RpcError> {
        Err(RpcError::new(4006, "not authenticated"))
    }

    async fn guild(&self, guild_id: &str) -> Result<RpcGuild, RpcError> {
        let _ = guild_id;
        Err(RpcError::new(4006, "not authenticated"))
    }

    async fn channels(&self, guild_id: &str) -> Result<Vec<RpcChannel>, RpcError> {
        let _ = guild_id;
        Err(RpcError::new(4006, "not authenticated"))
    }

    async fn channel(&self, channel_id: &str) -> Result<RpcChannel, RpcError> {
        let _ = channel_id;
        Err(RpcError::new(4006, "not authenticated"))
    }

    async fn voice_settings(&self) -> Result<RpcVoiceSettings, RpcError> {
        Err(RpcError::new(4006, "not authenticated"))
    }

    async fn set_voice_settings(
        &self,
        settings: RpcVoiceSettingsUpdate,
    ) -> Result<RpcVoiceSettings, RpcError> {
        let _ = settings;
        Err(RpcError::new(4006, "not authenticated"))
    }

    async fn selected_voice_channel(&self) -> Result<Option<RpcChannel>, RpcError> {
        Err(RpcError::new(4006, "not authenticated"))
    }

    async fn select_voice_channel(
        &self,
        channel_id: Option<&str>,
        force: bool,
    ) -> Result<Option<RpcChannel>, RpcError> {
        let _ = (channel_id, force);
        Err(RpcError::new(4006, "not authenticated"))
    }

    async fn select_text_channel(
        &self,
        channel_id: Option<&str>,
    ) -> Result<Option<RpcChannel>, RpcError> {
        let _ = channel_id;
        Err(RpcError::new(4006, "not authenticated"))
    }

    /// Called once when a connection ends, after any activity is cleared.
    async fn connection_closed(&self, connection: u64);
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcEvent {
    pub evt: String,
    pub data: Value,
}

pub struct RpcServer {
    host: Arc<dyn RpcHost>,
    listener: Listener,
    path: String,
    events: tokio::sync::broadcast::Sender<RpcEvent>,
}

pub struct RpcHandle {
    path: String,
    task: tokio::task::JoinHandle<()>,
}

impl RpcHandle {
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Abort the listener and close active connections.
    pub fn stop(self) {}
}

impl Drop for RpcHandle {
    fn drop(&mut self) {
        self.task.abort();
        #[cfg(unix)]
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

enum Listener {
    #[cfg(unix)]
    Unix(tokio::net::UnixListener),
    #[cfg(windows)]
    Windows {
        server: tokio::net::windows::named_pipe::NamedPipeServer,
        path: String,
    },
}

impl RpcServer {
    /// Bind the first free `discord-ipc-*` name using the supplied event bus.
    pub async fn bind(
        host: Arc<dyn RpcHost>,
        events: tokio::sync::broadcast::Sender<RpcEvent>,
    ) -> Result<RpcServer, RpcError> {
        #[cfg(unix)]
        {
            bind_unix(host, events).await
        }
        #[cfg(windows)]
        {
            bind_windows(host, events)
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (host, events);
            Err(RpcError::new(1001, "RPC is not supported on this platform"))
        }
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn events(&self) -> tokio::sync::broadcast::Sender<RpcEvent> {
        self.events.clone()
    }

    pub fn spawn(self) -> RpcHandle {
        let path = self.path.clone();
        let host = self.host;
        let events = self.events;
        #[cfg(unix)]
        let task = {
            let Listener::Unix(listener) = self.listener;
            tokio::spawn(run_unix(host, listener, events))
        };
        #[cfg(windows)]
        let task = {
            let Listener::Windows { server, path } = self.listener;
            tokio::spawn(run_windows(host, server, path, events))
        };
        RpcHandle { path, task }
    }
}

#[cfg(unix)]
async fn bind_unix(
    host: Arc<dyn RpcHost>,
    events: tokio::sync::broadcast::Sender<RpcEvent>,
) -> Result<RpcServer, RpcError> {
    use std::os::unix::fs::PermissionsExt;

    for directory in rpc_directories() {
        for index in 0..10 {
            let path = directory.join(format!("discord-ipc-{index}"));
            match tokio::net::UnixListener::bind(&path) {
                Ok(listener) => {
                    let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
                    return Ok(RpcServer {
                        host,
                        listener: Listener::Unix(listener),
                        path: path.to_string_lossy().into_owned(),
                        events: events.clone(),
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                    // A stale socket from a crashed client can block the name.
                    // Remove it only when nothing is listening on it.
                    if tokio::net::UnixStream::connect(&path).await.is_err() {
                        let _ = std::fs::remove_file(&path);
                        if let Ok(listener) = tokio::net::UnixListener::bind(&path) {
                            let _ = std::fs::set_permissions(
                                &path,
                                std::fs::Permissions::from_mode(0o600),
                            );
                            return Ok(RpcServer {
                                host,
                                listener: Listener::Unix(listener),
                                path: path.to_string_lossy().into_owned(),
                                events: events.clone(),
                            });
                        }
                    }
                }
                Err(_) => {}
            }
        }
    }
    Err(RpcError::new(
        1001,
        "all discord IPC sockets are already in use",
    ))
}

#[cfg(unix)]
fn rpc_directories() -> Vec<std::path::PathBuf> {
    let mut directories = Vec::new();
    for variable in ["XDG_RUNTIME_DIR", "TMPDIR", "TMP", "TEMP"] {
        if let Some(value) = std::env::var_os(variable) {
            let path = std::path::PathBuf::from(value);
            if path.is_dir() {
                directories.push(path);
            }
        }
    }
    if !directories
        .iter()
        .any(|path| path == std::path::Path::new("/tmp"))
    {
        directories.push(std::path::PathBuf::from("/tmp"));
    }
    directories
}

#[cfg(windows)]
fn bind_windows(
    host: Arc<dyn RpcHost>,
    events: tokio::sync::broadcast::Sender<RpcEvent>,
) -> Result<RpcServer, RpcError> {
    use tokio::net::windows::named_pipe::ServerOptions;

    for index in 0..10 {
        let path = format!(r"\\.\pipe\discord-ipc-{index}");
        match ServerOptions::new().first_pipe_instance(true).create(&path) {
            Ok(server) => {
                return Ok(RpcServer {
                    host,
                    listener: Listener::Windows {
                        server,
                        path: path.clone(),
                    },
                    path,
                    events,
                })
            }
            Err(_) => {}
        }
    }
    Err(RpcError::new(
        1001,
        "all discord IPC pipes are already in use",
    ))
}

#[cfg(unix)]
async fn run_unix(
    host: Arc<dyn RpcHost>,
    listener: tokio::net::UnixListener,
    events: tokio::sync::broadcast::Sender<RpcEvent>,
) {
    let mut tasks = tokio::task::JoinSet::new();
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let connection = NEXT_CONNECTION.fetch_add(1, Ordering::Relaxed);
                let host = Arc::clone(&host);
                let events = events.subscribe();
                tasks.spawn(async move {
                    handle_connection(stream, host, connection, events).await;
                });
            }
            Err(error) => {
                eprintln!("[rpc] accept failed: {error}");
                break;
            }
        }
    }
    tasks.abort_all();
}

#[cfg(windows)]
async fn run_windows(
    host: Arc<dyn RpcHost>,
    mut server: tokio::net::windows::named_pipe::NamedPipeServer,
    path: String,
    events: tokio::sync::broadcast::Sender<RpcEvent>,
) {
    use tokio::net::windows::named_pipe::ServerOptions;

    let mut tasks = tokio::task::JoinSet::new();
    loop {
        if let Err(error) = server.connect().await {
            eprintln!("[rpc] pipe connect failed: {error}");
            break;
        }
        let next = match ServerOptions::new().create(&path) {
            Ok(server) => server,
            Err(error) => {
                eprintln!("[rpc] pipe create failed: {error}");
                break;
            }
        };
        let connected = std::mem::replace(&mut server, next);
        let connection = NEXT_CONNECTION.fetch_add(1, Ordering::Relaxed);
        let host = Arc::clone(&host);
        let events = events.subscribe();
        tasks.spawn(async move {
            handle_connection(connected, host, connection, events).await;
        });
    }
    tasks.abort_all();
}

async fn handle_connection<S>(
    stream: S,
    host: Arc<dyn RpcHost>,
    connection: u64,
    events: tokio::sync::broadcast::Receiver<RpcEvent>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (read, write) = tokio::io::split(stream);
    let writer = tokio::sync::Mutex::new(write);
    if let Err(error) = connection_loop(read, &writer, &*host, connection, events).await {
        eprintln!("[rpc] connection {connection} closed: {error}");
    }
    host.connection_closed(connection).await;
}

async fn connection_loop<R, W>(
    mut read: R,
    writer: &tokio::sync::Mutex<W>,
    host: &dyn RpcHost,
    connection: u64,
    mut events: tokio::sync::broadcast::Receiver<RpcEvent>,
) -> std::io::Result<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send,
{
    let Some((opcode, payload)) = read_frame(&mut read).await? else {
        return Ok(());
    };
    if opcode != OP_HANDSHAKE {
        close_with_locked(writer, 4004, "expected a handshake").await;
        return Ok(());
    }
    let Ok(handshake) = serde_json::from_slice::<Handshake>(&payload) else {
        close_with_locked(writer, 4005, "invalid handshake").await;
        return Ok(());
    };
    if handshake.v != 1 {
        close_with_locked(writer, 4004, "unsupported RPC version").await;
        return Ok(());
    }
    if handshake.client_id.trim().is_empty() {
        close_with_locked(writer, 4000, "missing client ID").await;
        return Ok(());
    }

    let application = host.resolve_application(&handshake.client_id).await;
    let Some(user) = host.ready_user().await else {
        close_with_locked(writer, 4003, "not logged in").await;
        return Ok(());
    };

    let ready = json!({
        "cmd": "DISPATCH",
        "evt": "READY",
        "data": {
            "v": 1,
            "config": {
                "cdn_host": "cdn.discordapp.com",
                "api_endpoint": "//discord.com/api",
                "environment": "production",
            },
            "user": user,
        },
    });
    write_json_locked(writer, &ready).await?;

    let (frame_tx, mut frame_rx) = tokio::sync::mpsc::unbounded_channel();
    let reader = tokio::spawn(read_loop(read, frame_tx));
    let mut scopes: Option<Vec<String>> = None;
    let mut subscriptions: HashMap<String, Value> = HashMap::new();

    loop {
        tokio::select! {
            maybe = frame_rx.recv() => {
                let Some((opcode, payload)) = maybe else {
                    break;
                };
                match opcode {
                    OP_PING => write_frame_locked(writer, OP_PONG, &payload).await?,
                    OP_CLOSE => break,
                    OP_FRAME => {
                        let Ok(request) = serde_json::from_slice::<RpcRequest>(&payload) else {
                            send_error_locked(writer, "", None, 4000, "invalid payload").await?;
                            continue;
                        };
                        handle_request(
                            writer,
                            host,
                            connection,
                            &application,
                            &user,
                            &mut scopes,
                            &mut subscriptions,
                            request,
                        )
                        .await?;
                    }
                    _ => {}
                }
            }
            event = events.recv() => {
                match event {
                    Ok(event) => {
                        if let Some(args) = subscriptions.get(&event.evt) {
                            if event_matches(args, &event.data) {
                                write_json_locked(
                                    writer,
                                    &json!({
                                        "cmd": "DISPATCH",
                                        "evt": event.evt,
                                        "data": event.data,
                                    }),
                                )
                                .await?;
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
    reader.abort();
    Ok(())
}

async fn read_loop<R>(mut read: R, frames: tokio::sync::mpsc::UnboundedSender<(u32, Vec<u8>)>)
where
    R: AsyncRead + Unpin + Send + 'static,
{
    while let Ok(Some(frame)) = read_frame(&mut read).await {
        if frames.send(frame).is_err() {
            break;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_request<W>(
    writer: &tokio::sync::Mutex<W>,
    host: &dyn RpcHost,
    connection: u64,
    application: &RpcApplication,
    user: &RpcUser,
    scopes: &mut Option<Vec<String>>,
    subscriptions: &mut HashMap<String, Value>,
    request: RpcRequest,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let cmd = request.cmd.as_str();
    let nonce = request.nonce.as_deref();
    match cmd {
        "SET_ACTIVITY" => {
            let args = request.args.unwrap_or_else(|| json!({}));
            let pid = args.get("pid").and_then(Value::as_u64).unwrap_or(0) as u32;
            let activity = match args.get("activity") {
                Some(Value::Null) | None => None,
                Some(activity) => Some(activity.clone()),
            };
            match host
                .set_activity(connection, pid, application.clone(), activity)
                .await
            {
                Ok(result) => {
                    write_json_locked(
                        writer,
                        &json!({ "cmd": "SET_ACTIVITY", "data": result, "nonce": nonce }),
                    )
                    .await?;
                }
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                }
            }
        }
        "GET_USER" => {
            write_json_locked(
                writer,
                &json!({ "cmd": "GET_USER", "data": user, "nonce": nonce }),
            )
            .await?;
        }
        "AUTHENTICATE" => {
            let args = request.args.unwrap_or_else(|| json!({}));
            let Some(access_token) = args.get("access_token").and_then(Value::as_str) else {
                send_error_locked(writer, cmd, nonce, 4000, "access_token is required").await?;
                return Ok(());
            };
            match host.authenticate(connection, access_token).await {
                Ok(auth) if auth.application.id != application.id => {
                    send_error_locked(
                        writer,
                        cmd,
                        nonce,
                        4009,
                        "token belongs to a different application",
                    )
                    .await?;
                }
                Ok(auth) => {
                    *scopes = Some(auth.scopes.clone());
                    write_json_locked(
                        writer,
                        &json!({ "cmd": "AUTHENTICATE", "data": auth, "nonce": nonce }),
                    )
                    .await?;
                }
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                }
            }
        }
        "AUTHORIZE" => {
            send_error_locked(writer,
                cmd,
                nonce,
                5000,
                "AUTHORIZE is not supported by this client; use AUTHENTICATE with an OAuth2 access token",
            )
            .await?;
        }
        "GET_GUILDS" => {
            if !allowed(scopes, &["rpc"]) {
                send_error_locked(writer, cmd, nonce, 4006, "not authorized").await?;
                return Ok(());
            }
            match host.guilds().await {
                Ok(guilds) => {
                    write_json_locked(
                        writer,
                        &json!({ "cmd": cmd, "data": { "guilds": guilds }, "nonce": nonce }),
                    )
                    .await?;
                }
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                }
            }
        }
        "GET_GUILD" => {
            if !allowed(scopes, &["rpc"]) {
                send_error_locked(writer, cmd, nonce, 4006, "not authorized").await?;
                return Ok(());
            }
            let args = match parse_args::<GuildArgs>(request.args) {
                Ok(args) => args,
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                    return Ok(());
                }
            };
            match host.guild(&args.guild_id).await {
                Ok(guild) => {
                    write_json_locked(
                        writer,
                        &json!({ "cmd": cmd, "data": guild, "nonce": nonce }),
                    )
                    .await?;
                }
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                }
            }
        }
        "GET_CHANNELS" => {
            if !allowed(scopes, &["rpc"]) {
                send_error_locked(writer, cmd, nonce, 4006, "not authorized").await?;
                return Ok(());
            }
            let args = match parse_args::<GuildArgs>(request.args) {
                Ok(args) => args,
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                    return Ok(());
                }
            };
            match host.channels(&args.guild_id).await {
                Ok(channels) => {
                    write_json_locked(
                        writer,
                        &json!({ "cmd": cmd, "data": { "channels": channels }, "nonce": nonce }),
                    )
                    .await?;
                }
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                }
            }
        }
        "GET_CHANNEL" => {
            if !allowed(scopes, &["rpc", "guilds", "guilds.channels.read"]) {
                send_error_locked(writer, cmd, nonce, 4006, "not authorized").await?;
                return Ok(());
            }
            let args = match parse_args::<ChannelArgs>(request.args) {
                Ok(args) => args,
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                    return Ok(());
                }
            };
            match host.channel(&args.channel_id).await {
                Ok(channel) => {
                    write_json_locked(
                        writer,
                        &json!({ "cmd": cmd, "data": channel, "nonce": nonce }),
                    )
                    .await?;
                }
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                }
            }
        }
        "GET_VOICE_SETTINGS" => {
            if !allowed(scopes, &["rpc", "rpc.voice.read"]) {
                send_error_locked(writer, cmd, nonce, 4006, "not authorized").await?;
                return Ok(());
            }
            match host.voice_settings().await {
                Ok(settings) => {
                    write_json_locked(
                        writer,
                        &json!({ "cmd": cmd, "data": settings, "nonce": nonce }),
                    )
                    .await?;
                }
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                }
            }
        }
        "SET_VOICE_SETTINGS" => {
            if !allowed(scopes, &["rpc", "rpc.voice.write"]) {
                send_error_locked(writer, cmd, nonce, 4006, "not authorized").await?;
                return Ok(());
            }
            let update = match parse_args::<RpcVoiceSettingsUpdate>(request.args) {
                Ok(update) => update,
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                    return Ok(());
                }
            };
            match host.set_voice_settings(update).await {
                Ok(settings) => {
                    write_json_locked(
                        writer,
                        &json!({ "cmd": cmd, "data": settings, "nonce": nonce }),
                    )
                    .await?;
                }
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                }
            }
        }
        "GET_SELECTED_VOICE_CHANNEL" => {
            if !allowed(scopes, &["rpc", "rpc.voice.read"]) {
                send_error_locked(writer, cmd, nonce, 4006, "not authorized").await?;
                return Ok(());
            }
            match host.selected_voice_channel().await {
                Ok(channel) => {
                    write_json_locked(
                        writer,
                        &json!({ "cmd": cmd, "data": channel, "nonce": nonce }),
                    )
                    .await?;
                }
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                }
            }
        }
        "SELECT_VOICE_CHANNEL" => {
            if !allowed(scopes, &["rpc", "rpc.voice.write"]) {
                send_error_locked(writer, cmd, nonce, 4006, "not authorized").await?;
                return Ok(());
            }
            let args = match parse_args::<SelectVoiceArgs>(request.args) {
                Ok(args) => args,
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                    return Ok(());
                }
            };
            match host
                .select_voice_channel(args.channel_id.as_deref(), args.force)
                .await
            {
                Ok(channel) => {
                    write_json_locked(
                        writer,
                        &json!({ "cmd": cmd, "data": channel, "nonce": nonce }),
                    )
                    .await?;
                }
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                }
            }
        }
        "SELECT_TEXT_CHANNEL" => {
            if !allowed(scopes, &["rpc"]) {
                send_error_locked(writer, cmd, nonce, 4006, "not authorized").await?;
                return Ok(());
            }
            let args = match parse_args::<SelectTextArgs>(request.args) {
                Ok(args) => args,
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                    return Ok(());
                }
            };
            match host.select_text_channel(args.channel_id.as_deref()).await {
                Ok(channel) => {
                    write_json_locked(
                        writer,
                        &json!({ "cmd": cmd, "data": channel, "nonce": nonce }),
                    )
                    .await?;
                }
                Err(error) => {
                    send_error_locked(writer, cmd, nonce, error.code, &error.message).await?;
                }
            }
        }
        "SUBSCRIBE" | "UNSUBSCRIBE" => {
            let Some(evt) = request.evt.clone() else {
                send_error_locked(writer, cmd, nonce, 4000, "evt is required").await?;
                return Ok(());
            };
            let Some(required) = event_scopes(&evt) else {
                send_error_locked(writer, cmd, nonce, 4004, "invalid event").await?;
                return Ok(());
            };
            if !allowed(scopes, required) {
                send_error_locked(writer, cmd, nonce, 4006, "not authorized").await?;
                return Ok(());
            }
            if cmd == "SUBSCRIBE" {
                subscriptions.insert(evt.clone(), request.args.unwrap_or_else(|| json!({})));
            } else {
                subscriptions.remove(&evt);
            }
            write_json_locked(
                writer,
                &json!({ "cmd": cmd, "data": { "evt": evt }, "nonce": nonce }),
            )
            .await?;
        }
        "SET_USER_VOICE_SETTINGS" | "SEND_ACTIVITY_JOIN_INVITE" | "CLOSE_ACTIVITY_REQUEST" => {
            send_error_locked(writer, cmd, nonce, 4006, "not supported by this client").await?;
        }
        _ => {
            send_error_locked(writer, cmd, nonce, 4002, "invalid command").await?;
        }
    }
    Ok(())
}

fn allowed(scopes: &Option<Vec<String>>, required: &[&str]) -> bool {
    let Some(scopes) = scopes else {
        return false;
    };
    scopes
        .iter()
        .any(|scope| scope == "rpc" || required.contains(&scope.as_str()))
}

fn event_scopes(evt: &str) -> Option<&'static [&'static str]> {
    match evt {
        "VOICE_CHANNEL_SELECT"
        | "VOICE_SETTINGS_UPDATE"
        | "VOICE_CONNECTION_STATUS"
        | "VOICE_STATE_CREATE"
        | "VOICE_STATE_UPDATE"
        | "VOICE_STATE_DELETE"
        | "SPEAKING_START"
        | "SPEAKING_STOP" => Some(&["rpc", "rpc.voice.read"]),
        "MESSAGE_CREATE" | "MESSAGE_UPDATE" | "MESSAGE_DELETE" => Some(&["rpc", "messages.read"]),
        _ => None,
    }
}

fn event_matches(args: &Value, data: &Value) -> bool {
    if let Some(channel_id) = args.get("channel_id").and_then(Value::as_str) {
        return data.get("channel_id").and_then(Value::as_str) == Some(channel_id);
    }
    true
}

fn parse_args<T: serde::de::DeserializeOwned>(args: Option<Value>) -> Result<T, RpcError> {
    serde_json::from_value(args.unwrap_or_else(|| json!({})))
        .map_err(|_| RpcError::new(4000, "invalid payload"))
}

#[derive(Debug, Deserialize)]
struct GuildArgs {
    guild_id: String,
}

#[derive(Debug, Deserialize)]
struct ChannelArgs {
    channel_id: String,
}

#[derive(Debug, Deserialize)]
struct SelectVoiceArgs {
    #[serde(default)]
    channel_id: Option<String>,
    #[serde(default)]
    force: bool,
}

#[derive(Debug, Deserialize)]
struct SelectTextArgs {
    #[serde(default)]
    channel_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Handshake {
    v: u32,
    client_id: String,
}

#[derive(Debug, Deserialize)]
struct RpcRequest {
    cmd: String,
    #[serde(default)]
    nonce: Option<String>,
    #[serde(default)]
    args: Option<Value>,
    #[serde(default)]
    evt: Option<String>,
}

async fn read_frame<S>(stream: &mut S) -> std::io::Result<Option<(u32, Vec<u8>)>>
where
    S: AsyncRead + Unpin,
{
    let mut header = [0u8; 8];
    match stream.read_exact(&mut header[..4]).await {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }
    stream.read_exact(&mut header[4..]).await?;
    let opcode = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
    let length = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
    if length > MAX_FRAME {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "RPC frame exceeds the maximum size",
        ));
    }
    let mut payload = vec![0u8; length];
    stream.read_exact(&mut payload).await?;
    Ok(Some((opcode, payload)))
}

async fn write_frame<S>(stream: &mut S, opcode: u32, payload: &[u8]) -> std::io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut header = [0u8; 8];
    header[..4].copy_from_slice(&opcode.to_le_bytes());
    header[4..].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    stream.write_all(&header).await?;
    stream.write_all(payload).await?;
    stream.flush().await
}

async fn write_json<S>(stream: &mut S, value: &Value) -> std::io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let payload = serde_json::to_vec(value).unwrap_or_default();
    write_frame(stream, OP_FRAME, &payload).await
}

async fn close_with<S>(stream: &mut S, code: u32, message: &str)
where
    S: AsyncWrite + Unpin,
{
    let payload = json!({ "code": code, "message": message }).to_string();
    let _ = write_frame(stream, OP_CLOSE, payload.as_bytes()).await;
}

async fn send_error<S>(
    stream: &mut S,
    cmd: &str,
    nonce: Option<&str>,
    code: u32,
    message: &str,
) -> std::io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    write_json(
        stream,
        &json!({
            "cmd": cmd,
            "evt": "ERROR",
            "data": { "code": code, "message": message },
            "nonce": nonce,
        }),
    )
    .await
}

async fn write_frame_locked<W>(
    writer: &tokio::sync::Mutex<W>,
    opcode: u32,
    payload: &[u8],
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let mut guard = writer.lock().await;
    write_frame(&mut *guard, opcode, payload).await
}

async fn write_json_locked<W>(writer: &tokio::sync::Mutex<W>, value: &Value) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let mut guard = writer.lock().await;
    write_json(&mut *guard, value).await
}

async fn close_with_locked<W>(writer: &tokio::sync::Mutex<W>, code: u32, message: &str)
where
    W: AsyncWrite + Unpin,
{
    let mut guard = writer.lock().await;
    close_with(&mut *guard, code, message).await;
}

async fn send_error_locked<W>(
    writer: &tokio::sync::Mutex<W>,
    cmd: &str,
    nonce: Option<&str>,
    code: u32,
    message: &str,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let mut guard = writer.lock().await;
    send_error(&mut *guard, cmd, nonce, code, message).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    type RecordedActivity = (u64, u32, RpcApplication, Option<Value>);

    fn no_events() -> tokio::sync::broadcast::Receiver<RpcEvent> {
        let (sender, receiver) = tokio::sync::broadcast::channel(1);
        std::mem::forget(sender);
        receiver
    }

    #[derive(Default)]
    struct MockHost {
        user: Option<RpcUser>,
        activities: Mutex<Vec<RecordedActivity>>,
        closed: Mutex<Vec<u64>>,
    }

    impl MockHost {
        fn logged_in() -> Self {
            Self {
                user: Some(RpcUser {
                    id: "42".to_string(),
                    username: "tester".to_string(),
                    discriminator: "0".to_string(),
                    global_name: Some("Tester".to_string()),
                    avatar: None,
                    bot: false,
                }),
                ..Default::default()
            }
        }
    }

    #[async_trait]
    impl RpcHost for MockHost {
        async fn ready_user(&self) -> Option<RpcUser> {
            self.user.clone()
        }

        async fn resolve_application(&self, client_id: &str) -> RpcApplication {
            RpcApplication {
                id: client_id.to_string(),
                name: "Test App".to_string(),
                icon: None,
            }
        }

        async fn set_activity(
            &self,
            connection: u64,
            pid: u32,
            application: RpcApplication,
            activity: Option<Value>,
        ) -> Result<Option<Value>, RpcError> {
            self.activities
                .lock()
                .unwrap()
                .push((connection, pid, application, activity.clone()));
            Ok(activity)
        }

        async fn authenticate(
            &self,
            _connection: u64,
            access_token: &str,
        ) -> Result<RpcAuthentication, RpcError> {
            match access_token {
                "good" | "narrow" => Ok(RpcAuthentication {
                    access_token: access_token.to_string(),
                    user: self.user.clone().unwrap(),
                    scopes: if access_token == "good" {
                        vec!["rpc".to_string(), "rpc.voice.write".to_string()]
                    } else {
                        vec!["identify".to_string()]
                    },
                    expires: None,
                    application: RpcApplicationInfo {
                        id: "123".to_string(),
                        name: "Test App".to_string(),
                        icon: None,
                        description: None,
                        rpc_origins: Vec::new(),
                    },
                }),
                _ => Err(RpcError::new(4009, "invalid token")),
            }
        }

        async fn guilds(&self) -> Result<Vec<RpcGuild>, RpcError> {
            Ok(vec![RpcGuild {
                id: "g1".to_string(),
                name: "Guild".to_string(),
                icon_url: None,
            }])
        }

        async fn channels(&self, guild_id: &str) -> Result<Vec<RpcChannel>, RpcError> {
            Ok(vec![RpcChannel {
                id: "c1".to_string(),
                name: "Voice".to_string(),
                kind: 2,
                guild_id: Some(guild_id.to_string()),
                position: 0,
            }])
        }

        async fn channel(&self, channel_id: &str) -> Result<RpcChannel, RpcError> {
            Ok(RpcChannel {
                id: channel_id.to_string(),
                name: "Voice".to_string(),
                kind: 2,
                guild_id: Some("g1".to_string()),
                position: 0,
            })
        }

        async fn voice_settings(&self) -> Result<RpcVoiceSettings, RpcError> {
            Ok(RpcVoiceSettings::empty())
        }

        async fn set_voice_settings(
            &self,
            _settings: RpcVoiceSettingsUpdate,
        ) -> Result<RpcVoiceSettings, RpcError> {
            Ok(RpcVoiceSettings::empty())
        }

        async fn select_voice_channel(
            &self,
            channel_id: Option<&str>,
            _force: bool,
        ) -> Result<Option<RpcChannel>, RpcError> {
            Ok(channel_id.map(|channel_id| RpcChannel {
                id: channel_id.to_string(),
                name: "Voice".to_string(),
                kind: 2,
                guild_id: Some("g1".to_string()),
                position: 0,
            }))
        }

        async fn select_text_channel(
            &self,
            channel_id: Option<&str>,
        ) -> Result<Option<RpcChannel>, RpcError> {
            Ok(channel_id.map(|channel_id| RpcChannel {
                id: channel_id.to_string(),
                name: "Text".to_string(),
                kind: 0,
                guild_id: Some("g1".to_string()),
                position: 0,
            }))
        }

        async fn connection_closed(&self, connection: u64) {
            self.closed.lock().unwrap().push(connection);
        }
    }

    async fn handshake<S>(stream: &mut S)
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        write_frame(stream, OP_HANDSHAKE, br#"{"v":1,"client_id":"123"}"#)
            .await
            .unwrap();
        let (opcode, payload) = read_frame(stream).await.unwrap().unwrap();
        assert_eq!(opcode, OP_FRAME);
        let value: Value = serde_json::from_slice(&payload).unwrap();
        assert_eq!(value["evt"], "READY");
    }

    #[tokio::test]
    async fn frames_round_trip() {
        let (mut writer, mut reader) = tokio::io::duplex(1024);
        let payload = br#"{"cmd":"PING"}"#.to_vec();
        let expected = payload.clone();
        tokio::spawn(async move {
            write_frame(&mut writer, OP_FRAME, &payload).await.unwrap();
        });
        let (opcode, read) = read_frame(&mut reader).await.unwrap().unwrap();
        assert_eq!(opcode, OP_FRAME);
        assert_eq!(read, expected);
    }

    #[tokio::test]
    async fn oversized_frames_are_rejected() {
        let (mut writer, mut reader) = tokio::io::duplex(1024);
        let mut header = [0u8; 8];
        header[..4].copy_from_slice(&OP_FRAME.to_le_bytes());
        header[4..].copy_from_slice(&((MAX_FRAME + 1) as u32).to_le_bytes());
        tokio::spawn(async move {
            writer.write_all(&header).await.unwrap();
        });
        assert!(read_frame(&mut reader).await.is_err());
    }

    #[tokio::test]
    async fn handshake_and_set_activity() {
        let host = Arc::new(MockHost::logged_in());
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let task = tokio::spawn({
            let host = Arc::clone(&host);
            async move { handle_connection(server, host, 7, no_events()).await }
        });

        handshake(&mut client).await;
        write_frame(
            &mut client,
            OP_FRAME,
            br#"{"cmd":"SET_ACTIVITY","nonce":"n1","args":{"pid":99,"activity":{"details":"Testing"}}}"#,
        )
        .await
        .unwrap();
        let (opcode, payload) = read_frame(&mut client).await.unwrap().unwrap();
        assert_eq!(opcode, OP_FRAME);
        let response: Value = serde_json::from_slice(&payload).unwrap();
        assert_eq!(response["cmd"], "SET_ACTIVITY");
        assert_eq!(response["nonce"], "n1");
        assert_eq!(response["data"]["details"], "Testing");

        {
            let recorded = host.activities.lock().unwrap();
            assert_eq!(recorded.len(), 1);
            assert_eq!(recorded[0].0, 7);
            assert_eq!(recorded[0].1, 99);
            assert_eq!(recorded[0].2.name, "Test App");
        }

        write_frame(&mut client, OP_CLOSE, b"{}").await.unwrap();
        drop(client);
        task.await.unwrap();
        assert_eq!(host.closed.lock().unwrap().as_slice(), &[7]);
    }

    #[tokio::test]
    async fn unsupported_commands_return_errors() {
        let host = Arc::new(MockHost::logged_in());
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let task = tokio::spawn({
            let host = Arc::clone(&host);
            async move { handle_connection(server, host, 9, no_events()).await }
        });

        handshake(&mut client).await;
        write_frame(
            &mut client,
            OP_FRAME,
            br#"{"cmd":"GET_GUILDS","nonce":"n2"}"#,
        )
        .await
        .unwrap();
        let (_, payload) = read_frame(&mut client).await.unwrap().unwrap();
        let response: Value = serde_json::from_slice(&payload).unwrap();
        assert_eq!(response["evt"], "ERROR");
        assert_eq!(response["data"]["code"], 4006);

        write_frame(&mut client, OP_CLOSE, b"{}").await.unwrap();
        drop(client);
        task.await.unwrap();
    }

    async fn send_request<S>(stream: &mut S, request: Value) -> Value
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        write_json(stream, &request).await.unwrap();
        let (opcode, payload) = read_frame(stream).await.unwrap().unwrap();
        assert_eq!(opcode, OP_FRAME);
        serde_json::from_slice(&payload).unwrap()
    }

    #[tokio::test]
    async fn authenticated_command_flow() {
        let host = Arc::new(MockHost::logged_in());
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let task = tokio::spawn({
            let host = Arc::clone(&host);
            async move { handle_connection(server, host, 13, no_events()).await }
        });

        handshake(&mut client).await;
        let auth = send_request(
            &mut client,
            json!({ "cmd": "AUTHENTICATE", "nonce": "a", "args": { "access_token": "good" } }),
        )
        .await;
        assert_eq!(auth["cmd"], "AUTHENTICATE");
        assert!(auth["data"]["scopes"]
            .as_array()
            .unwrap()
            .contains(&json!("rpc")));

        let guilds = send_request(&mut client, json!({ "cmd": "GET_GUILDS", "nonce": "g" })).await;
        assert_eq!(guilds["data"]["guilds"][0]["id"], "g1");

        let channels = send_request(
            &mut client,
            json!({ "cmd": "GET_CHANNELS", "nonce": "c", "args": { "guild_id": "g1" } }),
        )
        .await;
        assert_eq!(channels["data"]["channels"][0]["id"], "c1");

        let settings = send_request(
            &mut client,
            json!({ "cmd": "GET_VOICE_SETTINGS", "nonce": "v" }),
        )
        .await;
        assert_eq!(settings["data"]["mute"], false);

        let updated = send_request(
            &mut client,
            json!({
                "cmd": "SET_VOICE_SETTINGS",
                "nonce": "s",
                "args": { "mute": true, "input": { "device_id": "default" } }
            }),
        )
        .await;
        assert_eq!(updated["cmd"], "SET_VOICE_SETTINGS");

        let selected = send_request(
            &mut client,
            json!({
                "cmd": "SELECT_VOICE_CHANNEL",
                "nonce": "j",
                "args": { "channel_id": "c1" }
            }),
        )
        .await;
        assert_eq!(selected["data"]["id"], "c1");

        let text = send_request(
            &mut client,
            json!({
                "cmd": "SELECT_TEXT_CHANNEL",
                "nonce": "t",
                "args": { "channel_id": "c1" }
            }),
        )
        .await;
        assert_eq!(text["data"]["id"], "c1");

        let subscribe = send_request(
            &mut client,
            json!({ "cmd": "SUBSCRIBE", "nonce": "sub", "evt": "VOICE_CHANNEL_SELECT" }),
        )
        .await;
        assert_eq!(subscribe["cmd"], "SUBSCRIBE");
        assert_eq!(subscribe["data"]["evt"], "VOICE_CHANNEL_SELECT");

        let unknown = send_request(
            &mut client,
            json!({ "cmd": "SUBSCRIBE", "nonce": "bad", "evt": "NOT_AN_EVENT" }),
        )
        .await;
        assert_eq!(unknown["evt"], "ERROR");
        assert_eq!(unknown["data"]["code"], 4004);

        write_frame(&mut client, OP_CLOSE, b"{}").await.unwrap();
        drop(client);
        task.await.unwrap();
        assert_eq!(host.closed.lock().unwrap().as_slice(), &[13]);
    }

    #[tokio::test]
    async fn subscriptions_receive_and_filter_events() {
        let host = Arc::new(MockHost::logged_in());
        let (events, _) = tokio::sync::broadcast::channel(8);
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let task = tokio::spawn({
            let host = Arc::clone(&host);
            let events = events.subscribe();
            async move { handle_connection(server, host, 17, events).await }
        });

        handshake(&mut client).await;
        let auth = send_request(
            &mut client,
            json!({ "cmd": "AUTHENTICATE", "nonce": "a", "args": { "access_token": "good" } }),
        )
        .await;
        assert_eq!(auth["cmd"], "AUTHENTICATE");

        let subscribed = send_request(
            &mut client,
            json!({
                "cmd": "SUBSCRIBE",
                "nonce": "s",
                "evt": "VOICE_STATE_CREATE",
                "args": { "channel_id": "c1" }
            }),
        )
        .await;
        assert_eq!(subscribed["data"]["evt"], "VOICE_STATE_CREATE");

        events
            .send(RpcEvent {
                evt: "VOICE_STATE_CREATE".to_string(),
                data: json!({ "channel_id": "c2" }),
            })
            .unwrap();
        let skipped = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            read_frame(&mut client),
        )
        .await;
        assert!(skipped.is_err(), "filtered event should not be delivered");

        events
            .send(RpcEvent {
                evt: "VOICE_STATE_CREATE".to_string(),
                data: json!({ "channel_id": "c1", "user_id": "42" }),
            })
            .unwrap();
        let (opcode, payload) = read_frame(&mut client).await.unwrap().unwrap();
        assert_eq!(opcode, OP_FRAME);
        let dispatch: Value = serde_json::from_slice(&payload).unwrap();
        assert_eq!(dispatch["evt"], "VOICE_STATE_CREATE");
        assert_eq!(dispatch["data"]["channel_id"], "c1");

        write_frame(&mut client, OP_CLOSE, b"{}").await.unwrap();
        drop(client);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn authentication_errors_and_scope_checks() {
        let host = Arc::new(MockHost::logged_in());
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let task = tokio::spawn({
            let host = Arc::clone(&host);
            async move { handle_connection(server, host, 15, no_events()).await }
        });

        handshake(&mut client).await;
        let authorize =
            send_request(&mut client, json!({ "cmd": "AUTHORIZE", "nonce": "a" })).await;
        assert_eq!(authorize["evt"], "ERROR");
        assert_eq!(authorize["data"]["code"], 5000);

        let invalid = send_request(
            &mut client,
            json!({
                "cmd": "AUTHENTICATE",
                "nonce": "b",
                "args": { "access_token": "bad" }
            }),
        )
        .await;
        assert_eq!(invalid["data"]["code"], 4009);

        let narrow = send_request(
            &mut client,
            json!({
                "cmd": "AUTHENTICATE",
                "nonce": "c",
                "args": { "access_token": "narrow" }
            }),
        )
        .await;
        assert_eq!(narrow["cmd"], "AUTHENTICATE");
        let denied = send_request(&mut client, json!({ "cmd": "GET_GUILDS", "nonce": "d" })).await;
        assert_eq!(denied["data"]["code"], 4006);

        write_frame(&mut client, OP_CLOSE, b"{}").await.unwrap();
        drop(client);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn handshake_requires_a_session() {
        let host = Arc::new(MockHost::default());
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let task = tokio::spawn({
            let host = Arc::clone(&host);
            async move { handle_connection(server, host, 11, no_events()).await }
        });

        write_frame(&mut client, OP_HANDSHAKE, br#"{"v":1,"client_id":"123"}"#)
            .await
            .unwrap();
        let (opcode, payload) = read_frame(&mut client).await.unwrap().unwrap();
        assert_eq!(opcode, OP_CLOSE);
        let close: Value = serde_json::from_slice(&payload).unwrap();
        assert_eq!(close["code"], 4003);
        drop(client);
        task.await.unwrap();
    }
}
