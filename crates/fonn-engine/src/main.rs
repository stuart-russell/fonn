use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use clap::Parser;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::broadcast;

use fonn_http::{CaptchaSolution, LoginError};
use fonn_model::Presence;
use fonn_protocol::{Event, HelloParams, HelloResult, Request, Response, PROTOCOL_VERSION};
use fonn_runtime::{EventSink, Runtime, RuntimeConfig, RuntimeEvent};

#[derive(Parser, Debug)]
struct Args {
    /// Unix socket to listen on (defaults to $XDG_RUNTIME_DIR/fonn/engine.sock).
    #[arg(long)]
    socket: Option<PathBuf>,
    /// TCP address to listen on, e.g. 127.0.0.1:8765. Takes precedence over --socket.
    #[arg(long)]
    tcp: Option<String>,
    /// Shared token required in the hello request (recommended for TCP).
    #[arg(long)]
    token: Option<String>,
    /// Data directory for the cache (defaults to $XDG_DATA_HOME/fonn).
    #[arg(long)]
    data_dir: Option<PathBuf>,
}

struct EngineSink {
    events: broadcast::Sender<Event>,
    seq: AtomicU64,
}

impl EventSink for EngineSink {
    fn emit(&self, event: RuntimeEvent) {
        let (name, data) = match event {
            RuntimeEvent::MessageCreate(payload) => ("message.create", to_json(payload)),
            RuntimeEvent::MessageUpdate(payload) => ("message.update", to_json(payload)),
            RuntimeEvent::MessageDelete(payload) => ("message.delete", to_json(payload)),
            RuntimeEvent::MessageDeleteBulk(payload) => ("message.delete_bulk", to_json(payload)),
            RuntimeEvent::PresenceInit(payload) => ("presence.init", to_json(payload)),
            RuntimeEvent::PresenceUpdate(payload) => ("presence.update", to_json(payload)),
            RuntimeEvent::VoiceStateUpdate(payload) => ("voice.state", to_json(payload)),
            RuntimeEvent::VoiceServerUpdate(payload) => ("voice.server_update", to_json(payload)),
            RuntimeEvent::VoiceConnected {
                guild_id,
                channel_id,
            } => (
                "voice.connected",
                json!({ "guild_id": guild_id, "channel_id": channel_id }),
            ),
            RuntimeEvent::VoiceDisconnected { guild_id } => {
                ("voice.disconnected", json!({ "guild_id": guild_id }))
            }
            RuntimeEvent::VoiceError { guild_id, message } => (
                "voice.error",
                json!({ "guild_id": guild_id, "message": message }),
            ),
            RuntimeEvent::VoiceSelfState {
                guild_id,
                channel_id,
                muted,
                deafened,
            } => (
                "voice.self_state",
                json!({
                    "guild_id": guild_id,
                    "channel_id": channel_id,
                    "muted": muted,
                    "deafened": deafened,
                }),
            ),
            RuntimeEvent::VoiceMicLevel {
                level,
                muted,
                deafened,
            } => (
                "voice.mic_level",
                json!({ "level": level, "muted": muted, "deafened": deafened }),
            ),
            RuntimeEvent::RpcStatus {
                enabled,
                path,
                error,
            } => (
                "rpc.status",
                json!({ "enabled": enabled, "path": path, "error": error }),
            ),
            RuntimeEvent::RpcActivity { activity } => {
                ("rpc.activity", json!({ "activity": activity }))
            }
            RuntimeEvent::StreamCreate(payload) => ("stream.create", to_json(payload)),
            RuntimeEvent::StreamUpdate(payload) => ("stream.update", to_json(payload)),
            RuntimeEvent::StreamDelete(payload) => ("stream.delete", to_json(payload)),
            RuntimeEvent::StreamServerUpdate(payload) => ("stream.server_update", to_json(payload)),
            RuntimeEvent::StreamShareStarted {
                stream_key,
                source,
                width,
                height,
                fps,
            } => (
                "stream.share_started",
                json!({
                    "stream_key": stream_key,
                    "source": source,
                    "width": width,
                    "height": height,
                    "fps": fps,
                }),
            ),
            RuntimeEvent::StreamShareStopped { stream_key } => {
                ("stream.share_stopped", json!({ "stream_key": stream_key }))
            }
            RuntimeEvent::StreamViewers {
                stream_key,
                viewers,
            } => (
                "stream.viewers",
                json!({ "stream_key": stream_key, "viewers": viewers }),
            ),
            RuntimeEvent::StreamWatchStarted {
                stream_key,
                user_id,
                codec,
            } => (
                "stream.watch_started",
                json!({ "stream_key": stream_key, "user_id": user_id, "codec": codec }),
            ),
            RuntimeEvent::StreamWatchStopped { stream_key } => {
                ("stream.watch_stopped", json!({ "stream_key": stream_key }))
            }
            RuntimeEvent::StreamFrame {
                stream_key,
                user_id,
                width,
                height,
                jpeg_base64,
            } => (
                "stream.frame",
                json!({
                    "stream_key": stream_key,
                    "user_id": user_id,
                    "width": width,
                    "height": height,
                    "jpeg_base64": jpeg_base64,
                }),
            ),
            RuntimeEvent::StreamError {
                stream_key,
                message,
            } => (
                "stream.error",
                json!({ "stream_key": stream_key, "message": message }),
            ),
            RuntimeEvent::MembersReady(payload) => ("members.ready", to_json(payload)),
            RuntimeEvent::GuildFoldersUpdated(payload) => {
                ("guild_folders.updated", to_json(payload))
            }
            RuntimeEvent::ServersUpdated(payload) => ("servers.updated", to_json(payload)),
            RuntimeEvent::Notification(payload) => ("notification", to_json(payload)),
        };
        let event = Event {
            event: name.to_string(),
            seq: self.seq.fetch_add(1, Ordering::Relaxed),
            session: "default".to_string(),
            data,
        };
        let _ = self.events.send(event);
    }
}

fn to_json<T: Serialize>(value: T) -> Value {
    serde_json::to_value(value).unwrap_or(Value::Null)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let data_dir = args.data_dir.unwrap_or_else(default_data_dir);
    std::fs::create_dir_all(&data_dir)?;

    let (event_tx, _) = broadcast::channel(512);
    let sink = Arc::new(EngineSink {
        events: event_tx.clone(),
        seq: AtomicU64::new(1),
    });
    let runtime = Arc::new(
        Runtime::new(RuntimeConfig {
            data_dir,
            session_service: "dev.fonn.engine".to_string(),
            event_sink: sink,
        })
        .await?,
    );
    runtime.restore().await;

    if let Some(address) = args.tcp {
        let listener = TcpListener::bind(&address).await?;
        println!("fonn-engine listening on tcp://{address}");
        loop {
            let (stream, _) = listener.accept().await?;
            tokio::spawn(handle_conn(
                stream,
                Arc::clone(&runtime),
                event_tx.subscribe(),
                args.token.clone(),
            ));
        }
    }

    #[cfg(unix)]
    {
        let path = args.socket.unwrap_or_else(default_socket);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if path.exists() {
            std::fs::remove_file(&path)?;
        }
        let listener = UnixListener::bind(&path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
        }
        println!("fonn-engine listening on unix:{}", path.display());
        loop {
            let (stream, _) = listener.accept().await?;
            tokio::spawn(handle_conn(
                stream,
                Arc::clone(&runtime),
                event_tx.subscribe(),
                args.token.clone(),
            ));
        }
    }

    #[cfg(not(unix))]
    {
        let address = args
            .socket
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "127.0.0.1:8765".to_string());
        let listener = TcpListener::bind(&address).await?;
        println!("fonn-engine listening on tcp://{address}");
        loop {
            let (stream, _) = listener.accept().await?;
            tokio::spawn(handle_conn(
                stream,
                Arc::clone(&runtime),
                event_tx.subscribe(),
                args.token.clone(),
            ));
        }
    }
}

async fn handle_conn<S>(
    stream: S,
    runtime: Arc<Runtime>,
    mut events: broadcast::Receiver<Event>,
    token: Option<String>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (reader, mut writer) = tokio::io::split(stream);
    let mut lines = BufReader::new(reader).lines();
    loop {
        tokio::select! {
            line = lines.next_line() => {
                let Ok(Some(line)) = line else { break };
                let Ok(request) = serde_json::from_str::<Request>(&line) else { continue };
                let response = handle_request(&runtime, &token, request).await;
                if send_json(&mut writer, &response).await.is_err() {
                    break;
                }
            }
            event = events.recv() => {
                match event {
                    Ok(event) => {
                        if send_json(&mut writer, &event).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                }
            }
        }
    }
}

async fn send_json<W: AsyncWrite + Unpin>(
    writer: &mut W,
    value: &impl Serialize,
) -> std::io::Result<()> {
    let mut line = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string());
    line.push('\n');
    writer.write_all(line.as_bytes()).await?;
    writer.flush().await
}

fn parse<T: DeserializeOwned>(value: Value) -> Result<T, (String, String)> {
    serde_json::from_value(value).map_err(|error| ("bad_params".to_string(), error.to_string()))
}

fn auth_error(error: LoginError) -> (String, String) {
    ("auth".to_string(), error.to_string())
}

async fn handle_request(
    runtime: &Runtime,
    expected_token: &Option<String>,
    request: Request,
) -> Response {
    let id = request.id;
    let params = request.params;
    let result: Result<Value, (String, String)> = match request.method.as_str() {
        "hello" => match parse::<HelloParams>(params) {
            Ok(hello) if hello.protocol != PROTOCOL_VERSION => Err((
                "protocol_mismatch".to_string(),
                format!(
                    "engine speaks protocol {} but the client asked for {}",
                    PROTOCOL_VERSION, hello.protocol
                ),
            )),
            Ok(hello)
                if expected_token.is_some()
                    && hello.token.as_deref() != expected_token.as_deref() =>
            {
                Err((
                    "unauthorized".to_string(),
                    "invalid engine token".to_string(),
                ))
            }
            Ok(_) => Ok(to_json(HelloResult {
                protocol: PROTOCOL_VERSION,
                server: env!("CARGO_PKG_VERSION").to_string(),
                session_active: runtime.session_status(),
                capabilities: vec!["core".to_string(), "events".to_string()],
            })),
            Err(error) => Err(error),
        },
        "ping" => Ok(json!({ "pong": true })),
        "session.status" => Ok(json!({ "active": runtime.session_status() })),
        "auth.login_password" => {
            #[derive(Deserialize)]
            struct LoginParams {
                username: String,
                password: String,
                #[serde(default)]
                captcha: Option<CaptchaSolution>,
            }
            match parse::<LoginParams>(params) {
                Ok(login) => runtime
                    .login_with_password(&login.username, &login.password, login.captcha)
                    .await
                    .map(to_json)
                    .map_err(auth_error),
                Err(error) => Err(error),
            }
        }
        "auth.qr.start" => runtime.qr_start().await.map(to_json).map_err(auth_error),
        "auth.qr.poll" => {
            #[derive(Deserialize)]
            struct QrPollParams {
                session_id: String,
            }
            match parse::<QrPollParams>(params) {
                Ok(poll) => runtime
                    .qr_poll(&poll.session_id)
                    .await
                    .map(to_json)
                    .map_err(auth_error),
                Err(error) => Err(error),
            }
        }
        "auth.logout" => {
            runtime.logout().await;
            Ok(json!({ "ok": true }))
        }
        "home" => runtime.home().await.map(to_json).map_err(auth_error),
        "channels" => {
            #[derive(Deserialize)]
            struct GuildParams {
                guild_id: String,
            }
            match parse::<GuildParams>(params) {
                Ok(guild) => runtime
                    .channels(&guild.guild_id)
                    .await
                    .map(to_json)
                    .map_err(auth_error),
                Err(error) => Err(error),
            }
        }
        "messages" => {
            #[derive(Deserialize)]
            struct ChannelParams {
                channel_id: String,
            }
            match parse::<ChannelParams>(params) {
                Ok(channel) => runtime
                    .messages(&channel.channel_id)
                    .await
                    .map(to_json)
                    .map_err(auth_error),
                Err(error) => Err(error),
            }
        }
        "message.send" => {
            #[derive(Deserialize)]
            struct SendParams {
                channel_id: String,
                content: String,
            }
            match parse::<SendParams>(params) {
                Ok(message) => runtime
                    .send_message(&message.channel_id, &message.content)
                    .await
                    .map(to_json)
                    .map_err(auth_error),
                Err(error) => Err(error),
            }
        }
        "friends" => runtime.friends().await.map(to_json).map_err(auth_error),
        "presences" => Ok(to_json(runtime.presences())),
        "dm.list" => runtime.dm_channels().await.map(to_json).map_err(auth_error),
        "dm.create" => {
            #[derive(Deserialize)]
            struct DmParams {
                recipient_id: String,
            }
            match parse::<DmParams>(params) {
                Ok(dm) => runtime
                    .create_dm(&dm.recipient_id)
                    .await
                    .map(to_json)
                    .map_err(auth_error),
                Err(error) => Err(error),
            }
        }
        "status.set" => {
            #[derive(Deserialize)]
            struct StatusParams {
                status: String,
            }
            match parse::<StatusParams>(params) {
                Ok(status) => {
                    let presence = match status.status.to_ascii_lowercase().as_str() {
                        "online" => Presence::Online,
                        "idle" => Presence::Idle,
                        "dnd" | "do_not_disturb" => Presence::Dnd,
                        "offline" => Presence::Offline,
                        "invisible" => Presence::Invisible,
                        _ => {
                            return Response::error(
                                id,
                                "bad_params",
                                "status must be online, idle, dnd, offline or invisible",
                            )
                        }
                    };
                    runtime.set_status(presence).await;
                    Ok(json!({ "ok": true }))
                }
                Err(error) => Err(error),
            }
        }
        "voice.join" => {
            #[derive(Deserialize)]
            struct VoiceJoinParams {
                guild_id: String,
                channel_id: String,
            }
            match parse::<VoiceJoinParams>(params) {
                Ok(voice) => runtime
                    .join_voice(&voice.guild_id, &voice.channel_id)
                    .await
                    .map(|_| json!({ "ok": true }))
                    .map_err(|error| ("voice".to_string(), error)),
                Err(error) => Err(error),
            }
        }
        "voice.leave" => {
            #[derive(Deserialize)]
            struct VoiceLeaveParams {
                guild_id: String,
            }
            match parse::<VoiceLeaveParams>(params) {
                Ok(voice) => runtime
                    .leave_voice(&voice.guild_id)
                    .await
                    .map(|_| json!({ "ok": true }))
                    .map_err(|error| ("voice".to_string(), error)),
                Err(error) => Err(error),
            }
        }
        "voice.mute" => {
            #[derive(Deserialize)]
            struct VoiceMuteParams {
                muted: bool,
            }
            match parse::<VoiceMuteParams>(params) {
                Ok(voice) => runtime
                    .set_voice_mute(voice.muted)
                    .await
                    .map(|_| json!({ "ok": true }))
                    .map_err(|error| ("voice".to_string(), error)),
                Err(error) => Err(error),
            }
        }
        "voice.deafen" => {
            #[derive(Deserialize)]
            struct VoiceDeafenParams {
                deafened: bool,
            }
            match parse::<VoiceDeafenParams>(params) {
                Ok(voice) => runtime
                    .set_voice_deafen(voice.deafened)
                    .await
                    .map(|_| json!({ "ok": true }))
                    .map_err(|error| ("voice".to_string(), error)),
                Err(error) => Err(error),
            }
        }
        "voice.devices" => Ok(json!(runtime.voice_devices())),
        "voice.set_devices" => {
            let input = match params.get("input") {
                None => None,
                Some(Value::Null) => Some(None),
                Some(Value::String(name)) => Some(Some(name.clone())),
                Some(_) => {
                    return Response::error(id, "bad_params", "input must be a string or null")
                }
            };
            let output = match params.get("output") {
                None => None,
                Some(Value::Null) => Some(None),
                Some(Value::String(name)) => Some(Some(name.clone())),
                Some(_) => {
                    return Response::error(id, "bad_params", "output must be a string or null")
                }
            };
            if let Some(selection) = input {
                if let Err(error) = runtime.set_voice_input_device(selection).await {
                    return Response::error(id, "voice", error);
                }
            }
            if let Some(selection) = output {
                if let Err(error) = runtime.set_voice_output_device(selection).await {
                    return Response::error(id, "voice", error);
                }
            }
            Ok(json!({ "ok": true }))
        }
        "stream.sources" => Ok(json!(runtime.stream_sources())),
        "stream.start" => {
            #[derive(Deserialize)]
            struct StreamStartParams {
                source_id: String,
                #[serde(default)]
                width: u32,
                #[serde(default)]
                height: u32,
                #[serde(default = "default_stream_fps")]
                fps: u32,
                #[serde(default)]
                bitrate: u32,
            }
            fn default_stream_fps() -> u32 {
                30
            }
            match parse::<StreamStartParams>(params) {
                Ok(start) => {
                    let Some(source) = runtime
                        .stream_sources()
                        .into_iter()
                        .find(|source| source.id == start.source_id)
                    else {
                        return Response::error(id, "bad_params", "unknown source");
                    };
                    let options = fonn_runtime::StreamShareOptions {
                        source,
                        width: start.width,
                        height: start.height,
                        fps: start.fps.clamp(1, 60),
                        bitrate: start.bitrate,
                    };
                    runtime
                        .start_share(options)
                        .await
                        .map(|_| json!({ "ok": true }))
                        .map_err(|error| ("stream".to_string(), error))
                }
                Err(error) => Err(error),
            }
        }
        "stream.stop" => {
            runtime.stop_share().await;
            Ok(json!({ "ok": true }))
        }
        "stream.watch" => {
            #[derive(Deserialize)]
            struct StreamWatchParams {
                stream_key: String,
            }
            match parse::<StreamWatchParams>(params) {
                Ok(watch) => runtime
                    .watch_stream(&watch.stream_key)
                    .await
                    .map(|_| json!({ "ok": true }))
                    .map_err(|error| ("stream".to_string(), error)),
                Err(error) => Err(error),
            }
        }
        "stream.unwatch" => {
            #[derive(Deserialize)]
            struct StreamUnwatchParams {
                stream_key: String,
            }
            match parse::<StreamUnwatchParams>(params) {
                Ok(unwatch) => {
                    runtime.stop_watching(&unwatch.stream_key).await;
                    Ok(json!({ "ok": true }))
                }
                Err(error) => Err(error),
            }
        }
        "stream.pause" => {
            #[derive(Deserialize)]
            struct StreamPauseParams {
                stream_key: String,
                paused: bool,
            }
            match parse::<StreamPauseParams>(params) {
                Ok(pause) => {
                    runtime
                        .set_stream_paused(&pause.stream_key, pause.paused)
                        .await;
                    Ok(json!({ "ok": true }))
                }
                Err(error) => Err(error),
            }
        }
        "rpc.status" => Ok(json!(runtime.rpc_status())),
        "rpc.activity" => Ok(json!({ "activity": runtime.rpc_activity() })),
        "rpc.set_enabled" => {
            #[derive(Deserialize)]
            struct RpcEnabledParams {
                enabled: bool,
            }
            match parse::<RpcEnabledParams>(params) {
                Ok(rpc) => {
                    let active = runtime.set_rpc_enabled(rpc.enabled).await;
                    Ok(json!({ "ok": active, "status": runtime.rpc_status() }))
                }
                Err(error) => Err(error),
            }
        }
        "rest.request" => {
            #[derive(Deserialize)]
            struct RestParams {
                method: String,
                path: String,
                #[serde(default)]
                body: Option<Value>,
            }
            match parse::<RestParams>(params) {
                Ok(rest) => runtime
                    .rest_request(&rest.method, &rest.path, rest.body)
                    .await
                    .map_err(auth_error),
                Err(error) => Err(error),
            }
        }
        "subscribe" => Ok(json!({
            "subscribed": true,
            "topics": params.get("topics").cloned().unwrap_or_else(|| json!([]))
        })),
        other => Err((
            "unknown_method".to_string(),
            format!("unsupported method: {other}"),
        )),
    };

    match result {
        Ok(value) => Response::ok(id, value),
        Err((code, message)) => Response::error(id, code, message),
    }
}

fn default_data_dir() -> PathBuf {
    std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local").join("share"))
        })
        .unwrap_or_else(|| PathBuf::from("."))
        .join("fonn")
}

#[cfg(unix)]
fn default_socket() -> PathBuf {
    std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join("fonn")
        .join("engine.sock")
}

#[cfg(not(unix))]
fn default_socket() -> PathBuf {
    PathBuf::from("127.0.0.1:8765")
}
