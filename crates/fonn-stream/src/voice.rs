//! The stream-specific voice gateway connection.
//!
//! Discord serves a Go Live stream from a voice server of its own. This
//! connection identifies as a screen stream, discovers the UDP address,
//! agrees transport encryption, and runs DAVE for the stream's MLS group.
//!
//! After the handshake the websocket is split: a writer task owns the sink
//! and sends heartbeats, and a reader task owns the stream and drives DAVE.
//! Workers talk to it through non-blocking channels, so a frame send never
//! blocks incoming RTCP.

use std::net::IpAddr;
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

use crate::dave::{Dave, DaveOut, VideoCodec};
use crate::rtp::{Transport, TransportMode, H264, H264_RTX, OPUS, STREAM_RID};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Sink = SplitSink<Socket, Message>;
type Stream = SplitStream<Socket>;

const HANDSHAKE: Duration = Duration::from_secs(25);
const DISCOVERY_WAITS: [Duration; 5] = [
    Duration::from_millis(250),
    Duration::from_secs(1),
    Duration::from_millis(1250),
    Duration::from_millis(1250),
    Duration::from_millis(1250),
];

enum Outbound {
    Text(String),
    Binary(Vec<u8>),
}

/// What a stream connection identifies as.
#[derive(Debug, Clone)]
pub struct StreamIdentity {
    pub endpoint: String,
    pub server_id: String,
    pub user_id: String,
    pub session_id: String,
    pub token: String,
    pub user: u64,
    /// The stream's DAVE group id, as far as it is known.
    pub group: u64,
}

/// A stream voice connection after its handshake.
pub struct StreamVoice {
    pub udp: Arc<UdpSocket>,
    pub transport: Arc<Mutex<Transport>>,
    pub dave: Arc<Mutex<Dave>>,
    pub ssrc: u32,
    pub video_ssrc: u32,
    pub rtx_ssrc: u32,
    /// SSRC of the stream's Opus audio track, once the sender announces it.
    pub audio_ssrc: Arc<AtomicU32>,
    pub codec: VideoCodec,
    pub user_id: u64,
    outbound: mpsc::Sender<Outbound>,
    pub events: mpsc::Receiver<(u8, Value)>,
    reader: tokio::task::JoinHandle<()>,
    writer: tokio::task::JoinHandle<()>,
}

impl Drop for StreamVoice {
    fn drop(&mut self) {
        self.reader.abort();
        self.writer.abort();
    }
}

enum Early {
    Json(u8, Value),
    Binary(u8, Vec<u8>),
}

impl StreamVoice {
    /// Identifies, offers H.264, and agrees transport encryption and DAVE.
    /// `encode` is true for a share and false for a watch.
    pub async fn open(identity: &StreamIdentity, encode: bool) -> Result<Self, String> {
        let url = format!(
            "wss://{}/?v=8",
            identity
                .endpoint
                .trim_start_matches("wss://")
                .trim_end_matches('/')
        );
        eprintln!("[stream] connecting to {url}");
        let (mut ws, _) = tokio::time::timeout(HANDSHAKE, connect_async(&url))
            .await
            .map_err(|_| "the stream server did not answer".to_string())?
            .map_err(|error| format!("could not reach the stream server: {error}"))?;

        send_raw(
            &mut ws,
            json!({
                "op": 0,
                "d": {
                    "server_id": identity.server_id,
                    "user_id": identity.user_id,
                    "session_id": identity.session_id,
                    "token": identity.token,
                    "video": true,
                    "streams": [{"type": "screen", "rid": STREAM_RID, "quality": 100}],
                    "max_dave_protocol_version": davey::DAVE_PROTOCOL_VERSION,
                }
            }),
        )
        .await?;

        let mut early = vec![];
        let (interval, ready) = tokio::time::timeout(HANDSHAKE, async {
            let mut interval = None;
            let mut ready = None;
            while interval.is_none() || ready.is_none() {
                let (op, data, bytes) = read_raw(&mut ws).await?;
                match (op, bytes) {
                    (8, None) => {
                        interval = data
                            .get("heartbeat_interval")
                            .and_then(Value::as_f64)
                            .map(|ms| Duration::from_secs_f64((ms / 1000.0).max(1.0)));
                    }
                    (2, None) => ready = Some(data),
                    (op, Some(payload)) => early.push(Early::Binary(op, payload)),
                    (op, None) => early.push(Early::Json(op, data)),
                }
            }
            Ok::<_, String>((
                interval.unwrap_or(Duration::from_millis(41_250)),
                ready.unwrap_or_default(),
            ))
        })
        .await
        .map_err(|_| "the stream server took too long to connect".to_string())??;
        let interval = interval.max(Duration::from_secs(1));

        let ssrc = ready
            .get("ssrc")
            .and_then(Value::as_u64)
            .ok_or_else(|| "the stream server sent no SSRC".to_string())? as u32;
        let ip: IpAddr = ready
            .get("ip")
            .and_then(Value::as_str)
            .ok_or_else(|| "the stream server sent no address".to_string())?
            .parse()
            .map_err(|_| "the stream server sent an invalid address".to_string())?;
        let port = ready
            .get("port")
            .and_then(Value::as_u64)
            .ok_or_else(|| "the stream server sent no port".to_string())? as u16;
        let modes = ready
            .get("modes")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str);
        let mode = TransportMode::PREFERRED
            .into_iter()
            .find(|mode| modes.clone().any(|offered| offered == mode.as_wire()))
            .ok_or_else(|| "the stream server offers no encryption we support".to_string())?;
        let stream = ready.get("streams").and_then(|s| s.get(0));
        let video_ssrc = stream
            .and_then(|s| s.get("ssrc"))
            .and_then(Value::as_u64)
            .map_or(ssrc.wrapping_add(1), |value| value as u32);
        let rtx_ssrc = stream
            .and_then(|s| s.get("rtx_ssrc"))
            .and_then(Value::as_u64)
            .map_or(ssrc.wrapping_add(2), |value| value as u32);

        let udp = Arc::new(
            UdpSocket::bind(if ip.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" })
                .await
                .map_err(|error| format!("could not bind UDP: {error}"))?,
        );
        udp.connect((ip, port))
            .await
            .map_err(|error| format!("could not reach the stream server: {error}"))?;
        let (address, port) = discover(&udp, ssrc).await?;
        send_raw(
            &mut ws,
            json!({
                "op": 1,
                "d": {
                    "protocol": "udp",
                    "codecs": codecs(encode),
                    "data": {
                        "address": address.to_string(),
                        "port": port,
                        "mode": mode.as_wire(),
                    },
                }
            }),
        )
        .await?;

        let session = tokio::time::timeout(HANDSHAKE, async {
            loop {
                let (op, data, bytes) = read_raw(&mut ws).await?;
                match (op, bytes) {
                    (4, None) => break Ok::<Value, String>(data),
                    (op, Some(payload)) => early.push(Early::Binary(op, payload)),
                    (op, None) => early.push(Early::Json(op, data)),
                }
            }
        })
        .await
        .map_err(|_| "the stream server took too long to describe the session".to_string())??;

        let key: Vec<u8> = session
            .get("secret_key")
            .and_then(Value::as_array)
            .ok_or_else(|| "the stream server sent no key".to_string())?
            .iter()
            .filter_map(|byte| byte.as_u64().map(|byte| byte as u8))
            .collect();
        let chosen = session
            .get("mode")
            .and_then(Value::as_str)
            .and_then(TransportMode::from_wire)
            .unwrap_or(mode);
        let transport = Transport::new(chosen, &key).map_err(|error| error.to_string())?;
        let dave_version = session
            .get("dave_protocol_version")
            .and_then(Value::as_u64)
            .unwrap_or(0) as u16;
        if let Some(name) = session.get("video_codec").and_then(Value::as_str) {
            if name != "H264" {
                return Err(format!("Discord selected {name} video, not H264"));
            }
        }

        let mut dave = Dave::new(identity.user, identity.group);
        for out in dave.start(dave_version) {
            send_dave_raw(&mut ws, out).await?;
        }
        for event in early {
            let outs = match event {
                Early::Json(op, data) => dave.handle_json(op, &data),
                Early::Binary(op, payload) => dave.handle_binary(op, &payload),
            };
            for out in outs {
                send_dave_raw(&mut ws, out).await?;
            }
        }
        let dave = Arc::new(Mutex::new(dave));

        let (sink, stream) = ws.split();
        let (outbound, outbound_rx) = mpsc::channel(128);
        let (events_tx, events) = mpsc::channel(64);
        let seq = Arc::new(AtomicI64::new(-1));
        let reader = tokio::spawn(reader_task(
            stream,
            Arc::clone(&dave),
            outbound.clone(),
            events_tx,
            Arc::clone(&seq),
        ));
        let writer = tokio::spawn(writer_task(sink, outbound_rx, seq, interval));
        Ok(Self {
            udp,
            transport: Arc::new(Mutex::new(transport)),
            dave,
            ssrc,
            video_ssrc,
            rtx_ssrc,
            audio_ssrc: Arc::new(AtomicU32::new(0)),
            codec: VideoCodec::H264,
            user_id: identity.user,
            outbound,
            events,
            reader,
            writer,
        })
    }

    /// Takes the interesting-message receiver so a worker can select on it
    /// without borrowing the whole connection.
    pub fn take_events(&mut self) -> mpsc::Receiver<(u8, Value)> {
        let (_tx, rx) = mpsc::channel(1);
        std::mem::replace(&mut self.events, rx)
    }

    pub fn send_json(&self, op: u8, data: Value) -> Result<(), String> {
        let text = json!({ "op": op, "d": data }).to_string();
        self.outbound
            .try_send(Outbound::Text(text))
            .map_err(|_| "the stream connection is closed".to_string())
    }

    pub fn send_binary(&self, op: u8, payload: &[u8]) -> Result<(), String> {
        let mut message = Vec::with_capacity(1 + payload.len());
        message.push(op);
        message.extend_from_slice(payload);
        self.outbound
            .try_send(Outbound::Binary(message))
            .map_err(|_| "the stream connection is closed".to_string())
    }
}

async fn writer_task(
    mut sink: Sink,
    mut outbound: mpsc::Receiver<Outbound>,
    seq: Arc<AtomicI64>,
    interval: Duration,
) {
    let mut heartbeat = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    loop {
        tokio::select! {
            message = outbound.recv() => {
                let some = match message {
                    Some(Outbound::Text(text)) => sink.send(Message::Text(text.into())).await,
                    Some(Outbound::Binary(bytes)) => sink.send(Message::Binary(bytes.into())).await,
                    None => break,
                };
                if some.is_err() {
                    break;
                }
            }
            _ = heartbeat.tick() => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |since| since.as_millis() as u64);
                let text = json!({
                    "op": 3,
                    "d": { "t": now, "seq_ack": seq.load(Ordering::Relaxed) }
                })
                .to_string();
                if sink.send(Message::Text(text.into())).await.is_err() {
                    break;
                }
            }
        }
    }
    let _ = sink.close().await;
}

async fn reader_task(
    mut stream: Stream,
    dave: Arc<Mutex<Dave>>,
    outbound: mpsc::Sender<Outbound>,
    events: mpsc::Sender<(u8, Value)>,
    seq: Arc<AtomicI64>,
) {
    while let Some(message) = stream.next().await {
        match message {
            Ok(Message::Text(text)) => {
                let value: Value = match serde_json::from_str(&text) {
                    Ok(value) => value,
                    Err(error) => {
                        eprintln!("[stream] unreadable voice message: {error}");
                        continue;
                    }
                };
                if let Some(number) = value.get("seq").and_then(Value::as_u64) {
                    seq.store(number as i64, Ordering::Relaxed);
                }
                let op = value.get("op").and_then(Value::as_u64).unwrap_or(u64::MAX) as u8;
                let data = value.get("d").cloned().unwrap_or(Value::Null);
                let outs = dave.lock().unwrap().handle_json(op, &data);
                send_outs(&outbound, outs).await;
                if (11..=14).contains(&op) {
                    let _ = events.try_send((op, data));
                }
            }
            Ok(Message::Binary(bytes)) => {
                if let Some((number, op, payload)) = parse_binary(&bytes) {
                    seq.store(i64::from(number), Ordering::Relaxed);
                    let outs = dave.lock().unwrap().handle_binary(op, payload);
                    send_outs(&outbound, outs).await;
                }
            }
            Ok(Message::Close(frame)) => {
                if let Some(frame) = frame {
                    eprintln!(
                        "[stream] the stream server closed the connection: {} {}",
                        frame.code, frame.reason
                    );
                }
                break;
            }
            Err(error) => {
                eprintln!("[stream] stream server error: {error}");
                break;
            }
            _ => {}
        }
    }
}

async fn send_outs(outbound: &mpsc::Sender<Outbound>, outs: Vec<DaveOut>) {
    for out in outs {
        let message = match out {
            DaveOut::Json { op, data } => {
                Outbound::Text(json!({ "op": op, "d": data }).to_string())
            }
            DaveOut::Binary { op, payload } => {
                let mut message = Vec::with_capacity(1 + payload.len());
                message.push(op);
                message.extend_from_slice(&payload);
                Outbound::Binary(message)
            }
        };
        if outbound.send(message).await.is_err() {
            break;
        }
    }
}

async fn send_raw(ws: &mut Socket, value: Value) -> Result<(), String> {
    ws.send(Message::Text(value.to_string().into()))
        .await
        .map_err(|error| format!("could not write to the stream server: {error}"))
}

async fn send_dave_raw(ws: &mut Socket, out: DaveOut) -> Result<(), String> {
    match out {
        DaveOut::Json { op, data } => send_raw(ws, json!({ "op": op, "d": data })).await,
        DaveOut::Binary { op, payload } => {
            let mut message = Vec::with_capacity(1 + payload.len());
            message.push(op);
            message.extend_from_slice(&payload);
            ws.send(Message::Binary(message.into()))
                .await
                .map_err(|error| format!("could not write to the stream server: {error}"))
        }
    }
}

async fn read_raw(ws: &mut Socket) -> Result<(u8, Value, Option<Vec<u8>>), String> {
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                let value: Value = serde_json::from_str(&text)
                    .map_err(|error| format!("unreadable voice message: {error}"))?;
                let op = value.get("op").and_then(Value::as_u64).unwrap_or(u64::MAX) as u8;
                return Ok((op, value.get("d").cloned().unwrap_or(Value::Null), None));
            }
            Some(Ok(Message::Binary(bytes))) => {
                if let Some((_, op, payload)) = parse_binary(&bytes) {
                    return Ok((op, Value::Null, Some(payload.to_vec())));
                }
            }
            Some(Ok(Message::Close(frame))) => {
                return Err(match frame {
                    Some(frame) => format!(
                        "the stream server closed the connection: {} {}",
                        frame.code, frame.reason
                    ),
                    None => "the stream server closed the connection".to_string(),
                });
            }
            Some(Err(error)) => return Err(format!("stream server error: {error}")),
            _ => {}
        }
    }
}

fn parse_binary(bytes: &[u8]) -> Option<(u16, u8, &[u8])> {
    let ([high, low], rest) = bytes.split_first_chunk::<2>()?;
    let (&op, payload) = rest.split_first()?;
    Some((u16::from_be_bytes([*high, *low]), op, payload))
}

fn codecs(encode: bool) -> Value {
    json!([
        { "name": "opus", "type": "audio", "priority": 1000, "payload_type": OPUS },
        {
            "name": "H264",
            "type": "video",
            "priority": 1000,
            "payload_type": H264,
            "rtx_payload_type": H264_RTX,
            "encode": encode,
            "decode": !encode,
        }
    ])
}

async fn discover(udp: &UdpSocket, ssrc: u32) -> Result<(IpAddr, u16), String> {
    let mut request = [0u8; 74];
    request[..2].copy_from_slice(&1u16.to_be_bytes());
    request[2..4].copy_from_slice(&70u16.to_be_bytes());
    request[4..8].copy_from_slice(&ssrc.to_be_bytes());
    let mut answer = [0u8; 1500];
    for wait in DISCOVERY_WAITS {
        udp.send(&request)
            .await
            .map_err(|error| format!("could not discover the stream address: {error}"))?;
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            match tokio::time::timeout_at(deadline, udp.recv(&mut answer)).await {
                Err(_) => break,
                Ok(Err(error)) => {
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionRefused
                    ) {
                        continue;
                    }
                    return Err(format!("could not read the stream address: {error}"));
                }
                Ok(Ok(length)) => {
                    if let Some(found) = parse_discovery(&answer[..length]) {
                        return Ok(found);
                    }
                }
            }
        }
    }
    Err("the stream server did not answer address discovery".to_string())
}

fn parse_discovery(answer: &[u8]) -> Option<(IpAddr, u16)> {
    let answer = answer.get(..74)?;
    if u16::from_be_bytes([answer[0], answer[1]]) != 2 {
        return None;
    }
    let address = &answer[8..72];
    let end = address
        .iter()
        .position(|&byte| byte == 0)
        .unwrap_or(address.len());
    let ip = std::str::from_utf8(&address[..end]).ok()?.parse().ok()?;
    Some((ip, u16::from_be_bytes([answer[72], answer[73]])))
}

/// The DAVE group a stream connection should use before its messages name
/// one: Discord numbers it just before the RTC server id.
pub fn group_for(rtc_server_id: Option<&str>, channel_id: u64) -> u64 {
    rtc_server_id
        .and_then(|id| id.parse::<u64>().ok())
        .map_or(channel_id, |id| id.saturating_sub(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovery_answers_are_parsed() {
        let mut answer = [0u8; 74];
        answer[..2].copy_from_slice(&2u16.to_be_bytes());
        answer[8..19].copy_from_slice(b"203.0.113.5");
        answer[72..74].copy_from_slice(&50_000u16.to_be_bytes());
        let (ip, port) = parse_discovery(&answer).unwrap();
        assert_eq!(ip.to_string(), "203.0.113.5");
        assert_eq!(port, 50_000);
        assert!(parse_discovery(&[0; 10]).is_none());
    }

    #[test]
    fn binary_messages_split_sequence_and_opcode() {
        let bytes = [0, 7, 27, 1, 2, 3];
        let (seq, op, payload) = parse_binary(&bytes).unwrap();
        assert_eq!(seq, 7);
        assert_eq!(op, 27);
        assert_eq!(payload, &[1, 2, 3]);
    }

    #[test]
    fn the_group_is_before_the_rtc_server() {
        assert_eq!(group_for(Some("55"), 9), 54);
        assert_eq!(group_for(None, 9), 9);
    }
}
