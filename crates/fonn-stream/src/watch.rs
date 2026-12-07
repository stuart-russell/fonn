//! The incoming Go Live worker: receive, reorder, decrypt, decode, preview.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use tokio::net::UdpSocket;

use crate::decode::Decoder;
use crate::jpeg::Preview;
use crate::packet::Assembler;
use crate::reorder::{OwnedRtp, Reorder};
use crate::rtp::{self, Transport, HEADER, RTCP_CLEAR};
use crate::voice::StreamVoice;
use crate::StreamEvent;

const PREVIEW_INTERVAL: Duration = Duration::from_millis(33);
const KEYFRAME_GAP: Duration = Duration::from_millis(500);

enum Incoming {
    Rtp(OwnedRtp),
    Rtcp(Vec<u8>),
}

pub async fn run(
    key: String,
    mut voice: StreamVoice,
    streamer: u64,
    events: tokio::sync::broadcast::Sender<StreamEvent>,
    mut pause: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    voice.send_json(15, serde_json::json!({ "any": 100 }))?;
    let _ = events.send(StreamEvent::WatchStarted {
        stream_key: key.clone(),
        user_id: streamer.to_string(),
        codec: "H264".to_string(),
    });

    let (tx, mut rx) = tokio::sync::mpsc::channel(256);
    let reader = tokio::spawn(udp_reader(voice.udp.clone(), voice.transport.clone(), tx));
    let mut messages = voice.take_events();
    let mut reorder = Reorder::default();
    let mut assembler = Assembler::new();
    let mut decoder = Decoder::new()?;
    let mut preview = Preview::new(960, 540);
    let mut last_preview: Option<Instant> = None;
    let mut last_keyframe: Option<Instant> = None;
    let mut report = tokio::time::interval(Duration::from_secs(1));
    request_keyframe(&voice, &mut last_keyframe).await;

    let result = loop {
        tokio::select! {
            _ = report.tick() => {
                let (highest, lost) = reorder.counts().unwrap_or((0, 0));
                let report = rtp::receiver_report(
                    voice.ssrc,
                    voice.video_ssrc,
                    (highest, lost, 0),
                    (0, 0),
                );
                let _ = send_sealed(&voice.udp, &voice.transport, report, RTCP_CLEAR).await;
            }
            incoming = rx.recv() => {
                match incoming {
                    Some(Incoming::Rtp(packet)) => {
                        let now = Instant::now();
                        reorder.insert(packet, now);
                        let (ready, skipped) = reorder.ready(now);
                        if skipped > 0 {
                            assembler.wait_for_keyframe();
                            request_keyframe(&voice, &mut last_keyframe).await;
                        }
                        for packet in ready {
                            let pushed = assembler.push(&packet.borrowed());
                            if pushed.lost {
                                request_keyframe(&voice, &mut last_keyframe).await;
                            }
                            let Some(frame) = pushed.frame else { continue };
                            let decrypted = {
                                let mut dave = voice.dave.lock().unwrap();
                                dave.decrypt(streamer, frame.data)
                            };
                            let Some(decrypted) = decrypted else {
                                assembler.wait_for_keyframe();
                                request_keyframe(&voice, &mut last_keyframe).await;
                                continue;
                            };
                            let Some(decoded) = decoder.decode(&decrypted)? else { continue };
                            if *pause.borrow() {
                                continue;
                            }
                            let now = Instant::now();
                            if last_preview.is_some_and(|last| now.duration_since(last) < PREVIEW_INTERVAL) {
                                continue;
                            }
                            last_preview = Some(now);
                            let (width, height, jpeg) = preview.frame(
                                decoded.width,
                                decoded.height,
                                &decoded.rgba,
                                80,
                            )?;
                            let jpeg_base64 = base64::engine::general_purpose::STANDARD.encode(jpeg);
                            let _ = events.send(StreamEvent::Frame {
                                stream_key: key.clone(),
                                user_id: streamer.to_string(),
                                width,
                                height,
                                jpeg_base64,
                            });
                        }
                        let asking = reorder.to_ask(now);
                        if !asking.is_empty() {
                            let nack = rtp::nack(voice.ssrc, voice.video_ssrc, &asking);
                            let _ = send_sealed(&voice.udp, &voice.transport, nack, RTCP_CLEAR).await;
                        }
                    }
                    Some(Incoming::Rtcp(packet)) => {
                        if let Some(reception) = rtp::reception(&packet, voice.video_ssrc) {
                            let _ = reception;
                        }
                    }
                    None => break Ok(()),
                }
            }
            message = messages.recv() => {
                match message {
                    Some((12, data)) => {
                        if let Some(ssrc) = data.get("video_ssrc").and_then(|v| v.as_u64()) {
                            voice.video_ssrc = ssrc as u32;
                        }
                        if let Some(ssrc) = data.get("rtx_ssrc").and_then(|v| v.as_u64()) {
                            voice.rtx_ssrc = ssrc as u32;
                        }
                    }
                    Some((14, data)) => {
                        if let Some(codec) = data.get("video_codec").and_then(|v| v.as_str()) {
                            if codec != "H264" {
                                break Err(format!("the stream switched to {codec}, not H264"));
                            }
                        }
                    }
                    Some(_) => {}
                    None => break Err("the stream server closed the connection".to_string()),
                }
            }
            changed = pause.changed() => {
                if changed.is_err() {
                    break Ok(());
                }
                if *pause.borrow() {
                    assembler.wait_for_keyframe();
                    request_keyframe(&voice, &mut last_keyframe).await;
                }
            }
        }
    };
    reader.abort();
    result
}

async fn request_keyframe(voice: &StreamVoice, last: &mut Option<Instant>) {
    let now = Instant::now();
    if last.is_some_and(|at| now.duration_since(at) < KEYFRAME_GAP) {
        return;
    }
    *last = Some(now);
    let pli = rtp::picture_loss(voice.ssrc, voice.video_ssrc);
    let _ = send_sealed(&voice.udp, &voice.transport, pli, RTCP_CLEAR).await;
}

async fn send_sealed(
    udp: &UdpSocket,
    transport: &Mutex<Transport>,
    mut packet: Vec<u8>,
    clear: usize,
) -> Result<(), String> {
    {
        let mut transport = transport.lock().unwrap();
        transport.seal(&mut packet, clear)?;
    }
    udp.send(&packet)
        .await
        .map(|_| ())
        .map_err(|error| format!("could not send a stream packet: {error}"))
}

async fn udp_reader(
    udp: Arc<UdpSocket>,
    transport: Arc<Mutex<Transport>>,
    tx: tokio::sync::mpsc::Sender<Incoming>,
) {
    let mut buffer = vec![0u8; 2048];
    loop {
        let length = match udp.recv(&mut buffer).await {
            Ok(length) => length,
            Err(_) => break,
        };
        let is_rtcp = rtp::is_rtcp(&buffer[..length]);
        let clear = if is_rtcp {
            RTCP_CLEAR
        } else {
            rtp::rtp_clear_len(&buffer[..length]).unwrap_or(HEADER)
        };
        let opened = {
            let transport = transport.lock().unwrap();
            transport
                .open(&mut buffer[..length], clear)
                .map(<[u8]>::to_vec)
        };
        let Some(packet) = opened else {
            continue;
        };
        let incoming = if is_rtcp {
            Incoming::Rtcp(packet)
        } else if let Some(parsed) = rtp::parse(&packet) {
            Incoming::Rtp(OwnedRtp::from(parsed))
        } else {
            continue;
        };
        if tx.send(incoming).await.is_err() {
            break;
        }
    }
}
