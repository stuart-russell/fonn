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
    eprintln!(
        "[stream] watching {key} as {streamer}; DAVE {}",
        voice.dave.lock().unwrap().status()
    );

    let (tx, mut rx) = tokio::sync::mpsc::channel(256);
    let reader = tokio::spawn(udp_reader(voice.udp.clone(), voice.transport.clone(), tx));
    let mut messages = voice.take_events();
    let mut reorder = Reorder::default();
    let mut assembler = Assembler::new();
    let mut decoder = Decoder::new()?;
    let mut preview = Preview::new(3840, 2160);
    let mut last_keyframe: Option<Instant> = None;
    let mut rtp_count = 0u64;
    let mut frame_count = 0u64;
    let mut previews = 0u32;
    let mut last_preview_at: Option<Instant> = None;
    let mut stats_at = Instant::now();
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
                        rtp_count += 1;
                        if rtp_count == 1 {
                            eprintln!(
                                "[stream] first RTP seq {} ts {} len {} ssrc {}",
                                packet.sequence,
                                packet.timestamp,
                                packet.payload.len(),
                                packet.ssrc
                            );
                        } else if rtp_count.is_multiple_of(250) {
                            eprintln!("[stream] received {rtp_count} RTP packets");
                        }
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
                                eprintln!("[stream] frame lost or damaged; asking for a keyframe");
                                request_keyframe(&voice, &mut last_keyframe).await;
                            }
                            let Some(frame) = pushed.frame else { continue };
                            frame_count += 1;
                            if frame_count <= 5 || frame_count.is_multiple_of(100) {
                                let types: Vec<u8> = crate::packet::nal_units(&frame.data)
                                    .iter()
                                    .filter_map(|unit| unit.first().map(|header| header & 0x1f))
                                    .collect();
                                eprintln!(
                                    "[stream] assembled frame {frame_count}: {} bytes, keyframe {}, ts {}, NAL {:?}",
                                    frame.data.len(),
                                    frame.keyframe,
                                    frame.timestamp,
                                    types
                                );
                            }
                            let size = frame.data.len();
                            let decrypted = {
                                let mut dave = voice.dave.lock().unwrap();
                                dave.decrypt(streamer, frame.data)
                            };
                            let Some(decrypted) = decrypted else {
                                let reason = voice
                                    .dave
                                    .lock()
                                    .unwrap()
                                    .unreadable
                                    .clone()
                                    .unwrap_or_else(|| "no decryptor".to_string());
                                eprintln!("[stream] decrypt failed for {size} bytes: {reason}");
                                assembler.wait_for_keyframe();
                                request_keyframe(&voice, &mut last_keyframe).await;
                                continue;
                            };
                            let Some(decoded) = decoder.decode(&decrypted)? else {
                                eprintln!("[stream] frame did not produce a picture; asking for a keyframe");
                                request_keyframe(&voice, &mut last_keyframe).await;
                                continue;
                            };
                            if frame_count == 1 {
                                eprintln!(
                                    "[stream] first picture {}x{}",
                                    decoded.width, decoded.height
                                );
                            }
                            if *pause.borrow() {
                                continue;
                            }
                            // Pace JPEG encodes: decode runs for every frame
                            // (reference frames), but encoding + emit at most
                            // ~30/s and skipping encodes when behind keeps the
                            // receive loop draining the socket instead of
                            // backing up the RTP channel and losing packets.
                            let now = Instant::now();
                            if !frame.keyframe
                                && last_preview_at
                                    .map(|at| now.duration_since(at) < Duration::from_millis(33))
                                    .unwrap_or(false)
                            {
                                continue;
                            }
                            last_preview_at = Some(now);
                            let previewed = preview.frame(
                                decoded.width,
                                decoded.height,
                                &decoded.rgba,
                                85,
                            );
                            let (width, height, jpeg) = match previewed {
                                Ok(preview) => preview,
                                Err(error) => {
                                    eprintln!("[stream] preview failed: {error}");
                                    continue;
                                }
                            };
                            let jpeg_base64 = base64::engine::general_purpose::STANDARD.encode(jpeg);
                            if events
                                .send(StreamEvent::Frame {
                                    stream_key: key.clone(),
                                    user_id: streamer.to_string(),
                                    width,
                                    height,
                                    jpeg_base64,
                                })
                                .is_err()
                            {
                                eprintln!("[stream] no frame receivers");
                            }
                            previews += 1;
                            if stats_at.elapsed() >= Duration::from_secs(5) {
                                eprintln!(
                                    "[stream] {:.1} previews/s, {} RTP, {} frames",
                                    f64::from(previews) / stats_at.elapsed().as_secs_f64(),
                                    rtp_count,
                                    frame_count
                                );
                                previews = 0;
                                stats_at = Instant::now();
                            }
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
                        eprintln!("[stream] video attributes: {}", data.to_string().chars().take(240).collect::<String>());
                        if let Some(ssrc) = data.get("video_ssrc").and_then(|v| v.as_u64()) {
                            voice.video_ssrc = ssrc as u32;
                        }
                        if let Some(ssrc) = data.get("rtx_ssrc").and_then(|v| v.as_u64()) {
                            voice.rtx_ssrc = ssrc as u32;
                        }
                    }
                    Some((14, data)) => {
                        eprintln!("[stream] session update: {}", data.to_string().chars().take(240).collect::<String>());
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
            // A stream connection carries the stream's Opus audio on its own
            // SSRC. The assembler only understands H.264; passing audio into
            // it damages every video frame.
            if parsed.payload_type == rtp::H264 {
                Incoming::Rtp(OwnedRtp::from(parsed))
            } else if parsed.payload_type == rtp::H264_RTX {
                // RFC 4588: the RTX payload starts with the original sequence
                // number, then the original payload. Put it back into the
                // media stream so a NACK can repair a gap.
                let payload = parsed.payload;
                if payload.len() < 2 {
                    continue;
                }
                let sequence = u16::from_be_bytes([payload[0], payload[1]]);
                Incoming::Rtp(OwnedRtp {
                    payload_type: rtp::H264,
                    marker: parsed.marker,
                    sequence,
                    timestamp: parsed.timestamp,
                    ssrc: parsed.ssrc,
                    payload: payload[2..].to_vec(),
                })
            } else {
                continue;
            }
        } else {
            continue;
        };
        if tx.send(incoming).await.is_err() {
            break;
        }
    }
}
