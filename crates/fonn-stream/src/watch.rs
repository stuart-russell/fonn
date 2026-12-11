//! The incoming Go Live worker: receive, reorder, decrypt, decode, preview.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc::{Receiver as StdReceiver, SyncSender, TrySendError};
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
    Audio {
        payload: Vec<u8>,
        timestamp: u32,
        sequence: u16,
        ssrc: u32,
    },
}

/// One decrypted frame handed to the decode worker thread.
struct FrameJob {
    data: Vec<u8>,
    keyframe: bool,
    /// RTP timestamp (90kHz clock) for pacing encodes to the source rate.
    timestamp: u32,
    /// Assembled-frame sequence number, for detecting dropped jobs: a gap
    /// breaks the decoder reference chain until the next keyframe.
    index: u64,
}

/// Outcome of a job, reported back to the async receive loop.
enum FrameOutcome {
    Previewed,
    NoPicture,
    Fatal(String),
}

pub async fn run(
    key: String,
    mut voice: StreamVoice,
    streamer: u64,
    events: tokio::sync::broadcast::Sender<StreamEvent>,
    mut pause: tokio::sync::watch::Receiver<bool>,
    audio_sink: Option<Arc<dyn Fn(&[i16]) + Send + Sync>>,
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
    let reader = tokio::spawn(udp_reader(
        voice.udp.clone(),
        voice.transport.clone(),
        voice.audio_ssrc.clone(),
        tx,
    ));
    let mut messages = voice.take_events();
    let mut reorder = Reorder::default();
    let mut assembler = Assembler::new();
    // Decode + JPEG encode are far too heavy to run inline between socket
    // reads: they block tokio workers, starve unrelated tasks (voice ticks,
    // mic levels), and back up the RTP channel until packets drop. A
    // dedicated thread owns both; the async loop only hands it decrypted
    // frames through a small mailbox and drops-and-counts when saturated.
    let decoder = Decoder::new()?;
    let (job_tx, job_rx): (SyncSender<FrameJob>, StdReceiver<FrameJob>) =
        std::sync::mpsc::sync_channel(64);
    let (outcome_tx, mut outcome_rx) = tokio::sync::mpsc::unbounded_channel::<FrameOutcome>();
    let worker_events = events.clone();
    let worker_key = key.clone();
    let worker_user = streamer.to_string();
    let _worker = std::thread::Builder::new()
        .name("stream-watch-decode".to_string())
        .spawn(move || {
            worker_loop(
                job_rx,
                outcome_tx,
                worker_events,
                worker_key,
                worker_user,
                decoder,
            )
        })
        .map_err(|error| format!("could not start the stream decode thread: {error}"))?;
    let mut last_keyframe: Option<Instant> = None;
    let mut rtp_count = 0u64;
    let mut frame_count = 0u64;
    let mut previews = 0u32;
    let mut dropped_jobs = 0u64;
    let mut audio_packets = 0u64;
    let mut audio_reorder = Reorder::with_give_up(Duration::from_millis(120));
    let mut audio_logged = false;
    let mut opus_decoder = if audio_sink.is_some() {
        opus2::Decoder::new(48_000, opus2::Channels::Stereo).ok()
    } else {
        None
    };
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
                            if *pause.borrow() {
                                continue;
                            }
                            // Hand off to the decode thread without blocking.
                            // A full mailbox means the worker is saturated:
                            // drop this frame (counted in the stats line)
                            // rather than stalling socket reads.
                            match job_tx.try_send(FrameJob {
                                data: decrypted,
                                keyframe: frame.keyframe,
                                timestamp: frame.timestamp,
                                index: frame_count,
                            }) {
                                Ok(()) => {}
                                Err(TrySendError::Full(_)) => {
                                    dropped_jobs += 1;
                                }
                                Err(TrySendError::Disconnected(_)) => {}
                            }
                        }
                        let asking = reorder.to_ask(now);
                        if !asking.is_empty() {
                            let nack = rtp::nack(voice.ssrc, voice.video_ssrc, &asking);
                            let _ = send_sealed(&voice.udp, &voice.transport, nack, RTCP_CLEAR).await;
                        }
                    }
                    Some(Incoming::Audio {
                        payload,
                        timestamp,
                        sequence,
                        ssrc,
                    }) => {
                        audio_packets += 1;
                        // Reorder before decode: playout in arrival order
                        // garbles Opus whenever the network jitters packets
                        // past each other. The audio reorder buffer gives up
                        // after 120ms and reports skipped sequences for PLC.
                        let now = Instant::now();
                        audio_reorder.insert(
                            OwnedRtp {
                                payload_type: rtp::OPUS,
                                marker: false,
                                sequence,
                                timestamp,
                                ssrc,
                                payload,
                            },
                            now,
                        );
                        let (ready, skipped) = audio_reorder.ready(now);
                        if !*pause.borrow() {
                            if let (Some(decoder), Some(sink)) =
                                (&mut opus_decoder, &audio_sink)
                            {
                                let mut plc = vec![0i16; 1920];
                                for _ in 0..skipped.min(3) {
                                    if let Ok(n) = decoder.decode(&[], &mut plc, false) {
                                        if n > 0 {
                                            sink(&plc[..n * 2]);
                                        }
                                    }
                                }
                                for packet in ready {
                                    let decrypted = {
                                        let mut dave = voice.dave.lock().unwrap();
                                        dave.decrypt_audio(streamer, packet.payload)
                                    };
                                    if let Some(data) = decrypted {
                                        let mut out = vec![0i16; 1920];
                                        match decoder.decode(&data, &mut out, false) {
                                            Ok(n) if n > 0 => {
                                                if !audio_logged {
                                                    audio_logged = true;
                                                    eprintln!(
                                                        "[stream] audio: first packet {} bytes -> {n} samples/ch",
                                                        data.len()
                                                    );
                                                }
                                                sink(&out[..n * 2]);
                                            }
                                            Ok(_) => {}
                                            Err(error) => {
                                                if !audio_logged {
                                                    eprintln!("[stream] audio decode failed: {error:?}");
                                                }
                                            }
                                        }
                                    }
                                }
                            }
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
            outcome = outcome_rx.recv() => {
                match outcome {
                    Some(FrameOutcome::Previewed) => {
                        previews += 1;
                        if stats_at.elapsed() >= Duration::from_secs(5) {
                            eprintln!(
                                "[stream] {:.1} previews/s, {} RTP, {} frames, {} jobs dropped, {} audio pkts",
                                f64::from(previews) / stats_at.elapsed().as_secs_f64(),
                                rtp_count,
                                frame_count,
                                dropped_jobs,
                                audio_packets,
                            );
                            previews = 0;
                            dropped_jobs = 0;
                            audio_packets = 0;
                            stats_at = Instant::now();
                        }
                    }
                    Some(FrameOutcome::NoPicture) => {
                        eprintln!("[stream] frame did not produce a picture; asking for a keyframe");
                        request_keyframe(&voice, &mut last_keyframe).await;
                    }
                    Some(FrameOutcome::Fatal(error)) => break Err(error),
                    None => {}
                }
            }
            message = messages.recv() => {
                match message {
                    Some((12, data)) => {
                        eprintln!("[stream] video attributes: {}", data.to_string().chars().take(240).collect::<String>());
                        if let Some(ssrc) = data.get("video_ssrc").and_then(|v| v.as_u64()) {
                            voice.video_ssrc = ssrc as u32;
                        }
                        if let Some(ssrc) = data.get("audio_ssrc").and_then(|v| v.as_u64()) {
                            voice.audio_ssrc.store(ssrc as u32, Ordering::Relaxed);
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
    drop(job_tx);
    reader.abort();
    result
}

/// Decode + preview worker. Runs on its own thread so codec work never blocks
/// tokio workers; paces encodes to ~30/s (decode still runs for every job so
/// reference frames stay valid).
fn worker_loop(
    rx: StdReceiver<FrameJob>,
    outcomes: tokio::sync::mpsc::UnboundedSender<FrameOutcome>,
    events: tokio::sync::broadcast::Sender<StreamEvent>,
    key: String,
    user_id: String,
    mut decoder: Decoder,
) {
    let mut preview = Preview::new(3840, 2160);
    let mut last_emit_ts: Option<u32> = None;
    let mut first_picture = true;
    let mut last_index: Option<u64> = None;
    let mut awaiting_keyframe = true;
    let mut last_job_ts: Option<u32> = None;
    let mut ema_delta: Option<f64> = None;
    let mut decoded_count = 0u64;
    let mut no_picture = 0u64;
    let mut pacing_skipped = 0u64;
    let mut decode_ms = 0u128;
    let mut encode_ms = 0u128;
    let mut worker_stats_at = Instant::now();
    while let Ok(job) = rx.recv() {
        if worker_stats_at.elapsed() >= Duration::from_secs(5) {
            eprintln!(
                "[stream] worker (5s): decoded {decoded_count}, no-picture {no_picture}, \
                 pacing-skipped {pacing_skipped}, decode avg {:.1}ms, encode avg {:.1}ms",
                if decoded_count > 0 {
                    decode_ms as f64 / decoded_count as f64
                } else {
                    0.0
                },
                if decoded_count > 0 {
                    encode_ms as f64 / decoded_count as f64
                } else {
                    0.0
                },
            );
            decoded_count = 0;
            no_picture = 0;
            pacing_skipped = 0;
            decode_ms = 0;
            encode_ms = 0;
            worker_stats_at = Instant::now();
        }
        // A dropped job (mailbox saturation) breaks the reference chain:
        // following P-frames decode to nothing until the next keyframe.
        // Detect the sequence gap and discard orphans instead of feeding
        // them to the decoder (which also wastes the PLI budget).
        if let Some(prev) = last_job_ts {
            let delta = f64::from(job.timestamp.wrapping_sub(prev));
            if delta > 0.0 && delta < 90_000.0 {
                ema_delta = Some(ema_delta.map_or(delta, |ema| ema * 0.9 + delta * 0.1));
            }
        }
        last_job_ts = Some(job.timestamp);
        let source_fps = ema_delta
            .map(|delta| (90_000.0 / delta).round() as u32)
            .unwrap_or(0);
        let gap = last_index.is_some_and(|last| job.index > last + 1);
        if gap {
            awaiting_keyframe = true;
        }
        last_index = Some(job.index);
        if awaiting_keyframe && !job.keyframe {
            no_picture += 1;
            let _ = outcomes.send(FrameOutcome::NoPicture);
            continue;
        }
        awaiting_keyframe = false;
        let decode_started = Instant::now();
        let decoded = match decoder.decode(&job.data) {
            Ok(decoded) => decoded,
            Err(error) => {
                let _ = outcomes.send(FrameOutcome::Fatal(error));
                return;
            }
        };
        decode_ms += decode_started.elapsed().as_millis();
        let Some(decoded) = decoded else {
            no_picture += 1;
            let _ = outcomes.send(FrameOutcome::NoPicture);
            continue;
        };
        decoded_count += 1;
        if first_picture {
            first_picture = false;
            eprintln!(
                "[stream] first picture {}x{}",
                decoded.width, decoded.height
            );
        }
        // Pace by RTP timestamp (90kHz): emit at most one preview per ~16ms of
        // *source* time (60/s), matching the source rate for 30/60fps streams.
        // The gate sits just under the quantised per-frame deltas (2970/3030
        // at 30fps, ~1470/1530 at 60fps) so no source frames are skipped;
        // anything faster is bounded by encode throughput and the mailbox.
        if !job.keyframe
            && last_emit_ts
                .map(|at| job.timestamp.wrapping_sub(at) < 1450)
                .unwrap_or(false)
        {
            pacing_skipped += 1;
            continue;
        }
        last_emit_ts = Some(job.timestamp);
        let encode_started = Instant::now();
        let previewed = preview.frame(decoded.width, decoded.height, &decoded.rgba, 85);
        encode_ms += encode_started.elapsed().as_millis();
        let (width, height, jpeg) = match previewed {
            Ok(previewed) => previewed,
            Err(error) => {
                eprintln!("[stream] preview failed: {error}");
                continue;
            }
        };
        let jpeg_base64 = base64::engine::general_purpose::STANDARD.encode(jpeg);
        if events
            .send(StreamEvent::Frame {
                stream_key: key.clone(),
                user_id: user_id.clone(),
                width,
                height,
                fps: source_fps,
                jpeg_base64,
            })
            .is_err()
        {
            eprintln!("[stream] no frame receivers");
        }
        let _ = outcomes.send(FrameOutcome::Previewed);
    }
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
    audio_ssrc: Arc<AtomicU32>,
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
            } else if parsed.payload_type == rtp::OPUS
                || (audio_ssrc.load(Ordering::Relaxed) != 0
                    && parsed.ssrc == audio_ssrc.load(Ordering::Relaxed))
            {
                Incoming::Audio {
                    payload: parsed.payload.to_vec(),
                    timestamp: parsed.timestamp,
                    sequence: parsed.sequence,
                    ssrc: parsed.ssrc,
                }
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
