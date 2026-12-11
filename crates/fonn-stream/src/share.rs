//! The outgoing Go Live worker: capture, encode, encrypt, packetize, send.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use serde_json::{json, Value};
use tokio::net::UdpSocket;

use crate::capture::{CaptureHandle, Frame};
use crate::dave::VideoCodec;
use crate::encode::Encoder;
use crate::jpeg::Preview;
use crate::packet;
use crate::rtp::{self, Transport, H264, HEADER, RTCP_CLEAR, STREAM_RID};
use crate::voice::StreamVoice;
use crate::{ShareOptions, StreamEvent};

const HISTORY: usize = 2048;
const HISTORY_AGE: Duration = Duration::from_secs(2);
const KEYFRAME_GAP: Duration = Duration::from_millis(500);

pub async fn run(
    key: String,
    mut voice: StreamVoice,
    options: ShareOptions,
    mut capture: CaptureHandle,
    mut encoder: Encoder,
    first: Frame,
    events: tokio::sync::broadcast::Sender<StreamEvent>,
) -> Result<(), String> {
    let target = bitrate(&options, encoder.height());
    voice.send_json(
        12,
        video_attributes(
            voice.ssrc,
            voice.video_ssrc,
            voice.rtx_ssrc,
            encoder.width(),
            encoder.height(),
            options.fps,
            target,
        ),
    )?;
    voice.send_json(5, json!({ "speaking": 2, "delay": 0, "ssrc": voice.ssrc }))?;
    let _ = events.send(StreamEvent::ShareStarted {
        stream_key: key.clone(),
        source: options.source.name.clone(),
        width: encoder.width(),
        height: encoder.height(),
        fps: options.fps,
    });

    let (rtcp_tx, mut rtcp_rx) = tokio::sync::mpsc::channel(64);
    eprintln!(
        "[stream] connected; DAVE {}",
        voice.dave.lock().unwrap().status()
    );
    let reader = tokio::spawn(rtcp_reader(
        voice.udp.clone(),
        voice.transport.clone(),
        rtcp_tx,
    ));
    let mut messages = voice.take_events();

    let mut sender = Sender {
        sequence: rand::random(),
        rtx_sequence: rand::random(),
        transport_sequence: rand::random(),
        timestamp: rand::random(),
        packets: 0,
        octets: 0,
        next_send: Instant::now(),
        history: VecDeque::new(),
        last_keyframe: None,
    };
    let step = 90_000 / options.fps.max(1);
    let mut report = tokio::time::interval(Duration::from_secs(1));
    let mut previewer = Preview::new(3840, 2160);
    let mut last_preview: Option<Instant> = None;

    if let Some(event) = preview_event(
        &key,
        voice.user_id,
        &first,
        options.fps,
        &mut previewer,
        &mut last_preview,
    ) {
        let _ = events.send(event);
    }
    sender
        .send_frame(&voice, &mut encoder, &first, step, target)
        .await?;

    let result = loop {
        tokio::select! {
            _ = report.tick() => {
                let report = rtp::sender_report(
                    voice.video_ssrc,
                    std::time::SystemTime::now(),
                    sender.timestamp,
                    sender.packets,
                    sender.octets,
                );
                if let Err(error) = send_sealed(&voice.udp, &voice.transport, report, RTCP_CLEAR).await {
                    break Err(error);
                }
            }
            packet = rtcp_rx.recv() => {
                let Some(packet) = packet else { break Ok(()) };
                if rtp::wants_keyframe(&packet) && sender.keyframe_due() {
                    encoder.force_keyframe();
                }
                let mut failure = None;
                for sequence in rtp::nacked(&packet, voice.video_ssrc) {
                    if let Some(original) = sender.history(sequence) {
                        if let Some(parsed) = rtp::parse(&original) {
                            let clear = rtp_clear(&original);
                            let rtx = rtp::rtx_packet(
                                &parsed,
                                voice.rtx_ssrc,
                                sender.rtx_sequence,
                                sender.transport_sequence,
                                STREAM_RID.as_bytes(),
                            );
                            sender.rtx_sequence = sender.rtx_sequence.wrapping_add(1);
                            sender.transport_sequence = sender.transport_sequence.wrapping_add(1);
                            if let Err(error) = send_sealed(&voice.udp, &voice.transport, rtx, clear).await {
                                failure = Some(error);
                                break;
                            }
                        }
                    }
                }
                if let Some(error) = failure {
                    break Err(error);
                }
            }
            message = messages.recv() => {
                match message {
                    Some((11, _)) => {
                        let _ = voice.send_json(12, video_attributes(
                            voice.ssrc,
                            voice.video_ssrc,
                            voice.rtx_ssrc,
                            encoder.width(),
                            encoder.height(),
                            options.fps,
                            target,
                        ));
                    }
                    Some((14, data)) => {
                        if let Some(codec) = data.get("video_codec").and_then(|v| v.as_str()) {
                            if codec != "H264" {
                                break Err(format!("Discord asked for {codec} video, not H264"));
                            }
                        }
                    }
                    Some(_) => {}
                    None => break Err("the stream server closed the connection".to_string()),
                }
            }
            frame = capture.frames.recv() => {
                let Some(frame) = frame else { break Ok(()) };
                if let Some(event) = preview_event(
                    &key,
                    voice.user_id,
                    &frame,
                    options.fps,
                    &mut previewer,
                    &mut last_preview,
                ) {
                    let _ = events.send(event);
                }
                if let Err(error) = sender.send_frame(&voice, &mut encoder, &frame, step, target).await {
                    break Err(error);
                }
            }
        }
    };
    reader.abort();
    capture.stop();
    result
}

struct Sender {
    sequence: u16,
    rtx_sequence: u16,
    transport_sequence: u16,
    timestamp: u32,
    packets: u32,
    octets: u32,
    next_send: Instant,
    history: VecDeque<(Instant, Vec<u8>)>,
    last_keyframe: Option<Instant>,
}

impl Sender {
    fn keyframe_due(&mut self) -> bool {
        let now = Instant::now();
        match self.last_keyframe {
            Some(last) if now.duration_since(last) < KEYFRAME_GAP => false,
            _ => {
                self.last_keyframe = Some(now);
                true
            }
        }
    }

    async fn send_frame(
        &mut self,
        voice: &StreamVoice,
        encoder: &mut Encoder,
        frame: &Frame,
        step: u32,
        bitrate: u32,
    ) -> Result<(), String> {
        let encoded = encoder.encode(frame)?;
        if encoded.data.is_empty() {
            return Ok(());
        }
        if encoded.keyframe {
            self.last_keyframe = Some(Instant::now());
        }
        let encrypted = {
            let mut dave = voice.dave.lock().unwrap();
            dave.encrypt(VideoCodec::H264, &encoded.data)
        };
        let Some(encrypted) = encrypted else {
            return Ok(());
        };
        let payloads = packet::h264_payloads(&encrypted);
        let count = payloads.len();
        for (index, payload) in payloads.into_iter().enumerate() {
            let packet = rtp::video_packet(
                H264,
                index + 1 == count,
                self.sequence,
                self.timestamp,
                voice.video_ssrc,
                self.transport_sequence,
                STREAM_RID.as_bytes(),
                &payload,
            );
            self.sequence = self.sequence.wrapping_add(1);
            self.transport_sequence = self.transport_sequence.wrapping_add(1);
            self.remember(packet.clone());
            let bytes = packet.len();
            self.packets = self.packets.wrapping_add(1);
            self.octets = self.octets.wrapping_add(payload.len() as u32);
            self.pace(bytes, bitrate).await;
            let clear = rtp_clear(&packet);
            send_sealed(&voice.udp, &voice.transport, packet, clear).await?;
        }
        self.timestamp = self.timestamp.wrapping_add(step);
        Ok(())
    }

    fn remember(&mut self, packet: Vec<u8>) {
        let now = Instant::now();
        self.history.push_back((now, packet));
        while self.history.len() > HISTORY {
            self.history.pop_front();
        }
        while self
            .history
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) > HISTORY_AGE)
        {
            self.history.pop_front();
        }
    }

    fn history(&self, sequence: u16) -> Option<Vec<u8>> {
        self.history
            .iter()
            .find(|(_, packet)| {
                rtp::parse(packet)
                    .map(|parsed| parsed.sequence == sequence)
                    .unwrap_or(false)
            })
            .map(|(_, packet)| packet.clone())
    }

    async fn pace(&mut self, bytes: usize, bitrate: u32) {
        let now = Instant::now();
        if self.next_send < now {
            self.next_send = now;
        }
        let due = self.next_send;
        let rate = (f64::from(bitrate) * 2.5 / 8.0).max(50_000.0);
        self.next_send += Duration::from_secs_f64(bytes as f64 / rate);
        if due > now {
            tokio::time::sleep_until(tokio::time::Instant::from_std(due)).await;
        }
    }
}

fn rtp_clear(packet: &[u8]) -> usize {
    rtp::rtp_clear_len(packet).unwrap_or(HEADER)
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

async fn rtcp_reader(
    udp: Arc<UdpSocket>,
    transport: Arc<Mutex<Transport>>,
    tx: tokio::sync::mpsc::Sender<Vec<u8>>,
) {
    let mut buffer = vec![0u8; 2048];
    loop {
        let length = match udp.recv(&mut buffer).await {
            Ok(length) => length,
            Err(_) => break,
        };
        if !rtp::is_rtcp(&buffer[..length]) {
            continue;
        }
        let opened = {
            let transport = transport.lock().unwrap();
            transport
                .open(&mut buffer[..length], RTCP_CLEAR)
                .map(<[u8]>::to_vec)
        };
        if let Some(packet) = opened {
            if tx.send(packet).await.is_err() {
                break;
            }
        }
    }
}

fn video_attributes(
    audio_ssrc: u32,
    video_ssrc: u32,
    rtx_ssrc: u32,
    width: u32,
    height: u32,
    fps: u32,
    bitrate: u32,
) -> Value {
    json!({
        "audio_ssrc": audio_ssrc,
        "video_ssrc": video_ssrc,
        "rtx_ssrc": rtx_ssrc,
        "streams": [{
            "type": "video",
            "rid": STREAM_RID,
            "ssrc": video_ssrc,
            "active": true,
            "quality": 100,
            "rtx_ssrc": rtx_ssrc,
            "max_bitrate": bitrate,
            "max_framerate": fps,
            "max_resolution": { "type": "fixed", "width": width, "height": height },
        }],
    })
}

fn preview_event(
    key: &str,
    user_id: u64,
    frame: &Frame,
    fps: u32,
    previewer: &mut Preview,
    last: &mut Option<Instant>,
) -> Option<StreamEvent> {
    let now = Instant::now();
    if last.is_some_and(|at| now.duration_since(at) < Duration::from_millis(33)) {
        return None;
    }
    *last = Some(now);
    let (width, height, jpeg) = previewer
        .frame(frame.width, frame.height, &frame.rgba, 85)
        .ok()?;
    Some(StreamEvent::Frame {
        stream_key: key.to_string(),
        user_id: user_id.to_string(),
        width,
        height,
        fps,
        jpeg_base64: base64::engine::general_purpose::STANDARD.encode(jpeg),
    })
}

fn bitrate(options: &ShareOptions, height: u32) -> u32 {
    if options.bitrate == 0 {
        crate::bitrate_for(height, options.fps)
    } else {
        options.bitrate
    }
}
