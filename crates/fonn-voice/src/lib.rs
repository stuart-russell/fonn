//! Voice transport for Fonn, built on songbird's standalone driver.
//!
//! Fonn owns the user gateway, so we construct songbird's `ConnectionInfo`
//! ourselves from the `VOICE_STATE_UPDATE` and `VOICE_SERVER_UPDATE` events.
//! This module also bridges the local microphone (cpal -> songbird's live PCM
//! input) and received voice (songbird's decoded `VoiceTick` -> cpal output).
//!
//! Songbird decodes received audio as 48kHz stereo interleaved `i16`; the
//! playback buffer keeps that format and resamples to whatever the output
//! device asks for. Microphone audio is downmixed to mono and fed to songbird
//! as a live `f32` PCM source, letting its mixer resample and encode.

use std::collections::VecDeque;
use std::io::{Read, Result as IoResult, Seek, SeekFrom};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use async_trait::async_trait;
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{SampleFormat, StreamConfig};
use serde::Serialize;
use songbird::driver::{DecodeConfig, DecodeMode, Driver};
use songbird::events::{CoreEvent, Event, EventContext, EventHandler, TrackEvent};
use songbird::id::{ChannelId, GuildId, UserId};
use songbird::input::core::io::MediaSource;
use songbird::input::{Input, RawAdapter};
use songbird::tracks::TrackHandle;
use songbird::{Config, ConnectionInfo};

/// The sample rate songbird decodes received voice to.
const VOICE_SAMPLE_RATE: u32 = 48_000;
/// 20ms of stereo audio at [`VOICE_SAMPLE_RATE`].
const TICK_FRAMES: usize = 960;
/// Keep at most 400ms buffered to bound latency.
const MAX_BUFFERED_FRAMES: usize = (VOICE_SAMPLE_RATE / 2) as usize;
/// Stream-audio staging buffer, mixed into voice ticks; 200ms cap.
const STREAM_AUDIO_CAP_FRAMES: usize = 9_600;

#[derive(Debug, Clone)]
pub struct VoiceConnectionInfo {
    pub guild_id: u64,
    pub channel_id: u64,
    pub session_id: String,
    pub token: String,
    pub endpoint: String,
    pub user_id: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct VoiceDevices {
    pub input: Vec<String>,
    pub output: Vec<String>,
    pub input_selected: Option<String>,
    pub output_selected: Option<String>,
}

#[derive(Debug, Clone)]
pub enum VoiceEvent {
    Speaking {
        user_id: Option<u64>,
        ssrc: u32,
        speaking: bool,
    },
}

struct AudioStreamHandle {
    stop: Arc<AtomicBool>,
    thread: JoinHandle<()>,
}

pub struct VoiceManager {
    driver: tokio::sync::Mutex<Driver>,
    playback: Arc<Mutex<Playback>>,
    stream_audio: Arc<Mutex<VecDeque<(i16, i16)>>>,
    muted: AtomicBool,
    deafened: Arc<AtomicBool>,
    mic_level: Arc<AtomicU32>,
    events: tokio::sync::broadcast::Sender<VoiceEvent>,
    input_device: Mutex<Option<String>>,
    output_device: Mutex<Option<String>>,
    output_stream: Mutex<Option<AudioStreamHandle>>,
    mic_stream: Mutex<Option<AudioStreamHandle>>,
    mic_track: Mutex<Option<TrackHandle>>,
    connected: Mutex<Option<(u64, u64)>>,
}

impl Default for VoiceManager {
    fn default() -> Self {
        Self::new()
    }
}

impl VoiceManager {
    pub fn new() -> Self {
        init_voice_logging();
        let config = Config::default().decode_mode(DecodeMode::Decode(DecodeConfig::default()));
        let mut driver = Driver::new(config);
        let playback = Arc::new(Mutex::new(Playback::default()));
        let stream_audio = Arc::new(Mutex::new(VecDeque::new()));
        let deafened = Arc::new(AtomicBool::new(false));
        let (events, _) = tokio::sync::broadcast::channel(64);
        // Register once; songbird keeps global event handlers across reconnects.
        driver.add_global_event(
            Event::Core(CoreEvent::VoiceTick),
            VoiceTickHandler {
                playback: Arc::clone(&playback),
                stream_audio: Arc::clone(&stream_audio),
                deafened: Arc::clone(&deafened),
            },
        );
        driver.add_global_event(
            Event::Core(CoreEvent::SpeakingStateUpdate),
            SpeakingHandler {
                events: events.clone(),
            },
        );
        driver.add_global_event(Event::Track(TrackEvent::Error), TrackErrorLogger);
        Self {
            driver: tokio::sync::Mutex::new(driver),
            playback,
            stream_audio,
            muted: AtomicBool::new(false),
            deafened,
            mic_level: Arc::new(AtomicU32::new(0)),
            events,
            input_device: Mutex::new(None),
            output_device: Mutex::new(None),
            output_stream: Mutex::new(None),
            mic_stream: Mutex::new(None),
            mic_track: Mutex::new(None),
            connected: Mutex::new(None),
        }
    }

    pub async fn join(&self, info: VoiceConnectionInfo) -> Result<(), String> {
        if self.connected().is_some() {
            self.leave().await;
        }
        let channel_id = NonZeroU64::new(info.channel_id)
            .ok_or_else(|| "channel id must be non-zero".to_string())?;
        let guild_id = NonZeroU64::new(info.guild_id)
            .ok_or_else(|| "guild id must be non-zero".to_string())?;
        let user_id =
            NonZeroU64::new(info.user_id).ok_or_else(|| "user id must be non-zero".to_string())?;
        let connection = ConnectionInfo {
            channel_id: ChannelId::from(channel_id),
            endpoint: info.endpoint.trim_start_matches("wss://").to_string(),
            guild_id: GuildId::from(guild_id),
            session_id: info.session_id,
            token: info.token,
            user_id: UserId::from(user_id),
        };

        self.playback.lock().unwrap().reset();
        self.mic_level.store(0f32.to_bits(), Ordering::SeqCst);

        let output_selection = self.output_device.lock().unwrap().clone();
        match self.start_output(output_selection) {
            Ok(()) => {}
            Err(error) => eprintln!("[voice] output unavailable: {error}"),
        }

        eprintln!("[voice] RTP endpoint: {}", connection.endpoint);
        {
            let mut driver = self.driver.lock().await;
            if let Err(error) = driver.connect(connection).await {
                drop(driver);
                self.stop_audio_streams();
                return Err(error.to_string());
            }
            driver.mute(self.effective_mute());
        }

        *self.connected.lock().unwrap() = Some((info.guild_id, info.channel_id));

        let input_selection = self.input_device.lock().unwrap().clone();
        match spawn_microphone(Arc::clone(&self.mic_level), input_selection).await {
            Ok((input, handle)) => {
                let track = {
                    let mut driver = self.driver.lock().await;
                    driver.play_input(input)
                };
                *self.mic_track.lock().unwrap() = Some(track);
                *self.mic_stream.lock().unwrap() = Some(handle);
            }
            Err(error) => eprintln!("[voice] microphone unavailable: {error}"),
        }
        Ok(())
    }

    pub async fn leave(&self) {
        *self.connected.lock().unwrap() = None;
        {
            let mut driver = self.driver.lock().await;
            driver.stop();
            driver.leave();
        }
        if let Some(track) = self.mic_track.lock().unwrap().take() {
            let _ = track.stop();
        }
        self.stop_audio_streams();
        self.playback.lock().unwrap().reset();
        self.mic_level.store(0f32.to_bits(), Ordering::SeqCst);
    }

    pub fn connected(&self) -> Option<(u64, u64)> {
        *self.connected.lock().unwrap()
    }

    /// Stages externally decoded stream audio (Go Live watch) for mixing
    /// into voice ticks. It must not be appended straight to the playback
    /// buffer: ticks already push realtime audio, so a second realtime
    /// producer would double-fill the buffer and chop everything. Respects
    /// deafen, like received voice (the tick handler also skips mixing while
    /// deafened, and the staging cap bounds buildup meanwhile).
    pub fn play_stream_audio(&self, samples: &[i16]) {
        if self.deafened.load(Ordering::SeqCst) {
            return;
        }
        let mut stream = self.stream_audio.lock().unwrap();
        for pair in samples.as_chunks::<2>().0 {
            stream.push_back((pair[0], pair[1]));
        }
        while stream.len() > STREAM_AUDIO_CAP_FRAMES {
            stream.pop_front();
        }
    }

    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<VoiceEvent> {
        self.events.subscribe()
    }

    pub fn is_muted(&self) -> bool {
        self.muted.load(Ordering::SeqCst)
    }

    pub fn is_deafened(&self) -> bool {
        self.deafened.load(Ordering::SeqCst)
    }

    /// Current smoothed microphone level, or zero while muted/deafened.
    pub fn mic_level(&self) -> f32 {
        if self.effective_mute() {
            0.0
        } else {
            f32::from_bits(self.mic_level.load(Ordering::Relaxed))
        }
    }

    pub async fn set_muted(&self, muted: bool) {
        self.muted.store(muted, Ordering::SeqCst);
        if muted {
            self.mic_level.store(0f32.to_bits(), Ordering::SeqCst);
        }
        self.apply_mute().await;
    }

    pub async fn set_deafened(&self, deafened: bool) {
        self.deafened.store(deafened, Ordering::SeqCst);
        if deafened {
            self.playback.lock().unwrap().reset();
            self.mic_level.store(0f32.to_bits(), Ordering::SeqCst);
        }
        self.apply_mute().await;
    }

    pub fn devices(&self) -> VoiceDevices {
        let host = cpal::default_host();
        let mut input = Vec::new();
        if let Ok(devices) = host.input_devices() {
            for device in devices {
                if let Ok(name) = device.name() {
                    input.push(name);
                }
            }
        }
        let mut output = Vec::new();
        if let Ok(devices) = host.output_devices() {
            for device in devices {
                if let Ok(name) = device.name() {
                    output.push(name);
                }
            }
        }
        input.sort();
        input.dedup();
        output.sort();
        output.dedup();
        VoiceDevices {
            input,
            output,
            input_selected: self.input_device.lock().unwrap().clone(),
            output_selected: self.output_device.lock().unwrap().clone(),
        }
    }

    /// Updates device selections. `None` leaves a direction unchanged;
    /// `Some(None)` selects the system default.
    pub async fn set_devices(
        &self,
        input: Option<Option<String>>,
        output: Option<Option<String>>,
    ) -> Result<(), String> {
        let mut errors = Vec::new();
        if let Some(selection) = input {
            *self.input_device.lock().unwrap() = selection.clone();
            if self.connected().is_some() {
                if let Err(error) = self.reconfigure_input(selection).await {
                    errors.push(error);
                }
            }
        }
        if let Some(selection) = output {
            *self.output_device.lock().unwrap() = selection.clone();
            if self.connected().is_some() {
                if let Err(error) = self.reconfigure_output(selection) {
                    errors.push(error);
                }
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    fn effective_mute(&self) -> bool {
        self.is_muted() || self.is_deafened()
    }

    async fn apply_mute(&self) {
        let muted = self.effective_mute();
        self.driver.lock().await.mute(muted);
    }

    fn start_output(&self, selected: Option<String>) -> Result<(), String> {
        let handle = spawn_output(Arc::clone(&self.playback), selected)?;
        if let Some(old) = self.output_stream.lock().unwrap().replace(handle) {
            old.stop.store(true, Ordering::SeqCst);
            let _ = old.thread.join();
        }
        Ok(())
    }

    fn reconfigure_output(&self, selected: Option<String>) -> Result<(), String> {
        self.start_output(selected)
    }

    async fn reconfigure_input(&self, selected: Option<String>) -> Result<(), String> {
        let (input, handle) = spawn_microphone(Arc::clone(&self.mic_level), selected).await?;
        let track = {
            let mut driver = self.driver.lock().await;
            driver.play_input(input)
        };
        if let Some(old) = self.mic_track.lock().unwrap().replace(track) {
            let _ = old.stop();
        }
        if let Some(old) = self.mic_stream.lock().unwrap().replace(handle) {
            old.stop.store(true, Ordering::SeqCst);
            let _ = old.thread.join();
        }
        Ok(())
    }

    fn stop_audio_streams(&self) {
        if let Some(handle) = self.output_stream.lock().unwrap().take() {
            handle.stop.store(true, Ordering::SeqCst);
            let _ = handle.thread.join();
        }
        if let Some(handle) = self.mic_stream.lock().unwrap().take() {
            handle.stop.store(true, Ordering::SeqCst);
            let _ = handle.thread.join();
        }
    }
}

/// Installs a `tracing` subscriber when `RUST_LOG` is set.
///
/// Songbird reports transport, DAVE and track problems through `tracing`, and
/// without a subscriber those messages are silently dropped. Initialisation is
/// opt-in so embedding applications keep control of their own logging.
fn init_voice_logging() {
    if std::env::var_os("RUST_LOG").is_none() {
        return;
    }
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        use tracing_subscriber::EnvFilter;
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(false)
            .try_init();
    });
}

/// Decoded 48kHz stereo playback with linear resampling to the device rate.
struct Playback {
    frames: VecDeque<(f32, f32)>,
    cursor: f64,
    step: f64,
    ticks: u64,
    voice_ticks: u64,
    underrun_frames: u64,
    dropped_frames: u64,
    lost_packets: u64,
}

impl Default for Playback {
    fn default() -> Self {
        Self {
            frames: VecDeque::new(),
            cursor: 0.0,
            step: 1.0,
            ticks: 0,
            voice_ticks: 0,
            underrun_frames: 0,
            dropped_frames: 0,
            lost_packets: 0,
        }
    }
}

impl Playback {
    fn reset(&mut self) {
        self.frames.clear();
        self.cursor = 0.0;
    }

    fn set_rate(&mut self, device_rate: u32) {
        self.step = f64::from(VOICE_SAMPLE_RATE) / f64::from(device_rate.max(1));
    }

    /// Appends one decoded tick of interleaved stereo `i16` samples.
    fn push_tick(&mut self, mixed: &[i32]) {
        self.ticks += 1;
        if mixed.iter().any(|sample| *sample != 0) {
            self.voice_ticks += 1;
        }
        for pair in mixed.as_chunks::<2>().0 {
            let left = pair[0].clamp(i32::from(i16::MIN), i32::from(i16::MAX)) as i16;
            let right = pair[1].clamp(i32::from(i16::MIN), i32::from(i16::MAX)) as i16;
            self.frames
                .push_back((f32::from(left) / 32768.0, f32::from(right) / 32768.0));
        }
        while self.frames.len() > MAX_BUFFERED_FRAMES {
            self.frames.pop_front();
            self.dropped_frames += 1;
        }
    }

    /// Returns the next device frame, interpolating between buffered frames.
    fn next_frame(&mut self) -> (f32, f32) {
        if self.frames.len() < 2 {
            self.cursor = 0.0;
            self.underrun_frames += 1;
            return (0.0, 0.0);
        }
        while self.cursor >= 1.0 && self.frames.len() > 2 {
            self.frames.pop_front();
            self.cursor -= 1.0;
        }
        let first = self.frames[0];
        let second = self.frames[1];
        let t = self.cursor as f32;
        let left = first.0 + (second.0 - first.0) * t;
        let right = first.1 + (second.1 - first.1) * t;
        self.cursor += self.step;
        (left, right)
    }

    fn write_f32(&mut self, data: &mut [f32], channels: usize) {
        for frame in data.chunks_mut(channels) {
            let (left, right) = self.next_frame();
            write_frame(frame, left, right);
        }
    }

    fn write_i16(&mut self, data: &mut [i16], channels: usize) {
        for frame in data.chunks_mut(channels) {
            let (left, right) = self.next_frame();
            for (index, sample) in frame.iter_mut().enumerate() {
                *sample = (channel_value(index, left, right) * 32767.0)
                    .clamp(f32::from(i16::MIN), f32::from(i16::MAX))
                    as i16;
            }
        }
    }
}

fn channel_value(index: usize, left: f32, right: f32) -> f32 {
    match index {
        0 => left,
        1 => right,
        _ => (left + right) * 0.5,
    }
}

fn write_frame(frame: &mut [f32], left: f32, right: f32) {
    for (index, sample) in frame.iter_mut().enumerate() {
        *sample = channel_value(index, left, right);
    }
}

struct VoiceTickHandler {
    playback: Arc<Mutex<Playback>>,
    stream_audio: Arc<Mutex<VecDeque<(i16, i16)>>>,
    deafened: Arc<AtomicBool>,
}

struct SpeakingHandler {
    events: tokio::sync::broadcast::Sender<VoiceEvent>,
}

#[async_trait]
impl EventHandler for SpeakingHandler {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        if let EventContext::SpeakingStateUpdate(speaking) = ctx {
            let _ = self.events.send(VoiceEvent::Speaking {
                user_id: speaking.user_id.map(|id| id.0),
                ssrc: speaking.ssrc,
                speaking: speaking.speaking.microphone(),
            });
        }
        None
    }
}

#[async_trait]
impl EventHandler for VoiceTickHandler {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        if let EventContext::VoiceTick(tick) = ctx {
            if self.deafened.load(Ordering::SeqCst) {
                return None;
            }
            let mut mixed = vec![0i32; TICK_FRAMES * 2];
            let mut lost = 0u64;
            for voice in tick.speaking.values() {
                if voice.packet.is_none() {
                    lost += 1;
                }
                if let Some(pcm) = &voice.decoded_voice {
                    for (index, sample) in pcm.iter().take(mixed.len()).enumerate() {
                        mixed[index] += i32::from(*sample);
                    }
                }
            }
            {
                let mut stream = self.stream_audio.lock().unwrap();
                let n = stream.len().min(TICK_FRAMES);
                for (index, (left, right)) in stream.drain(..n).enumerate() {
                    mixed[index * 2] += i32::from(left);
                    mixed[index * 2 + 1] += i32::from(right);
                }
            }
            let mut playback = self.playback.lock().unwrap();
            playback.lost_packets += lost;
            playback.push_tick(&mixed);
        }
        None
    }
}

struct TrackErrorLogger;

#[async_trait]
impl EventHandler for TrackErrorLogger {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        if let EventContext::Track(tracks) = ctx {
            for (state, _) in tracks.iter() {
                eprintln!("[voice] track failed: {:?}", state.playing);
            }
        }
        None
    }
}

fn spawn_output(
    playback: Arc<Mutex<Playback>>,
    selected: Option<String>,
) -> Result<AudioStreamHandle, String> {
    let stop = Arc::new(AtomicBool::new(false));
    let thread_stop = Arc::clone(&stop);
    let thread = thread::Builder::new()
        .name("fonn-audio-out".to_string())
        .spawn(move || {
            if let Err(error) = run_output(playback, thread_stop, selected) {
                eprintln!("[voice] output stream failed: {error}");
            }
        })
        .map_err(|error| error.to_string())?;
    Ok(AudioStreamHandle { stop, thread })
}

/// Picks a 48kHz, at least stereo output config when the device offers one.
fn select_output_config(device: &cpal::Device) -> Result<(StreamConfig, SampleFormat), String> {
    if let Ok(configs) = device.supported_output_configs() {
        let mut fallback = None;
        for range in configs {
            if range.channels() < 2
                || range.min_sample_rate().0 > VOICE_SAMPLE_RATE
                || range.max_sample_rate().0 < VOICE_SAMPLE_RATE
            {
                continue;
            }
            let config = range.with_sample_rate(cpal::SampleRate(VOICE_SAMPLE_RATE));
            if config.sample_format() == SampleFormat::F32 {
                return Ok((config.config(), SampleFormat::F32));
            }
            fallback.get_or_insert((config.config(), config.sample_format()));
        }
        if let Some(choice) = fallback {
            return Ok(choice);
        }
    }
    let supported = device
        .default_output_config()
        .map_err(|error| error.to_string())?;
    Ok((supported.config(), supported.sample_format()))
}

fn usable_output_device(host: &cpal::Host, selected: Option<&str>) -> Option<cpal::Device> {
    if let Some(name) = selected {
        if let Ok(devices) = host.output_devices() {
            for device in devices {
                if device.name().ok().as_deref() == Some(name)
                    && device.default_output_config().is_ok()
                {
                    return Some(device);
                }
            }
        }
        eprintln!("[voice] output device {name:?} unavailable, using default");
    }
    if let Some(device) = host.default_output_device() {
        if device.default_output_config().is_ok() {
            return Some(device);
        }
    }
    host.output_devices()
        .ok()?
        .find(|device| device.default_output_config().is_ok())
}

fn usable_input_device(host: &cpal::Host, selected: Option<&str>) -> Option<cpal::Device> {
    if let Some(name) = selected {
        if let Ok(devices) = host.input_devices() {
            for device in devices {
                if device.name().ok().as_deref() == Some(name)
                    && device.default_input_config().is_ok()
                {
                    return Some(device);
                }
            }
        }
        eprintln!("[voice] input device {name:?} unavailable, using default");
    }
    if let Some(device) = host.default_input_device() {
        if device.default_input_config().is_ok() {
            return Some(device);
        }
    }
    host.input_devices()
        .ok()?
        .find(|device| device.default_input_config().is_ok())
}

fn run_output(
    playback: Arc<Mutex<Playback>>,
    stop: Arc<AtomicBool>,
    selected: Option<String>,
) -> Result<(), String> {
    let host = cpal::default_host();
    let device = usable_output_device(&host, selected.as_deref())
        .ok_or_else(|| "no usable output device".to_string())?;
    let (config, sample_format) = select_output_config(&device)?;
    let channels = usize::from(config.channels);
    eprintln!(
        "[voice] audio output: {} Hz, {} ch, {:?}",
        config.sample_rate.0, config.channels, sample_format
    );
    playback.lock().unwrap().set_rate(config.sample_rate.0);

    let stream = match sample_format {
        SampleFormat::F32 => {
            let playback = Arc::clone(&playback);
            device.build_output_stream(
                &config,
                move |data: &mut [f32], _| playback.lock().unwrap().write_f32(data, channels),
                |error| eprintln!("[voice] output error: {error}"),
                None,
            )
        }
        SampleFormat::I16 => {
            let playback = Arc::clone(&playback);
            device.build_output_stream(
                &config,
                move |data: &mut [i16], _| playback.lock().unwrap().write_i16(data, channels),
                |error| eprintln!("[voice] output error: {error}"),
                None,
            )
        }
        other => return Err(format!("unsupported output sample format {other:?}")),
    }
    .map_err(|error| error.to_string())?;
    stream.play().map_err(|error| error.to_string())?;

    let mut report_loops = 0u32;
    let mut last = (0u64, 0u64, 0u64, 0u64, 0u64);
    while !stop.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(50));
        report_loops += 1;
        if report_loops >= 100 {
            report_loops = 0;
            let (snapshot, buffered_ms) = {
                let playback = playback.lock().unwrap();
                (
                    (
                        playback.ticks,
                        playback.voice_ticks,
                        playback.underrun_frames,
                        playback.dropped_frames,
                        playback.lost_packets,
                    ),
                    playback.frames.len() as u64 * 1000 / u64::from(VOICE_SAMPLE_RATE),
                )
            };
            eprintln!(
                "[voice] playback (5s): ticks +{} (voice +{}), lost packets +{}, \
                 underrun frames +{}, dropped frames +{}, buffered {}ms",
                snapshot.0 - last.0,
                snapshot.1 - last.1,
                snapshot.4 - last.4,
                snapshot.2 - last.2,
                snapshot.3 - last.3,
                buffered_ms,
            );
            last = snapshot;
        }
    }
    drop(stream);
    Ok(())
}

/// Mono 48kHz `f32` samples captured from the microphone.
struct MicBuffer {
    data: Mutex<VecDeque<u8>>,
    ready: Condvar,
    closed: AtomicBool,
    level: Arc<AtomicU32>,
}

impl MicBuffer {
    fn new(level: Arc<AtomicU32>) -> Self {
        Self {
            data: Mutex::new(VecDeque::new()),
            ready: Condvar::new(),
            closed: AtomicBool::new(false),
            level,
        }
    }

    fn push_mono(&self, samples: impl Iterator<Item = f32>) {
        let mut sum = 0.0f32;
        let mut count = 0u32;
        let mut data = self.data.lock().unwrap();
        for sample in samples {
            let sample = sample.clamp(-1.0, 1.0);
            sum += sample * sample;
            count += 1;
            data.extend(sample.to_le_bytes());
        }
        // Keep at most two seconds so a stalled consumer cannot grow forever.
        while data.len() > VOICE_SAMPLE_RATE as usize * 4 * 2 {
            data.drain(..4096);
        }
        drop(data);
        self.ready.notify_one();

        if count > 0 {
            let rms = (sum / count as f32).sqrt();
            let previous = f32::from_bits(self.level.load(Ordering::Relaxed));
            let level = smoothed_level(previous, rms);
            self.level.store(level.to_bits(), Ordering::Relaxed);
        }
    }

    fn push_f32(&self, samples: &[f32], channels: usize) {
        let channels = channels.max(1);
        self.push_mono(
            samples
                .chunks(channels)
                .map(|frame| frame.iter().sum::<f32>() / frame.len() as f32),
        );
    }

    fn push_i16(&self, samples: &[i16], channels: usize) {
        let channels = channels.max(1);
        self.push_mono(samples.chunks(channels).map(|frame| {
            frame
                .iter()
                .map(|sample| f32::from(*sample) / 32768.0)
                .sum::<f32>()
                / frame.len() as f32
        }));
    }

    fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.ready.notify_all();
    }
}

fn smoothed_level(previous: f32, rms: f32) -> f32 {
    (previous * 0.65 + rms * 0.35).clamp(0.0, 1.0)
}

struct MicSource {
    buffer: Arc<MicBuffer>,
}

impl Read for MicSource {
    fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
        let mut data = self.buffer.data.lock().unwrap();
        while data.is_empty() && !self.buffer.closed.load(Ordering::SeqCst) {
            data = self.buffer.ready.wait(data).unwrap();
        }
        if data.is_empty() {
            return Ok(0);
        }
        let count = buf.len().min(data.len());
        for (index, byte) in data.drain(..count).enumerate() {
            buf[index] = byte;
        }
        Ok(count)
    }
}

impl Seek for MicSource {
    fn seek(&mut self, _position: SeekFrom) -> IoResult<u64> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "live microphone cannot seek",
        ))
    }
}

impl MediaSource for MicSource {
    fn is_seekable(&self) -> bool {
        false
    }

    fn byte_len(&self) -> Option<u64> {
        None
    }
}

/// Picks a mono 48kHz input config when the device offers one.
fn select_input_config(device: &cpal::Device) -> Result<(StreamConfig, SampleFormat), String> {
    if let Ok(configs) = device.supported_input_configs() {
        let mut fallback = None;
        for range in configs {
            if range.min_sample_rate().0 > VOICE_SAMPLE_RATE
                || range.max_sample_rate().0 < VOICE_SAMPLE_RATE
            {
                continue;
            }
            let config = range.with_sample_rate(cpal::SampleRate(VOICE_SAMPLE_RATE));
            if config.channels() == 1 && config.sample_format() == SampleFormat::F32 {
                return Ok((config.config(), SampleFormat::F32));
            }
            if config.channels() == 1 {
                fallback.get_or_insert((config.config(), config.sample_format()));
            }
        }
        if let Some(choice) = fallback {
            return Ok(choice);
        }
    }
    let supported = device
        .default_input_config()
        .map_err(|error| error.to_string())?;
    Ok((supported.config(), supported.sample_format()))
}

async fn spawn_microphone(
    level: Arc<AtomicU32>,
    selected: Option<String>,
) -> Result<(Input, AudioStreamHandle), String> {
    let buffer = Arc::new(MicBuffer::new(level));
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let stop = Arc::new(AtomicBool::new(false));
    let thread_stop = Arc::clone(&stop);
    let thread_buffer = Arc::clone(&buffer);
    let thread = thread::Builder::new()
        .name("fonn-audio-in".to_string())
        .spawn(move || {
            let outcome = run_input(
                Arc::clone(&thread_buffer),
                Arc::clone(&thread_stop),
                selected,
                ready_tx,
            );
            if let Err(error) = outcome {
                eprintln!("[voice] input stream failed: {error}");
            }
            thread_buffer.close();
        })
        .map_err(|error| error.to_string())?;

    let ready = tokio::time::timeout(Duration::from_secs(3), ready_rx)
        .await
        .map_err(|_| {
            stop.store(true, Ordering::SeqCst);
            "timed out waiting for the microphone".to_string()
        })?;
    let (sample_rate, channels) = match ready {
        Ok(Ok(values)) => values,
        Ok(Err(error)) => {
            stop.store(true, Ordering::SeqCst);
            return Err(error);
        }
        Err(_) => {
            stop.store(true, Ordering::SeqCst);
            return Err("microphone readiness channel closed".to_string());
        }
    };
    let source = MicSource {
        buffer: Arc::clone(&buffer),
    };
    let input = Input::from(RawAdapter::new(source, sample_rate, channels));
    Ok((input, AudioStreamHandle { stop, thread }))
}

fn run_input(
    buffer: Arc<MicBuffer>,
    stop: Arc<AtomicBool>,
    selected: Option<String>,
    ready: tokio::sync::oneshot::Sender<Result<(u32, u32), String>>,
) -> Result<(), String> {
    let host = cpal::default_host();
    let device = usable_input_device(&host, selected.as_deref())
        .ok_or_else(|| "no usable input device".to_string())?;
    let (config, sample_format) = select_input_config(&device)?;
    let channels = usize::from(config.channels);
    eprintln!(
        "[voice] audio input: {} Hz, {} ch, {:?}",
        config.sample_rate.0, config.channels, sample_format
    );

    let stream = match sample_format {
        SampleFormat::F32 => {
            let buffer = Arc::clone(&buffer);
            device.build_input_stream(
                &config,
                move |data: &[f32], _| buffer.push_f32(data, channels),
                |error| eprintln!("[voice] input error: {error}"),
                None,
            )
        }
        SampleFormat::I16 => {
            let buffer = Arc::clone(&buffer);
            device.build_input_stream(
                &config,
                move |data: &[i16], _| buffer.push_i16(data, channels),
                |error| eprintln!("[voice] input error: {error}"),
                None,
            )
        }
        other => return Err(format!("unsupported input sample format {other:?}")),
    }
    .map_err(|error| error.to_string())?;
    stream.play().map_err(|error| error.to_string())?;
    // Mono: the source is downmixed before being handed to songbird.
    let _ = ready.send(Ok((config.sample_rate.0, 1)));

    while !stop.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(50));
    }
    drop(stream);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smoothed_level_moves_toward_the_input() {
        let quiet = smoothed_level(0.0, 0.8);
        assert!(quiet > 0.0 && quiet < 0.8);
        let loud = smoothed_level(quiet, 0.8);
        assert!(loud > quiet && loud <= 0.8);
        assert_eq!(smoothed_level(0.5, 2.0), 1.0);
        assert_eq!(smoothed_level(0.5, -1.0), 0.0);
    }

    #[tokio::test]
    async fn muted_or_deafened_level_is_zero() {
        let manager = VoiceManager::new();
        manager.mic_level.store(0.7f32.to_bits(), Ordering::Relaxed);
        assert!((manager.mic_level() - 0.7).abs() < f32::EPSILON);

        manager.set_muted(true).await;
        assert_eq!(manager.mic_level(), 0.0);

        manager.set_muted(false).await;
        manager.mic_level.store(0.7f32.to_bits(), Ordering::Relaxed);
        assert!((manager.mic_level() - 0.7).abs() < f32::EPSILON);

        manager.set_deafened(true).await;
        assert_eq!(manager.mic_level(), 0.0);

        manager.set_deafened(false).await;
        manager.mic_level.store(0.7f32.to_bits(), Ordering::Relaxed);
        assert!((manager.mic_level() - 0.7).abs() < f32::EPSILON);
    }
}
