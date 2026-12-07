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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use async_trait::async_trait;
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{SampleFormat, StreamConfig};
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

#[derive(Debug, Clone)]
pub struct VoiceConnectionInfo {
    pub guild_id: u64,
    pub channel_id: u64,
    pub session_id: String,
    pub token: String,
    pub endpoint: String,
    pub user_id: u64,
}

pub struct VoiceManager {
    driver: tokio::sync::Mutex<Driver>,
    playback: Arc<Mutex<Playback>>,
    stop: Arc<AtomicBool>,
    audio_threads: Mutex<Vec<JoinHandle<()>>>,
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
        // Register once; songbird keeps global event handlers across reconnects.
        driver.add_global_event(
            Event::Core(CoreEvent::VoiceTick),
            VoiceTickHandler {
                playback: Arc::clone(&playback),
            },
        );
        driver.add_global_event(Event::Track(TrackEvent::Error), TrackErrorLogger);
        Self {
            driver: tokio::sync::Mutex::new(driver),
            playback,
            stop: Arc::new(AtomicBool::new(false)),
            audio_threads: Mutex::new(Vec::new()),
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

        self.stop.store(false, Ordering::SeqCst);
        self.playback.lock().unwrap().reset();

        let mut threads = Vec::new();
        match spawn_output(Arc::clone(&self.playback), Arc::clone(&self.stop)) {
            Ok(handle) => threads.push(handle),
            Err(error) => eprintln!("[voice] output unavailable: {error}"),
        }

        let mut driver = self.driver.lock().await;
        if let Err(error) = driver.connect(connection).await {
            drop(driver);
            self.stop.store(true, Ordering::SeqCst);
            for handle in threads {
                let _ = handle.join();
            }
            return Err(error.to_string());
        }

        match spawn_microphone(Arc::clone(&self.stop)) {
            Ok((input, handle)) => {
                *self.mic_track.lock().unwrap() = Some(driver.play_input(input));
                threads.push(handle);
            }
            Err(error) => eprintln!("[voice] microphone unavailable: {error}"),
        }
        drop(driver);

        *self.audio_threads.lock().unwrap() = threads;
        *self.connected.lock().unwrap() = Some((info.guild_id, info.channel_id));
        Ok(())
    }

    pub async fn leave(&self) {
        self.stop.store(true, Ordering::SeqCst);
        {
            let mut driver = self.driver.lock().await;
            driver.stop();
            driver.leave();
        }
        if let Some(track) = self.mic_track.lock().unwrap().take() {
            let _ = track.stop();
        }
        let handles: Vec<JoinHandle<()>> = std::mem::take(&mut *self.audio_threads.lock().unwrap());
        for handle in handles {
            let _ = handle.join();
        }
        *self.connected.lock().unwrap() = None;
        self.playback.lock().unwrap().reset();
    }

    pub fn connected(&self) -> Option<(u64, u64)> {
        *self.connected.lock().unwrap()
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
}

impl Default for Playback {
    fn default() -> Self {
        Self {
            frames: VecDeque::new(),
            cursor: 0.0,
            step: 1.0,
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
        for pair in mixed.as_chunks::<2>().0 {
            let left = pair[0].clamp(i32::from(i16::MIN), i32::from(i16::MAX)) as i16;
            let right = pair[1].clamp(i32::from(i16::MIN), i32::from(i16::MAX)) as i16;
            self.frames
                .push_back((f32::from(left) / 32768.0, f32::from(right) / 32768.0));
        }
        while self.frames.len() > MAX_BUFFERED_FRAMES {
            self.frames.pop_front();
        }
    }

    /// Returns the next device frame, interpolating between buffered frames.
    fn next_frame(&mut self) -> (f32, f32) {
        if self.frames.len() < 2 {
            self.cursor = 0.0;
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
}

#[async_trait]
impl EventHandler for VoiceTickHandler {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        if let EventContext::VoiceTick(tick) = ctx {
            let mut mixed = vec![0i32; TICK_FRAMES * 2];
            for voice in tick.speaking.values() {
                if let Some(pcm) = &voice.decoded_voice {
                    for (index, sample) in pcm.iter().take(mixed.len()).enumerate() {
                        mixed[index] += i32::from(*sample);
                    }
                }
            }
            self.playback.lock().unwrap().push_tick(&mixed);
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
    stop: Arc<AtomicBool>,
) -> Result<JoinHandle<()>, String> {
    let handle = thread::Builder::new()
        .name("fonn-audio-out".to_string())
        .spawn(move || {
            if let Err(error) = run_output(playback, Arc::clone(&stop)) {
                eprintln!("[voice] output stream failed: {error}");
            }
        })
        .map_err(|error| error.to_string())?;
    Ok(handle)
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

/// `cpal`'s default device is ALSA's `default`, which may not exist on all
/// systems (e.g. WSLg only exposes a `pulse` device). Fall back to the first
/// enumerated device that can report a config.
fn usable_output_device(host: &cpal::Host) -> Option<cpal::Device> {
    if let Some(device) = host.default_output_device() {
        if device.default_output_config().is_ok() {
            return Some(device);
        }
    }
    host.output_devices()
        .ok()?
        .find(|device| device.default_output_config().is_ok())
}

fn usable_input_device(host: &cpal::Host) -> Option<cpal::Device> {
    if let Some(device) = host.default_input_device() {
        if device.default_input_config().is_ok() {
            return Some(device);
        }
    }
    host.input_devices()
        .ok()?
        .find(|device| device.default_input_config().is_ok())
}

fn run_output(playback: Arc<Mutex<Playback>>, stop: Arc<AtomicBool>) -> Result<(), String> {
    let host = cpal::default_host();
    let device =
        usable_output_device(&host).ok_or_else(|| "no usable output device".to_string())?;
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

    while !stop.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(50));
    }
    drop(stream);
    Ok(())
}

/// Mono 48kHz `f32` samples captured from the microphone.
struct MicBuffer {
    data: Mutex<VecDeque<u8>>,
    ready: Condvar,
    closed: AtomicBool,
}

impl MicBuffer {
    fn new() -> Self {
        Self {
            data: Mutex::new(VecDeque::new()),
            ready: Condvar::new(),
            closed: AtomicBool::new(false),
        }
    }

    fn push_mono(&self, samples: impl Iterator<Item = f32>) {
        let mut data = self.data.lock().unwrap();
        for sample in samples {
            data.extend(sample.clamp(-1.0, 1.0).to_le_bytes());
        }
        // Keep at most two seconds so a stalled consumer cannot grow forever.
        while data.len() > VOICE_SAMPLE_RATE as usize * 4 * 2 {
            data.drain(..4096);
        }
        drop(data);
        self.ready.notify_one();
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

fn spawn_microphone(stop: Arc<AtomicBool>) -> Result<(Input, JoinHandle<()>), String> {
    let buffer = Arc::new(MicBuffer::new());
    let (ready_tx, ready_rx) = mpsc::channel();
    let thread_buffer = Arc::clone(&buffer);
    let handle = thread::Builder::new()
        .name("fonn-audio-in".to_string())
        .spawn(move || {
            let outcome = run_input(Arc::clone(&thread_buffer), Arc::clone(&stop), ready_tx);
            if let Err(error) = outcome {
                eprintln!("[voice] input stream failed: {error}");
            }
            thread_buffer.close();
        })
        .map_err(|error| error.to_string())?;

    let (sample_rate, channels) = match ready_rx.recv_timeout(Duration::from_secs(3)) {
        Ok(Ok(values)) => values,
        Ok(Err(error)) => return Err(error),
        Err(_) => return Err("timed out waiting for the microphone".to_string()),
    };
    let source = MicSource {
        buffer: Arc::clone(&buffer),
    };
    let input = Input::from(RawAdapter::new(source, sample_rate, channels));
    Ok((input, handle))
}

fn run_input(
    buffer: Arc<MicBuffer>,
    stop: Arc<AtomicBool>,
    ready: mpsc::Sender<Result<(u32, u32), String>>,
) -> Result<(), String> {
    let host = cpal::default_host();
    let device = usable_input_device(&host).ok_or_else(|| "no usable input device".to_string())?;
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
    ready
        .send(Ok((config.sample_rate.0, 1)))
        .map_err(|_| "voice input receiver went away".to_string())?;

    while !stop.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(50));
    }
    drop(stream);
    Ok(())
}
