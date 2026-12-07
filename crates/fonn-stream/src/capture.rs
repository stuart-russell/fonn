//! Screen and window capture on a dedicated thread.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[cfg(any(target_os = "macos", target_os = "windows"))]
use xcap::VideoRecorderOptions;

use crate::source::{self, ShareSource, SourceKind};

#[derive(Debug, Clone)]
pub struct Frame {
    pub width: u32,
    pub height: u32,
    /// RGBA pixels, `width * height * 4` bytes.
    pub rgba: Vec<u8>,
}

pub struct CaptureHandle {
    pub source: ShareSource,
    pub frames: tokio::sync::mpsc::Receiver<Frame>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl CaptureHandle {
    pub fn stop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for CaptureHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Starts capturing the selected source at up to `fps`. The thread blocks
/// on the platform's permission flow (the Wayland portal) before its first
/// frame, which is why the caller waits for a frame before announcing the
/// stream.
pub fn start(source: &ShareSource, fps: u32) -> Result<CaptureHandle, String> {
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let stop = Arc::new(AtomicBool::new(false));
    let thread_stop = Arc::clone(&stop);
    let thread_source = source.clone();
    let thread = thread::Builder::new()
        .name("fonn-capture".to_string())
        .spawn(move || {
            let result = if thread_source.id == "test" {
                run_pattern(fps, &tx, &thread_stop)
            } else {
                match thread_source.kind {
                    SourceKind::Screen => run_monitor(&thread_source, fps, &tx, &thread_stop),
                    SourceKind::Window => run_window(&thread_source, fps, &tx, &thread_stop),
                }
            };
            if let Err(error) = result {
                if !thread_stop.load(Ordering::SeqCst) {
                    eprintln!("[stream] capture stopped: {error}");
                }
            }
        })
        .map_err(|error| format!("could not start capture: {error}"))?;
    Ok(CaptureHandle {
        source: source.clone(),
        frames: rx,
        stop,
        thread: Some(thread),
    })
}

fn run_monitor(
    source: &ShareSource,
    fps: u32,
    tx: &tokio::sync::mpsc::Sender<Frame>,
    stop: &Arc<AtomicBool>,
) -> Result<(), String> {
    let monitor = if source.is_portal() || source::is_wayland() {
        xcap::Monitor::all()
            .map_err(|error| error.to_string())?
            .into_iter()
            .next()
            .ok_or_else(|| "the desktop exposed no monitor".to_string())?
    } else {
        let (_, id) =
            source::parse_id(&source.id).ok_or_else(|| format!("unknown screen {}", source.id))?;
        source::find_monitor(id).ok_or_else(|| format!("screen {} is gone", source.id))?
    };
    // The X11 recorder depends on extensions and SHM that remote and WSLg
    // sessions don't always provide; a plain image loop is reliable there and
    // still keeps up at 30 fps for a 1080p screen.
    #[cfg(all(unix, not(target_os = "macos")))]
    if !source::is_wayland() {
        return run_monitor_images(&monitor, fps, tx, stop);
    }
    #[cfg(any(target_os = "macos", target_os = "windows"))]
    let recorder = {
        let options = VideoRecorderOptions::default()
            .fps(fps)
            .captures_cursor(true)
            .excludes_own_windows(true);
        monitor
            .video_recorder_with_options(options)
            .map_err(|error| format!("could not open the screen: {error}"))?
    };
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    let recorder = monitor
        .video_recorder()
        .map_err(|error| format!("could not open the screen: {error}"))?;
    let (recorder, receiver) = recorder;
    recorder
        .start()
        .map_err(|error| format!("could not start the screen: {error}"))?;
    // Linux recorders may run faster than the requested rate; throttle here.
    let interval = Duration::from_secs_f64(1.0 / f64::from(fps.max(1)));
    let mut last = Instant::now()
        .checked_sub(interval)
        .unwrap_or_else(Instant::now);
    while !stop.load(Ordering::SeqCst) {
        match receiver.recv_timeout(Duration::from_millis(200)) {
            Ok(frame) => {
                if last.elapsed() < interval {
                    continue;
                }
                last = Instant::now();
                let _ = tx.try_send(Frame {
                    width: frame.width,
                    height: frame.height,
                    rgba: frame.raw,
                });
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    let _ = recorder.stop();
    Ok(())
}

fn run_pattern(
    fps: u32,
    tx: &tokio::sync::mpsc::Sender<Frame>,
    stop: &Arc<AtomicBool>,
) -> Result<(), String> {
    let width = 1280u32;
    let height = 720u32;
    let interval = Duration::from_secs_f64(1.0 / f64::from(fps.max(1)));
    let mut next = Instant::now();
    let mut offset = 0u32;
    while !stop.load(Ordering::SeqCst) {
        let mut rgba = vec![0u8; (width * height * 4) as usize];
        for y in 0..height {
            for x in 0..width {
                let at = ((y * width + x) * 4) as usize;
                rgba[at] = ((x * 255 / width + offset) % 256) as u8;
                rgba[at + 1] = (y * 255 / height) as u8;
                rgba[at + 2] = offset as u8;
                rgba[at + 3] = 255;
            }
        }
        let _ = tx.try_send(Frame {
            width,
            height,
            rgba,
        });
        offset = (offset + 4) % 256;
        next += interval;
        let now = Instant::now();
        if next > now {
            thread::sleep(next - now);
        } else {
            next = now;
        }
    }
    Ok(())
}

fn run_monitor_images(
    monitor: &xcap::Monitor,
    fps: u32,
    tx: &tokio::sync::mpsc::Sender<Frame>,
    stop: &Arc<AtomicBool>,
) -> Result<(), String> {
    let interval = Duration::from_secs_f64(1.0 / f64::from(fps.max(1)));
    let mut next = Instant::now();
    while !stop.load(Ordering::SeqCst) {
        let image = monitor
            .capture_image()
            .map_err(|error| format!("could not capture the screen: {error}"))?;
        let (width, height) = image.dimensions();
        let _ = tx.try_send(Frame {
            width,
            height,
            rgba: image.into_raw(),
        });
        next += interval;
        let now = Instant::now();
        if next > now {
            thread::sleep(next - now);
        } else {
            next = now;
        }
    }
    Ok(())
}

fn run_window(
    source: &ShareSource,
    fps: u32,
    tx: &tokio::sync::mpsc::Sender<Frame>,
    stop: &Arc<AtomicBool>,
) -> Result<(), String> {
    let (_, id) =
        source::parse_id(&source.id).ok_or_else(|| format!("unknown window {}", source.id))?;
    let window = source::find_window(id).ok_or_else(|| format!("window {} is gone", source.id))?;
    let interval = Duration::from_secs_f64(1.0 / f64::from(fps.max(1)));
    let mut next = Instant::now();
    while !stop.load(Ordering::SeqCst) {
        let image = window
            .capture_image()
            .map_err(|error| format!("could not capture the window: {error}"))?;
        let (width, height) = image.dimensions();
        let _ = tx.try_send(Frame {
            width,
            height,
            rgba: image.into_raw(),
        });
        next += interval;
        let now = Instant::now();
        if next > now {
            thread::sleep(next - now);
        } else {
            next = now;
        }
    }
    Ok(())
}
