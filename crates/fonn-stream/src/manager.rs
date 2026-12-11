//! Stream lifecycle: openings, workers, and frontend events.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{broadcast, watch as tokio_watch, Notify};

use crate::voice::{self, StreamIdentity, StreamVoice};
use crate::{
    bitrate_for, capture, encode, parse_stream_key, share, source, stream_key, target_size, watch,
    ShareContext, ShareOptions, ShareSource, StreamEvent, StreamSignal, StreamUpdate, WatchContext,
};

const OPEN_TIMEOUT: Duration = Duration::from_secs(20);
const FIRST_FRAME_TIMEOUT: Duration = Duration::from_secs(120);

pub struct StreamServer {
    pub rtc_server_id: String,
    pub token: String,
    pub endpoint: String,
}

struct Opening {
    rtc_server_id: Option<String>,
    server: Option<(String, String)>,
    notify: Arc<Notify>,
}

struct ShareHandle {
    key: String,
    task: tokio::task::JoinHandle<()>,
    signal: Arc<dyn StreamSignal>,
}

struct WatchHandle {
    key: String,
    task: tokio::task::JoinHandle<()>,
    signal: Arc<dyn StreamSignal>,
    pause: tokio_watch::Sender<bool>,
}

#[derive(Default)]
struct Inner {
    openings: HashMap<String, Opening>,
    share: Option<ShareHandle>,
    watches: HashMap<String, WatchHandle>,
}

pub struct StreamManager {
    events: broadcast::Sender<StreamEvent>,
    inner: Mutex<Inner>,
    audio_sink: Mutex<Option<Arc<dyn Fn(&[i16]) + Send + Sync>>>,
}

impl Default for StreamManager {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamManager {
    pub fn new() -> Self {
        let (events, _) = broadcast::channel(128);
        Self {
            events,
            inner: Mutex::new(Inner::default()),
            audio_sink: Mutex::new(None),
        }
    }

    /// Sets where decoded watched-stream audio goes (e.g. the voice output
    /// mixer), mixed in realtime. Watches started afterwards use it.
    pub fn set_audio_sink(&self, sink: Arc<dyn Fn(&[i16]) + Send + Sync>) {
        *self.audio_sink.lock().unwrap() = Some(sink);
    }

    pub fn subscribe(&self) -> broadcast::Receiver<StreamEvent> {
        self.events.subscribe()
    }

    pub fn sources(&self) -> Vec<ShareSource> {
        source::available()
    }

    /// Starts a share. Capture and the platform consent prompt happen before
    /// the stream is announced, so a cancelled prompt leaves Discord untouched.
    pub async fn start_share(
        &self,
        signal: Arc<dyn StreamSignal>,
        context: ShareContext,
        options: ShareOptions,
    ) -> Result<(), String> {
        self.stop_share().await;

        let mut capture = capture::start(&options.source, options.fps)?;
        let first = match tokio::time::timeout(FIRST_FRAME_TIMEOUT, capture.frames.recv()).await {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                capture.stop();
                return Err("capture ended before its first frame".to_string());
            }
            Err(_) => {
                capture.stop();
                return Err(
                    "timed out waiting for capture permission or the first frame".to_string(),
                );
            }
        };
        let (width, height) = target_size(options.width, options.height, first.width, first.height);
        let bitrate = if options.bitrate == 0 {
            bitrate_for(height, options.fps)
        } else {
            options.bitrate
        };
        let encoder = encode::Encoder::new(width, height, options.fps, bitrate)?;
        let key = stream_key(
            context.guild_id.as_deref(),
            &context.channel_id,
            &context.user_id,
        );
        let notify = Arc::new(Notify::new());
        self.inner.lock().unwrap().openings.insert(
            key.clone(),
            Opening {
                rtc_server_id: None,
                server: None,
                notify: notify.clone(),
            },
        );
        if let Err(error) = signal
            .create_stream(context.guild_id.as_deref(), &context.channel_id)
            .await
        {
            self.cleanup_opening(&key);
            capture.stop();
            return Err(error);
        }
        let server = match self.wait_server(&key, OPEN_TIMEOUT).await {
            Ok(server) => server,
            Err(error) => {
                self.cleanup_opening(&key);
                capture.stop();
                let _ = signal.delete_stream(&key).await;
                return Err(error);
            }
        };
        let user = context.user_id.parse().unwrap_or(0);
        let channel = context.channel_id.parse().unwrap_or(0);
        let identity = StreamIdentity {
            endpoint: server.endpoint,
            server_id: server.rtc_server_id.clone(),
            user_id: context.user_id.clone(),
            session_id: context.session_id,
            token: server.token,
            user,
            group: voice::group_for(Some(&server.rtc_server_id), channel),
        };
        let voice = match StreamVoice::open(&identity, true).await {
            Ok(voice) => voice,
            Err(error) => {
                self.cleanup_opening(&key);
                capture.stop();
                let _ = signal.delete_stream(&key).await;
                return Err(error);
            }
        };
        let events = self.events.clone();
        let task_key = key.clone();
        let task_options = options.clone();
        let task_signal = Arc::clone(&signal);
        let task = tokio::spawn(async move {
            let outcome = share::run(
                task_key.clone(),
                voice,
                task_options,
                capture,
                encoder,
                first,
                events.clone(),
            )
            .await;
            let _ = task_signal.delete_stream(&task_key).await;
            let _ = events.send(StreamEvent::ShareStopped {
                stream_key: task_key.clone(),
            });
            if let Err(message) = outcome {
                let _ = events.send(StreamEvent::Error {
                    stream_key: Some(task_key),
                    message,
                });
            }
        });
        self.inner.lock().unwrap().share = Some(ShareHandle { key, task, signal });
        Ok(())
    }

    pub async fn stop_share(&self) {
        let handle = self.inner.lock().unwrap().share.take();
        let Some(handle) = handle else {
            return;
        };
        handle.task.abort();
        let _ = tokio::time::timeout(Duration::from_secs(2), handle.task).await;
        let _ = handle.signal.delete_stream(&handle.key).await;
        self.cleanup_opening(&handle.key);
        let _ = self.events.send(StreamEvent::ShareStopped {
            stream_key: handle.key,
        });
    }

    /// Starts watching `key`. The stream must be in the same call.
    pub async fn watch(
        &self,
        signal: Arc<dyn StreamSignal>,
        context: WatchContext,
        key: &str,
    ) -> Result<(), String> {
        let (guild, channel, streamer) =
            parse_stream_key(key).ok_or_else(|| "invalid stream key".to_string())?;
        match (guild, context.guild_id.as_deref()) {
            (Some(a), Some(b)) if a == b => {}
            (None, None) => {}
            _ => return Err("that stream is in another call".to_string()),
        }
        if channel != context.channel_id {
            return Err("that stream is in another channel".to_string());
        }
        let streamer: u64 = streamer
            .parse()
            .map_err(|_| "invalid streamer id".to_string())?;
        self.stop_watching(key).await;

        let notify = Arc::new(Notify::new());
        self.inner.lock().unwrap().openings.insert(
            key.to_string(),
            Opening {
                rtc_server_id: None,
                server: None,
                notify: notify.clone(),
            },
        );
        if let Err(error) = signal.watch_stream(key).await {
            self.cleanup_opening(key);
            return Err(error);
        }
        let server = match self.wait_server(key, OPEN_TIMEOUT).await {
            Ok(server) => server,
            Err(error) => {
                self.cleanup_opening(key);
                return Err(error);
            }
        };
        let user = context.user_id.parse().unwrap_or(0);
        let identity = StreamIdentity {
            endpoint: server.endpoint,
            server_id: server.rtc_server_id.clone(),
            user_id: context.user_id.clone(),
            session_id: context.session_id,
            token: server.token,
            user,
            group: voice::group_for(Some(&server.rtc_server_id), channel.parse().unwrap_or(0)),
        };
        let voice = match StreamVoice::open(&identity, false).await {
            Ok(voice) => voice,
            Err(error) => {
                self.cleanup_opening(key);
                return Err(error);
            }
        };
        let (pause, pause_rx) = tokio_watch::channel(false);
        let audio_sink = self.audio_sink.lock().unwrap().clone();
        let events = self.events.clone();
        let task_key = key.to_string();
        let task_signal = Arc::clone(&signal);
        let task = tokio::spawn(async move {
            let outcome = watch::run(
                task_key.clone(),
                voice,
                streamer,
                events.clone(),
                pause_rx,
                audio_sink,
            )
            .await;
            let _ = task_signal.delete_stream(&task_key).await;
            let _ = events.send(StreamEvent::WatchStopped {
                stream_key: task_key.clone(),
            });
            if let Err(message) = outcome {
                let _ = events.send(StreamEvent::Error {
                    stream_key: Some(task_key),
                    message,
                });
            }
        });
        self.inner.lock().unwrap().watches.insert(
            key.to_string(),
            WatchHandle {
                key: key.to_string(),
                task,
                signal,
                pause,
            },
        );
        Ok(())
    }

    pub async fn stop_watching(&self, key: &str) {
        let handle = self.inner.lock().unwrap().watches.remove(key);
        let Some(handle) = handle else {
            return;
        };
        handle.task.abort();
        let _ = tokio::time::timeout(Duration::from_secs(2), handle.task).await;
        let _ = handle.signal.delete_stream(&handle.key).await;
        self.cleanup_opening(&handle.key);
        let _ = self.events.send(StreamEvent::WatchStopped {
            stream_key: handle.key,
        });
    }

    pub async fn set_paused(&self, key: &str, paused: bool) {
        let signal = self
            .inner
            .lock()
            .unwrap()
            .watches
            .get(key)
            .map(|handle| handle.signal.clone());
        if let Some(signal) = signal {
            let _ = signal.pause_stream(key, paused).await;
        }
        if let Some(handle) = self.inner.lock().unwrap().watches.get(key) {
            let _ = handle.pause.send(paused);
        }
    }

    /// Stops everything when the call ends or changes.
    pub async fn stop_all(&self) {
        self.stop_share().await;
        let keys: Vec<String> = self.inner.lock().unwrap().watches.keys().cloned().collect();
        for key in keys {
            self.stop_watching(&key).await;
        }
    }

    /// Applies a gateway stream update. Called from the runtime's event sink.
    pub fn on_signal(&self, update: StreamUpdate) {
        match update {
            StreamUpdate::Created {
                stream_key,
                rtc_server_id,
                viewer_ids,
            } => {
                self.opening(&stream_key, |opening| {
                    if let Some(rtc) = rtc_server_id {
                        opening.rtc_server_id = Some(rtc);
                    }
                });
                let _ = self.events.send(StreamEvent::Viewers {
                    stream_key,
                    viewers: viewer_ids.len() as u32,
                });
            }
            StreamUpdate::Updated {
                stream_key,
                viewer_ids,
            } => {
                let _ = self.events.send(StreamEvent::Viewers {
                    stream_key,
                    viewers: viewer_ids.len() as u32,
                });
            }
            StreamUpdate::Server {
                stream_key,
                token,
                endpoint,
            } => {
                self.opening(&stream_key, |opening| {
                    opening.server = Some((token, endpoint));
                });
            }
            StreamUpdate::Deleted { stream_key, .. } => {
                self.cleanup_opening(&stream_key);
                if let Some(share) = self.inner.lock().unwrap().share.take() {
                    if share.key == stream_key {
                        share.task.abort();
                        let _ = self.events.send(StreamEvent::ShareStopped {
                            stream_key: stream_key.clone(),
                        });
                    }
                }
                let watch = self.inner.lock().unwrap().watches.remove(&stream_key);
                if let Some(watch) = watch {
                    watch.task.abort();
                    let _ = self.events.send(StreamEvent::WatchStopped {
                        stream_key: stream_key.clone(),
                    });
                }
            }
        }
    }

    fn opening(&self, key: &str, change: impl FnOnce(&mut Opening)) {
        let notify = {
            let mut inner = self.inner.lock().unwrap();
            let Some(opening) = inner.openings.get_mut(key) else {
                return;
            };
            change(opening);
            opening.notify.clone()
        };
        notify.notify_waiters();
    }

    fn cleanup_opening(&self, key: &str) {
        self.inner.lock().unwrap().openings.remove(key);
    }

    async fn wait_server(&self, key: &str, timeout: Duration) -> Result<StreamServer, String> {
        let deadline = Instant::now() + timeout;
        loop {
            let (rtc, server, notify) = {
                let inner = self.inner.lock().unwrap();
                let Some(opening) = inner.openings.get(key) else {
                    return Err("the stream closed before it opened".to_string());
                };
                (
                    opening.rtc_server_id.clone(),
                    opening.server.clone(),
                    opening.notify.clone(),
                )
            };
            if let (Some(rtc_server_id), Some((token, endpoint))) = (rtc, server) {
                return Ok(StreamServer {
                    rtc_server_id,
                    token,
                    endpoint,
                });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                self.cleanup_opening(key);
                return Err("Discord did not open the stream in time".to_string());
            }
            let _ = tokio::time::timeout(remaining, notify.notified()).await;
        }
    }
}
