//! Discord Go Live (screenshare) for Fonn.
//!
//! The crate owns the stream-specific media path: source discovery, capture,
//! H.264 encoding and decoding, Discord's UDP voice transport, RTP/RTCP, and
//! the DAVE stream group. `StreamManager` coordinates those pieces and emits
//! frontend-friendly events.

pub mod capture;
pub mod dave;
pub mod decode;
pub mod encode;
pub mod jpeg;
pub mod manager;
pub mod packet;
pub mod reorder;
pub mod rtp;
pub mod share;
pub mod source;
pub mod voice;
pub mod watch;

use std::sync::Arc;

use async_trait::async_trait;
use serde::Serialize;

pub use capture::Frame;
pub use manager::{StreamManager, StreamServer};
pub use source::{ShareSource, SourceKind};

/// What a stream worker needs from the main gateway.
#[async_trait]
pub trait StreamSignal: Send + Sync {
    async fn create_stream(&self, guild_id: Option<&str>, channel_id: &str) -> Result<(), String>;
    async fn delete_stream(&self, stream_key: &str) -> Result<(), String>;
    async fn watch_stream(&self, stream_key: &str) -> Result<(), String>;
    async fn pause_stream(&self, stream_key: &str, paused: bool) -> Result<(), String>;
}

/// The call a share belongs to.
#[derive(Debug, Clone)]
pub struct ShareContext {
    pub guild_id: Option<String>,
    pub channel_id: String,
    pub user_id: String,
    pub session_id: String,
}

/// The call a watch belongs to.
#[derive(Debug, Clone)]
pub struct WatchContext {
    pub guild_id: Option<String>,
    pub channel_id: String,
    pub user_id: String,
    pub session_id: String,
}

#[derive(Debug, Clone)]
pub struct ShareOptions {
    pub source: ShareSource,
    /// Requested width, or 0 for the source's own width.
    pub width: u32,
    /// Requested height, or 0 for the source's own height.
    pub height: u32,
    pub fps: u32,
    /// 0 chooses a cap from the encoded height.
    pub bitrate: u32,
}

/// A stream lifecycle update from the main gateway.
#[derive(Debug, Clone)]
pub enum StreamUpdate {
    Created {
        stream_key: String,
        rtc_server_id: Option<String>,
        viewer_ids: Vec<String>,
    },
    Updated {
        stream_key: String,
        viewer_ids: Vec<String>,
    },
    Deleted {
        stream_key: String,
        unavailable: bool,
    },
    Server {
        stream_key: String,
        token: String,
        endpoint: String,
    },
}

/// Events a frontend can render or forward.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamEvent {
    ShareStarted {
        stream_key: String,
        source: String,
        width: u32,
        height: u32,
        fps: u32,
    },
    ShareStopped {
        stream_key: String,
    },
    Viewers {
        stream_key: String,
        viewers: u32,
    },
    WatchStarted {
        stream_key: String,
        user_id: String,
        codec: String,
    },
    WatchStopped {
        stream_key: String,
    },
    Frame {
        stream_key: String,
        user_id: String,
        width: u32,
        height: u32,
        /// Source frame rate measured from RTP timestamps (0 if unknown).
        fps: u32,
        jpeg_base64: String,
    },
    Error {
        stream_key: Option<String>,
        message: String,
    },
}

/// Discord's stream key for a user in a call.
pub fn stream_key(guild_id: Option<&str>, channel_id: &str, user_id: &str) -> String {
    match guild_id {
        Some(guild) => format!("guild:{guild}:{channel_id}:{user_id}"),
        None => format!("call:{channel_id}:{user_id}"),
    }
}

/// The server, channel and streamer a stream key names.
pub fn parse_stream_key(key: &str) -> Option<(Option<&str>, &str, &str)> {
    let parts: Vec<_> = key.split(':').collect();
    match parts.as_slice() {
        ["guild", guild, channel, user] => Some((Some(*guild), *channel, *user)),
        ["call", channel, user] => Some((None, *channel, *user)),
        _ => None,
    }
}

/// A bitrate cap for an encoded height and frame rate.
pub fn bitrate_for(height: u32, fps: u32) -> u32 {
    let base = match height {
        0..=480 => 1_500_000,
        481..=720 => 3_500_000,
        721..=1080 => 6_000_000,
        1081..=1440 => 9_000_000,
        _ => 12_000_000,
    };
    if fps > 30 {
        (base as f64 * 1.25) as u32
    } else {
        base
    }
}

/// Fits a requested bound inside the source, preserving the source aspect
/// ratio and never enlarging it.
pub fn target_size(
    requested_width: u32,
    requested_height: u32,
    source_width: u32,
    source_height: u32,
) -> (u32, u32) {
    let source_width = source_width.max(2);
    let source_height = source_height.max(2);
    let (width, height) = if requested_width == 0 || requested_height == 0 {
        (source_width, source_height)
    } else {
        let scale = (f64::from(requested_width) / f64::from(source_width))
            .min(f64::from(requested_height) / f64::from(source_height))
            .min(1.0);
        (
            (f64::from(source_width) * scale).round() as u32,
            (f64::from(source_height) * scale).round() as u32,
        )
    };
    (even(width.max(2)), even(height.max(2)))
}

fn even(value: u32) -> u32 {
    if value.is_multiple_of(2) {
        value
    } else {
        (value - 1).max(2)
    }
}

/// A convenience alias for the object-safe signalling handle.
pub type Signal = Arc<dyn StreamSignal>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_round_trip() {
        assert_eq!(stream_key(Some("1"), "2", "3"), "guild:1:2:3");
        assert_eq!(parse_stream_key("guild:1:2:3"), Some((Some("1"), "2", "3")));
        assert_eq!(stream_key(None, "2", "3"), "call:2:3");
        assert_eq!(parse_stream_key("call:2:3"), Some((None, "2", "3")));
        assert_eq!(parse_stream_key("guild:1:2"), None);
    }

    #[test]
    fn presets_never_upscale_and_keep_aspect() {
        assert_eq!(target_size(1920, 1080, 2560, 1440), (1920, 1080));
        assert_eq!(target_size(1920, 1080, 1280, 720), (1280, 720));
        assert_eq!(target_size(1280, 720, 1920, 1200), (1152, 720));
        assert_eq!(target_size(0, 0, 1920, 1080), (1920, 1080));
        assert_eq!(target_size(1280, 720, 1919, 1079), (1280, 720));
    }

    #[test]
    fn bitrate_caps_follow_height() {
        assert_eq!(bitrate_for(480, 30), 1_500_000);
        assert_eq!(bitrate_for(720, 30), 3_500_000);
        assert_eq!(bitrate_for(1080, 30), 6_000_000);
        assert!(bitrate_for(1080, 60) > 6_000_000);
    }
}
