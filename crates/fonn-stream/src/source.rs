//! Share-source discovery.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceKind {
    Screen,
    Window,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShareSource {
    pub id: String,
    pub kind: SourceKind,
    pub name: String,
    pub app_name: Option<String>,
    pub width: u32,
    pub height: u32,
    /// True when the platform's consent picker chooses the source.
    pub requires_picker: bool,
}

impl ShareSource {
    pub fn is_portal(&self) -> bool {
        self.id == "portal"
    }
}

/// Whether this process is in a Wayland session.
pub fn is_wayland() -> bool {
    std::env::var("XDG_SESSION_TYPE")
        .map(|value| value.eq_ignore_ascii_case("wayland"))
        .unwrap_or(false)
        || std::env::var("WAYLAND_DISPLAY")
            .map(|value| !value.is_empty())
            .unwrap_or(false)
}

/// Lists the sources the platform lets us share. On Wayland the list is the
/// desktop portal's picker, because a client cannot enumerate other
/// applications' windows.
pub fn available() -> Vec<ShareSource> {
    if std::env::var_os("FONN_STREAM_TEST_PATTERN").is_some() {
        return vec![ShareSource {
            id: "test".to_string(),
            kind: SourceKind::Screen,
            name: "Test pattern".to_string(),
            app_name: None,
            width: 1280,
            height: 720,
            requires_picker: false,
        }];
    }
    if is_wayland() {
        return vec![ShareSource {
            id: "portal".to_string(),
            kind: SourceKind::Screen,
            name: "Choose a screen or window".to_string(),
            app_name: None,
            width: 0,
            height: 0,
            requires_picker: true,
        }];
    }
    let mut sources = vec![];
    let monitors = match xcap::Monitor::all() {
        Ok(monitors) => monitors,
        Err(error) => {
            eprintln!(
                "[stream] monitor enumeration failed: {error} \
                 (on macOS, grant the app Screen Recording permission to share)"
            );
            Vec::new()
        }
    };
    for monitor in monitors {
        let id = monitor.id().unwrap_or(0);
        let name = monitor
            .friendly_name()
            .or_else(|_| monitor.name())
            .unwrap_or_else(|_| format!("Screen {id}"));
        sources.push(ShareSource {
            id: format!("monitor:{id}"),
            kind: SourceKind::Screen,
            name,
            app_name: None,
            width: monitor.width().unwrap_or(0),
            height: monitor.height().unwrap_or(0),
            requires_picker: false,
        });
    }
    let windows = match xcap::Window::all() {
        Ok(windows) => windows,
        Err(error) => {
            eprintln!("[stream] window enumeration failed: {error}");
            Vec::new()
        }
    };
    for window in windows {
        let id = window.id().unwrap_or(0);
        let title = window.title().unwrap_or_default();
        if title.trim().is_empty() {
            continue;
        }
        let app = window
            .app_name()
            .ok()
            .filter(|name| !name.trim().is_empty());
        sources.push(ShareSource {
            id: format!("window:{id}"),
            kind: SourceKind::Window,
            name: title,
            app_name: app,
            width: window.width().unwrap_or(0),
            height: window.height().unwrap_or(0),
            requires_picker: false,
        });
    }
    sources.sort_by_key(|source| (source.kind as u8, source.name.to_lowercase()));
    sources
}

pub fn find_monitor(id: u32) -> Option<xcap::Monitor> {
    xcap::Monitor::all()
        .ok()?
        .into_iter()
        .find(|monitor| monitor.id().ok() == Some(id))
}

pub fn find_window(id: u32) -> Option<xcap::Window> {
    xcap::Window::all()
        .ok()?
        .into_iter()
        .find(|window| window.id().ok() == Some(id))
}

pub fn parse_id(id: &str) -> Option<(&str, u32)> {
    let (kind, value) = id.split_once(':')?;
    Some((kind, value.parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_split_into_kind_and_number() {
        assert_eq!(parse_id("monitor:7"), Some(("monitor", 7)));
        assert_eq!(parse_id("window:12"), Some(("window", 12)));
        assert_eq!(parse_id("portal"), None);
        assert_eq!(parse_id("monitor:x"), None);
    }
}
