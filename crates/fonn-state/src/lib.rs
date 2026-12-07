use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, RwLock};

use fonn_model::Presence;
use serde::{Deserialize, Serialize};

/// A lightweight member identity used by gateway events and member lists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberSummary {
    pub id: String,
    pub name: String,
    pub avatar_url: Option<String>,
}

/// State owned by a gateway session. The runtime reads and writes this; the
/// gateway only knows how to update it.
#[derive(Default)]
pub struct GatewayState {
    pub user_id: Mutex<Option<String>>,
    pub presences: RwLock<HashMap<String, Presence>>,
    pub members: RwLock<HashMap<String, HashSet<String>>>,
    pub summaries: RwLock<HashMap<String, HashMap<String, MemberSummary>>>,
    pub users: RwLock<HashMap<String, MemberSummary>>,
    pub roles: RwLock<HashMap<String, HashMap<String, Vec<String>>>>,
    pub voice_channels: RwLock<HashMap<String, HashMap<String, String>>>,
    /// Guild -> user id -> whether that user is streaming (Go Live).
    pub voice_streams: RwLock<HashMap<String, HashMap<String, bool>>>,
}

impl GatewayState {
    pub fn new() -> Self {
        Self::default()
    }
}
