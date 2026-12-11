//! DAVE (Discord's end-to-end encryption) for a stream connection.
//!
//! The MLS handshake mirrors the protocol used by Discord's clients and
//! songbird: key packages and commits are binary voice-gateway messages;
//! transitions and epochs are JSON.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU16;

use davey::{Codec, DaveSession, MediaType, ProposalsOperationType, SessionStatus};

/// A message to send on the stream's voice websocket.
#[derive(Debug)]
pub enum DaveOut {
    Json { op: u8, data: serde_json::Value },
    Binary { op: u8, payload: Vec<u8> },
}

/// The video codec a stream carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VideoCodec {
    H264,
}

impl VideoCodec {
    pub fn dave(self) -> Codec {
        match self {
            Self::H264 => Codec::H264,
        }
    }
}

pub struct Dave {
    user_id: u64,
    channel_id: u64,
    session: Option<DaveSession>,
    version: u16,
    pending: HashMap<u16, u16>,
    users: HashSet<u64>,
    pub unreadable: Option<String>,
}

impl Dave {
    pub fn new(user_id: u64, channel_id: u64) -> Self {
        Self {
            user_id,
            channel_id,
            session: None,
            version: 0,
            pending: HashMap::new(),
            users: HashSet::from([user_id]),
            unreadable: None,
        }
    }

    pub fn users(&self) -> &HashSet<u64> {
        &self.users
    }

    pub fn recognise(&mut self, user: u64) {
        self.users.insert(user);
    }

    /// Starts with the protocol version from the session description.
    pub fn start(&mut self, version: u16) -> Vec<DaveOut> {
        self.version = version;
        self.reinit()
    }

    pub fn encrypt(&mut self, codec: VideoCodec, frame: &[u8]) -> Option<Vec<u8>> {
        if self.version != 0 {
            if let Some(session) = self.session.as_mut() {
                if session.is_ready() {
                    return match session.encrypt(MediaType::VIDEO, codec.dave(), frame) {
                        Ok(encrypted) => Some(encrypted.into_owned()),
                        Err(error) => {
                            eprintln!("[stream] could not encrypt a frame: {error:?}");
                            None
                        }
                    };
                }
            }
        }
        Some(frame.to_vec())
    }

    pub fn decrypt(&mut self, sender: u64, frame: Vec<u8>) -> Option<Vec<u8>> {
        match self.decrypt_media(sender, &frame, MediaType::VIDEO)? {
            Cow::Owned(decrypted) => Some(decrypted),
            Cow::Borrowed(_) => Some(frame),
        }
    }

    pub fn decrypt_audio(&mut self, sender: u64, packet: Vec<u8>) -> Option<Vec<u8>> {
        match self.decrypt_media(sender, &packet, MediaType::AUDIO)? {
            Cow::Owned(decrypted) => Some(decrypted),
            Cow::Borrowed(_) => Some(packet),
        }
    }

    fn decrypt_media<'a>(
        &mut self,
        sender: u64,
        frame: &'a [u8],
        media: MediaType,
    ) -> Option<Cow<'a, [u8]>> {
        if self.version == 0 {
            return Some(Cow::Borrowed(frame));
        }
        let Some(session) = self.session.as_mut().filter(|session| session.is_ready()) else {
            if frame.len() < 11 || !frame.ends_with(&[0xfa, 0xfa]) {
                return Some(Cow::Borrowed(frame));
            }
            self.unreadable = Some("not in the group yet".to_string());
            return None;
        };
        match session.decrypt(sender, media, frame) {
            Ok(decrypted) => Some(Cow::Owned(decrypted)),
            Err(error) => {
                self.unreadable = Some(format!("{error:?}"));
                None
            }
        }
    }

    pub fn encrypting(&self) -> bool {
        self.version != 0 && self.session.as_ref().is_some_and(DaveSession::is_ready)
    }

    pub fn privacy_code(&self) -> Option<&str> {
        self.session
            .as_ref()
            .filter(|_| self.encrypting())
            .and_then(DaveSession::voice_privacy_code)
    }

    pub fn status(&self) -> String {
        match &self.session {
            _ if self.version == 0 => "off".to_string(),
            Some(session) => format!(
                "{:?}, ready {}, epoch {}, code {}",
                session.status(),
                session.is_ready(),
                session.epoch().map_or(0, |epoch| epoch.as_u64()),
                session.voice_privacy_code().unwrap_or("none"),
            ),
            None => "no session".to_string(),
        }
    }

    /// Handles a JSON voice-gateway opcode. Returns messages to send back.
    pub fn handle_json(&mut self, op: u8, data: &serde_json::Value) -> Vec<DaveOut> {
        match op {
            11 => {
                if let Some(ids) = data.get("user_ids").and_then(|ids| ids.as_array()) {
                    for id in ids.iter().filter_map(|id| id.as_str()) {
                        if let Ok(id) = id.parse() {
                            self.users.insert(id);
                        }
                    }
                }
                vec![]
            }
            13 => {
                if let Some(id) = data.get("user_id").and_then(|id| id.as_str()) {
                    if let Ok(id) = id.parse() {
                        self.users.remove(&id);
                    }
                }
                vec![]
            }
            21 => {
                let transition = data
                    .get("transition_id")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0) as u16;
                let version = data
                    .get("protocol_version")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0) as u16;
                eprintln!("[stream] DAVE prepare transition {transition} at version {version}");
                self.pending.insert(transition, version);
                if transition == 0 {
                    self.execute(0);
                    vec![]
                } else {
                    if version == 0 {
                        if let Some(session) = self.session.as_mut() {
                            session.set_passthrough_mode(true, Some(120));
                        }
                    }
                    vec![DaveOut::Json {
                        op: 23,
                        data: serde_json::json!({
                            "transition_id": transition,
                            "protocol_version": version,
                        }),
                    }]
                }
            }
            22 => {
                let transition = data
                    .get("transition_id")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0) as u16;
                self.execute(transition);
                eprintln!(
                    "[stream] DAVE executed transition {transition}: {}",
                    self.status()
                );
                vec![]
            }
            24 => {
                let epoch = data
                    .get("epoch")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0);
                let version = data
                    .get("protocol_version")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0) as u16;
                if epoch == 1 && version != 0 {
                    self.version = version;
                    self.reinit()
                } else {
                    vec![]
                }
            }
            31 => vec![],
            _ => vec![],
        }
    }

    /// Handles a binary DAVE opcode (the payload after the opcode byte).
    pub fn handle_binary(&mut self, op: u8, payload: &[u8]) -> Vec<DaveOut> {
        match op {
            25 => {
                eprintln!("[stream] DAVE external sender ({} bytes)", payload.len());
                if let Some(session) = self.session.as_mut() {
                    if let Err(error) = session.set_external_sender(payload) {
                        eprintln!("[stream] could not set the MLS external sender: {error:?}");
                    }
                }
                vec![]
            }
            27 => {
                eprintln!("[stream] DAVE proposals ({} bytes)", payload.len());
                let Some((&operation, proposals)) = payload.split_first() else {
                    return vec![];
                };
                let operation = if operation == 0 {
                    ProposalsOperationType::APPEND
                } else {
                    ProposalsOperationType::REVOKE
                };
                let users: Vec<u64> = self.users.iter().copied().collect();
                match self
                    .session
                    .as_mut()
                    .map(|session| session.process_proposals(operation, proposals, Some(&users)))
                {
                    Some(Ok(Some(commit))) => {
                        let mut bytes = commit.commit;
                        if let Some(welcome) = commit.welcome {
                            bytes.extend_from_slice(&welcome);
                        }
                        vec![DaveOut::Binary {
                            op: 28,
                            payload: bytes,
                        }]
                    }
                    Some(Ok(None)) => vec![],
                    Some(Err(error)) => {
                        if self
                            .session
                            .as_ref()
                            .is_some_and(|session| session.status() != SessionStatus::ACTIVE)
                        {
                            eprintln!(
                                "[stream] DAVE proposals for a group we aren't in yet: {error:?}"
                            );
                        } else {
                            eprintln!("[stream] could not process MLS proposals: {error:?}");
                        }
                        vec![]
                    }
                    None => vec![],
                }
            }
            29 => {
                eprintln!("[stream] DAVE announce commit ({} bytes)", payload.len());
                let Some((transition_id, commit)) = split_transition(payload) else {
                    return vec![];
                };
                let result = self.session.as_mut().map(|session| {
                    session
                        .process_commit(commit)
                        .map_err(|error| format!("{error:?}"))
                });
                self.joined(transition_id, result)
            }
            30 => {
                eprintln!("[stream] DAVE welcome ({} bytes)", payload.len());
                let Some((transition_id, welcome)) = split_transition(payload) else {
                    return vec![];
                };
                let result = self.session.as_mut().map(|session| {
                    session
                        .process_welcome(welcome)
                        .map_err(|error| format!("{error:?}"))
                });
                self.joined(transition_id, result)
            }
            _ => vec![],
        }
    }

    fn joined(&mut self, transition_id: u16, result: Option<Result<(), String>>) -> Vec<DaveOut> {
        if let Some(Ok(())) = &result {
            eprintln!("[stream] DAVE joined: {}", self.status());
        }
        match result {
            Some(Ok(())) if transition_id != 0 => {
                self.pending.insert(transition_id, self.version);
                vec![DaveOut::Json {
                    op: 23,
                    data: serde_json::json!({
                        "transition_id": transition_id,
                        "protocol_version": self.version,
                    }),
                }]
            }
            Some(Err(error)) => {
                eprintln!("[stream] MLS commit failed: {error}");
                let mut out = vec![DaveOut::Json {
                    op: 31,
                    data: serde_json::json!({ "transition_id": transition_id }),
                }];
                out.extend(self.reinit());
                out
            }
            _ => vec![],
        }
    }

    fn execute(&mut self, transition_id: u16) {
        let Some(version) = self.pending.remove(&transition_id) else {
            eprintln!("[stream] DAVE transition to an unknown id {transition_id}");
            return;
        };
        let old = std::mem::replace(&mut self.version, version);
        if transition_id > 0 && old == 0 && version != 0 {
            if let Some(session) = self.session.as_mut() {
                session.set_passthrough_mode(true, None);
                session.set_passthrough_mode(false, Some(10));
            }
        }
    }

    fn reinit(&mut self) -> Vec<DaveOut> {
        eprintln!("[stream] DAVE session for version {}", self.version);
        let Some(version) = NonZeroU16::new(self.version) else {
            if let Some(session) = self.session.as_mut() {
                if let Err(error) = session.reset() {
                    eprintln!("[stream] could not reset the DAVE session: {error:?}");
                }
                session.set_passthrough_mode(true, Some(10));
            }
            return vec![];
        };
        let key_package = match self.session.as_mut() {
            Some(session) => session
                .reinit(version, self.user_id, self.channel_id, None)
                .map_err(|error| format!("{error:?}"))
                .and_then(|()| {
                    session
                        .create_key_package()
                        .map_err(|error| format!("{error:?}"))
                }),
            None => DaveSession::new(version, self.user_id, self.channel_id, None)
                .map_err(|error| format!("{error:?}"))
                .and_then(|mut session| {
                    let key_package = session
                        .create_key_package()
                        .map_err(|error| format!("{error:?}"));
                    self.session = Some(session);
                    key_package
                }),
        };
        match key_package {
            Ok(payload) => vec![DaveOut::Binary { op: 26, payload }],
            Err(error) => {
                eprintln!("[stream] could not start the DAVE session: {error}");
                vec![]
            }
        }
    }
}

fn split_transition(payload: &[u8]) -> Option<(u16, &[u8])> {
    let ([high, low], rest) = payload.split_first_chunk::<2>()?;
    Some((u16::from_be_bytes([*high, *low]), rest))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_zero_passes_frames_through() {
        let mut dave = Dave::new(1, 2);
        dave.start(0);
        let frame = vec![1, 2, 3];
        assert_eq!(dave.encrypt(VideoCodec::H264, &frame).unwrap(), frame);
        assert_eq!(dave.decrypt(3, frame.clone()).unwrap(), frame);
        assert!(!dave.encrypting());
    }

    #[test]
    fn roster_and_transitions_are_tracked() {
        let mut dave = Dave::new(1, 2);
        dave.handle_json(11, &serde_json::json!({ "user_ids": ["3", "4"] }));
        assert!(dave.users().contains(&3));
        let out = dave.handle_json(
            21,
            &serde_json::json!({ "transition_id": 5, "protocol_version": 1 }),
        );
        assert!(matches!(out.first(), Some(DaveOut::Json { op: 23, .. })));
        assert_eq!(dave.pending.get(&5), Some(&1));
        dave.handle_json(22, &serde_json::json!({ "transition_id": 5 }));
        assert_eq!(dave.pending.get(&5), None);
    }
}
