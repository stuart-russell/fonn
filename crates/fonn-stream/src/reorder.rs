//! Reordering a watched stream's RTP packets and asking for the missing ones.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use crate::rtp::RtpPacket;

pub const ASK_AGAIN: Duration = Duration::from_millis(100);
pub const ASKS: u32 = 10;
pub const GIVE_UP: Duration =
    Duration::from_millis(ASK_AGAIN.as_millis() as u64 * (ASKS as u64 + 1));
const HELD: usize = 2048;
const MAX_ASKED: usize = 256;

#[derive(Debug, Clone)]
pub struct OwnedRtp {
    pub payload_type: u8,
    pub marker: bool,
    pub sequence: u16,
    pub timestamp: u32,
    pub ssrc: u32,
    pub payload: Vec<u8>,
}

impl OwnedRtp {
    pub fn from(packet: RtpPacket<'_>) -> Self {
        Self {
            payload_type: packet.payload_type,
            marker: packet.marker,
            sequence: packet.sequence,
            timestamp: packet.timestamp,
            ssrc: packet.ssrc,
            payload: packet.payload.to_vec(),
        }
    }

    pub fn borrowed(&self) -> RtpPacket<'_> {
        RtpPacket {
            payload_type: self.payload_type,
            marker: self.marker,
            sequence: self.sequence,
            timestamp: self.timestamp,
            ssrc: self.ssrc,
            payload: &self.payload,
        }
    }
}

struct Missing {
    since: Instant,
    asked: Option<Instant>,
    asks: u32,
}

pub struct Reorder {
    next: Option<u64>,
    first: Option<u64>,
    highest: Option<u64>,
    held: BTreeMap<u64, OwnedRtp>,
    missing: BTreeMap<u64, Missing>,
    count: u64,
    give_up: Duration,
}

impl Default for Reorder {
    fn default() -> Self {
        Self {
            next: None,
            first: None,
            highest: None,
            held: BTreeMap::new(),
            missing: BTreeMap::new(),
            count: 0,
            give_up: GIVE_UP,
        }
    }
}

impl Reorder {
    /// A reorder buffer that gives up on missing packets after `give_up`
    /// (audio playout wants ~100ms; video uses the longer default so RTX
    /// retransmissions can repair gaps).
    pub fn with_give_up(give_up: Duration) -> Self {
        Self {
            give_up,
            ..Self::default()
        }
    }
}

impl Reorder {
    fn extend(&self, sequence: u16) -> u64 {
        match self.highest {
            None => (1 << 32) + u64::from(sequence),
            Some(highest) => {
                let step = sequence.wrapping_sub(highest as u16) as i16;
                highest.wrapping_add_signed(i64::from(step))
            }
        }
    }

    pub fn insert(&mut self, packet: OwnedRtp, now: Instant) {
        let sequence = self.extend(packet.sequence);
        let next = *self.next.get_or_insert(sequence);
        self.first.get_or_insert(sequence);
        if sequence < next {
            return;
        }
        if self.held.contains_key(&sequence) {
            return;
        }
        self.count = self.count.saturating_add(1);
        match self.highest {
            Some(highest) if sequence > highest + HELD as u64 => {
                self.held.clear();
                self.missing.clear();
                self.next = Some(sequence);
            }
            Some(highest) if sequence > highest + 1 => {
                for gap in highest + 1..sequence {
                    self.missing.entry(gap).or_insert(Missing {
                        since: now,
                        asked: None,
                        asks: 0,
                    });
                }
            }
            _ => {}
        }
        self.highest = Some(
            self.highest
                .map_or(sequence, |highest| highest.max(sequence)),
        );
        self.held.insert(sequence, packet);
    }

    /// Packets that are ready in sequence, and how many were given up on.
    pub fn ready(&mut self, now: Instant) -> (Vec<OwnedRtp>, u64) {
        let mut ready = vec![];
        let mut skipped = 0;
        while let Some(next) = self.next {
            if let Some(packet) = self.held.remove(&next) {
                ready.push(packet);
                self.next = Some(next + 1);
                continue;
            }
            let Some(&after) = self.held.keys().next() else {
                break;
            };
            // `after` is at least next; a missing next waits for its retries
            // unless the buffer is full.
            let waited = self
                .missing
                .get(&next)
                .is_none_or(|missing| now.duration_since(missing.since) >= self.give_up);
            if !waited && self.held.len() < HELD {
                break;
            }
            skipped += after - next;
            self.missing.retain(|&sequence, _| sequence > after);
            self.next = Some(after);
        }
        (ready, skipped)
    }

    pub fn to_ask(&mut self, now: Instant) -> Vec<u16> {
        let mut asking = vec![];
        for (&sequence, missing) in &mut self.missing {
            if asking.len() >= MAX_ASKED {
                break;
            }
            let due = missing
                .asked
                .is_none_or(|asked| now.duration_since(asked) >= ASK_AGAIN);
            if missing.asks < ASKS && due {
                missing.asked = Some(now);
                missing.asks += 1;
                asking.push(sequence as u16);
            }
        }
        asking
    }

    /// The highest extended sequence number and the packets expected but
    /// never received, for a receiver report.
    pub fn counts(&self) -> Option<(u32, u32)> {
        let highest = self.highest?;
        let first = self.first?;
        let expected = highest.saturating_sub(first) + 1;
        let lost = expected.saturating_sub(self.count);
        Some((highest as u32, lost as u32))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packet(sequence: u16) -> OwnedRtp {
        OwnedRtp {
            payload_type: 101,
            marker: true,
            sequence,
            timestamp: 1,
            ssrc: 2,
            payload: vec![1],
        }
    }

    #[test]
    fn reordered_packets_are_handed_on_in_sequence() {
        let mut reorder = Reorder::default();
        let now = Instant::now();
        reorder.insert(packet(1), now);
        let (ready, _) = reorder.ready(now);
        assert_eq!(ready.len(), 1);
        reorder.insert(packet(3), now);
        assert!(reorder.ready(now).0.is_empty(), "waits for 2");
        reorder.insert(packet(2), now);
        let (ready, _) = reorder.ready(now);
        assert_eq!(ready.len(), 2);
        assert_eq!(ready[0].sequence, 2);
        assert_eq!(ready[1].sequence, 3);
    }

    #[test]
    fn a_gap_is_asked_for() {
        let mut reorder = Reorder::default();
        let now = Instant::now();
        reorder.insert(packet(1), now);
        reorder.insert(packet(3), now);
        let (ready, _) = reorder.ready(now);
        assert_eq!(ready.len(), 1);
        assert_eq!(reorder.to_ask(now), vec![2]);
    }
}
