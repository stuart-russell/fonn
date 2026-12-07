//! H.264 packetization and Annex-B frame assembly.

use crate::rtp::RtpPacket;

/// Frame bytes per packet, leaving room for headers, the tag and the
/// nonce within a typical path MTU.
pub const CHUNK: usize = 1100;

/// The NAL units of an Annex B access unit, without their start codes. A
/// start code is `00 00 01`, with at most one more zero before it, so bytes
/// of a unit that happen to be zero stay in it.
pub fn nal_units(frame: &[u8]) -> Vec<&[u8]> {
    let mut starts = vec![];
    let mut at = 0;
    while at + 3 <= frame.len() {
        if frame[at..at + 3] == [0, 0, 1] {
            let code = if at > 0 && frame[at - 1] == 0 {
                at - 1
            } else {
                at
            };
            starts.push((code, at + 3));
            at += 3;
        } else {
            at += 1;
        }
    }
    starts
        .iter()
        .enumerate()
        .map(|(index, &(_, start))| {
            let end = starts.get(index + 1).map_or(frame.len(), |&(code, _)| code);
            &frame[start..end.max(start)]
        })
        .filter(|unit| !unit.is_empty())
        .collect()
}

/// H.264 payloads in packetization mode 1: a NAL unit that fits goes whole,
/// a bigger one in fragmentation units (FU-A).
pub fn h264_payloads(frame: &[u8]) -> Vec<Vec<u8>> {
    let mut payloads = vec![];
    for unit in nal_units(frame) {
        let Some((&header, body)) = unit.split_first() else {
            continue;
        };
        if unit.len() <= CHUNK {
            payloads.push(unit.to_vec());
            continue;
        }
        let chunks: Vec<&[u8]> = body.chunks(CHUNK - 2).collect();
        let last = chunks.len() - 1;
        for (index, chunk) in chunks.into_iter().enumerate() {
            let mut fragment = header & 0x1f;
            if index == 0 {
                fragment |= 0x80;
            }
            if index == last {
                fragment |= 0x40;
            }
            let mut payload = vec![(header & 0xe0) | 28, fragment];
            payload.extend_from_slice(chunk);
            payloads.push(payload);
        }
    }
    payloads
}

/// A whole received frame, as the sender encoded it.
#[derive(Debug, PartialEq, Eq)]
pub struct Assembled {
    pub data: Vec<u8>,
    pub keyframe: bool,
    pub timestamp: u32,
}

/// What a packet completed.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Pushed {
    pub frame: Option<Assembled>,
    /// A frame was lost, or none has come yet to decode from, so the sender
    /// should send a keyframe.
    pub lost: bool,
}

/// The largest frame put together, far above a 4K keyframe.
const MAX_FRAME: usize = 8 << 20;

/// Puts one SSRC's packets back together into Annex-B frames. A frame
/// missing a packet is dropped, and frames are dropped until the next
/// keyframe.
pub struct Assembler {
    frame: Vec<u8>,
    timestamp: Option<u32>,
    expected: Option<u16>,
    damaged: bool,
    keyframe: bool,
    waiting: bool,
}

impl Default for Assembler {
    fn default() -> Self {
        Self::new()
    }
}

impl Assembler {
    pub fn new() -> Self {
        Self {
            frame: vec![],
            timestamp: None,
            expected: None,
            damaged: false,
            keyframe: false,
            waiting: true,
        }
    }

    /// Drops frames until the next keyframe, as after one the decoder never
    /// got.
    pub fn wait_for_keyframe(&mut self) {
        self.waiting = true;
    }

    pub fn push(&mut self, packet: &RtpPacket<'_>) -> Pushed {
        let gap = self
            .expected
            .is_some_and(|expected| expected != packet.sequence);
        if packet.payload.is_empty() {
            if !gap {
                self.expected = Some(packet.sequence.wrapping_add(1));
            }
            return Pushed::default();
        }
        self.expected = Some(packet.sequence.wrapping_add(1));
        let mut lost = false;
        if self.timestamp != Some(packet.timestamp) {
            lost = !self.frame.is_empty();
            self.frame.clear();
            self.timestamp = Some(packet.timestamp);
            self.damaged = gap;
            self.keyframe = false;
        } else {
            self.damaged |= gap;
        }
        self.h264(packet.payload);
        if self.frame.len() > MAX_FRAME {
            self.frame.clear();
            self.damaged = true;
        }
        if !packet.marker {
            return Pushed { frame: None, lost };
        }
        let data = std::mem::take(&mut self.frame);
        self.timestamp = None;
        if self.damaged || data.is_empty() {
            self.waiting = true;
            return Pushed {
                frame: None,
                lost: true,
            };
        }
        if self.waiting && !self.keyframe {
            return Pushed {
                frame: None,
                lost: true,
            };
        }
        self.waiting = false;
        Pushed {
            frame: Some(Assembled {
                data,
                keyframe: self.keyframe,
                timestamp: packet.timestamp,
            }),
            lost,
        }
    }

    fn h264(&mut self, payload: &[u8]) {
        let Some(&indicator) = payload.first() else {
            self.damaged = true;
            return;
        };
        let unit = |frame: &mut Vec<u8>, keyframe: &mut bool, nal: &[u8]| {
            *keyframe |= nal.first().is_some_and(|header| header & 0x1f == 5);
            frame.extend_from_slice(&[0, 0, 0, 1]);
            frame.extend_from_slice(nal);
        };
        match indicator & 0x1f {
            1..=23 => unit(&mut self.frame, &mut self.keyframe, payload),
            24 => {
                let mut rest = &payload[1..];
                while rest.len() >= 2 {
                    let size = usize::from(u16::from_be_bytes([rest[0], rest[1]]));
                    let Some(nal) = rest.get(2..2 + size) else {
                        self.damaged = true;
                        return;
                    };
                    unit(&mut self.frame, &mut self.keyframe, nal);
                    rest = &rest[2 + size..];
                }
            }
            28 => {
                let Some(&header) = payload.get(1) else {
                    self.damaged = true;
                    return;
                };
                let data = &payload[2..];
                if header & 0x80 != 0 {
                    let nal_header = (indicator & 0xe0) | (header & 0x1f);
                    self.keyframe |= header & 0x1f == 5;
                    self.frame.extend_from_slice(&[0, 0, 0, 1, nal_header]);
                } else if self.frame.is_empty() {
                    self.damaged = true;
                }
                self.frame.extend_from_slice(data);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtp::{parse, video_packet, RtpPacket, H264, STREAM_RID};

    fn packet(payload: &[u8], sequence: u16, marker: bool) -> Vec<u8> {
        video_packet(
            H264,
            marker,
            sequence,
            1,
            2,
            sequence,
            STREAM_RID.as_bytes(),
            payload,
        )
    }

    fn push(assembler: &mut Assembler, bytes: &[u8]) -> Pushed {
        let parsed: RtpPacket<'_> = parse(bytes).unwrap();
        assembler.push(&parsed)
    }

    #[test]
    fn nal_units_skip_start_codes() {
        let frame = [0, 0, 0, 1, 5, 1, 2, 0, 0, 1, 6, 3];
        let units = nal_units(&frame);
        assert_eq!(units, vec![&[5u8, 1, 2][..], &[6u8, 3][..]]);
    }

    #[test]
    fn single_nal_round_trip() {
        let frame = [0, 0, 0, 1, 5, 9, 8, 7];
        let payloads = h264_payloads(&frame);
        assert_eq!(payloads.len(), 1);
        let mut assembler = Assembler::new();
        let pushed = push(&mut assembler, &packet(&payloads[0], 1, true));
        let assembled = pushed.frame.unwrap();
        assert_eq!(assembled.data, frame);
        assert!(assembled.keyframe);
    }

    #[test]
    fn fragmented_nal_round_trip() {
        let mut frame = vec![0, 0, 0, 1, 5];
        frame.extend((0..(CHUNK * 2)).map(|index| (index % 251) as u8));
        let payloads = h264_payloads(&frame);
        assert!(payloads.len() > 2);
        let mut assembler = Assembler::new();
        for (index, payload) in payloads.iter().enumerate() {
            let marker = index + 1 == payloads.len();
            let pushed = push(&mut assembler, &packet(payload, index as u16, marker));
            if marker {
                assert_eq!(pushed.frame.unwrap().data, frame);
            }
        }
    }

    #[test]
    fn a_missing_packet_drops_the_frame_until_a_keyframe() {
        let frame = [0, 0, 0, 1, 5, 1, 2, 3];
        let payloads = h264_payloads(&frame);
        let mut assembler = Assembler::new();
        assert!(push(&mut assembler, &packet(&payloads[0], 1, true))
            .frame
            .is_some());
        // A gap in the sequence damages the next frame.
        let pushed = push(&mut assembler, &packet(&payloads[0], 3, true));
        assert!(pushed.frame.is_none());
        assert!(pushed.lost);
        // A non-keyframe is refused while waiting.
        let p = [0, 0, 0, 1, 1, 9];
        assert!(push(&mut assembler, &packet(&p, 4, true)).frame.is_none());
        // A keyframe resumes.
        assert!(push(&mut assembler, &packet(&payloads[0], 5, true))
            .frame
            .is_some());
    }
}
