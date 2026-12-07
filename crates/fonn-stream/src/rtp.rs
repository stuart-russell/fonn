//! RTP/RTCP wire format and Discord's transport encryption.

use aes_gcm::{aead::AeadInPlace, Aes256Gcm, KeyInit};
use chacha20poly1305::XChaCha20Poly1305;

/// RTP's fixed header.
pub const HEADER: usize = 12;
/// The RTCP header and the sender's SSRC.
pub const RTCP_CLEAR: usize = 8;
/// The authentication tag added by the transport cipher.
pub const TAG: usize = 16;
/// Discord's payload types for a stream.
pub const OPUS: u8 = 120;
pub const H264: u8 = 101;
pub const H264_RTX: u8 = 102;
/// The stream id every video packet names.
pub const STREAM_RID: &str = "100";
/// The extension block: preamble and three words of one-byte elements.
pub const EXTENSIONS: usize = 4 + 12;
const TRANSPORT_SEQUENCE: u8 = 5;
const CONTENT_TYPE: u8 = 7;
const RID: u8 = 11;
const REPAIRED_RID: u8 = 12;

/// A decrypted RTP packet's fields and payload.
#[derive(Debug)]
pub struct RtpPacket<'a> {
    pub payload_type: u8,
    pub marker: bool,
    pub sequence: u16,
    pub timestamp: u32,
    pub ssrc: u32,
    pub payload: &'a [u8],
}

/// How much of an RTP packet is authenticated but not encrypted: the fixed
/// header, CSRCs, and the extension preamble.
pub fn rtp_clear_len(packet: &[u8]) -> Option<usize> {
    let first = *packet.first()?;
    let csrcs = usize::from(first & 0x0f) * 4;
    let extension = if first & 0x10 != 0 { 4 } else { 0 };
    let clear = HEADER + csrcs + extension;
    (packet.len() >= clear).then_some(clear)
}

#[derive(Clone, Copy)]
pub enum TransportMode {
    Aes256Gcm,
    XChaCha20Poly1305,
}

impl TransportMode {
    pub const PREFERRED: [Self; 2] = [Self::Aes256Gcm, Self::XChaCha20Poly1305];

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Aes256Gcm => "aead_aes256_gcm_rtpsize",
            Self::XChaCha20Poly1305 => "aead_xchacha20_poly1305_rtpsize",
        }
    }

    pub fn from_wire(mode: &str) -> Option<Self> {
        Self::PREFERRED
            .into_iter()
            .find(|known| known.as_wire() == mode)
    }
}

enum Cipher {
    Aes(Box<Aes256Gcm>),
    XChaCha(XChaCha20Poly1305),
}

/// Discord's transport encryption: the clear part is authenticated data, the
/// rest is encrypted, and the tag and a 32-bit counter follow.
pub struct Transport {
    cipher: Cipher,
    counter: u32,
}

impl Transport {
    pub fn new(mode: TransportMode, key: &[u8]) -> Result<Self, String> {
        let cipher = match mode {
            TransportMode::Aes256Gcm => Cipher::Aes(Box::new(
                Aes256Gcm::new_from_slice(key).map_err(|_| "the stream key isn't 32 bytes")?,
            )),
            TransportMode::XChaCha20Poly1305 => Cipher::XChaCha(
                XChaCha20Poly1305::new_from_slice(key)
                    .map_err(|_| "the stream key isn't 32 bytes")?,
            ),
        };
        Ok(Self {
            cipher,
            counter: rand::random(),
        })
    }

    /// Encrypts `packet` after its first `clear` bytes.
    pub fn seal(&mut self, packet: &mut Vec<u8>, clear: usize) -> Result<(), String> {
        if packet.len() < clear {
            return Err("a packet shorter than its clear part".into());
        }
        let counter = self.counter.to_be_bytes();
        self.counter = self.counter.wrapping_add(1);
        let (header, body) = packet.split_at_mut(clear);
        let sealed = match &self.cipher {
            Cipher::Aes(cipher) => {
                let mut nonce = aes_gcm::Nonce::default();
                nonce[..4].copy_from_slice(&counter);
                cipher.encrypt_in_place_detached(&nonce, header, body)
            }
            Cipher::XChaCha(cipher) => {
                let mut nonce = chacha20poly1305::XNonce::default();
                nonce[..4].copy_from_slice(&counter);
                cipher.encrypt_in_place_detached(&nonce, header, body)
            }
        };
        let tag = sealed.map_err(|_| "could not encrypt a stream packet")?;
        packet.extend_from_slice(&tag);
        packet.extend_from_slice(&counter);
        Ok(())
    }

    /// Decrypts a sealed packet in place and returns its clear part and
    /// plaintext: everything but the trailing tag and counter.
    pub fn open<'a>(&self, packet: &'a mut [u8], clear: usize) -> Option<&'a [u8]> {
        if packet.len() < clear + TAG + 4 {
            return None;
        }
        let sealed = packet.len() - TAG - 4;
        let (header, rest) = packet.split_at_mut(clear);
        let (body, tail) = rest.split_at_mut(sealed - clear);
        let (tag, counter) = tail.split_at(TAG);
        let opened = match &self.cipher {
            Cipher::Aes(cipher) => {
                let mut nonce = aes_gcm::Nonce::default();
                nonce[..4].copy_from_slice(counter);
                cipher.decrypt_in_place_detached(&nonce, header, body, tag.into())
            }
            Cipher::XChaCha(cipher) => {
                let mut nonce = chacha20poly1305::XNonce::default();
                nonce[..4].copy_from_slice(counter);
                cipher.decrypt_in_place_detached(&nonce, header, body, tag.into())
            }
        };
        opened.ok()?;
        Some(&packet[..sealed])
    }
}

/// Builds an RTP packet with Discord's one-byte extensions: transport-wide
/// sequence, screen content, and the stream id.
#[allow(clippy::too_many_arguments)]
pub fn video_packet(
    payload_type: u8,
    marker: bool,
    sequence: u16,
    timestamp: u32,
    ssrc: u32,
    transport_sequence: u16,
    rid: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut packet = Vec::with_capacity(HEADER + EXTENSIONS + payload.len());
    packet.extend_from_slice(&[0x90, u8::from(marker) << 7 | payload_type]);
    packet.extend_from_slice(&sequence.to_be_bytes());
    packet.extend_from_slice(&timestamp.to_be_bytes());
    packet.extend_from_slice(&ssrc.to_be_bytes());
    packet.extend_from_slice(&[0xbe, 0xde, 0, ((EXTENSIONS - 4) / 4) as u8]);
    packet.push(TRANSPORT_SEQUENCE << 4 | 1);
    packet.extend_from_slice(&transport_sequence.to_be_bytes());
    packet.push(CONTENT_TYPE << 4);
    packet.push(1);
    packet.push(RID << 4 | (rid.len() as u8 - 1));
    packet.extend_from_slice(rid);
    packet.resize(HEADER + EXTENSIONS, 0);
    packet.extend_from_slice(payload);
    packet
}

/// A retransmission for `original`: the RTX SSRC and payload type, the
/// original sequence number before its payload, and the repaired stream id.
pub fn rtx_packet(
    original: &RtpPacket<'_>,
    rtx_ssrc: u32,
    sequence: u16,
    transport_sequence: u16,
    rid: &[u8],
) -> Vec<u8> {
    let mut payload = Vec::with_capacity(2 + original.payload.len());
    payload.extend_from_slice(&original.sequence.to_be_bytes());
    payload.extend_from_slice(original.payload);
    let mut packet = Vec::with_capacity(HEADER + EXTENSIONS + payload.len());
    packet.extend_from_slice(&[0x90, u8::from(original.marker) << 7 | H264_RTX]);
    packet.extend_from_slice(&sequence.to_be_bytes());
    packet.extend_from_slice(&original.timestamp.to_be_bytes());
    packet.extend_from_slice(&rtx_ssrc.to_be_bytes());
    packet.extend_from_slice(&[0xbe, 0xde, 0, ((EXTENSIONS - 4) / 4) as u8]);
    packet.push(TRANSPORT_SEQUENCE << 4 | 1);
    packet.extend_from_slice(&transport_sequence.to_be_bytes());
    packet.push(CONTENT_TYPE << 4);
    packet.push(1);
    packet.push(REPAIRED_RID << 4 | (rid.len() as u8 - 1));
    packet.extend_from_slice(rid);
    packet.resize(HEADER + EXTENSIONS, 0);
    packet.extend_from_slice(&payload);
    packet
}

/// Reads a decrypted RTP packet, skipping CSRCs, extensions and padding.
pub fn parse(packet: &[u8]) -> Option<RtpPacket<'_>> {
    let first = *packet.first()?;
    if first >> 6 != 2 || packet.len() < HEADER {
        return None;
    }
    let mut start = HEADER + usize::from(first & 0x0f) * 4;
    if first & 0x10 != 0 {
        let words = u16::from_be_bytes([*packet.get(start + 2)?, *packet.get(start + 3)?]);
        start = start.checked_add(4 + usize::from(words) * 4)?;
    }
    let padding = if first & 0x20 != 0 {
        usize::from(*packet.last()?)
    } else {
        0
    };
    let end = packet.len().checked_sub(padding)?;
    Some(RtpPacket {
        payload_type: packet[1] & 0x7f,
        marker: packet[1] & 0x80 != 0,
        sequence: u16::from_be_bytes([packet[2], packet[3]]),
        timestamp: u32::from_be_bytes([packet[4], packet[5], packet[6], packet[7]]),
        ssrc: u32::from_be_bytes([packet[8], packet[9], packet[10], packet[11]]),
        payload: packet.get(start..end)?,
    })
}

/// An RTCP sender report from `ssrc`.
pub fn sender_report(
    ssrc: u32,
    now: std::time::SystemTime,
    timestamp: u32,
    packets: u32,
    octets: u32,
) -> Vec<u8> {
    const NTP_UNIX: u64 = 2_208_988_800;
    let since = now
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let seconds = (since.as_secs() + NTP_UNIX) as u32;
    let fraction = ((u64::from(since.subsec_nanos()) << 32) / 1_000_000_000) as u32;
    let mut packet = vec![0x80, 200, 0, 6];
    for word in [ssrc, seconds, fraction, timestamp, packets, octets] {
        packet.extend_from_slice(&word.to_be_bytes());
    }
    packet
}

/// An RTCP receiver report about `media`.
pub fn receiver_report(
    sender: u32,
    media: u32,
    (highest, lost, fraction): (u32, u32, u8),
    (last_report, delay): (u32, u32),
) -> Vec<u8> {
    let mut packet = vec![0x81, 201, 0, 7];
    packet.extend_from_slice(&sender.to_be_bytes());
    packet.extend_from_slice(&media.to_be_bytes());
    packet.extend_from_slice(&((u32::from(fraction) << 24) | lost.min(0x7f_ffff)).to_be_bytes());
    for word in [highest, 0, last_report, delay] {
        packet.extend_from_slice(&word.to_be_bytes());
    }
    packet
}

/// A generic NACK asking for `lost` again.
pub fn nack(sender: u32, media: u32, lost: &[u16]) -> Vec<u8> {
    let mut entries: Vec<(u16, u16)> = vec![];
    for &sequence in lost {
        match entries.last_mut() {
            Some((first, mask)) if (1..=16).contains(&sequence.wrapping_sub(*first)) => {
                *mask |= 1 << (sequence.wrapping_sub(*first) - 1);
            }
            _ => entries.push((sequence, 0)),
        }
    }
    let words = 2 + entries.len() as u16;
    let mut packet = vec![0x81, 205];
    packet.extend_from_slice(&words.to_be_bytes());
    packet.extend_from_slice(&sender.to_be_bytes());
    packet.extend_from_slice(&media.to_be_bytes());
    for (first, mask) in entries {
        packet.extend_from_slice(&first.to_be_bytes());
        packet.extend_from_slice(&mask.to_be_bytes());
    }
    packet
}

/// The sequence numbers named by generic NACKs about `media`.
pub fn nacked(mut rtcp: &[u8], media: u32) -> Vec<u16> {
    let mut lost = vec![];
    while rtcp.len() >= 4 {
        let length = (usize::from(u16::from_be_bytes([rtcp[2], rtcp[3]])) + 1) * 4;
        let packet = &rtcp[..length.min(rtcp.len())];
        if packet[1] == 205
            && packet[0] & 0x1f == 1
            && packet.get(8..12) == Some(&media.to_be_bytes()[..])
        {
            for entry in packet[12..].as_chunks::<4>().0 {
                let first = u16::from_be_bytes([entry[0], entry[1]]);
                let mask = u16::from_be_bytes([entry[2], entry[3]]);
                lost.push(first);
                lost.extend(
                    (0..16)
                        .filter(|bit| mask & (1 << bit) != 0)
                        .map(|bit| first.wrapping_add(bit + 1)),
                );
            }
        }
        rtcp = rtcp.get(length..).unwrap_or_default();
    }
    let mut kept = 0;
    for index in 0..lost.len() {
        let sequence = lost[index];
        if lost[..kept].contains(&sequence) {
            continue;
        }
        lost[kept] = sequence;
        kept += 1;
    }
    lost.truncate(kept);
    lost
}

/// Whether a datagram is RTCP rather than RTP.
pub fn is_rtcp(packet: &[u8]) -> bool {
    packet.get(1).is_some_and(|kind| (192..=223).contains(kind))
}

/// Whether a compound RTCP packet asks for a keyframe.
pub fn wants_keyframe(mut rtcp: &[u8]) -> bool {
    while rtcp.len() >= 4 {
        let format = rtcp[0] & 0x1f;
        let kind = rtcp[1];
        if kind == 206 && (format == 1 || format == 4) {
            return true;
        }
        let length = (usize::from(u16::from_be_bytes([rtcp[2], rtcp[3]])) + 1) * 4;
        rtcp = rtcp.get(length..).unwrap_or_default();
    }
    false
}

/// A picture loss indication asking `media` for a keyframe from `sender`.
pub fn picture_loss(sender: u32, media: u32) -> Vec<u8> {
    let mut packet = vec![0x81, 206, 0, 2];
    packet.extend_from_slice(&sender.to_be_bytes());
    packet.extend_from_slice(&media.to_be_bytes());
    packet
}

/// The reporter and middle NTP time of each sender report in a compound RTCP
/// packet, which a receiver report echoes.
pub fn sender_reports(mut rtcp: &[u8]) -> Vec<(u32, u32)> {
    let mut reports = vec![];
    while rtcp.len() >= 4 {
        let length = (usize::from(u16::from_be_bytes([rtcp[2], rtcp[3]])) + 1) * 4;
        if rtcp[1] == 200 {
            if let Some(header) = rtcp.get(4..16) {
                let sender = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
                let middle = u32::from_be_bytes([header[6], header[7], header[8], header[9]]);
                reports.push((sender, middle));
            }
        }
        rtcp = rtcp.get(length..).unwrap_or_default();
    }
    reports
}

/// One report block: what an end reported about an SSRC.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Reception {
    pub reporter: u32,
    pub ssrc: u32,
    pub fraction_lost: u8,
    pub lost: u32,
    pub highest: u32,
    pub jitter: u32,
    pub last_report: u32,
    pub delay: u32,
}

/// The report blocks about `ssrc` in a compound RTCP packet.
pub fn reception(rtcp: &[u8], ssrc: u32) -> Option<Reception> {
    let mut found = None;
    let mut rest = rtcp;
    while rest.len() >= 4 {
        let length = (usize::from(u16::from_be_bytes([rest[2], rest[3]])) + 1) * 4;
        let packet = &rest[..length.min(rest.len())];
        let word = |at: usize| {
            packet
                .get(at..at + 4)
                .map(|bytes| u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
        };
        let reporter = word(4).unwrap_or_default();
        let first = match packet[1] {
            200 => Some(28),
            201 => Some(8),
            _ => None,
        };
        for at in first.into_iter().flat_map(|first| {
            (0..usize::from(packet[0] & 0x1f)).map(move |block| first + block * 24)
        }) {
            let block = || {
                let lost = word(at + 4)?;
                Some(Reception {
                    reporter,
                    ssrc: word(at)?,
                    fraction_lost: (lost >> 24) as u8,
                    lost: lost & 0x00ff_ffff,
                    highest: word(at + 8)?,
                    jitter: word(at + 12)?,
                    last_report: word(at + 16)?,
                    delay: word(at + 20)?,
                })
            };
            if let Some(block) = block() {
                if block.ssrc == ssrc {
                    found = Some(block);
                }
            }
        }
        rest = rest.get(length..).unwrap_or_default();
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_packet() -> Vec<u8> {
        video_packet(
            H264,
            true,
            7,
            9000,
            42,
            3,
            STREAM_RID.as_bytes(),
            &[1, 2, 3, 4],
        )
    }

    #[test]
    fn seal_and_open_round_trip() {
        let key = [9u8; 32];
        let mut sender = Transport::new(TransportMode::Aes256Gcm, &key).unwrap();
        let mut packet = sample_packet();
        let clear = rtp_clear_len(&packet).unwrap();
        assert_eq!(clear, HEADER + 4);
        sender.seal(&mut packet, clear).unwrap();
        assert!(packet.len() > clear + TAG);

        let receiver = Transport::new(TransportMode::Aes256Gcm, &key).unwrap();
        let opened = receiver.open(&mut packet, clear).unwrap();
        let parsed = parse(opened).unwrap();
        assert_eq!(parsed.sequence, 7);
        assert_eq!(parsed.timestamp, 9000);
        assert_eq!(parsed.ssrc, 42);
        assert_eq!(parsed.payload, &[1, 2, 3, 4]);
        assert!(parsed.marker);
    }

    #[test]
    fn tampering_is_rejected() {
        let key = [3u8; 32];
        let mut sender = Transport::new(TransportMode::Aes256Gcm, &key).unwrap();
        let mut packet = sample_packet();
        let clear = rtp_clear_len(&packet).unwrap();
        sender.seal(&mut packet, clear).unwrap();
        let last = packet.len() - 1;
        packet[last] ^= 0xff;
        let receiver = Transport::new(TransportMode::Aes256Gcm, &key).unwrap();
        assert!(receiver.open(&mut packet, clear).is_none());
    }

    #[test]
    fn nack_round_trip() {
        let packet = nack(1, 2, &[10, 11, 20]);
        assert!(packet[0] & 0x1f == 1);
        assert_eq!(nacked(&packet, 2), vec![10, 11, 20]);
        assert!(nacked(&packet, 3).is_empty());
    }

    #[test]
    fn keyframe_requests_are_recognized() {
        assert!(wants_keyframe(&picture_loss(1, 2)));
        assert!(!wants_keyframe(&sender_report(
            1,
            std::time::UNIX_EPOCH,
            0,
            0,
            0
        )));
    }
}
