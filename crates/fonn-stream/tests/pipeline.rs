//! Media-path checks. The capture check needs a display and is ignored;
//! the encode/decode/packetize check runs everywhere.

use std::time::Duration;

use fonn_stream::capture::{self, Frame};
use fonn_stream::decode::Decoder;
use fonn_stream::encode::Encoder;
use fonn_stream::packet::{h264_payloads, Assembler};
use fonn_stream::rtp::RtpPacket;
use fonn_stream::source::{self, SourceKind};

fn pattern(width: u32, height: u32) -> Frame {
    let mut rgba = Vec::with_capacity((width * height * 4) as usize);
    for y in 0..height {
        for x in 0..width {
            rgba.push((x * 255 / width) as u8);
            rgba.push((y * 255 / height) as u8);
            rgba.push(((x + y) * 255 / (width + height)) as u8);
            rgba.push(255);
        }
    }
    Frame {
        width,
        height,
        rgba,
    }
}

#[test]
fn encodes_packetizes_assembles_and_decodes() {
    let frame = pattern(640, 360);
    let mut encoder = Encoder::new(640, 360, 30, 1_000_000).expect("encoder starts");
    let encoded = encoder.encode(&frame).expect("frame encodes");
    assert!(!encoded.data.is_empty());

    let payloads = h264_payloads(&encoded.data);
    assert!(!payloads.is_empty());
    let mut assembler = Assembler::new();
    let mut assembled = None;
    for (index, payload) in payloads.iter().enumerate() {
        let packet = RtpPacket {
            payload_type: 101,
            marker: index + 1 == payloads.len(),
            sequence: index as u16,
            timestamp: 1,
            ssrc: 2,
            payload,
        };
        let pushed = assembler.push(&packet);
        if let Some(frame) = pushed.frame {
            assembled = Some(frame);
        }
    }
    let assembled = assembled.expect("a frame is assembled");
    assert!(assembled.keyframe);

    let mut decoder = Decoder::new().expect("decoder starts");
    let decoded = decoder
        .decode(&assembled.data)
        .expect("frame decodes")
        .expect("a picture comes out");
    assert_eq!((decoded.width, decoded.height), (640, 360));
    assert_eq!(decoded.rgba.len(), 640 * 360 * 4);
}

#[tokio::test]
#[ignore = "needs a display"]
async fn captures_encodes_and_decodes_a_frame() {
    // Prefer X11 when both X11 and Wayland variables are present: WSLg and
    // some remote sessions expose Wayland but not a ScreenCast portal.
    unsafe {
        std::env::set_var("XDG_SESSION_TYPE", "x11");
        std::env::remove_var("WAYLAND_DISPLAY");
    }
    let sources = source::available();
    let Some(source) = sources
        .iter()
        .find(|source| source.kind == SourceKind::Screen)
    else {
        eprintln!("no screen source; skipping");
        return;
    };
    let mut capture = capture::start(source, 30).expect("capture starts");
    let frame = tokio::time::timeout(Duration::from_secs(60), capture.frames.recv())
        .await
        .expect("a frame arrives")
        .expect("capture stays open");
    assert!(frame.width > 0 && frame.height > 0);
    assert_eq!(
        frame.rgba.len(),
        frame.width as usize * frame.height as usize * 4
    );

    let mut encoder = Encoder::new(640, 360, 30, 1_000_000).expect("encoder starts");
    let encoded = encoder.encode(&frame).expect("frame encodes");
    assert!(!encoded.data.is_empty());

    let mut decoder = Decoder::new().expect("decoder starts");
    let decoded = decoder.decode(&encoded.data).expect("frame decodes");
    let decoded = decoded.expect("a picture comes out");
    assert_eq!((decoded.width, decoded.height), (640, 360));
    assert_eq!(decoded.rgba.len(), 640 * 360 * 4);

    capture.stop();
}
