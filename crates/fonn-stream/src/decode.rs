//! H.264 decoding for a watched stream.

use openh264::decoder::Decoder as H264Decoder;
use openh264::formats::YUVSource;

pub struct Decoded {
    pub width: u32,
    pub height: u32,
    /// RGBA pixels, `width * height * 4` bytes.
    pub rgba: Vec<u8>,
}

pub struct Decoder {
    inner: H264Decoder,
}

impl Decoder {
    pub fn new() -> Result<Self, String> {
        let inner =
            H264Decoder::new().map_err(|error| format!("could not start the decoder: {error}"))?;
        Ok(Self { inner })
    }

    /// Feeds one Annex-B frame and returns the last picture it completed.
    pub fn decode(&mut self, frame: &[u8]) -> Result<Option<Decoded>, String> {
        let mut decoded = None;
        for packet in openh264::nal_units(frame) {
            match self.inner.decode(packet) {
                Ok(Some(yuv)) => {
                    let (width, height) = yuv.dimensions();
                    let mut rgba = vec![0u8; width * height * 4];
                    yuv.write_rgba8(&mut rgba);
                    decoded = Some(Decoded {
                        width: width as u32,
                        height: height as u32,
                        rgba,
                    });
                }
                Ok(None) => {}
                // A frame before the first keyframe can't be decoded; newer
                // frames will be.
                Err(_) => {}
            }
        }
        Ok(decoded)
    }
}
