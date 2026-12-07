//! H.264 encoding for a share.

use fast_image_resize::images::Image;
use fast_image_resize::{FilterType, PixelType, ResizeAlg, ResizeOptions, Resizer};
use openh264::encoder::{
    BitRate, Complexity, Encoder as H264Encoder, EncoderConfig, FrameRate, FrameType,
    IntraFramePeriod, RateControlMode, UsageType,
};
use openh264::formats::{RgbaSliceU8, YUVBuffer};
use openh264::OpenH264API;

use crate::capture::Frame;

pub struct EncodedFrame {
    pub data: Vec<u8>,
    pub keyframe: bool,
}

pub struct Encoder {
    inner: H264Encoder,
    width: u32,
    height: u32,
    resizer: Resizer,
    resized: Image<'static>,
    options: ResizeOptions,
}

impl Encoder {
    pub fn new(width: u32, height: u32, fps: u32, bitrate: u32) -> Result<Self, String> {
        let width = even(width.max(2));
        let height = even(height.max(2));
        let config = EncoderConfig::new()
            .bitrate(BitRate::from_bps(bitrate.max(100_000)))
            .max_frame_rate(FrameRate::from_hz(fps.max(1) as f32))
            .usage_type(UsageType::ScreenContentRealTime)
            .rate_control_mode(RateControlMode::Bitrate)
            .complexity(Complexity::Low)
            .intra_frame_period(IntraFramePeriod::from_num_frames((fps.max(1) * 3).max(1)))
            .num_threads(0);
        let inner = H264Encoder::with_api_config(OpenH264API::from_source(), config)
            .map_err(|error| format!("could not start the encoder: {error}"))?;
        let resized = Image::new(width, height, PixelType::U8x4);
        Ok(Self {
            inner,
            width,
            height,
            resizer: Resizer::new(),
            resized,
            options: ResizeOptions::new().resize_alg(ResizeAlg::Convolution(FilterType::Bilinear)),
        })
    }

    pub fn width(&self) -> u32 {
        self.width
    }

    pub fn height(&self) -> u32 {
        self.height
    }

    pub fn force_keyframe(&mut self) {
        self.inner.force_intra_frame();
    }

    /// Encodes one RGBA frame, scaling it to the preset size when needed.
    pub fn encode(&mut self, frame: &Frame) -> Result<EncodedFrame, String> {
        let source = if frame.width == self.width && frame.height == self.height {
            &frame.rgba[..]
        } else {
            let mut buffer = frame.rgba.clone();
            {
                let src =
                    Image::from_slice_u8(frame.width, frame.height, &mut buffer, PixelType::U8x4)
                        .map_err(|error| format!("could not read the captured frame: {error}"))?;
                self.resizer
                    .resize(&src, &mut self.resized, &self.options)
                    .map_err(|error| format!("could not scale the captured frame: {error}"))?;
            }
            self.resized.buffer()
        };
        let yuv = YUVBuffer::from_rgba8_source(RgbaSliceU8::new(
            source,
            (self.width as usize, self.height as usize),
        ));
        let bitstream = self
            .inner
            .encode(&yuv)
            .map_err(|error| format!("could not encode a frame: {error}"))?;
        let keyframe = matches!(bitstream.frame_type(), FrameType::IDR | FrameType::I);
        Ok(EncodedFrame {
            data: bitstream.to_vec(),
            keyframe,
        })
    }
}

fn even(value: u32) -> u32 {
    if value.is_multiple_of(2) {
        value
    } else {
        value - 1
    }
}
