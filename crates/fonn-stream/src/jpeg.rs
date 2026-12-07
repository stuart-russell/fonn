//! Preview frames for the frontend: downscaled RGBA encoded as JPEG.

use fast_image_resize::images::Image;
use fast_image_resize::{FilterType, PixelType, ResizeAlg, ResizeOptions, Resizer};
use image::codecs::jpeg::JpegEncoder;
use image::ImageEncoder;

pub struct Preview {
    max_width: u32,
    max_height: u32,
    resizer: Resizer,
    options: ResizeOptions,
}

impl Preview {
    pub fn new(max_width: u32, max_height: u32) -> Self {
        Self {
            max_width: max_width.max(2),
            max_height: max_height.max(2),
            resizer: Resizer::new(),
            options: ResizeOptions::new().resize_alg(ResizeAlg::Convolution(FilterType::Bilinear)),
        }
    }

    /// Scales to fit the preview bounds, then encodes a JPEG.
    pub fn frame(
        &mut self,
        width: u32,
        height: u32,
        rgba: &[u8],
        quality: u8,
    ) -> Result<(u32, u32, Vec<u8>), String> {
        let (target_w, target_h) = fit(width, height, self.max_width, self.max_height);
        if target_w == width && target_h == height {
            return Ok((width, height, encode(rgba, width, height, quality)?));
        }
        let mut buffer = rgba.to_vec();
        let src = Image::from_slice_u8(width, height, &mut buffer, PixelType::U8x4)
            .map_err(|error| format!("could not read the decoded frame: {error}"))?;
        let mut dst = Image::new(target_w, target_h, PixelType::U8x4);
        self.resizer
            .resize(&src, &mut dst, &self.options)
            .map_err(|error| format!("could not scale the preview: {error}"))?;
        let jpeg = encode(dst.buffer(), target_w, target_h, quality)?;
        Ok((target_w, target_h, jpeg))
    }
}

pub fn encode(rgba: &[u8], width: u32, height: u32, quality: u8) -> Result<Vec<u8>, String> {
    let mut rgb = Vec::with_capacity(width as usize * height as usize * 3);
    for pixel in rgba.as_chunks::<4>().0 {
        rgb.extend_from_slice(&pixel[..3]);
    }
    let mut out = Vec::new();
    let encoder = JpegEncoder::new_with_quality(&mut out, quality.clamp(1, 100));
    encoder
        .write_image(&rgb, width, height, image::ExtendedColorType::Rgb8)
        .map_err(|error| format!("could not encode the preview: {error}"))?;
    Ok(out)
}

fn fit(width: u32, height: u32, max_width: u32, max_height: u32) -> (u32, u32) {
    if width <= max_width && height <= max_height {
        return (even(width), even(height));
    }
    let scale = f64::from(max_width) / f64::from(width);
    let scale = scale.min(f64::from(max_height) / f64::from(height));
    (
        even((f64::from(width) * scale).round().max(2.0) as u32),
        even((f64::from(height) * scale).round().max(2.0) as u32),
    )
}

fn even(value: u32) -> u32 {
    if value.is_multiple_of(2) {
        value
    } else {
        (value - 1).max(2)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn previews_fit_inside_their_bounds() {
        assert_eq!(fit(1920, 1080, 960, 540), (960, 540));
        assert_eq!(fit(2560, 1080, 960, 540), (960, 404));
        assert_eq!(fit(640, 480, 960, 540), (640, 480));
        assert_eq!(fit(3, 3, 960, 540), (2, 2));
    }
}
