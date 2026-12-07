//! Shared raster image sniffing, container metadata inspection, bounded
//! decoding, and aspect-preserving resizing.

use std::io::Cursor;

use image::{
    DynamicImage, ImageDecoder as _, ImageFormat, ImageReader, Limits, imageops::FilterType,
    metadata::Orientation,
};
use thiserror::Error;

/// Maximum animated WebP `ANMF` frame chunks accepted before rejecting a file
/// as oversized prior to any libwebp allocation.
pub const MAX_WEBP_ANIM_FRAMES: u32 = 1_024;

/// Maximum RIFF chunks walked in a WebP container before rejecting as oversized.
const MAX_WEBP_CHUNKS: u32 = 4_096;

/// Maximum GIF extension/application blocks allowed before the first image
/// descriptor so pathological extension floods are refused before decoding.
pub const MAX_GIF_PRE_FRAME_BLOCKS: u32 = 1_024;

/// Caller-supplied decode bounds defending against pixel/memory bombs.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct RasterDecodeLimits {
    pub max_dimension_px: u32,
    pub max_alloc_bytes: u64,
}

#[derive(Debug, Error, Copy, Clone, Eq, PartialEq)]
pub enum RasterDecodeError {
    #[error("image format is unsupported")]
    UnsupportedFormat,
    #[error("image exceeds safe decode dimensions or memory limits")]
    ImageTooLarge,
    #[error("image bytes could not be decoded")]
    DecodeFailed,
}

/// Supported web raster formats detected strictly from magic bytes.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum RasterFormat {
    Png,
    Jpeg,
    Gif,
    Webp,
}

impl RasterFormat {
    #[must_use]
    pub const fn media_type(self) -> &'static str {
        match self {
            Self::Png => "image/png",
            Self::Jpeg => "image/jpeg",
            Self::Gif => "image/gif",
            Self::Webp => "image/webp",
        }
    }
}

/// Decoded raster image with container facts captured before re-encoding.
#[derive(Debug)]
pub struct DecodedRasterImage {
    pub format: RasterFormat,
    /// Image with EXIF orientation already applied.
    pub image: DynamicImage,
    /// Orientation read from the container before normalization.
    pub original_orientation: Orientation,
    /// Whether the source container used a lossless coding (PNG, GIF, or
    /// lossless WebP `VP8L`).
    pub source_is_lossless: bool,
    /// Whether the source container had privacy/color metadata or animation
    /// structure that prevents reusing source bytes unmodified.
    pub source_has_metadata_or_animation: bool,
    /// Whether the source container was already 8-bit sRGB-compatible (e.g.
    /// not 16-bit PNG and not 4-component CMYK JPEG).
    pub source_is_8bit_srgb_compatible: bool,
}

/// Detects supported raster formats (`PNG`, `JPEG`, `GIF`, `WebP`) from magic
/// bytes only.
#[must_use]
pub fn detect_supported_raster_magic(bytes: &[u8]) -> Option<&'static str> {
    detect_raster_format(bytes).map(RasterFormat::media_type)
}

#[must_use]
pub(crate) fn detect_raster_format(bytes: &[u8]) -> Option<RasterFormat> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some(RasterFormat::Png)
    } else if bytes.len() >= 3 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF {
        Some(RasterFormat::Jpeg)
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some(RasterFormat::Gif)
    } else if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        Some(RasterFormat::Webp)
    } else {
        None
    }
}

/// Sniffs `(width, height)` in pixels from an image header prefix without
/// decoding pixel data. Supports PNG, GIF, BMP, WebP (VP8/VP8L/VP8X), and JPEG.
#[must_use]
pub fn sniff_image_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    // PNG: 8-byte signature + 4-byte length + "IHDR" + 4-byte width + 4-byte height.
    if bytes.len() >= 24 && bytes.starts_with(b"\x89PNG\r\n\x1a\n") && &bytes[12..16] == b"IHDR" {
        let w = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
        let h = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
        return (w > 0 && h > 0).then_some((w, h));
    }

    // GIF87a / GIF89a: logical screen width & height at bytes 6..10 (LE u16).
    if bytes.len() >= 10 && (bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a")) {
        let w = u32::from(u16::from_le_bytes([bytes[6], bytes[7]]));
        let h = u32::from(u16::from_le_bytes([bytes[8], bytes[9]]));
        return (w > 0 && h > 0).then_some((w, h));
    }

    // BMP: DIB header (BITMAPINFOHEADER >= 40 bytes) has signed i32 width/height at 18..26.
    if bytes.len() >= 26 && bytes.starts_with(b"BM") {
        let dib_size = u32::from_le_bytes([bytes[14], bytes[15], bytes[16], bytes[17]]);
        if dib_size >= 40 {
            let w = i32::from_le_bytes([bytes[18], bytes[19], bytes[20], bytes[21]]).unsigned_abs();
            let h = i32::from_le_bytes([bytes[22], bytes[23], bytes[24], bytes[25]]).unsigned_abs();
            return (w > 0 && h > 0).then_some((w, h));
        }
    }

    // WebP: RIFF....WEBP followed by VP8X, VP8L, or VP8 chunk.
    if bytes.len() >= 30 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        match &bytes[12..16] {
            b"VP8X" => {
                let w = 1
                    + (u32::from(bytes[24])
                        | (u32::from(bytes[25]) << 8)
                        | (u32::from(bytes[26]) << 16));
                let h = 1
                    + (u32::from(bytes[27])
                        | (u32::from(bytes[28]) << 8)
                        | (u32::from(bytes[29]) << 16));
                return (w > 0 && h > 0).then_some((w, h));
            }
            b"VP8L" if bytes[20] == 0x2f => {
                let bits = u32::from_le_bytes([bytes[21], bytes[22], bytes[23], bytes[24]]);
                let w = (bits & 0x3fff) + 1;
                let h = ((bits >> 14) & 0x3fff) + 1;
                return (w > 0 && h > 0).then_some((w, h));
            }
            b"VP8 " if bytes[23..26] == [0x9d, 0x01, 0x2a] => {
                let w = u32::from(u16::from_le_bytes([bytes[26], bytes[27]]) & 0x3fff);
                let h = u32::from(u16::from_le_bytes([bytes[28], bytes[29]]) & 0x3fff);
                return (w > 0 && h > 0).then_some((w, h));
            }
            _ => {}
        }
    }

    // JPEG: scan marker segments until SOF0..SOF15 (excluding DHT/DAC/JPG).
    if bytes.len() >= 4 && bytes[0] == 0xFF && bytes[1] == 0xD8 {
        let mut i = 2usize;
        while i + 1 < bytes.len() {
            if bytes[i] != 0xFF {
                i += 1;
                continue;
            }
            while i < bytes.len() && bytes[i] == 0xFF {
                i += 1;
            }
            if i >= bytes.len() {
                break;
            }
            let marker = bytes[i];
            i += 1;
            if marker == 0xD9 || marker == 0xDA {
                break;
            }
            if marker == 0x01 || (0xD0..=0xD8).contains(&marker) {
                continue;
            }
            if i + 2 > bytes.len() {
                break;
            }
            let seg_len = usize::from(u16::from_be_bytes([bytes[i], bytes[i + 1]]));
            if seg_len < 2 || i + seg_len > bytes.len() {
                break;
            }
            let is_sof = matches!(
                marker,
                0xC0..=0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF
            );
            if is_sof && seg_len >= 7 {
                let h = u32::from(u16::from_be_bytes([bytes[i + 3], bytes[i + 4]]));
                let w = u32::from(u16::from_be_bytes([bytes[i + 5], bytes[i + 6]]));
                return (w > 0 && h > 0).then_some((w, h));
            }
            i += seg_len;
        }
    }

    None
}

/// Decodes a supported raster image under caller-supplied bounds, applying EXIF
/// orientation and extracting the first frame for animated GIF/WebP inputs.
pub fn decode_raster_image(
    raw_bytes: &[u8],
    limits: RasterDecodeLimits,
) -> Result<DecodedRasterImage, RasterDecodeError> {
    if raw_bytes.is_empty() {
        return Err(RasterDecodeError::DecodeFailed);
    }
    let format = detect_raster_format(raw_bytes).ok_or(RasterDecodeError::UnsupportedFormat)?;
    match format {
        RasterFormat::Webp => decode_webp(raw_bytes, limits),
        RasterFormat::Png | RasterFormat::Jpeg | RasterFormat::Gif => {
            decode_image_crate(raw_bytes, format, limits)
        }
    }
}

/// Convenience helper returning raw RGBA8 bytes and `(width, height)`.
pub fn decode_raster_to_rgba(
    raw_bytes: &[u8],
    limits: RasterDecodeLimits,
) -> Result<(Vec<u8>, u32, u32), RasterDecodeError> {
    let decoded = decode_raster_image(raw_bytes, limits)?;
    let rgba = decoded.image.into_rgba8();
    let (width, height) = rgba.dimensions();
    if width == 0 || height == 0 {
        return Err(RasterDecodeError::DecodeFailed);
    }
    Ok((rgba.into_raw(), width, height))
}

/// Estimates worst-case peak heap memory (in bytes) required to decode and
/// orient `raw_bytes` into an in-memory pixel buffer, including compressed
/// input bytes, format-specific duplicate buffers (90°/270° EXIF rotation,
/// WebP FFI copy + sub-rect animation canvas, GIF sub-rect frame buffer), and
/// optional target-resize working memory when `resize_target` is provided.
///
/// Returns `None` if dimensions cannot be sniffed from the header.
#[must_use]
pub fn estimate_raster_peak_decode_bytes(
    raw_bytes: &[u8],
    resize_target: Option<(u32, u64)>,
) -> Option<u64> {
    let format = detect_raster_format(raw_bytes)?;
    let (w, h) = sniff_image_dimensions(raw_bytes)?;
    let pixels = u64::from(w).checked_mul(u64::from(h))?;
    let input_len = u64::try_from(raw_bytes.len()).unwrap_or(u64::MAX);

    let (bytes_per_pixel, decode_copies, extra_scratch) = match format {
        RasterFormat::Png => {
            let info = inspect_png_container(raw_bytes);
            let bpp = u64::from(info.bytes_per_pixel.max(1));
            let copies = if info.needs_rotation_copy || !info.is_8bit_depth {
                2u64
            } else {
                1u64
            };
            let scratch = pixels.saturating_mul(bpp) / 8;
            (bpp, copies, scratch)
        }
        RasterFormat::Jpeg => {
            let info = inspect_jpeg_container(raw_bytes);
            let bpp = u64::from(info.bytes_per_pixel.max(3));
            let copies = if info.may_rotate { 2u64 } else { 1u64 };
            let scratch = pixels.saturating_mul(bpp) / 4;
            (bpp, copies, scratch)
        }
        RasterFormat::Gif => (4u64, 2u64, 0u64),
        RasterFormat::Webp => {
            let info = inspect_webp_container(raw_bytes);
            if info.exceeded_structure_limits {
                return Some(u64::MAX);
            }
            let bpp = 4u64;
            let extra_copy = u64::from(
                info.exif_orientation
                    .is_some_and(orientation_allocates_copy)
                    || info.first_frame.as_ref().is_some_and(|frame| {
                        frame.frame_x != 0
                            || frame.frame_y != 0
                            || frame.frame_w != w
                            || frame.frame_h != h
                    }),
            );
            (bpp, 2u64.saturating_add(extra_copy), 0u64)
        }
    };

    let pixel_buf = pixels.checked_mul(bytes_per_pixel)?;
    let decode_peak = pixel_buf
        .checked_mul(decode_copies)?
        .checked_add(extra_scratch)?
        .checked_add(input_len)?;

    let resize_peak = if let Some((max_edge_px, max_pixels)) = resize_target {
        let (target_w, target_h) = compute_fitted_dimensions(w, h, max_edge_px, max_pixels);
        if target_w != w || target_h != h {
            let out_bpp = 4u64;
            let horiz = u64::from(target_w)
                .saturating_mul(u64::from(h))
                .saturating_mul(out_bpp);
            let dst = u64::from(target_w)
                .saturating_mul(u64::from(target_h))
                .saturating_mul(out_bpp);
            pixel_buf.saturating_add(horiz).saturating_add(dst)
        } else {
            pixel_buf
        }
    } else {
        pixel_buf
    };

    Some(decode_peak.max(resize_peak))
}

const fn orientation_allocates_copy(orientation: Orientation) -> bool {
    matches!(
        orientation,
        Orientation::Rotate90
            | Orientation::Rotate270
            | Orientation::Rotate90FlipH
            | Orientation::Rotate270FlipH
    )
}

/// Downscales an RGBA8 buffer to `(target_w, target_h)` using a shared triangle
/// filter.
pub fn resize_rgba(
    rgba: Vec<u8>,
    width: u32,
    height: u32,
    target_w: u32,
    target_h: u32,
) -> Result<image::RgbaImage, RasterDecodeError> {
    let source =
        image::RgbaImage::from_raw(width, height, rgba).ok_or(RasterDecodeError::DecodeFailed)?;
    Ok(image::imageops::resize(
        &source,
        target_w,
        target_h,
        FilterType::Triangle,
    ))
}

/// Encodes an RGBA8 image as lossy WebP at the requested quality.
pub fn encode_webp_rgba(
    image: &image::RgbaImage,
    quality: f32,
) -> Result<Vec<u8>, RasterDecodeError> {
    let (width, height) = image.dimensions();
    let encoded = webp::Encoder::from_rgba(image.as_raw(), width, height)
        .encode_simple(false, quality)
        .map_err(|_| RasterDecodeError::DecodeFailed)?;
    let bytes = encoded.to_vec();
    if bytes.is_empty() {
        return Err(RasterDecodeError::DecodeFailed);
    }
    Ok(bytes)
}

/// Computes aspect-preserving dimensions capped by `max_edge_px`, never
/// upscaling.
#[must_use]
pub fn compute_downscaled_dimensions(width: u32, height: u32, max_edge_px: u32) -> (u32, u32) {
    let max_dim = width.max(height);
    if max_dim <= max_edge_px || max_dim == 0 || max_edge_px == 0 {
        return (width.max(1), height.max(1));
    }
    let scale = f64::from(max_edge_px) / f64::from(max_dim);
    let target_w = (f64::from(width) * scale)
        .round()
        .clamp(1.0, f64::from(max_edge_px)) as u32;
    let target_h = (f64::from(height) * scale)
        .round()
        .clamp(1.0, f64::from(max_edge_px)) as u32;
    (target_w, target_h)
}

/// Computes aspect-preserving dimensions capped by both `max_edge_px` and
/// `max_pixels`, never upscaling.
#[must_use]
pub fn compute_fitted_dimensions(
    width: u32,
    height: u32,
    max_edge_px: u32,
    max_pixels: u64,
) -> (u32, u32) {
    let w = width.max(1);
    let h = height.max(1);
    let max_dim = w.max(h);
    let pixels = u64::from(w).saturating_mul(u64::from(h));
    if max_dim <= max_edge_px && pixels <= max_pixels {
        return (w, h);
    }
    let edge_scale = if max_dim > max_edge_px {
        f64::from(max_edge_px) / f64::from(max_dim)
    } else {
        1.0
    };
    let pixel_scale = if pixels > max_pixels {
        (max_pixels as f64 / pixels as f64).sqrt()
    } else {
        1.0
    };
    let scale = edge_scale.min(pixel_scale);
    let mut target_w = (f64::from(w) * scale)
        .floor()
        .clamp(1.0, f64::from(max_edge_px)) as u32;
    let mut target_h = (f64::from(h) * scale)
        .floor()
        .clamp(1.0, f64::from(max_edge_px)) as u32;
    while u64::from(target_w).saturating_mul(u64::from(target_h)) > max_pixels {
        if target_w >= target_h && target_w > 1 {
            target_w -= 1;
        } else if target_h > 1 {
            target_h -= 1;
        } else {
            break;
        }
    }
    (target_w.min(w), target_h.min(h))
}

fn decode_image_crate(
    raw_bytes: &[u8],
    format: RasterFormat,
    limits: RasterDecodeLimits,
) -> Result<DecodedRasterImage, RasterDecodeError> {
    let image_format = match format {
        RasterFormat::Png => ImageFormat::Png,
        RasterFormat::Jpeg => ImageFormat::Jpeg,
        RasterFormat::Gif => {
            inspect_gif_container(raw_bytes, limits)?;
            ImageFormat::Gif
        }
        RasterFormat::Webp => return Err(RasterDecodeError::UnsupportedFormat),
    };
    if let Some(peak) = estimate_raster_peak_decode_bytes(raw_bytes, None)
        && peak > limits.max_alloc_bytes
    {
        return Err(RasterDecodeError::ImageTooLarge);
    }

    let mut reader = ImageReader::with_format(Cursor::new(raw_bytes), image_format);
    let mut image_limits = Limits::default();
    image_limits.max_image_width = Some(limits.max_dimension_px);
    image_limits.max_image_height = Some(limits.max_dimension_px);
    image_limits.max_alloc = Some(limits.max_alloc_bytes);
    reader.limits(image_limits);

    let mut decoder = reader.into_decoder().map_err(map_image_error)?;
    let (width, height) = decoder.dimensions();
    if width == 0 || height == 0 {
        return Err(RasterDecodeError::DecodeFailed);
    }
    if width > limits.max_dimension_px || height > limits.max_dimension_px {
        return Err(RasterDecodeError::ImageTooLarge);
    }
    let orientation = decoder.orientation().unwrap_or(Orientation::NoTransforms);
    let multiplier = if orientation_allocates_copy(orientation) {
        2u64
    } else {
        1u64
    };
    let required = decoder
        .total_bytes()
        .saturating_mul(multiplier)
        .saturating_add(u64::try_from(raw_bytes.len()).unwrap_or(u64::MAX));
    if required > limits.max_alloc_bytes {
        return Err(RasterDecodeError::ImageTooLarge);
    }
    let mut dynamic = DynamicImage::from_decoder(decoder).map_err(map_image_error)?;
    if orientation != Orientation::NoTransforms {
        dynamic.apply_orientation(orientation);
    }
    let (final_w, final_h) = (dynamic.width(), dynamic.height());
    if final_w == 0 || final_h == 0 {
        return Err(RasterDecodeError::DecodeFailed);
    }

    let (source_is_lossless, source_has_metadata_or_animation, source_is_8bit_srgb_compatible) =
        match format {
            RasterFormat::Jpeg => {
                let info = inspect_jpeg_container(raw_bytes);
                (false, info.has_metadata, info.is_8bit_srgb_compatible)
            }
            RasterFormat::Png => {
                let info = inspect_png_container(raw_bytes);
                (
                    true,
                    info.has_metadata || info.is_animated,
                    info.is_8bit_depth,
                )
            }
            RasterFormat::Gif => (true, true, true),
            RasterFormat::Webp => unreachable!(),
        };

    Ok(DecodedRasterImage {
        format,
        image: dynamic,
        original_orientation: orientation,
        source_is_lossless,
        source_has_metadata_or_animation,
        source_is_8bit_srgb_compatible,
    })
}

/// Validates GIF logical screen bounds and caps the number of extension blocks
/// preceding the first image descriptor before invoking `image::codecs::gif`.
fn inspect_gif_container(
    bytes: &[u8],
    limits: RasterDecodeLimits,
) -> Result<(), RasterDecodeError> {
    if bytes.len() < 13 || !(bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a")) {
        return Err(RasterDecodeError::DecodeFailed);
    }
    let w = u32::from(u16::from_le_bytes([bytes[6], bytes[7]]));
    let h = u32::from(u16::from_le_bytes([bytes[8], bytes[9]]));
    if w == 0 || h == 0 {
        return Err(RasterDecodeError::DecodeFailed);
    }
    if w > limits.max_dimension_px || h > limits.max_dimension_px {
        return Err(RasterDecodeError::ImageTooLarge);
    }
    let packed = bytes[10];
    let mut i = 13usize;
    if (packed & 0x80) != 0 {
        let gct_entries = 1usize << ((packed & 0x07) + 1);
        i = i.saturating_add(gct_entries.saturating_mul(3));
        if i > bytes.len() {
            return Err(RasterDecodeError::DecodeFailed);
        }
    }
    let mut ext_blocks = 0u32;
    while i < bytes.len() {
        match bytes[i] {
            0x2C => return Ok(()),
            0x3B => return Err(RasterDecodeError::DecodeFailed),
            0x21 => {
                ext_blocks = ext_blocks.saturating_add(1);
                if ext_blocks > MAX_GIF_PRE_FRAME_BLOCKS {
                    return Err(RasterDecodeError::ImageTooLarge);
                }
                i += 2; // introducer + label
                while i < bytes.len() {
                    let sub_len = usize::from(bytes[i]);
                    i += 1;
                    if sub_len == 0 {
                        break;
                    }
                    i = i.saturating_add(sub_len);
                }
            }
            _ => return Err(RasterDecodeError::DecodeFailed),
        }
    }
    Err(RasterDecodeError::DecodeFailed)
}

fn decode_webp(
    raw_bytes: &[u8],
    limits: RasterDecodeLimits,
) -> Result<DecodedRasterImage, RasterDecodeError> {
    let container = inspect_webp_container(raw_bytes);
    if container.exceeded_structure_limits {
        return Err(RasterDecodeError::ImageTooLarge);
    }
    if let Some((w, h)) = sniff_image_dimensions(raw_bytes)
        && (w > limits.max_dimension_px || h > limits.max_dimension_px)
    {
        return Err(RasterDecodeError::ImageTooLarge);
    }
    if let Some(peak) = estimate_raster_peak_decode_bytes(raw_bytes, None)
        && peak > limits.max_alloc_bytes
    {
        return Err(RasterDecodeError::ImageTooLarge);
    }

    let mut dynamic = if container.is_animated {
        decode_webp_first_frame_only(raw_bytes, &container, limits)?
    } else {
        let decoded = webp::Decoder::new(raw_bytes)
            .decode()
            .ok_or(RasterDecodeError::DecodeFailed)?;
        let width = decoded.width();
        let height = decoded.height();
        if width == 0 || height == 0 {
            return Err(RasterDecodeError::DecodeFailed);
        }
        if width > limits.max_dimension_px || height > limits.max_dimension_px {
            return Err(RasterDecodeError::ImageTooLarge);
        }
        let bpp = if decoded.is_alpha() { 4u64 } else { 3u64 };
        let peak = u64::from(width)
            .saturating_mul(u64::from(height))
            .saturating_mul(bpp)
            .saturating_mul(2)
            .saturating_add(u64::try_from(raw_bytes.len()).unwrap_or(u64::MAX));
        if peak > limits.max_alloc_bytes {
            return Err(RasterDecodeError::ImageTooLarge);
        }
        if decoded.is_alpha() {
            let buf = image::RgbaImage::from_raw(width, height, decoded.to_vec())
                .ok_or(RasterDecodeError::DecodeFailed)?;
            DynamicImage::ImageRgba8(buf)
        } else {
            let buf = image::RgbImage::from_raw(width, height, decoded.to_vec())
                .ok_or(RasterDecodeError::DecodeFailed)?;
            DynamicImage::ImageRgb8(buf)
        }
    };

    let orientation = container
        .exif_orientation
        .unwrap_or(Orientation::NoTransforms);
    if orientation != Orientation::NoTransforms {
        dynamic.apply_orientation(orientation);
    }

    Ok(DecodedRasterImage {
        format: RasterFormat::Webp,
        image: dynamic,
        original_orientation: orientation,
        source_is_lossless: container.is_lossless,
        source_has_metadata_or_animation: true,
        source_is_8bit_srgb_compatible: true,
    })
}

/// Decodes ONLY the first `ANMF` frame of an animated WebP by demuxing it in
/// pure Rust and feeding a synthesized single-frame non-animated WebP container
/// to `webp::Decoder`.
fn decode_webp_first_frame_only(
    raw_bytes: &[u8],
    container: &WebpContainerInfo<'_>,
    limits: RasterDecodeLimits,
) -> Result<DynamicImage, RasterDecodeError> {
    let (canvas_w, canvas_h) = container
        .canvas_dimensions
        .or_else(|| sniff_image_dimensions(raw_bytes))
        .ok_or(RasterDecodeError::DecodeFailed)?;
    if canvas_w == 0 || canvas_h == 0 {
        return Err(RasterDecodeError::DecodeFailed);
    }
    if canvas_w > limits.max_dimension_px || canvas_h > limits.max_dimension_px {
        return Err(RasterDecodeError::ImageTooLarge);
    }
    let first = container
        .first_frame
        .as_ref()
        .ok_or(RasterDecodeError::DecodeFailed)?;
    if first.frame_w == 0 || first.frame_h == 0 {
        return Err(RasterDecodeError::DecodeFailed);
    }
    if first
        .frame_x
        .checked_add(first.frame_w)
        .is_none_or(|end| end > canvas_w)
        || first
            .frame_y
            .checked_add(first.frame_h)
            .is_none_or(|end| end > canvas_h)
    {
        return Err(RasterDecodeError::DecodeFailed);
    }

    let single_frame_webp = build_single_frame_webp(first)?;
    let decoded = webp::Decoder::new(&single_frame_webp)
        .decode()
        .ok_or(RasterDecodeError::DecodeFailed)?;
    if decoded.width() != first.frame_w || decoded.height() != first.frame_h {
        return Err(RasterDecodeError::DecodeFailed);
    }

    let full_canvas = first.frame_x == 0
        && first.frame_y == 0
        && first.frame_w == canvas_w
        && first.frame_h == canvas_h;
    if full_canvas {
        return if decoded.is_alpha() {
            let buf = image::RgbaImage::from_raw(canvas_w, canvas_h, decoded.to_vec())
                .ok_or(RasterDecodeError::DecodeFailed)?;
            Ok(DynamicImage::ImageRgba8(buf))
        } else {
            let buf = image::RgbImage::from_raw(canvas_w, canvas_h, decoded.to_vec())
                .ok_or(RasterDecodeError::DecodeFailed)?;
            Ok(DynamicImage::ImageRgb8(buf))
        };
    }

    let canvas_bytes = usize::try_from(
        u64::from(canvas_w)
            .saturating_mul(u64::from(canvas_h))
            .saturating_mul(4),
    )
    .map_err(|_| RasterDecodeError::ImageTooLarge)?;
    if canvas_bytes as u64 > limits.max_alloc_bytes {
        return Err(RasterDecodeError::ImageTooLarge);
    }
    let mut canvas = image::RgbaImage::from_raw(canvas_w, canvas_h, vec![0u8; canvas_bytes])
        .ok_or(RasterDecodeError::DecodeFailed)?;
    let src = decoded.deref_slice();
    let is_alpha = decoded.is_alpha();
    let stride = if is_alpha { 4usize } else { 3usize };
    for y in 0..first.frame_h {
        for x in 0..first.frame_w {
            let idx = (y as usize * first.frame_w as usize + x as usize) * stride;
            let pixel = if is_alpha {
                image::Rgba([src[idx], src[idx + 1], src[idx + 2], src[idx + 3]])
            } else {
                image::Rgba([src[idx], src[idx + 1], src[idx + 2], 255])
            };
            canvas.put_pixel(first.frame_x + x, first.frame_y + y, pixel);
        }
    }
    Ok(DynamicImage::ImageRgba8(canvas))
}

trait WebpSliceExt {
    fn deref_slice(&self) -> &[u8];
}

impl WebpSliceExt for webp::WebPImage {
    fn deref_slice(&self) -> &[u8] {
        self
    }
}

/// Wraps the first `ANMF` frame's raw bitstream chunks (`VP8 `, `VP8L`, or
/// `ALPH` + `VP8 `) into a valid single-frame non-animated WebP RIFF buffer.
fn build_single_frame_webp(frame: &WebpFirstFrame<'_>) -> Result<Vec<u8>, RasterDecodeError> {
    if let Some(alph) = frame.alph_chunk {
        let vp8x_chunk_len = 8 + 10;
        let payload_len = 4usize
            .checked_add(vp8x_chunk_len)
            .and_then(|v| v.checked_add(alph.len()))
            .and_then(|v| v.checked_add(frame.bitstream_chunk.len()))
            .ok_or(RasterDecodeError::DecodeFailed)?;
        let riff_size = u32::try_from(payload_len).map_err(|_| RasterDecodeError::ImageTooLarge)?;
        let w_minus_1 = frame
            .frame_w
            .checked_sub(1)
            .ok_or(RasterDecodeError::DecodeFailed)?;
        let h_minus_1 = frame
            .frame_h
            .checked_sub(1)
            .ok_or(RasterDecodeError::DecodeFailed)?;
        let mut out = Vec::with_capacity(8 + payload_len);
        out.extend_from_slice(b"RIFF");
        out.extend_from_slice(&riff_size.to_le_bytes());
        out.extend_from_slice(b"WEBP");
        out.extend_from_slice(b"VP8X");
        out.extend_from_slice(&10u32.to_le_bytes());
        out.push(0x10); // alpha flag only (animation flag = 0)
        out.extend_from_slice(&[0u8; 3]);
        out.extend_from_slice(&w_minus_1.to_le_bytes()[..3]);
        out.extend_from_slice(&h_minus_1.to_le_bytes()[..3]);
        out.extend_from_slice(alph);
        out.extend_from_slice(frame.bitstream_chunk);
        Ok(out)
    } else {
        let payload_len = 4usize
            .checked_add(frame.bitstream_chunk.len())
            .ok_or(RasterDecodeError::DecodeFailed)?;
        let riff_size = u32::try_from(payload_len).map_err(|_| RasterDecodeError::ImageTooLarge)?;
        let mut out = Vec::with_capacity(8 + payload_len);
        out.extend_from_slice(b"RIFF");
        out.extend_from_slice(&riff_size.to_le_bytes());
        out.extend_from_slice(b"WEBP");
        out.extend_from_slice(frame.bitstream_chunk);
        Ok(out)
    }
}

fn map_image_error(error: image::ImageError) -> RasterDecodeError {
    match error {
        image::ImageError::Limits(_) => RasterDecodeError::ImageTooLarge,
        image::ImageError::Unsupported(_) => RasterDecodeError::UnsupportedFormat,
        _ => RasterDecodeError::DecodeFailed,
    }
}

struct JpegContainerInfo {
    has_metadata: bool,
    is_8bit_srgb_compatible: bool,
    bytes_per_pixel: u8,
    may_rotate: bool,
}

/// Strictly validates the full JPEG bitstream from SOI through EOI using a
/// marker allow-list so `SameAsSource` never passes metadata segments (before
/// or after SOS), APP0 thumbnails, or trailing data past EOI.
fn inspect_jpeg_container(bytes: &[u8]) -> JpegContainerInfo {
    let mut has_metadata = false;
    let mut saw_valid_sof = false;
    let mut saw_eoi = false;
    let mut is_8bit_srgb_compatible = true;
    let mut bytes_per_pixel = 3u8;
    let mut may_rotate = false;
    if bytes.len() < 4 || bytes[0] != 0xFF || bytes[1] != 0xD8 {
        return JpegContainerInfo {
            has_metadata: true,
            is_8bit_srgb_compatible: false,
            bytes_per_pixel: 3,
            may_rotate: false,
        };
    }
    let mut i = 2usize;
    let mut pending_marker: Option<u8> = None;
    loop {
        let marker = if let Some(m) = pending_marker.take() {
            m
        } else {
            if i >= bytes.len() {
                break;
            }
            if bytes[i] != 0xFF {
                has_metadata = true;
                break;
            }
            while i < bytes.len() && bytes[i] == 0xFF {
                i += 1;
            }
            if i >= bytes.len() {
                has_metadata = true;
                break;
            }
            let m = bytes[i];
            i += 1;
            m
        };

        if marker == 0xD9 {
            saw_eoi = true;
            if i != bytes.len() {
                has_metadata = true;
            }
            break;
        }
        if (0xD0..=0xD7).contains(&marker) {
            continue;
        }
        if marker == 0x01 || marker == 0xD8 {
            has_metadata = true;
            continue;
        }
        if i + 2 > bytes.len() {
            has_metadata = true;
            break;
        }
        let seg_len = usize::from(u16::from_be_bytes([bytes[i], bytes[i + 1]]));
        if seg_len < 2 || i + seg_len > bytes.len() {
            has_metadata = true;
            break;
        }
        let seg_payload = &bytes[i + 2..i + seg_len];

        match marker {
            0xC0..=0xC2 => {
                if seg_len >= 8 {
                    let precision = bytes[i + 2];
                    let components = bytes[i + 7];
                    saw_valid_sof = true;
                    bytes_per_pixel = match components {
                        1 => 1,
                        4 => 4,
                        _ => 3,
                    };
                    if precision != 8 || !matches!(components, 1 | 3) {
                        is_8bit_srgb_compatible = false;
                    }
                } else {
                    has_metadata = true;
                }
            }
            0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF => {
                has_metadata = true;
                if seg_len >= 8 {
                    let precision = bytes[i + 2];
                    let components = bytes[i + 7];
                    saw_valid_sof = true;
                    bytes_per_pixel = match components {
                        1 => 1,
                        4 => 4,
                        _ => 3,
                    };
                    if precision != 8 || !matches!(components, 1 | 3) {
                        is_8bit_srgb_compatible = false;
                    }
                }
            }
            0xC4 | 0xDB | 0xDD => {}
            0xE0 => {
                let is_plain_jfif = seg_payload.len() == 14
                    && seg_payload.starts_with(b"JFIF\0")
                    && seg_payload[12] == 0
                    && seg_payload[13] == 0;
                if !is_plain_jfif {
                    has_metadata = true;
                }
            }
            0xDA => {
                i += seg_len;
                let mut found_next = None;
                while i < bytes.len() {
                    if bytes[i] != 0xFF {
                        i += 1;
                        continue;
                    }
                    i += 1;
                    while i < bytes.len() && bytes[i] == 0xFF {
                        i += 1;
                    }
                    if i >= bytes.len() {
                        break;
                    }
                    let next = bytes[i];
                    i += 1;
                    if next == 0x00 || (0xD0..=0xD7).contains(&next) {
                        continue;
                    }
                    found_next = Some(next);
                    break;
                }
                match found_next {
                    Some(next) => {
                        pending_marker = Some(next);
                        continue;
                    }
                    None => {
                        has_metadata = true;
                        break;
                    }
                }
            }
            0xE1 => {
                has_metadata = true;
                if let Some(exif_body) = seg_payload.strip_prefix(b"Exif\0\0")
                    && let Some(orientation) = Orientation::from_exif_chunk(exif_body)
                    && orientation_allocates_copy(orientation)
                {
                    may_rotate = true;
                }
            }
            _ => {
                has_metadata = true;
            }
        }
        i += seg_len;
    }

    if !saw_eoi {
        has_metadata = true;
    }

    JpegContainerInfo {
        has_metadata,
        is_8bit_srgb_compatible: saw_valid_sof && is_8bit_srgb_compatible,
        bytes_per_pixel,
        may_rotate,
    }
}

struct PngContainerInfo {
    has_metadata: bool,
    is_animated: bool,
    is_8bit_depth: bool,
    bytes_per_pixel: u8,
    needs_rotation_copy: bool,
}

/// Strictly validates PNG chunks using an allow-list (`IHDR`, `PLTE`, `IDAT`,
/// `IEND`, `tRNS`, `sRGB`) and requires zero trailing bytes after `IEND`.
fn inspect_png_container(bytes: &[u8]) -> PngContainerInfo {
    let mut has_metadata = false;
    let mut is_animated = false;
    let mut is_8bit_depth = false;
    let mut bytes_per_pixel = 4u8;
    let mut needs_rotation_copy = false;
    let mut saw_iend = false;
    if bytes.len() < 8 || !bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return PngContainerInfo {
            has_metadata: true,
            is_animated: false,
            is_8bit_depth: false,
            bytes_per_pixel: 4,
            needs_rotation_copy: false,
        };
    }
    let mut i = 8usize;
    while i + 12 <= bytes.len() {
        let length =
            u32::from_be_bytes([bytes[i], bytes[i + 1], bytes[i + 2], bytes[i + 3]]) as usize;
        let chunk_type = &bytes[i + 4..i + 8];
        let Some(data_end) = i.checked_add(8).and_then(|v| v.checked_add(length)) else {
            has_metadata = true;
            break;
        };
        let Some(next) = data_end.checked_add(4) else {
            has_metadata = true;
            break;
        };
        if next > bytes.len() {
            has_metadata = true;
            break;
        }
        let payload = &bytes[i + 8..data_end];
        match chunk_type {
            b"IHDR" if length == 13 => {
                let bit_depth = payload[8];
                let color_type = payload[9];
                is_8bit_depth = bit_depth <= 8;
                let sample_bytes = if bit_depth > 8 { 2u8 } else { 1u8 };
                let channels = match color_type {
                    0 => 1u8,
                    2 => 3u8,
                    3 => 4u8,
                    4 => 2u8,
                    6 => 4u8,
                    _ => 4u8,
                };
                bytes_per_pixel = channels.saturating_mul(sample_bytes);
            }
            b"PLTE" | b"IDAT" | b"tRNS" | b"sRGB" => {}
            b"IEND" => {
                saw_iend = true;
                if length != 0 || next != bytes.len() {
                    has_metadata = true;
                }
                break;
            }
            b"acTL" => {
                is_animated = true;
                has_metadata = true;
            }
            b"eXIf" => {
                has_metadata = true;
                let exif_body = payload.strip_prefix(b"Exif\0\0").unwrap_or(payload);
                if let Some(orientation) = Orientation::from_exif_chunk(exif_body)
                    && orientation_allocates_copy(orientation)
                {
                    needs_rotation_copy = true;
                }
            }
            _ => {
                has_metadata = true;
            }
        }
        i = next;
    }
    if !saw_iend {
        has_metadata = true;
    }
    PngContainerInfo {
        has_metadata,
        is_animated,
        is_8bit_depth,
        bytes_per_pixel,
        needs_rotation_copy,
    }
}

struct WebpFirstFrame<'a> {
    frame_x: u32,
    frame_y: u32,
    frame_w: u32,
    frame_h: u32,
    alph_chunk: Option<&'a [u8]>,
    bitstream_chunk: &'a [u8],
}

struct WebpContainerInfo<'a> {
    is_lossless: bool,
    is_animated: bool,
    frame_count: u32,
    exceeded_structure_limits: bool,
    canvas_dimensions: Option<(u32, u32)>,
    first_frame: Option<WebpFirstFrame<'a>>,
    exif_orientation: Option<Orientation>,
}

/// Walks WebP RIFF chunks under strict chunk/frame bounds to detect lossless
/// coding (`VP8L`), animation (`VP8X`/`ANIM`/`ANMF`), first-frame bitstream
/// slices, and optional `EXIF` orientation without invoking libwebp.
fn inspect_webp_container(bytes: &[u8]) -> WebpContainerInfo<'_> {
    let mut info = WebpContainerInfo {
        is_lossless: false,
        is_animated: false,
        frame_count: 0,
        exceeded_structure_limits: false,
        canvas_dimensions: None,
        first_frame: None,
        exif_orientation: None,
    };
    if bytes.len() < 12 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WEBP" {
        return info;
    }
    let riff_size = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
    let riff_end = 8usize.saturating_add(riff_size).min(bytes.len());
    let mut saw_lossy = false;
    let mut saw_lossless = false;
    let mut chunk_count = 0u32;
    let mut i = 12usize;
    while i + 8 <= riff_end {
        chunk_count = chunk_count.saturating_add(1);
        if chunk_count > MAX_WEBP_CHUNKS {
            info.exceeded_structure_limits = true;
            break;
        }
        let fourcc = &bytes[i..i + 4];
        let size =
            u32::from_le_bytes([bytes[i + 4], bytes[i + 5], bytes[i + 6], bytes[i + 7]]) as usize;
        let data_start = i + 8;
        let Some(data_end) = data_start.checked_add(size) else {
            break;
        };
        if data_end > riff_end {
            break;
        }
        let payload = &bytes[data_start..data_end];
        match fourcc {
            b"VP8X" if payload.len() >= 10 => {
                if (payload[0] & 0x02) != 0 {
                    info.is_animated = true;
                }
                let w = 1 + u24_le(payload[4], payload[5], payload[6]);
                let h = 1 + u24_le(payload[7], payload[8], payload[9]);
                info.canvas_dimensions = Some((w, h));
            }
            b"VP8L" => saw_lossless = true,
            b"VP8 " => saw_lossy = true,
            b"ANIM" => info.is_animated = true,
            b"ANMF" => {
                info.is_animated = true;
                info.frame_count = info.frame_count.saturating_add(1);
                if info.frame_count > MAX_WEBP_ANIM_FRAMES {
                    info.exceeded_structure_limits = true;
                    break;
                }
                if info.first_frame.is_none()
                    && let Some((frame, is_lossless)) = parse_anmf_first_frame(payload)
                {
                    if is_lossless {
                        saw_lossless = true;
                    } else {
                        saw_lossy = true;
                    }
                    info.first_frame = Some(frame);
                }
            }
            b"EXIF" => {
                let exif_body = payload.strip_prefix(b"Exif\0\0").unwrap_or(payload);
                if let Some(orientation) = Orientation::from_exif_chunk(exif_body) {
                    info.exif_orientation = Some(orientation);
                }
            }
            _ => {}
        }
        let padded = size.saturating_add(size & 1);
        let Some(next) = data_start.checked_add(padded) else {
            break;
        };
        i = next;
    }
    info.is_lossless = saw_lossless && !saw_lossy;
    info
}

fn u24_le(b0: u8, b1: u8, b2: u8) -> u32 {
    u32::from(b0) | (u32::from(b1) << 8) | (u32::from(b2) << 16)
}

/// Parses an `ANMF` chunk payload to extract the first frame's rectangle and
/// raw sub-chunks (`[ALPH] + VP8 ` or `VP8L`).
fn parse_anmf_first_frame(payload: &[u8]) -> Option<(WebpFirstFrame<'_>, bool)> {
    if payload.len() < 24 {
        return None;
    }
    let frame_x = u24_le(payload[0], payload[1], payload[2]).checked_mul(2)?;
    let frame_y = u24_le(payload[3], payload[4], payload[5]).checked_mul(2)?;
    let frame_w = u24_le(payload[6], payload[7], payload[8]).checked_add(1)?;
    let frame_h = u24_le(payload[9], payload[10], payload[11]).checked_add(1)?;

    let frame_data = &payload[16..];
    let mut alph_chunk: Option<&[u8]> = None;
    let mut bitstream_chunk: Option<&[u8]> = None;
    let mut is_lossless = false;
    let mut j = 0usize;
    while j + 8 <= frame_data.len() {
        let fourcc = &frame_data[j..j + 4];
        let size = u32::from_le_bytes([
            frame_data[j + 4],
            frame_data[j + 5],
            frame_data[j + 6],
            frame_data[j + 7],
        ]) as usize;
        let data_start = j + 8;
        let data_end = data_start.checked_add(size)?;
        if data_end > frame_data.len() {
            return None;
        }
        let padded = size.saturating_add(size & 1);
        let chunk_end = data_start.checked_add(padded)?.min(frame_data.len());
        let raw_chunk = &frame_data[j..chunk_end];
        match fourcc {
            b"ALPH" => {
                alph_chunk = Some(raw_chunk);
            }
            b"VP8L" => {
                bitstream_chunk = Some(raw_chunk);
                is_lossless = true;
                break;
            }
            b"VP8 " => {
                bitstream_chunk = Some(raw_chunk);
                is_lossless = false;
                break;
            }
            _ => {}
        }
        j = data_start.checked_add(padded)?;
    }

    let bitstream_chunk = bitstream_chunk?;
    Some((
        WebpFirstFrame {
            frame_x,
            frame_y,
            frame_w,
            frame_h,
            alph_chunk,
            bitstream_chunk,
        },
        is_lossless,
    ))
}
