//! Normative `model-image@1` rendition encoder.

use std::io::Cursor;

use image::{
    DynamicImage, ImageFormat, RgbImage, RgbaImage, codecs::jpeg::JpegEncoder,
    imageops::FilterType, metadata::Orientation,
};
use musteragent_content_ref::{ContentRef, MediaType};
use musteragent_runtime_content::{
    ApplicationFuture, LoadSourceBytes, ModelImageEncodePriority, ModelImageEncoded,
    ModelImageEncoder, ModelImageRenditionError, ModelImageRenditionProfile,
};

use crate::{
    HEAVY_COMPUTE_LARGE_INPUT_THRESHOLD_BYTES, HeavyComputeClass, HeavyComputeLimiter,
    HeavyComputePriority, RasterDecodeLimits, RasterFormat, compute_fitted_dimensions,
    decode_raster_image, estimate_raster_peak_decode_bytes,
};

/// Maximum long edge in pixels for `model-image@1`.
pub const MODEL_IMAGE_V1_MAX_LONG_EDGE_PX: u32 = 2_048;

/// Maximum total pixels (4.2 MP) for `model-image@1`.
pub const MODEL_IMAGE_V1_MAX_PIXELS: u64 = 4_200_000;

/// Maximum encoded rendition byte size (1.5 MiB) for `model-image@1`.
pub const MODEL_IMAGE_V1_MAX_BYTES: usize = 1_536 * 1_024;

/// JPEG encoding quality for opaque lossy `model-image@1` outputs.
pub const MODEL_IMAGE_V1_JPEG_QUALITY: u8 = 85;

/// Maximum decoded image dimension accepted by `model-image@1`.
pub const MODEL_IMAGE_V1_MAX_DECODE_DIMENSION_PX: u32 = 16_384;

/// Maximum true peak heap memory allowed while decoding, orienting, and
/// resizing a `model-image@1` source (512 MiB; classified as
/// `HeavyComputeClass::Large` above 128 MiB).
pub const MODEL_IMAGE_V1_MAX_DECODE_MEMORY_BYTES: u64 = 512 * 1024 * 1024;

/// Maximum declared source byte length accepted before reading bytes from
/// storage. Above 256 MiB, compressed input plus decoded pixel buffers cannot
/// stay within the 512 MiB peak ceiling.
pub const MODEL_IMAGE_V1_MAX_SOURCE_BYTES: u64 = 256 * 1024 * 1024;

const LARGE_DECODE_SLOT_THRESHOLD_BYTES: u64 = 128 * 1024 * 1024;
const SHRINK_FACTOR: f64 = 0.85;

/// Async `model-image@1` encoder executing decode/resize/encode on a blocking
/// thread under [`HeavyComputeLimiter::global`].
#[derive(Debug, Default, Clone, Copy)]
pub struct ModelImageV1Encoder;

impl ModelImageEncoder for ModelImageV1Encoder {
    fn encode<'a>(
        &'a self,
        profile: ModelImageRenditionProfile,
        source: &'a ContentRef,
        priority: ModelImageEncodePriority,
        load_bytes: LoadSourceBytes<'a>,
    ) -> ApplicationFuture<'a, Result<ModelImageEncoded, ModelImageRenditionError>> {
        let declared_media_type = source.media_type.as_str().to_owned();
        let declared_byte_length = source.byte_length;
        Box::pin(async move {
            match profile {
                ModelImageRenditionProfile::ModelImageV1 => {
                    encode_model_image_v1_with_limiter(
                        HeavyComputeLimiter::global(),
                        Some(declared_media_type),
                        declared_byte_length,
                        priority,
                        load_bytes,
                    )
                    .await
                }
            }
        })
    }
}

async fn encode_model_image_v1_with_limiter<'a>(
    limiter: &HeavyComputeLimiter,
    declared_media_type: Option<String>,
    declared_byte_length: u64,
    priority: ModelImageEncodePriority,
    load_bytes: LoadSourceBytes<'a>,
) -> Result<ModelImageEncoded, ModelImageRenditionError> {
    if declared_byte_length == 0 || declared_byte_length > MODEL_IMAGE_V1_MAX_SOURCE_BYTES {
        return Ok(ModelImageEncoded::Unsupported);
    }

    let limiter_priority = match priority {
        ModelImageEncodePriority::Foreground => HeavyComputePriority::Foreground,
        ModelImageEncodePriority::Background => HeavyComputePriority::Background,
    };
    let initial_class = if declared_byte_length > HEAVY_COMPUTE_LARGE_INPUT_THRESHOLD_BYTES {
        HeavyComputeClass::Large
    } else {
        HeavyComputeClass::Small
    };

    // Acquire the heavy-compute permit BEFORE reading source bytes so queued
    // callers never hold full image buffers in memory while waiting.
    let mut permit = limiter
        .acquire_with_priority(initial_class, limiter_priority)
        .await;

    let bytes = load_bytes().await?;
    if bytes.is_empty() || bytes.len() as u64 > MODEL_IMAGE_V1_MAX_SOURCE_BYTES {
        return Ok(ModelImageEncoded::Unsupported);
    }

    let estimated_peak = estimate_raster_peak_decode_bytes(
        &bytes,
        Some((MODEL_IMAGE_V1_MAX_LONG_EDGE_PX, MODEL_IMAGE_V1_MAX_PIXELS)),
    );
    if let Some(peak) = estimated_peak {
        if peak > MODEL_IMAGE_V1_MAX_DECODE_MEMORY_BYTES {
            return Ok(ModelImageEncoded::Unsupported);
        }
        if peak > LARGE_DECODE_SLOT_THRESHOLD_BYTES && !permit.uses_large_slot() {
            // Re-classify onto the Large slot before decoding a high-memory
            // image whose compressed byte length was small.
            drop(permit);
            permit = limiter
                .acquire_with_priority(HeavyComputeClass::Large, limiter_priority)
                .await;
        }
    }

    // Move the permit INTO the blocking closure so cancelling/dropping this
    // future never releases the slot while the blocking thread is still busy.
    // A JoinError (panic or runtime shutdown) is transient and MUST NOT be
    // persisted as a permanent `Unsupported` row.
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        encode_model_image_v1_owned(declared_media_type.as_deref(), bytes)
    })
    .await
    .map_err(|_| ModelImageRenditionError::Unavailable)
}

/// Synchronous `model-image@1` encoder.
#[must_use]
pub fn encode_model_image_v1(raw_bytes: &[u8]) -> ModelImageEncoded {
    encode_model_image_v1_with_declared_media_type(None, raw_bytes)
}

#[must_use]
fn encode_model_image_v1_owned(
    declared_media_type: Option<&str>,
    raw_bytes: Vec<u8>,
) -> ModelImageEncoded {
    if raw_bytes.is_empty() || raw_bytes.len() as u64 > MODEL_IMAGE_V1_MAX_SOURCE_BYTES {
        return ModelImageEncoded::Unsupported;
    }
    if let Some(peak) = estimate_raster_peak_decode_bytes(
        &raw_bytes,
        Some((MODEL_IMAGE_V1_MAX_LONG_EDGE_PX, MODEL_IMAGE_V1_MAX_PIXELS)),
    ) && peak > MODEL_IMAGE_V1_MAX_DECODE_MEMORY_BYTES
    {
        return ModelImageEncoded::Unsupported;
    }
    let limits = RasterDecodeLimits {
        max_dimension_px: MODEL_IMAGE_V1_MAX_DECODE_DIMENSION_PX,
        max_alloc_bytes: MODEL_IMAGE_V1_MAX_DECODE_MEMORY_BYTES,
    };
    let Ok(decoded) = decode_raster_image(&raw_bytes, limits) else {
        return ModelImageEncoded::Unsupported;
    };
    let raw_len = raw_bytes.len();
    // Drop the compressed source bytes before conversion/resize/encode so they
    // do not add to peak memory during resizing.
    drop(raw_bytes);
    finish_encode_model_image_v1(declared_media_type, decoded, raw_len)
}

#[must_use]
fn encode_model_image_v1_with_declared_media_type(
    declared_media_type: Option<&str>,
    raw_bytes: &[u8],
) -> ModelImageEncoded {
    if raw_bytes.is_empty() || raw_bytes.len() as u64 > MODEL_IMAGE_V1_MAX_SOURCE_BYTES {
        return ModelImageEncoded::Unsupported;
    }
    if let Some(peak) = estimate_raster_peak_decode_bytes(
        raw_bytes,
        Some((MODEL_IMAGE_V1_MAX_LONG_EDGE_PX, MODEL_IMAGE_V1_MAX_PIXELS)),
    ) && peak > MODEL_IMAGE_V1_MAX_DECODE_MEMORY_BYTES
    {
        return ModelImageEncoded::Unsupported;
    }
    let limits = RasterDecodeLimits {
        max_dimension_px: MODEL_IMAGE_V1_MAX_DECODE_DIMENSION_PX,
        max_alloc_bytes: MODEL_IMAGE_V1_MAX_DECODE_MEMORY_BYTES,
    };
    let Ok(decoded) = decode_raster_image(raw_bytes, limits) else {
        return ModelImageEncoded::Unsupported;
    };
    finish_encode_model_image_v1(declared_media_type, decoded, raw_bytes.len())
}

#[must_use]
fn finish_encode_model_image_v1(
    declared_media_type: Option<&str>,
    decoded: crate::DecodedRasterImage,
    raw_len: usize,
) -> ModelImageEncoded {
    let (orig_w, orig_h) = (decoded.image.width(), decoded.image.height());
    if orig_w == 0 || orig_h == 0 {
        return ModelImageEncoded::Unsupported;
    }

    let (target_w, target_h) = compute_fitted_dimensions(
        orig_w,
        orig_h,
        MODEL_IMAGE_V1_MAX_LONG_EDGE_PX,
        MODEL_IMAGE_V1_MAX_PIXELS,
    );

    let has_alpha = image_has_meaningful_alpha(&decoded.image);

    // SameAsSource: already JPEG or PNG within every bound, normal orientation,
    // 8-bit sRGB compatible, and carries zero non-allow-listed metadata or
    // trailing data.
    let reusable_format = match decoded.format {
        RasterFormat::Jpeg => !has_alpha,
        RasterFormat::Png => true,
        RasterFormat::Gif | RasterFormat::Webp => false,
    };
    let declared_matches_format = declared_media_type
        .is_none_or(|declared| declared.eq_ignore_ascii_case(decoded.format.media_type()));
    if reusable_format
        && declared_matches_format
        && decoded.original_orientation == Orientation::NoTransforms
        && decoded.source_is_8bit_srgb_compatible
        && !decoded.source_has_metadata_or_animation
        && orig_w == target_w
        && orig_h == target_h
        && raw_len <= MODEL_IMAGE_V1_MAX_BYTES
    {
        return ModelImageEncoded::SameAsSource {
            width: orig_w,
            height: orig_h,
        };
    }

    // Consume `decoded.image` directly instead of cloning via `to_rgba8`/`to_rgb8`
    // so peak memory does not hold two full-resolution buffers simultaneously.
    if has_alpha {
        encode_alpha_png(decoded.image.into_rgba8(), target_w, target_h)
    } else {
        encode_opaque(
            into_rgb8_low_peak(decoded.image),
            target_w,
            target_h,
            decoded.source_is_lossless,
        )
    }
}

/// Converts a `DynamicImage` into an 8-bit `RgbImage` without allocating a
/// second full-resolution buffer for the common `ImageRgba8` opaque case.
fn into_rgb8_low_peak(image: DynamicImage) -> RgbImage {
    match image {
        DynamicImage::ImageRgb8(rgb) => rgb,
        DynamicImage::ImageRgba8(rgba) => {
            let (width, height) = rgba.dimensions();
            let mut buf = rgba.into_raw();
            let pixels = (width as usize).saturating_mul(height as usize);
            for idx in 0..pixels {
                let src = idx * 4;
                let dst = idx * 3;
                buf[dst] = buf[src];
                buf[dst + 1] = buf[src + 1];
                buf[dst + 2] = buf[src + 2];
            }
            buf.truncate(pixels * 3);
            buf.shrink_to_fit();
            RgbImage::from_raw(width, height, buf).expect("in-place RGBA->RGB compaction length")
        }
        other => other.into_rgb8(),
    }
}

/// "Has alpha" checks actual pixel opacity (`a < 255`), not just the image
/// color type: an opaque RGBA screenshot is treated as opaque.
fn image_has_meaningful_alpha(image: &DynamicImage) -> bool {
    match image {
        DynamicImage::ImageLuma8(_)
        | DynamicImage::ImageRgb8(_)
        | DynamicImage::ImageLuma16(_)
        | DynamicImage::ImageRgb16(_)
        | DynamicImage::ImageRgb32F(_) => false,
        DynamicImage::ImageRgba8(buf) => buf.pixels().any(|p| p[3] < 255),
        DynamicImage::ImageLumaA8(buf) => buf.pixels().any(|p| p[1] < 255),
        DynamicImage::ImageRgba16(buf) => buf.pixels().any(|p| p[3] < u16::MAX),
        DynamicImage::ImageLumaA16(buf) => buf.pixels().any(|p| p[1] < u16::MAX),
        DynamicImage::ImageRgba32F(buf) => buf.pixels().any(|p| p[3] < 1.0 - f32::EPSILON),
        _ => image.to_rgba8().pixels().any(|p| p[3] < 255),
    }
}

fn encode_alpha_png(source: RgbaImage, initial_w: u32, initial_h: u32) -> ModelImageEncoded {
    let (src_w, src_h) = source.dimensions();
    let mut cur_w = initial_w;
    let mut cur_h = initial_h;
    loop {
        let candidate = if cur_w == src_w && cur_h == src_h {
            encode_rgba_png_bytes(&source)
        } else {
            let resized = image::imageops::resize(&source, cur_w, cur_h, FilterType::Triangle);
            encode_rgba_png_bytes(&resized)
        };
        let Ok(bytes) = candidate else {
            return ModelImageEncoded::Unsupported;
        };
        if bytes.len() <= MODEL_IMAGE_V1_MAX_BYTES {
            let Ok(media_type) = MediaType::new("image/png") else {
                return ModelImageEncoded::Unsupported;
            };
            return ModelImageEncoded::Encoded {
                media_type,
                bytes,
                width: cur_w,
                height: cur_h,
            };
        }
        let Some((next_w, next_h)) = shrink_dimensions(cur_w, cur_h) else {
            return ModelImageEncoded::Unsupported;
        };
        cur_w = next_w;
        cur_h = next_h;
    }
}

fn encode_opaque(
    source: RgbImage,
    initial_w: u32,
    initial_h: u32,
    source_is_lossless: bool,
) -> ModelImageEncoded {
    let (src_w, src_h) = source.dimensions();

    // Opaque lossless sources (PNG, lossless WebP, GIF): try PNG first at
    // fitted dimensions; keep lossless when <= 1.5 MiB (preserving crisp UI
    // screenshot text), else fall back to JPEG q85.
    if source_is_lossless {
        let png_candidate = if initial_w == src_w && initial_h == src_h {
            encode_rgb_png_bytes(&source)
        } else {
            let resized =
                image::imageops::resize(&source, initial_w, initial_h, FilterType::Triangle);
            encode_rgb_png_bytes(&resized)
        };
        if let Ok(bytes) = png_candidate
            && bytes.len() <= MODEL_IMAGE_V1_MAX_BYTES
            && let Ok(media_type) = MediaType::new("image/png")
        {
            return ModelImageEncoded::Encoded {
                media_type,
                bytes,
                width: initial_w,
                height: initial_h,
            };
        }
    }

    let mut cur_w = initial_w;
    let mut cur_h = initial_h;
    loop {
        let candidate = if cur_w == src_w && cur_h == src_h {
            encode_rgb_jpeg_bytes(&source, MODEL_IMAGE_V1_JPEG_QUALITY)
        } else {
            let resized = image::imageops::resize(&source, cur_w, cur_h, FilterType::Triangle);
            encode_rgb_jpeg_bytes(&resized, MODEL_IMAGE_V1_JPEG_QUALITY)
        };
        let Ok(bytes) = candidate else {
            return ModelImageEncoded::Unsupported;
        };
        if bytes.len() <= MODEL_IMAGE_V1_MAX_BYTES {
            let Ok(media_type) = MediaType::new("image/jpeg") else {
                return ModelImageEncoded::Unsupported;
            };
            return ModelImageEncoded::Encoded {
                media_type,
                bytes,
                width: cur_w,
                height: cur_h,
            };
        }
        let Some((next_w, next_h)) = shrink_dimensions(cur_w, cur_h) else {
            return ModelImageEncoded::Unsupported;
        };
        cur_w = next_w;
        cur_h = next_h;
    }
}

fn shrink_dimensions(cur_w: u32, cur_h: u32) -> Option<(u32, u32)> {
    let long = cur_w.max(cur_h);
    if long <= 1 {
        return None;
    }
    let next_long = ((f64::from(long) * SHRINK_FACTOR).floor() as u32)
        .min(long - 1)
        .max(1);
    let (next_w, next_h) =
        compute_fitted_dimensions(cur_w, cur_h, next_long, MODEL_IMAGE_V1_MAX_PIXELS);
    if next_w == cur_w && next_h == cur_h {
        return None;
    }
    Some((next_w, next_h))
}

fn encode_rgba_png_bytes(image: &RgbaImage) -> Result<Vec<u8>, image::ImageError> {
    let mut out = Cursor::new(Vec::new());
    image.write_to(&mut out, ImageFormat::Png)?;
    Ok(out.into_inner())
}

fn encode_rgb_png_bytes(image: &RgbImage) -> Result<Vec<u8>, image::ImageError> {
    let mut out = Cursor::new(Vec::new());
    image.write_to(&mut out, ImageFormat::Png)?;
    Ok(out.into_inner())
}

fn encode_rgb_jpeg_bytes(image: &RgbImage, quality: u8) -> Result<Vec<u8>, image::ImageError> {
    let mut out = Vec::new();
    let encoder = JpegEncoder::new_with_quality(&mut out, quality);
    image.write_with_encoder(encoder)?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{ImageBuffer, Rgb, Rgba};

    fn encode_png_rgba(img: &RgbaImage) -> Vec<u8> {
        encode_rgba_png_bytes(img).expect("encode test PNG")
    }

    fn encode_jpeg_rgb(img: &RgbImage, quality: u8) -> Vec<u8> {
        encode_rgb_jpeg_bytes(img, quality).expect("encode test JPEG")
    }

    /// Inserts an APP1 EXIF segment carrying a single Orientation IFD entry
    /// right after the SOI (`FF D8`) marker of a JPEG.
    fn inject_jpeg_exif_orientation(jpeg: &[u8], orientation: u16) -> Vec<u8> {
        assert!(jpeg.starts_with(&[0xFF, 0xD8]));
        let mut exif = Vec::new();
        exif.extend_from_slice(b"Exif\0\0");
        // Little-endian TIFF header + IFD0 with 1 entry (tag 0x0112 = Orientation).
        exif.extend_from_slice(b"II");
        exif.extend_from_slice(&42u16.to_le_bytes());
        exif.extend_from_slice(&8u32.to_le_bytes()); // offset to IFD0
        exif.extend_from_slice(&1u16.to_le_bytes()); // 1 tag
        exif.extend_from_slice(&0x0112u16.to_le_bytes()); // Orientation tag
        exif.extend_from_slice(&3u16.to_le_bytes()); // SHORT
        exif.extend_from_slice(&1u32.to_le_bytes()); // count = 1
        exif.extend_from_slice(&orientation.to_le_bytes());
        exif.extend_from_slice(&0u16.to_le_bytes()); // padding
        exif.extend_from_slice(&0u32.to_le_bytes()); // next IFD = 0

        let seg_len = (exif.len() + 2) as u16;
        let mut out = Vec::with_capacity(jpeg.len() + exif.len() + 4);
        out.extend_from_slice(&jpeg[..2]);
        out.extend_from_slice(&[0xFF, 0xE1]);
        out.extend_from_slice(&seg_len.to_be_bytes());
        out.extend_from_slice(&exif);
        out.extend_from_slice(&jpeg[2..]);
        out
    }

    /// Appends a PNG `tEXt` chunk right before `IEND` (with valid CRC32).
    fn inject_png_text_chunk(png: &[u8], key: &[u8], value: &[u8]) -> Vec<u8> {
        let iend_pos = png.len() - 12;
        assert_eq!(&png[iend_pos + 4..iend_pos + 8], b"IEND");
        let mut data = Vec::with_capacity(key.len() + 1 + value.len());
        data.extend_from_slice(key);
        data.push(0);
        data.extend_from_slice(value);
        let mut crc_input = Vec::with_capacity(4 + data.len());
        crc_input.extend_from_slice(b"tEXt");
        crc_input.extend_from_slice(&data);
        let crc = crc32(&crc_input);
        let mut out = Vec::with_capacity(png.len() + 12 + data.len());
        out.extend_from_slice(&png[..iend_pos]);
        out.extend_from_slice(&(data.len() as u32).to_be_bytes());
        out.extend_from_slice(&crc_input);
        out.extend_from_slice(&crc.to_be_bytes());
        out.extend_from_slice(&png[iend_pos..]);
        out
    }

    fn crc32(bytes: &[u8]) -> u32 {
        let mut crc = 0xFFFF_FFFFu32;
        for &byte in bytes {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
            }
        }
        !crc
    }

    /// Synthesizes a minimal valid 4-component Adobe CMYK baseline JPEG (8x8
    /// solid cyan-ish block) that `zune-jpeg` decodes and converts to sRGB.
    fn make_cmyk_jpeg_8x8() -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&[0xFF, 0xD8]); // SOI
        out.extend_from_slice(&[
            0xFF, 0xEE, 0x00, 0x0E, b'A', b'd', b'o', b'b', b'e', 0x00, 0x64, 0x00, 0x00, 0x00,
            0x00, 0x00,
        ]);
        out.extend_from_slice(&[0xFF, 0xDB, 0x00, 0x43, 0x00]);
        out.extend_from_slice(&[1u8; 64]);
        out.extend_from_slice(&[
            0xFF, 0xC0, 0x00, 0x14, 0x08, 0x00, 0x08, 0x00, 0x08, 0x04, 0x01, 0x11, 0x00, 0x02,
            0x11, 0x00, 0x03, 0x11, 0x00, 0x04, 0x11, 0x00,
        ]);
        let mut dc_counts = [0u8; 16];
        dc_counts[0] = 1;
        out.extend_from_slice(&[0xFF, 0xC4, 0x00, 0x14, 0x00]);
        out.extend_from_slice(&dc_counts);
        out.push(0x00);
        let mut ac_counts = [0u8; 16];
        ac_counts[0] = 1;
        out.extend_from_slice(&[0xFF, 0xC4, 0x00, 0x14, 0x10]);
        out.extend_from_slice(&ac_counts);
        out.push(0x00);
        out.extend_from_slice(&[
            0xFF, 0xDA, 0x00, 0x0E, 0x04, 0x01, 0x00, 0x02, 0x00, 0x03, 0x00, 0x04, 0x00, 0x00,
            0x3F, 0x00,
        ]);
        out.push(0x00);
        out.extend_from_slice(&[0xFF, 0xD9]); // EOI
        out
    }

    #[test]
    fn small_clean_jpeg_is_same_as_source_without_copy() {
        let img = RgbImage::from_fn(120, 80, |x, y| Rgb([(x % 256) as u8, (y % 256) as u8, 64]));
        let jpeg = encode_jpeg_rgb(&img, 85);
        assert_eq!(
            encode_model_image_v1(&jpeg),
            ModelImageEncoded::SameAsSource {
                width: 120,
                height: 80,
            }
        );
    }

    #[test]
    fn jpeg_with_exif_orientation_rotates_and_strips_metadata() {
        let img = RgbImage::from_fn(40, 20, |x, _| {
            if x < 20 {
                Rgb([240, 20, 20])
            } else {
                Rgb([20, 20, 240])
            }
        });
        let raw = encode_jpeg_rgb(&img, 95);
        let with_exif = inject_jpeg_exif_orientation(&raw, 6);
        let ModelImageEncoded::Encoded {
            media_type,
            bytes,
            width,
            height,
        } = encode_model_image_v1(&with_exif)
        else {
            panic!("expected re-encoded JPEG");
        };
        assert_eq!(media_type.as_str(), "image/jpeg");
        assert_eq!((width, height), (20, 40));
        assert_eq!(
            encode_model_image_v1(&bytes),
            ModelImageEncoded::SameAsSource {
                width: 20,
                height: 40,
            }
        );
        let decoded = image::load_from_memory(&bytes)
            .expect("decode output")
            .to_rgb8();
        let top = decoded.get_pixel(10, 5);
        let bottom = decoded.get_pixel(10, 35);
        assert!(
            top[0] > 180 && top[2] < 80,
            "top should be red, got {top:?}"
        );
        assert!(
            bottom[2] > 180 && bottom[0] < 80,
            "bottom should be blue, got {bottom:?}"
        );
    }

    #[test]
    fn jpeg_with_normal_exif_still_reencodes_to_strip_metadata() {
        let img = RgbImage::from_pixel(32, 32, Rgb([10, 20, 30]));
        let with_exif = inject_jpeg_exif_orientation(&encode_jpeg_rgb(&img, 85), 1);
        let ModelImageEncoded::Encoded {
            media_type, bytes, ..
        } = encode_model_image_v1(&with_exif)
        else {
            panic!("JPEG with EXIF must be re-encoded to strip metadata");
        };
        assert_eq!(media_type.as_str(), "image/jpeg");
        assert_eq!(
            encode_model_image_v1(&bytes),
            ModelImageEncoded::SameAsSource {
                width: 32,
                height: 32,
            }
        );
    }

    #[test]
    fn alpha_png_stays_png_and_strips_metadata_while_clean_png_is_same_as_source() {
        let img = RgbaImage::from_fn(48, 36, |x, _| {
            if x < 24 {
                Rgba([255, 0, 0, 128])
            } else {
                Rgba([0, 255, 0, 255])
            }
        });
        let clean_png = encode_png_rgba(&img);
        assert_eq!(
            encode_model_image_v1(&clean_png),
            ModelImageEncoded::SameAsSource {
                width: 48,
                height: 36,
            }
        );

        let with_text = inject_png_text_chunk(&clean_png, b"Author", b"secret");
        let ModelImageEncoded::Encoded {
            media_type,
            bytes,
            width,
            height,
        } = encode_model_image_v1(&with_text)
        else {
            panic!("PNG with tEXt chunk must re-encode");
        };
        assert_eq!(media_type.as_str(), "image/png");
        assert_eq!((width, height), (48, 36));
        assert!(!bytes.windows(4).any(|w| w == b"tEXt"));
        assert_eq!(
            encode_model_image_v1(&bytes),
            ModelImageEncoded::SameAsSource {
                width: 48,
                height: 36,
            }
        );
    }

    #[test]
    fn opaque_rgba_screenshot_stays_lossless_png_when_small_and_uses_jpeg_when_png_exceeds_budget()
    {
        let small = RgbaImage::from_fn(200, 100, |x, y| {
            let v = if (x + y) % 10 < 5 { 240 } else { 20 };
            Rgba([v, v, v, 255])
        });
        let small_with_meta = inject_png_text_chunk(&encode_png_rgba(&small), b"Software", b"mac");
        let ModelImageEncoded::Encoded {
            media_type,
            width,
            height,
            bytes,
        } = encode_model_image_v1(&small_with_meta)
        else {
            panic!("expected re-encoded PNG");
        };
        assert_eq!(media_type.as_str(), "image/png");
        assert_eq!((width, height), (200, 100));
        assert!(bytes.len() <= MODEL_IMAGE_V1_MAX_BYTES);

        let mut seed = 0x1234_5678_9ABC_DEF0u64;
        let noisy = RgbaImage::from_fn(1400, 1400, |_, _| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let r = (seed >> 32) as u8;
            let g = (seed >> 40) as u8;
            let b = (seed >> 48) as u8;
            Rgba([r, g, b, 255])
        });
        let noisy_png = encode_png_rgba(&noisy);
        assert!(
            noisy_png.len() > MODEL_IMAGE_V1_MAX_BYTES,
            "fixture PNG must exceed 1.5 MiB"
        );
        let ModelImageEncoded::Encoded {
            media_type,
            bytes,
            width,
            height,
        } = encode_model_image_v1(&noisy_png)
        else {
            panic!("expected JPEG fallback");
        };
        assert_eq!(media_type.as_str(), "image/jpeg");
        assert!(bytes.len() <= MODEL_IMAGE_V1_MAX_BYTES);
        assert!(width <= 1400 && height <= 1400);
    }

    #[test]
    fn alpha_png_exceeding_budget_shrinks_by_085_until_within_limit() {
        let mut seed = 0xCAFE_BABE_DEAD_BEEFu64;
        let noisy_alpha = RgbaImage::from_fn(1200, 1200, |x, y| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let r = (seed >> 24) as u8;
            let g = (seed >> 32) as u8;
            let b = (seed >> 40) as u8;
            let a = if (x + y) % 2 == 0 { 128 } else { 255 };
            Rgba([r, g, b, a])
        });
        let raw = encode_png_rgba(&noisy_alpha);
        assert!(raw.len() > MODEL_IMAGE_V1_MAX_BYTES);
        let ModelImageEncoded::Encoded {
            media_type,
            bytes,
            width,
            height,
        } = encode_model_image_v1(&raw)
        else {
            panic!("expected shrunken PNG");
        };
        assert_eq!(media_type.as_str(), "image/png");
        assert!(bytes.len() <= MODEL_IMAGE_V1_MAX_BYTES);
        assert!(width < 1200 && height < 1200);
    }

    #[test]
    fn animated_gif_takes_first_frame_only() {
        use image::codecs::gif::GifEncoder;
        use image::{Delay, Frame};
        let mut out = Vec::new();
        {
            let mut encoder = GifEncoder::new(&mut out);
            let frame1 = Frame::from_parts(
                RgbaImage::from_pixel(16, 16, Rgba([220, 20, 20, 255])),
                0,
                0,
                Delay::from_numer_denom_ms(100, 1),
            );
            let frame2 = Frame::from_parts(
                RgbaImage::from_pixel(16, 16, Rgba([20, 20, 220, 255])),
                0,
                0,
                Delay::from_numer_denom_ms(100, 1),
            );
            encoder.encode_frame(frame1).expect("frame 1");
            encoder.encode_frame(frame2).expect("frame 2");
        }
        let ModelImageEncoded::Encoded {
            media_type,
            bytes,
            width,
            height,
        } = encode_model_image_v1(&out)
        else {
            panic!("expected encoded first frame");
        };
        assert_eq!(media_type.as_str(), "image/png");
        assert_eq!((width, height), (16, 16));
        let decoded = image::load_from_memory(&bytes).expect("decode").to_rgb8();
        let px = decoded.get_pixel(8, 8);
        assert!(
            px[0] > 180 && px[2] < 80,
            "must keep first red frame, got {px:?}"
        );
    }

    #[test]
    fn cmyk_jpeg_and_16bit_png_normalize_to_8bit_srgb() {
        let cmyk = make_cmyk_jpeg_8x8();
        let ModelImageEncoded::Encoded {
            media_type,
            bytes,
            width,
            height,
        } = encode_model_image_v1(&cmyk)
        else {
            panic!("expected normalized CMYK JPEG");
        };
        assert_eq!(media_type.as_str(), "image/jpeg");
        assert_eq!((width, height), (8, 8));
        assert!(image::load_from_memory(&bytes).is_ok());

        let img16: ImageBuffer<Rgb<u16>, Vec<u16>> =
            ImageBuffer::from_pixel(24, 16, Rgb([40_000, 20_000, 10_000]));
        let mut png16 = Cursor::new(Vec::new());
        DynamicImage::ImageRgb16(img16)
            .write_to(&mut png16, ImageFormat::Png)
            .expect("encode 16-bit PNG");
        let ModelImageEncoded::Encoded {
            media_type,
            bytes,
            width,
            height,
        } = encode_model_image_v1(&png16.into_inner())
        else {
            panic!("16-bit PNG must re-encode to 8-bit");
        };
        assert_eq!(media_type.as_str(), "image/png");
        assert_eq!((width, height), (24, 16));
        assert_eq!(
            encode_model_image_v1(&bytes),
            ModelImageEncoded::SameAsSource {
                width: 24,
                height: 16,
            }
        );
    }

    #[test]
    fn oversized_12000x9000_downscales_to_2048x1536() {
        let huge = RgbImage::from_pixel(12_000, 9_000, Rgb([60, 120, 180]));
        let raw = encode_rgb_png_bytes(&huge).expect("encode 12000x9000 PNG");
        let ModelImageEncoded::Encoded {
            media_type,
            bytes,
            width,
            height,
        } = encode_model_image_v1(&raw)
        else {
            panic!("expected 12000x9000 to downscale cleanly");
        };
        assert_eq!(media_type.as_str(), "image/png");
        assert_eq!((width, height), (2048, 1536));
        assert!(u64::from(width) * u64::from(height) <= MODEL_IMAGE_V1_MAX_PIXELS);
        assert!(bytes.len() <= MODEL_IMAGE_V1_MAX_BYTES);
    }

    #[test]
    fn webp_static_and_animated_inputs_normalize_cleanly() {
        let rgb = RgbImage::from_fn(64, 48, |x, y| Rgb([(x * 3) as u8, (y * 4) as u8, 100]));
        let lossy_webp = webp::Encoder::from_rgb(rgb.as_raw(), 64, 48)
            .encode(80.0)
            .to_vec();
        let ModelImageEncoded::Encoded {
            media_type,
            width,
            height,
            ..
        } = encode_model_image_v1(&lossy_webp)
        else {
            panic!("expected lossy WebP -> JPEG");
        };
        assert_eq!(media_type.as_str(), "image/jpeg");
        assert_eq!((width, height), (64, 48));

        let lossless_webp = webp::Encoder::from_rgb(rgb.as_raw(), 64, 48)
            .encode_lossless()
            .to_vec();
        let ModelImageEncoded::Encoded { media_type, .. } = encode_model_image_v1(&lossless_webp)
        else {
            panic!("expected lossless WebP -> PNG");
        };
        assert_eq!(media_type.as_str(), "image/png");

        let rgba = RgbaImage::from_fn(40, 40, |x, _| {
            Rgba([10, 200, 30, if x < 20 { 100 } else { 255 }])
        });
        let alpha_webp = webp::Encoder::from_rgba(rgba.as_raw(), 40, 40)
            .encode_lossless()
            .to_vec();
        let ModelImageEncoded::Encoded {
            media_type,
            width,
            height,
            ..
        } = encode_model_image_v1(&alpha_webp)
        else {
            panic!("expected alpha WebP -> PNG");
        };
        assert_eq!(media_type.as_str(), "image/png");
        assert_eq!((width, height), (40, 40));

        let mut config = webp::WebPConfig::new().expect("webp config");
        config.lossless = 1;
        let mut anim_encoder = webp::AnimEncoder::new(16, 16, &config);
        let f1 = RgbaImage::from_pixel(16, 16, Rgba([220, 30, 30, 255]));
        let f2 = RgbaImage::from_pixel(16, 16, Rgba([30, 30, 220, 255]));
        anim_encoder.add_frame(webp::AnimFrame::new(
            f1.as_raw(),
            webp::PixelLayout::Rgba,
            16,
            16,
            0,
            None,
        ));
        anim_encoder.add_frame(webp::AnimFrame::new(
            f2.as_raw(),
            webp::PixelLayout::Rgba,
            16,
            16,
            100,
            None,
        ));
        let anim_webp = anim_encoder.encode().to_vec();
        let ModelImageEncoded::Encoded {
            bytes,
            width,
            height,
            ..
        } = encode_model_image_v1(&anim_webp)
        else {
            panic!("expected animated WebP first frame");
        };
        assert_eq!((width, height), (16, 16));
        let decoded = image::load_from_memory(&bytes).expect("decode").to_rgb8();
        let px = decoded.get_pixel(8, 8);
        assert!(
            px[0] > 180 && px[2] < 80,
            "expected first red frame, got {px:?}"
        );
    }

    #[test]
    fn corrupt_and_heic_avif_inputs_return_unsupported() {
        assert_eq!(encode_model_image_v1(b""), ModelImageEncoded::Unsupported);
        assert_eq!(
            encode_model_image_v1(b"not an image"),
            ModelImageEncoded::Unsupported
        );
        assert_eq!(
            encode_model_image_v1(&[0xFF, 0xD8, 0xFF, 0xE0, 0x00]),
            ModelImageEncoded::Unsupported
        );
        let heic = b"\x00\x00\x00\x18ftypheic\x00\x00\x00\x00mif1heic";
        assert_eq!(encode_model_image_v1(heic), ModelImageEncoded::Unsupported);
        let avif = b"\x00\x00\x00\x18ftypavif\x00\x00\x00\x00mif1avif";
        assert_eq!(encode_model_image_v1(avif), ModelImageEncoded::Unsupported);
    }

    #[test]
    fn webp_exif_orientation_rotates_and_strips_metadata() {
        let img = RgbImage::from_fn(40, 20, |x, _| {
            if x < 20 {
                Rgb([240, 20, 20])
            } else {
                Rgb([20, 20, 240])
            }
        });
        let simple_webp = webp::Encoder::from_rgb(img.as_raw(), 40, 20)
            .encode_lossless()
            .to_vec();
        assert_eq!(&simple_webp[12..16], b"VP8L");
        let vp8l_chunk = &simple_webp[12..];
        let mut tiff_exif: Vec<u8> = vec![
            b'I', b'I', 42, 0, 8, 0, 0, 0, 1, 0, 0x12, 0x01, 3, 0, 1, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0,
            0,
        ];
        if tiff_exif.len() % 2 == 1 {
            tiff_exif.push(0);
        }
        let w_m1 = 39u32;
        let h_m1 = 19u32;
        let vp8x_payload = [
            0x08u8,
            0,
            0,
            0,
            (w_m1 & 0xFF) as u8,
            ((w_m1 >> 8) & 0xFF) as u8,
            ((w_m1 >> 16) & 0xFF) as u8,
            (h_m1 & 0xFF) as u8,
            ((h_m1 >> 8) & 0xFF) as u8,
            ((h_m1 >> 16) & 0xFF) as u8,
        ];
        let mut body = Vec::new();
        body.extend_from_slice(b"WEBP");
        body.extend_from_slice(b"VP8X");
        body.extend_from_slice(&(vp8x_payload.len() as u32).to_le_bytes());
        body.extend_from_slice(&vp8x_payload);
        body.extend_from_slice(vp8l_chunk);
        if vp8l_chunk.len() % 2 == 1 {
            body.push(0);
        }
        body.extend_from_slice(b"EXIF");
        body.extend_from_slice(&(tiff_exif.len() as u32).to_le_bytes());
        body.extend_from_slice(&tiff_exif);
        let mut webp_with_exif = Vec::new();
        webp_with_exif.extend_from_slice(b"RIFF");
        webp_with_exif.extend_from_slice(&(body.len() as u32).to_le_bytes());
        webp_with_exif.extend_from_slice(&body);

        let ModelImageEncoded::Encoded {
            media_type,
            bytes,
            width,
            height,
        } = encode_model_image_v1(&webp_with_exif)
        else {
            panic!("expected rotated WebP output");
        };
        assert_eq!(media_type.as_str(), "image/png");
        assert_eq!((width, height), (20, 40));
        let decoded = image::load_from_memory(&bytes).expect("decode").to_rgb8();
        let top = decoded.get_pixel(10, 5);
        let bottom = decoded.get_pixel(10, 35);
        assert!(
            top[0] > 180 && top[2] < 80,
            "top should be red, got {top:?}"
        );
        assert!(
            bottom[2] > 180 && bottom[0] < 80,
            "bottom should be blue, got {bottom:?}"
        );
    }

    #[test]
    fn header_exceeding_512_mib_decode_limit_returns_unsupported_without_allocating() {
        let mut ihdr = Vec::new();
        ihdr.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        ihdr.extend_from_slice(&13u32.to_be_bytes());
        let mut chunk = Vec::new();
        chunk.extend_from_slice(b"IHDR");
        chunk.extend_from_slice(&15_000u32.to_be_bytes());
        chunk.extend_from_slice(&15_000u32.to_be_bytes());
        chunk.extend_from_slice(&[8, 6, 0, 0, 0]);
        let crc = crc32(&chunk);
        ihdr.extend_from_slice(&chunk);
        ihdr.extend_from_slice(&crc.to_be_bytes());
        assert_eq!(encode_model_image_v1(&ihdr), ModelImageEncoded::Unsupported);
    }

    fn build_webp_chunk(fourcc: &[u8; 4], payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + payload.len() + (payload.len() & 1));
        out.extend_from_slice(fourcc);
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        out.extend_from_slice(payload);
        if payload.len() & 1 == 1 {
            out.push(0);
        }
        out
    }

    fn build_anmf_chunk(x: u32, y: u32, w: u32, h: u32, frame_subchunks: &[u8]) -> Vec<u8> {
        let x2 = x / 2;
        let y2 = y / 2;
        let wm1 = w - 1;
        let hm1 = h - 1;
        let mut payload = Vec::with_capacity(16 + frame_subchunks.len());
        payload.extend_from_slice(&x2.to_le_bytes()[..3]);
        payload.extend_from_slice(&y2.to_le_bytes()[..3]);
        payload.extend_from_slice(&wm1.to_le_bytes()[..3]);
        payload.extend_from_slice(&hm1.to_le_bytes()[..3]);
        payload.extend_from_slice(&[100, 0, 0]); // duration = 100ms
        payload.push(0); // flags
        payload.extend_from_slice(frame_subchunks);
        build_webp_chunk(b"ANMF", &payload)
    }

    fn build_animated_webp(canvas_w: u32, canvas_h: u32, anmf_chunks: &[Vec<u8>]) -> Vec<u8> {
        let mut vp8x = [0u8; 10];
        vp8x[0] = 0x02; // animation flag
        vp8x[4..7].copy_from_slice(&(canvas_w - 1).to_le_bytes()[..3]);
        vp8x[7..10].copy_from_slice(&(canvas_h - 1).to_le_bytes()[..3]);
        let anim = [0u8; 6];
        let mut body = Vec::new();
        body.extend_from_slice(b"WEBP");
        body.extend_from_slice(&build_webp_chunk(b"VP8X", &vp8x));
        body.extend_from_slice(&build_webp_chunk(b"ANIM", &anim));
        for anmf in anmf_chunks {
            body.extend_from_slice(anmf);
        }
        let mut out = Vec::with_capacity(8 + body.len());
        out.extend_from_slice(b"RIFF");
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend_from_slice(&body);
        out
    }

    #[tokio::test]
    async fn animated_webp_with_corrupt_second_frame_returns_first_frame_promptly() {
        let frame0 = RgbImage::from_pixel(16, 12, Rgb([220, 30, 30]));
        let simple0 = webp::Encoder::from_rgb(frame0.as_raw(), 16, 12)
            .encode_lossless()
            .to_vec();
        let vp8l_frame0 = &simple0[12..];
        let valid_anmf = build_anmf_chunk(0, 0, 16, 12, vp8l_frame0);
        let corrupt_vp8l = build_webp_chunk(b"VP8L", &[0x2f, 0xFF, 0xFF, 0xFF, 0x00, 0xDE, 0xAD]);
        let corrupt_anmf = build_anmf_chunk(0, 0, 16, 12, &corrupt_vp8l);
        let animated = build_animated_webp(16, 12, &[valid_anmf, corrupt_anmf]);

        let encoded = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::task::spawn_blocking(move || encode_model_image_v1(&animated)),
        )
        .await
        .expect("animated WebP with corrupt frame 2 must not hang")
        .expect("blocking join");

        let ModelImageEncoded::Encoded {
            media_type,
            bytes,
            width,
            height,
        } = encoded
        else {
            panic!("expected Encoded first frame, got {encoded:?}");
        };
        assert_eq!(media_type.as_str(), "image/png");
        assert_eq!((width, height), (16, 12));
        let px = image::load_from_memory(&bytes)
            .expect("decode output")
            .to_rgb8()
            .get_pixel(8, 6)
            .0;
        assert_eq!(px, [220, 30, 30]);
    }

    #[tokio::test]
    async fn animated_webp_with_corrupt_first_frame_returns_unsupported_promptly() {
        let corrupt_vp8l = build_webp_chunk(b"VP8L", &[0x2f, 0xFF, 0xFF, 0xFF, 0x00, 0xDE, 0xAD]);
        let corrupt_anmf = build_anmf_chunk(0, 0, 16, 12, &corrupt_vp8l);
        let animated = build_animated_webp(16, 12, &[corrupt_anmf]);

        let encoded = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::task::spawn_blocking(move || encode_model_image_v1(&animated)),
        )
        .await
        .expect("animated WebP with corrupt frame 0 must not hang")
        .expect("blocking join");
        assert_eq!(encoded, ModelImageEncoded::Unsupported);
    }

    #[test]
    fn animated_webp_1x1_with_huge_anmf_count_is_refused_before_allocation() {
        let frame0 = RgbImage::from_pixel(1, 1, Rgb([10, 20, 30]));
        let simple0 = webp::Encoder::from_rgb(frame0.as_raw(), 1, 1)
            .encode_lossless()
            .to_vec();
        let anmf = build_anmf_chunk(0, 0, 1, 1, &simple0[12..]);
        let frames = vec![anmf; (crate::MAX_WEBP_ANIM_FRAMES as usize) + 64];
        let animated = build_animated_webp(1, 1, &frames);

        let err = decode_raster_image(
            &animated,
            RasterDecodeLimits {
                max_dimension_px: MODEL_IMAGE_V1_MAX_DECODE_DIMENSION_PX,
                max_alloc_bytes: MODEL_IMAGE_V1_MAX_DECODE_MEMORY_BYTES,
            },
        )
        .expect_err("excessive ANMF count must be rejected");
        assert_eq!(err, crate::RasterDecodeError::ImageTooLarge);
        assert_eq!(
            encode_model_image_v1(&animated),
            ModelImageEncoded::Unsupported
        );
    }

    #[tokio::test]
    async fn animated_gif_with_corrupt_second_frame_returns_first_frame_promptly() {
        let mut gif = Vec::new();
        {
            let mut encoder = image::codecs::gif::GifEncoder::new(&mut gif);
            let frame0 = RgbaImage::from_pixel(4, 4, Rgba([40, 180, 60, 255]));
            encoder
                .encode_frame(image::Frame::new(frame0))
                .expect("encode frame 0");
        }
        assert_eq!(gif.pop(), Some(0x3B));
        gif.extend_from_slice(&[
            0x2C, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x04, 0x00, 0x00, 0xFF, 0xFF,
        ]);

        let encoded = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::task::spawn_blocking(move || encode_model_image_v1(&gif)),
        )
        .await
        .expect("animated GIF with corrupt frame 2 must return promptly")
        .expect("blocking join");
        let ModelImageEncoded::Encoded {
            media_type,
            width,
            height,
            ..
        } = encoded
        else {
            panic!("expected Encoded GIF frame 0, got {encoded:?}");
        };
        assert_eq!(media_type.as_str(), "image/png");
        assert_eq!((width, height), (4, 4));
    }

    #[test]
    fn jpeg_13000x13000_true_peak_exceeds_512_mib_and_is_rejected_before_decode() {
        let mut header = Vec::new();
        header.extend_from_slice(&[0xFF, 0xD8]); // SOI
        header.extend_from_slice(&[
            0xFF, 0xC0, 0x00, 0x11, // SOF0, length 17
            0x08, // 8-bit
            0x32, 0xC8, // height = 13_000
            0x32, 0xC8, // width = 13_000
            0x03, // 3 components
            1, 0x11, 0, 2, 0x11, 0, 3, 0x11, 0,
        ]);
        let peak = estimate_raster_peak_decode_bytes(
            &header,
            Some((MODEL_IMAGE_V1_MAX_LONG_EDGE_PX, MODEL_IMAGE_V1_MAX_PIXELS)),
        )
        .expect("peak estimate");
        assert!(
            peak > MODEL_IMAGE_V1_MAX_DECODE_MEMORY_BYTES,
            "13000x13000 JPEG peak ({peak}) must exceed 512 MiB cap"
        );
        assert_eq!(
            encode_model_image_v1(&header),
            ModelImageEncoded::Unsupported
        );
    }

    #[tokio::test]
    async fn declared_byte_length_above_cap_skips_reading_source_bytes() {
        let limiter = HeavyComputeLimiter::default();
        let read_called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = std::sync::Arc::clone(&read_called);
        let result = encode_model_image_v1_with_limiter(
            &limiter,
            Some("image/jpeg".to_owned()),
            MODEL_IMAGE_V1_MAX_SOURCE_BYTES + 1,
            ModelImageEncodePriority::Foreground,
            Box::new(move || {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async { Ok(Vec::new()) })
            }),
        )
        .await
        .expect("oversized source returns Ok(Unsupported)");
        assert_eq!(result, ModelImageEncoded::Unsupported);
        assert!(
            !read_called.load(std::sync::atomic::Ordering::SeqCst),
            "load_bytes must not be called when declared byte_length exceeds cap"
        );
    }

    #[tokio::test]
    async fn permit_is_acquired_before_reading_source_bytes() {
        let limiter = HeavyComputeLimiter::default();
        let p_small = limiter.acquire(HeavyComputeClass::Small).await;
        let p_large = limiter.acquire(HeavyComputeClass::Large).await;

        let read_called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = std::sync::Arc::clone(&read_called);
        let png = encode_png_rgba(&RgbaImage::from_pixel(4, 4, Rgba([1, 2, 3, 255])));
        let byte_len = png.len() as u64;

        let limiter_clone = limiter.clone();
        let mut handle = tokio::spawn(async move {
            encode_model_image_v1_with_limiter(
                &limiter_clone,
                Some("image/png".to_owned()),
                byte_len,
                ModelImageEncodePriority::Foreground,
                Box::new(move || {
                    flag.store(true, std::sync::atomic::Ordering::SeqCst);
                    Box::pin(async move { Ok(png) })
                }),
            )
            .await
        });

        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(30), &mut handle)
                .await
                .is_err()
        );
        assert!(
            !read_called.load(std::sync::atomic::Ordering::SeqCst),
            "source bytes must not be loaded while queued for a HeavyComputeLimiter permit"
        );

        drop(p_small);
        let encoded = tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("completes after permit release")
            .expect("join")
            .expect("encode ok");
        assert!(read_called.load(std::sync::atomic::Ordering::SeqCst));
        assert!(matches!(encoded, ModelImageEncoded::SameAsSource { .. }));
        drop(p_large);
    }

    #[tokio::test]
    async fn cancelling_async_future_keeps_permit_until_blocking_work_finishes() {
        let limiter = HeavyComputeLimiter::default();
        let p_small = limiter.acquire(HeavyComputeClass::Small).await;

        let entered = std::sync::Arc::new(std::sync::Barrier::new(2));
        let release = std::sync::Arc::new(std::sync::Barrier::new(2));
        let entered_bg = std::sync::Arc::clone(&entered);
        let release_bg = std::sync::Arc::clone(&release);

        let permit = limiter.acquire(HeavyComputeClass::Large).await;
        assert!(permit.uses_large_slot());
        let blocking_future = tokio::spawn(async move {
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                entered_bg.wait();
                release_bg.wait();
            })
            .await
        });

        tokio::task::spawn_blocking(move || entered.wait())
            .await
            .expect("entered barrier");
        blocking_future.abort();
        let _ = blocking_future.await;

        let mut competing = tokio::spawn({
            let limiter = limiter.clone();
            async move { limiter.acquire(HeavyComputeClass::Large).await }
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(40), &mut competing)
                .await
                .is_err(),
            "permit must stay held while blocking thread is still running"
        );

        tokio::task::spawn_blocking(move || release.wait())
            .await
            .expect("release barrier");
        let acquired = tokio::time::timeout(std::time::Duration::from_secs(2), competing)
            .await
            .expect("permit released when blocking closure exits")
            .expect("join");
        assert!(acquired.uses_large_slot());
        drop(p_small);
    }

    #[test]
    fn png_same_as_source_rejects_cabx_time_private_chunks_and_trailing_bytes() {
        let clean = encode_png_rgba(&RgbaImage::from_pixel(8, 8, Rgba([10, 20, 30, 255])));
        assert_eq!(
            encode_model_image_v1(&clean),
            ModelImageEncoded::SameAsSource {
                width: 8,
                height: 8
            }
        );

        let inject_chunk = |kind: &[u8; 4], payload: &[u8]| -> Vec<u8> {
            let iend_pos = clean.len() - 12;
            let mut crc_in = Vec::with_capacity(4 + payload.len());
            crc_in.extend_from_slice(kind);
            crc_in.extend_from_slice(payload);
            let crc = crc32(&crc_in);
            let mut out = Vec::with_capacity(clean.len() + 12 + payload.len());
            out.extend_from_slice(&clean[..iend_pos]);
            out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            out.extend_from_slice(&crc_in);
            out.extend_from_slice(&crc.to_be_bytes());
            out.extend_from_slice(&clean[iend_pos..]);
            out
        };

        for (name, mutated) in [
            ("caBX (C2PA)", inject_chunk(b"caBX", b"c2pa-manifest")),
            (
                "tIME",
                inject_chunk(b"tIME", &[0x07, 0xEA, 12, 2, 10, 30, 0]),
            ),
            ("private chunk", inject_chunk(b"prIv", b"secret-private")),
            ("trailing bytes after IEND", {
                let mut v = clean.clone();
                v.extend_from_slice(b"trailing-payload");
                v
            }),
        ] {
            let encoded = encode_model_image_v1(&mutated);
            let ModelImageEncoded::Encoded { bytes, .. } = encoded else {
                panic!("PNG with {name} must NOT be SameAsSource, got {encoded:?}");
            };
            assert!(
                !bytes
                    .windows(4)
                    .any(|w| w == b"caBX" || w == b"tIME" || w == b"prIv"),
                "re-encoded PNG must strip {name}"
            );
            assert!(
                !bytes.ends_with(b"trailing-payload"),
                "re-encoded PNG must strip trailing bytes"
            );
        }
    }

    #[test]
    fn jpeg_same_as_source_rejects_post_sos_metadata_app0_thumbnail_and_trailing_bytes() {
        let clean = encode_jpeg_rgb(&RgbImage::from_pixel(16, 16, Rgb([100, 120, 140])), 85);
        assert_eq!(
            encode_model_image_v1(&clean),
            ModelImageEncoded::SameAsSource {
                width: 16,
                height: 16
            }
        );

        assert_eq!(&clean[clean.len() - 2..], &[0xFF, 0xD9]);
        let mut with_post_sos_com = clean[..clean.len() - 2].to_vec();
        with_post_sos_com
            .extend_from_slice(&[0xFF, 0xFE, 0x00, 0x08, b's', b'e', b'c', b'r', b'e', b't']);
        with_post_sos_com.extend_from_slice(&[0xFF, 0xD9]);
        let ModelImageEncoded::Encoded { bytes, .. } = encode_model_image_v1(&with_post_sos_com)
        else {
            panic!("JPEG with post-SOS COM must NOT be SameAsSource");
        };
        assert!(!bytes.windows(6).any(|w| w == b"secret"));

        let mut with_trailing = clean.clone();
        with_trailing.extend_from_slice(b"hidden-trailer");
        let ModelImageEncoded::Encoded { bytes, .. } = encode_model_image_v1(&with_trailing) else {
            panic!("JPEG with trailing bytes after EOI must NOT be SameAsSource");
        };
        assert!(!bytes.ends_with(b"hidden-trailer"));

        let mut with_app0_thumb = Vec::new();
        with_app0_thumb.extend_from_slice(&clean[..2]);
        with_app0_thumb.extend_from_slice(&[
            0xFF, 0xE0, 0x00, 0x13, // len = 19 (2 + 14 + 3)
            b'J', b'F', b'I', b'F', 0, 1, 1, 0, 0, 1, 0, 1, 1, 1, // 1x1 thumbnail
            0xAA, 0xBB, 0xCC,
        ]);
        with_app0_thumb.extend_from_slice(&clean[2..]);
        assert!(
            matches!(
                encode_model_image_v1(&with_app0_thumb),
                ModelImageEncoded::Encoded { .. }
            ),
            "JPEG with APP0 thumbnail must NOT be SameAsSource"
        );
    }
}
