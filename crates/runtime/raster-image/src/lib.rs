//! Shared raster image inspection, bounded decoding, resizing, and
//! `model-image@1` rendition encoding.
//!
//! Intentionally depends only on `image`, `webp`, and content contract types
//! (no PDFium, OS process, or host-specific dependencies).

#![forbid(unsafe_code)]

mod heavy_compute;
mod model_image;
mod raster;

pub use heavy_compute::{
    HEAVY_COMPUTE_LARGE_INPUT_THRESHOLD_BYTES, HeavyComputeClass, HeavyComputeLimiter,
    HeavyComputePermit, HeavyComputePriority,
};
pub use model_image::{
    MODEL_IMAGE_V1_JPEG_QUALITY, MODEL_IMAGE_V1_MAX_BYTES, MODEL_IMAGE_V1_MAX_DECODE_DIMENSION_PX,
    MODEL_IMAGE_V1_MAX_DECODE_MEMORY_BYTES, MODEL_IMAGE_V1_MAX_LONG_EDGE_PX,
    MODEL_IMAGE_V1_MAX_PIXELS, MODEL_IMAGE_V1_MAX_SOURCE_BYTES, ModelImageV1Encoder,
    encode_model_image_v1,
};
pub use raster::{
    DecodedRasterImage, MAX_GIF_PRE_FRAME_BLOCKS, MAX_WEBP_ANIM_FRAMES, RasterDecodeError,
    RasterDecodeLimits, RasterFormat, compute_downscaled_dimensions, compute_fitted_dimensions,
    decode_raster_image, decode_raster_to_rgba, detect_supported_raster_magic, encode_webp_rgba,
    estimate_raster_peak_decode_bytes, resize_rgba, sniff_image_dimensions,
};
