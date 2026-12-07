//! Deterministic, zero-binary-fixture generators for valid images and PDFs of
//! exact target byte sizes (used by MediaBudget and 413 recovery conformance
//! suites so no binary fixtures are committed to git).

use std::io::Cursor;

use image::{ImageFormat, RgbImage};

/// Generates a valid, decodable baseline JPEG of dimensions `(width, height)`
/// seeded deterministically from `seed` and padded via standard JPEG COM
/// (`0xFF 0xFE`) comment segments to at least `min_bytes` (exact when
/// `min_bytes` exceeds the encoded pixel payload).
///
/// The pixel grid uses a deterministic LCG pattern so `raster-image` decodes
/// genuine image content and produces realistic, non-trivial renditions.
#[must_use]
pub fn deterministic_jpeg_bytes(seed: u64, width: u32, height: u32, min_bytes: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
    let mut raw = vec![0_u8; (width as usize) * (height as usize) * 3];
    for (idx, chunk) in raw.chunks_exact_mut(3).enumerate() {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        chunk[0] = ((state >> 32) ^ (idx as u64).wrapping_mul(7)) as u8;
        chunk[1] = ((state >> 40) ^ (idx as u64).wrapping_mul(13)) as u8;
        chunk[2] = ((state >> 48) ^ (idx as u64)) as u8;
    }
    let img = RgbImage::from_raw(width, height, raw).expect("build deterministic RGB image");
    let mut encoded = Vec::new();
    img.write_to(&mut Cursor::new(&mut encoded), ImageFormat::Jpeg)
        .expect("encode deterministic JPEG");
    pad_jpeg_with_com_segments(&mut encoded, min_bytes, seed);
    encoded
}

/// Inserts valid JPEG COM (`0xFF 0xFE`) segments immediately before the
/// trailing EOI (`0xFF 0xD9`) marker until `bytes.len() >= target_bytes`.
fn pad_jpeg_with_com_segments(bytes: &mut Vec<u8>, target_bytes: usize, seed: u64) {
    if bytes.len() >= target_bytes {
        return;
    }
    assert!(
        bytes.len() >= 2 && bytes[bytes.len() - 2] == 0xFF && bytes[bytes.len() - 1] == 0xD9,
        "valid JPEG must terminate with EOI"
    );
    bytes.truncate(bytes.len() - 2);
    let mut remaining = target_bytes - (bytes.len() + 2);
    let fill = ((seed & 0x3F) as u8) + b'0';
    // Each COM segment has 2-byte marker (FF FE) + 2-byte big-endian length
    // (which includes the 2 length bytes), max total segment size = 65537.
    while remaining >= 4 {
        let seg_total = if remaining > 65_537 {
            let max_chunk = 65_537;
            // Avoid leaving 1..=3 un-paddable tail bytes.
            if remaining - max_chunk < 4 {
                remaining - 4
            } else {
                max_chunk
            }
        } else {
            remaining
        };
        let length_field = u16::try_from(seg_total - 2).expect("COM length fits u16");
        let payload_len = seg_total - 4;
        bytes.push(0xFF);
        bytes.push(0xFE);
        bytes.extend_from_slice(&length_field.to_be_bytes());
        bytes.resize(bytes.len() + payload_len, fill);
        remaining -= seg_total;
    }
    bytes.push(0xFF);
    bytes.push(0xD9);
}

/// Generates a minimal, structurally valid PDF 1.4 document padded with PDF
/// comment lines to exact `target_bytes` (or the minimal valid PDF size if
/// `target_bytes` is smaller).
#[must_use]
pub fn deterministic_pdf_bytes(seed: u64, target_bytes: usize) -> Vec<u8> {
    let header = format!(
        "%PDF-1.4\n% seed={seed}\n\
         1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n\
         2 0 obj << /Type /Pages /Kids [3 0 R] /Count 1 >> endobj\n\
         3 0 obj << /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] >> endobj\n"
    );
    let footer = "%%EOF\n";
    let min_len = header.len() + footer.len();
    let mut out = Vec::with_capacity(target_bytes.max(min_len));
    out.extend_from_slice(header.as_bytes());
    if target_bytes > min_len {
        let mut pad = target_bytes - min_len;
        let fill = ((seed % 26) as u8) + b'a';
        while pad > 0 {
            if pad == 1 {
                out.push(b'\n');
                pad = 0;
            } else if pad == 2 {
                out.push(b'%');
                out.push(b'\n');
                pad = 0;
            } else {
                let line_len = pad.min(1024);
                out.push(b'%');
                out.resize(out.len() + line_len - 2, fill);
                out.push(b'\n');
                pad -= line_len;
            }
        }
    }
    out.extend_from_slice(footer.as_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jpeg_generator_produces_valid_decodable_image_of_exact_size() {
        let bytes = deterministic_jpeg_bytes(42, 64, 48, 32 * 1024);
        assert_eq!(bytes.len(), 32 * 1024);
        let decoded = image::load_from_memory_with_format(&bytes, ImageFormat::Jpeg)
            .expect("decode padded JPEG");
        assert_eq!(decoded.width(), 64);
        assert_eq!(decoded.height(), 48);
    }

    #[test]
    fn pdf_generator_produces_exact_target_size() {
        let bytes = deterministic_pdf_bytes(7, 64 * 1024);
        assert_eq!(bytes.len(), 64 * 1024);
        assert!(bytes.starts_with(b"%PDF-1.4\n"));
        assert!(bytes.ends_with(b"%%EOF\n"));
    }
}
