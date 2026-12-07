//! Serializer-owned byte boundaries for lossless transport. The Provider
//! mapper remains the only semantic owner; transport receives opaque bytes.

use bytes::Bytes;
use std::ops::Range;

use musteragent_model::ApiFormat;
use musteragent_runtime_model::WireSegmentHashes;
use serde_json::Value;

mod segments;
use segments::{WireSegmentAccumulator, WireSegmentLayout};

pub const WIRE_BLOCK_LAYOUT_VERSION: u32 = 1;
pub const MAX_WIRE_BLOCK_BYTES: usize = 64 * 1024;
const MAX_SEMANTIC_BLOCKS: usize = 2048;

/// Exactly the native serde_json request, with ordered, gap-free byte ranges.
/// Debug intentionally reveals neither the request nor content hashes.
pub struct NativeWireBody {
    private_framing_allowed: bool,
    bytes: Bytes,
    blocks: Vec<Range<usize>>,
    wire_segments: Option<WireSegmentHashes>,
}

struct WireBodyWriter {
    bytes: Vec<u8>,
    blocks: Vec<Range<usize>>,
    layout_overflow: bool,
}

impl std::fmt::Debug for NativeWireBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeWireBody")
            .field("byte_length", &self.bytes.len())
            .field("blocks", &self.blocks.len())
            .finish_non_exhaustive()
    }
}

impl NativeWireBody {
    pub fn serialize(value: &Value) -> Result<Self, serde_json::Error> {
        Self::serialize_with_capacity(value, 0)
    }

    pub(crate) fn serialize_with_capacity(
        value: &Value,
        capacity: usize,
    ) -> Result<Self, serde_json::Error> {
        Self::serialize_inner(value, capacity, None)
    }

    /// Serializes `value` once and computes [`WireSegmentHashes`] over the
    /// exact sent bytes for formats with a wire prefix layout.
    pub fn serialize_for_format(
        format: ApiFormat,
        value: &Value,
        capacity: usize,
    ) -> Result<Self, serde_json::Error> {
        Self::serialize_inner(value, capacity, WireSegmentLayout::for_format(format))
    }

    fn serialize_inner(
        value: &Value,
        capacity: usize,
        layout: Option<WireSegmentLayout>,
    ) -> Result<Self, serde_json::Error> {
        let mut result = WireBodyWriter {
            bytes: Vec::with_capacity(capacity),
            blocks: Vec::new(),
            layout_overflow: false,
        };
        let mut accumulator = layout.map(WireSegmentAccumulator::new);
        match value {
            Value::Object(fields) => {
                result.literal(b"{");
                for (index, (key, value)) in fields.iter().enumerate() {
                    // Keep punctuation apart from history items so appending
                    // an item never changes the preceding item's bytes.
                    if index != 0 {
                        result.literal(b",");
                    }
                    result.value(&Value::String(key.clone()))?;
                    result.literal(b":");
                    if let Some(acc) = accumulator.as_mut() {
                        acc.serialize_field(&mut result, key, value)?;
                    } else {
                        result.serialize_top_level_value(value)?;
                    }
                }
                result.literal(b"}");
            }
            _ => result.value(value)?,
        }
        if result.layout_overflow {
            // Too many tiny JSON items only change transport partitioning.
            // Keep metadata bounded and preserve every native byte.
            result.blocks = (0..result.bytes.len())
                .step_by(MAX_WIRE_BLOCK_BYTES)
                .map(|start| start..(start + MAX_WIRE_BLOCK_BYTES).min(result.bytes.len()))
                .collect();
        }
        Ok(Self {
            private_framing_allowed: true,
            bytes: result.bytes.into(),
            blocks: result.blocks,
            wire_segments: accumulator.map(WireSegmentAccumulator::finish),
        })
    }

    /// Wire-byte segment hashes captured during [`Self::serialize_for_format`].
    #[must_use]
    pub const fn wire_segments(&self) -> Option<&WireSegmentHashes> {
        self.wire_segments.as_ref()
    }

    /// Resource policy for optional framing; native body and authority remain intact.
    pub const fn allows_private_framing(&self) -> bool {
        self.private_framing_allowed
    }

    pub(crate) fn decline_private_framing(&mut self) {
        self.private_framing_allowed = false;
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn blocks(&self) -> &[Range<usize>] {
        &self.blocks
    }

    pub fn into_bytes(self) -> Bytes {
        self.bytes
    }

    pub(crate) fn shared_bytes(&self) -> Bytes {
        self.bytes.clone()
    }
}

impl WireBodyWriter {
    fn serialize_top_level_value(&mut self, value: &Value) -> Result<(), serde_json::Error> {
        match value {
            Value::Array(items) => {
                self.literal(b"[");
                for (index, item) in items.iter().enumerate() {
                    if index != 0 {
                        self.literal(b",");
                    }
                    self.value(item)?;
                }
                self.literal(b"]");
                Ok(())
            }
            _ => self.value(value),
        }
    }

    fn literal(&mut self, bytes: &[u8]) {
        let start = self.bytes.len();
        self.bytes.extend_from_slice(bytes);
        self.record(start);
    }

    fn value(&mut self, value: &Value) -> Result<(), serde_json::Error> {
        let start = self.bytes.len();
        serde_json::to_writer(&mut self.bytes, value)?;
        self.record(start);
        Ok(())
    }

    fn record(&mut self, start: usize) {
        if self.layout_overflow {
            return;
        }
        let end = self.bytes.len();
        for offset in (start..end).step_by(MAX_WIRE_BLOCK_BYTES) {
            if self.blocks.len() >= MAX_SEMANTIC_BLOCKS {
                self.blocks.clear();
                self.layout_overflow = true;
                return;
            }
            self.blocks
                .push(offset..offset.saturating_add(MAX_WIRE_BLOCK_BYTES).min(end));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::collections::HashSet;

    fn assert_exact(value: Value) -> NativeWireBody {
        let body = NativeWireBody::serialize(&value).expect("serialize");
        assert_eq!(
            body.as_bytes(),
            serde_json::to_vec(&value).expect("original serializer")
        );
        let mut next = 0;
        for range in body.blocks() {
            assert_eq!(range.start, next, "no gaps or overlap");
            assert!(range.end > range.start && range.len() <= MAX_WIRE_BLOCK_BYTES);
            next = range.end;
        }
        assert_eq!(next, body.as_bytes().len(), "complete body coverage");
        body
    }

    #[test]
    fn native_bytes_match_for_scalars_nested_data_unicode_and_boundaries() {
        for value in [
            Value::Null,
            json!(true),
            json!(42),
            json!(-0.0),
            json!(1e30),
            json!("引号\"\n\\🎉\u{0000}"),
            json!([]),
            json!({}),
            json!({"input":[{"role":"user","content":"问题"}],"tools":[{"name":"x","schema":{"type":"object"}}],"stream":true}),
            json!({"messages":[{"content":"正文".repeat(70_000)}],"system":[{"text":"system"}]}),
        ] {
            assert_exact(value);
        }
    }

    #[test]
    fn appending_and_reordering_preserve_unchanged_large_item_blocks() {
        let first = json!({"role":"tool","content":"a".repeat(145_818)});
        let second = json!({"role":"assistant","content":"b".repeat(70_000)});
        let before = assert_exact(json!({"input":[first,second],"model":"test"}));
        let after = assert_exact(
            json!({"input":[second,first,{"role":"user","content":"继续"}],"model":"test"}),
        );
        let known: HashSet<&[u8]> = before
            .blocks()
            .iter()
            .map(|r| &before.as_bytes()[r.clone()])
            .collect();
        let reused: usize = after
            .blocks()
            .iter()
            .filter_map(|r| {
                known
                    .contains(&after.as_bytes()[r.clone()])
                    .then_some(r.len())
            })
            .sum();
        assert!(reused * 100 / after.as_bytes().len() >= 99);
    }

    #[test]
    fn many_tiny_items_fall_back_to_bounded_ranges_without_dropping_input() {
        let body = assert_exact(json!({"input": vec!["x"; 100_000]}));
        assert!(body.blocks().len() < 10);
        assert!(body.as_bytes().len() > 300_000);
    }

    #[test]
    fn duplicate_items_keep_all_original_positions() {
        let body = assert_exact(json!({"messages":[{"text":"same"},{"text":"same"}]}));
        let reconstructed: Vec<u8> = body
            .blocks()
            .iter()
            .flat_map(|r| body.as_bytes()[r.clone()].iter().copied())
            .collect();
        assert_eq!(reconstructed, body.as_bytes());
        assert!(!format!("{body:?}").contains("same"));
    }

    #[test]
    fn serialize_for_format_strips_sliding_cache_markers_without_altering_sent_bytes() {
        // Anthropic: sliding `cache_control` on history blocks must not change history hash
        // and sent bytes must equal serde_json::to_vec byte-for-byte.
        let without_marker = json!({
            "model": "claude-sonnet-5-5",
            "system": [{"type": "text", "text": "sys", "cache_control": {"type": "ephemeral", "ttl": "1h"}}],
            "tools": [{"name": "lookup", "input_schema": {"type": "object"}}],
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "hello"}]},
                {"role": "assistant", "content": [{"type": "text", "text": "world"}]}
            ]
        });
        let with_marker = json!({
            "model": "claude-sonnet-5-5",
            "system": [{"type": "text", "text": "sys", "cache_control": {"type": "ephemeral", "ttl": "1h"}}],
            "tools": [{"name": "lookup", "input_schema": {"type": "object"}}],
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "hello", "cache_control": {"type": "ephemeral"}}]},
                {"role": "assistant", "content": [{"type": "text", "text": "world", "cache_control": {"type": "ephemeral"}}]}
            ]
        });
        let plain =
            NativeWireBody::serialize_for_format(ApiFormat::AnthropicMessages, &without_marker, 0)
                .expect("plain");
        let marked =
            NativeWireBody::serialize_for_format(ApiFormat::AnthropicMessages, &with_marker, 0)
                .expect("marked");
        assert_eq!(
            plain.as_bytes(),
            serde_json::to_vec(&without_marker).expect("ref")
        );
        assert_eq!(
            marked.as_bytes(),
            serde_json::to_vec(&with_marker).expect("ref")
        );
        assert_ne!(plain.as_bytes(), marked.as_bytes());
        assert_eq!(plain.wire_segments(), marked.wire_segments());

        // Bedrock Converse: sliding `cachePoint` blocks inside history content.
        let br_plain_val = json!({
            "system": [{"text": "sys"}, {"cachePoint": {"type": "default"}}],
            "toolConfig": {"tools": [{"toolSpec": {"name": "lookup"}}]},
            "messages": [
                {"role": "user", "content": [{"text": "hello"}]},
                {"role": "assistant", "content": [{"text": "world"}]}
            ]
        });
        let br_marked_val = json!({
            "system": [{"text": "sys"}, {"cachePoint": {"type": "default"}}],
            "toolConfig": {"tools": [{"toolSpec": {"name": "lookup"}}]},
            "messages": [
                {"role": "user", "content": [{"text": "hello"}, {"cachePoint": {"type": "default"}}]},
                {"role": "assistant", "content": [{"text": "world"}, {"cachePoint": {"type": "default"}}]}
            ]
        });
        let br_plain =
            NativeWireBody::serialize_for_format(ApiFormat::BedrockConverse, &br_plain_val, 0)
                .expect("br plain");
        let br_marked =
            NativeWireBody::serialize_for_format(ApiFormat::BedrockConverse, &br_marked_val, 0)
                .expect("br marked");
        assert_eq!(
            br_plain.as_bytes(),
            serde_json::to_vec(&br_plain_val).expect("ref")
        );
        assert_eq!(
            br_marked.as_bytes(),
            serde_json::to_vec(&br_marked_val).expect("ref")
        );
        assert_eq!(br_plain.wire_segments(), br_marked.wire_segments());
    }

    #[test]
    fn wire_segment_hashing_cost_measurement_100kb_and_1mb() {
        use std::time::Instant;
        fn sample_body(target_bytes: usize) -> Value {
            let chunk = "x".repeat(4_000);
            let count = (target_bytes / 4_040).max(4);
            let mut messages = Vec::with_capacity(count);
            for i in 0..count {
                let role = if i % 2 == 0 { "user" } else { "assistant" };
                let mut block = json!({"type": "text", "text": chunk});
                if i + 2 == count || i + 1 == count {
                    block["cache_control"] = json!({"type": "ephemeral"});
                }
                messages.push(json!({"role": role, "content": [block]}));
            }
            json!({
                "model": "claude-sonnet-5-5",
                "system": [{"type": "text", "text": "You are a helpful assistant."}],
                "tools": [{"name": "lookup", "description": "Look up facts", "input_schema": {"type": "object"}}],
                "messages": messages,
                "max_tokens": 4096,
                "stream": true
            })
        }

        for (label, target) in [("100KB", 100 * 1024), ("1MB", 1024 * 1024)] {
            let body = sample_body(target);
            let baseline_body = NativeWireBody::serialize_with_capacity(&body, 0).expect("base");
            let actual_bytes = baseline_body.as_bytes().len();
            let iters = if target <= 100 * 1024 { 200 } else { 40 };
            for _ in 0..5 {
                let _ = NativeWireBody::serialize_with_capacity(&body, actual_bytes).expect("w");
                let _ = NativeWireBody::serialize_for_format(
                    ApiFormat::AnthropicMessages,
                    &body,
                    actual_bytes,
                )
                .expect("w");
            }
            let t0 = Instant::now();
            for _ in 0..iters {
                let b = NativeWireBody::serialize_with_capacity(&body, actual_bytes).expect("base");
                std::hint::black_box(b.as_bytes().len());
            }
            let plain_ns = t0.elapsed().as_nanos() as f64 / f64::from(iters);

            let t1 = Instant::now();
            for _ in 0..iters {
                let b = NativeWireBody::serialize_for_format(
                    ApiFormat::AnthropicMessages,
                    &body,
                    actual_bytes,
                )
                .expect("hashed");
                std::hint::black_box(b.wire_segments().map(|s| s.history.len()));
            }
            let hashed_ns = t1.elapsed().as_nanos() as f64 / f64::from(iters);
            let delta_ms = (hashed_ns - plain_ns) / 1_000_000.0;
            eprintln!(
                "[wire_hash_bench] {label} ({actual_bytes} B): plain={:.3} ms, hashed={:.3} ms, delta={:.4} ms ({:.4} ms / 100KB)",
                plain_ns / 1_000_000.0,
                hashed_ns / 1_000_000.0,
                delta_ms,
                delta_ms * (102_400.0 / actual_bytes as f64),
            );
        }
    }
}
