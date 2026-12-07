//! Provider-neutral port for exact wire-encoded model request byte sizing.
//!
//! Context planning lives in the Runtime layer and cannot depend on Provider
//! wire mappers directly. Implementations in `model-providers` compute the
//! exact serialized HTTP JSON body length without reading media bytes, using
//! the same serializer the adapter sends with. Small non-media text/replay
//! references whose JSON escaping or replay unwrapping changes byte length are
//! resolved by the sizer through its content resolver so the byte count is
//! exact for every part kind.

use musteragent_model::ModelRoute;
use musteragent_runtime_contract::ApplicationFuture;
use thiserror::Error;

use crate::{CanonicalContentPart, CanonicalModelRequest};

/// Exact base64 character length for `raw_bytes` of binary data (`ceil(n/3) * 4`).
#[must_use]
pub const fn base64_encoded_len(raw_bytes: u64) -> u64 {
    raw_bytes.div_ceil(3).saturating_mul(4)
}

/// Shared wire-body safety budget used by `MediaBudget`, 413 recovery probing,
/// and `vision_analyze`: 95% of `effective_max_body_bytes`.
#[must_use]
pub const fn media_body_budget_cap(effective_max_body_bytes: u64) -> u64 {
    effective_max_body_bytes.saturating_mul(95) / 100
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Error)]
pub enum EncodedRequestSizeError {
    #[error("required non-media content was unavailable while sizing request")]
    ContentUnavailable,
    #[error("content part media type or modality is not supported by the route wire format")]
    UnsupportedMedia,
    #[error("request could not be mapped or serialized for wire sizing")]
    InvalidRequest,
}

/// Computes the exact wire-encoded request body byte length of a canonical
/// model request without reading referenced binary media bytes.
pub trait EncodedRequestSizer: Send + Sync {
    fn encoded_body_bytes<'a>(
        &'a self,
        request: &'a CanonicalModelRequest,
    ) -> ApplicationFuture<'a, Result<u64, EncodedRequestSizeError>>;

    /// Exact wire-encoded byte contribution of one inline binary content part
    /// (`Image`, `File`, `Audio`, or `Video`) for `route`, including base64
    /// expansion, protocol JSON wrapper, and array comma separator.
    fn encoded_part_bytes(
        &self,
        route: &ModelRoute,
        part: &CanonicalContentPart,
    ) -> Result<u64, EncodedRequestSizeError>;

    /// Creates a plan-scoped sizing session that caches resolved non-media
    /// sizing refs (reasoning replays, thought signatures, text/plain
    /// documents) so each ref is read from storage at most once per plan.
    fn new_plan_session(&self) -> Box<dyn EncodedRequestSizer>;
}

/// Deterministic fixture [`EncodedRequestSizer`] for tests that do not exercise
/// provider wire serialization or do not have a `ContentStore` wired.
#[cfg(feature = "test-support")]
#[derive(Debug, Default, Clone, Copy)]
pub struct FixtureEncodedRequestSizer;

#[cfg(feature = "test-support")]
impl FixtureEncodedRequestSizer {
    const BINARY_PART_WRAPPER_BYTES: u64 = 128;
    const BASE_ENVELOPE_BYTES: u64 = 256;

    fn json_text_len(text: &str) -> u64 {
        serde_json::to_string(text).map_or(text.len(), |encoded| encoded.len()) as u64
    }

    fn json_value_len(value: &crate::JsonValue) -> u64 {
        match value {
            crate::JsonValue::Null => 4,
            crate::JsonValue::Bool(true) => 4,
            crate::JsonValue::Bool(false) => 5,
            crate::JsonValue::Integer(number) => number.to_string().len() as u64,
            crate::JsonValue::Number(number) => number.to_string().len() as u64,
            crate::JsonValue::String(text) => Self::json_text_len(text),
            crate::JsonValue::Array(items) => items.iter().fold(2_u64, |acc, item| {
                acc.saturating_add(Self::json_value_len(item))
                    .saturating_add(1)
            }),
            crate::JsonValue::Object(entries) => entries.iter().fold(2_u64, |acc, (key, item)| {
                acc.saturating_add(Self::json_text_len(key))
                    .saturating_add(Self::json_value_len(item))
                    .saturating_add(2)
            }),
        }
    }
}

#[cfg(feature = "test-support")]
impl EncodedRequestSizer for FixtureEncodedRequestSizer {
    fn encoded_body_bytes<'a>(
        &'a self,
        request: &'a CanonicalModelRequest,
    ) -> ApplicationFuture<'a, Result<u64, EncodedRequestSizeError>> {
        let mut total = Self::BASE_ENVELOPE_BYTES;
        for instruction in &request.instructions {
            total = total.saturating_add(Self::json_text_len(instruction.as_str()));
        }
        for tool in &request.tools {
            total = total
                .saturating_add(Self::json_text_len(tool.name.as_str()))
                .saturating_add(Self::json_text_len(tool.description.as_str()))
                .saturating_add(Self::json_value_len(&tool.input_schema))
                .saturating_add(64);
        }
        for message in &request.input {
            total = total.saturating_add(32);
            for part in &message.content {
                match self.encoded_part_bytes(&request.route, part) {
                    Ok(bytes) => total = total.saturating_add(bytes),
                    Err(error) => return Box::pin(async move { Err(error) }),
                }
            }
            for call in &message.tool_calls {
                total = total
                    .saturating_add(Self::json_text_len(call.name.as_str()))
                    .saturating_add(Self::json_value_len(&call.arguments))
                    .saturating_add(64);
            }
            if let Some(reasoning) = &message.reasoning {
                total = total.saturating_add(reasoning.content_ref.byte_length);
            }
        }
        for event in &request.runtime_events {
            total = total.saturating_add(format!("{event:?}").len() as u64);
        }
        let total = total.max(1);
        Box::pin(async move { Ok(total) })
    }

    fn encoded_part_bytes(
        &self,
        _route: &ModelRoute,
        part: &CanonicalContentPart,
    ) -> Result<u64, EncodedRequestSizeError> {
        match part {
            CanonicalContentPart::Image(reference)
            | CanonicalContentPart::File(reference)
            | CanonicalContentPart::Audio(reference)
            | CanonicalContentPart::Video(reference) => {
                Ok(base64_encoded_len(reference.byte_length)
                    .saturating_add(Self::BINARY_PART_WRAPPER_BYTES))
            }
            CanonicalContentPart::Text(text) => Ok(Self::json_text_len(text.as_str())),
        }
    }

    fn new_plan_session(&self) -> Box<dyn EncodedRequestSizer> {
        Box::new(*self)
    }
}

#[cfg(test)]
mod tests {
    use super::base64_encoded_len;

    #[test]
    fn base64_encoded_len_matches_rfc_4648_padding() {
        assert_eq!(base64_encoded_len(0), 0);
        assert_eq!(base64_encoded_len(1), 4);
        assert_eq!(base64_encoded_len(2), 4);
        assert_eq!(base64_encoded_len(3), 4);
        assert_eq!(base64_encoded_len(4), 8);
        assert_eq!(base64_encoded_len(5), 8);
        assert_eq!(base64_encoded_len(6), 8);
        assert_eq!(base64_encoded_len(1_048_576), 1_398_104);
    }
}
