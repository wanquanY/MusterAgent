//! Observation-only decoders for provider reasoning-drop records.
//!
//! - Anthropic Messages / Bedrock InvokeModel: documented `input_transformations`
//!   array on `message` in `message_start` (and again on `message_delta` after a
//!   server-side model fallback), or top-level on non-streaming responses, plus
//!   presence-only tracking of the unpublished `anthropic-thinking-prefix-mismatch`
//!   response header.
//! - OpenAI Responses: defensive parser for `response.input_transformations`.
//!
//! Unknown entry types or reasons never fail normalization; they are counted
//! under `Other`.

use musteragent_runtime_model::{
    ReasoningDropKind, ReasoningDropObservation, ReasoningDropReason, ReasoningDropSource,
};
use serde_json::{Map, Value};

/// Unpublished Anthropic diagnostic response header. Presence is recorded as a
/// boolean only; its value is never parsed or depended upon.
pub(crate) const ANTHROPIC_THINKING_PREFIX_MISMATCH_HEADER: &str =
    "anthropic-thinking-prefix-mismatch";

/// Parses Anthropic's documented `input_transformations` array into counts per
/// `(type, reason)`. Returns `None` only when `value` is not a JSON array.
#[must_use]
pub(crate) fn parse_anthropic_input_transformations(
    value: &Value,
) -> Option<ReasoningDropObservation> {
    let entries = value.as_array()?;
    let mut observation = ReasoningDropObservation {
        source: Some(ReasoningDropSource::AnthropicInputTransformations),
        ..ReasoningDropObservation::default()
    };
    for entry in entries {
        let Some(object) = entry.as_object() else {
            observation.increment(ReasoningDropKind::Other, ReasoningDropReason::Other);
            continue;
        };
        let kind = match object.get("type").and_then(Value::as_str) {
            Some("thinking_dropped") => ReasoningDropKind::ThinkingDropped,
            Some("thinking_mismatch_allowed") => ReasoningDropKind::ThinkingMismatchAllowed,
            _ => ReasoningDropKind::Other,
        };
        let reason = parse_binding_reason(object.get("reason").and_then(Value::as_str));
        observation.increment(kind, reason);
    }
    Some(observation)
}

/// Defensively parses OpenAI Responses' `response.input_transformations` array.
/// Counts only entries that indicate dropped reasoning, plus unrecognized
/// entries under `Other`. Returns `None` only when `value` is not a JSON array.
#[must_use]
pub(crate) fn parse_openai_input_transformations(
    value: &Value,
) -> Option<ReasoningDropObservation> {
    let entries = value.as_array()?;
    let mut observation = ReasoningDropObservation {
        source: Some(ReasoningDropSource::OpenAiInputTransformations),
        ..ReasoningDropObservation::default()
    };
    for entry in entries {
        let Some(object) = entry.as_object() else {
            observation.increment(ReasoningDropKind::Other, ReasoningDropReason::Other);
            continue;
        };
        match classify_openai_entry(object) {
            OpenAiEntryClassification::Count(kind, reason) => observation.increment(kind, reason),
            OpenAiEntryClassification::IgnoreNonReasoning => {}
        }
    }
    Some(observation)
}

enum OpenAiEntryClassification {
    Count(ReasoningDropKind, ReasoningDropReason),
    IgnoreNonReasoning,
}

fn classify_openai_entry(object: &Map<String, Value>) -> OpenAiEntryClassification {
    let kind_str = object
        .get("type")
        .or_else(|| object.get("transformation"))
        .or_else(|| object.get("action"))
        .and_then(Value::as_str)
        .map(str::to_ascii_lowercase);
    let target_str = object
        .get("item_type")
        .or_else(|| object.get("target"))
        .or_else(|| object.get("path"))
        .and_then(Value::as_str)
        .map(str::to_ascii_lowercase);
    let reason_str = object
        .get("reason")
        .and_then(Value::as_str)
        .map(str::to_ascii_lowercase);

    let reason = parse_binding_reason(reason_str.as_deref());

    let Some(kind_raw) = kind_str.as_deref() else {
        return OpenAiEntryClassification::Count(
            ReasoningDropKind::Other,
            ReasoningDropReason::Other,
        );
    };

    if matches!(
        kind_raw,
        "thinking_mismatch_allowed" | "reasoning_mismatch_allowed"
    ) {
        return OpenAiEntryClassification::Count(
            ReasoningDropKind::ThinkingMismatchAllowed,
            reason,
        );
    }

    let mentions_reasoning = kind_raw.contains("reasoning")
        || kind_raw.contains("thinking")
        || target_str
            .as_deref()
            .is_some_and(|target| target.contains("reasoning") || target.contains("thinking"));
    let indicates_drop = kind_raw.contains("drop")
        || kind_raw.contains("omit")
        || kind_raw.contains("strip")
        || kind_raw.contains("remove")
        || kind_raw.contains("discard")
        || kind_raw.contains("filter");

    if mentions_reasoning && indicates_drop {
        return OpenAiEntryClassification::Count(ReasoningDropKind::ThinkingDropped, reason);
    }

    if !mentions_reasoning
        && (kind_raw.contains("image")
            || kind_raw.contains("audio")
            || kind_raw.contains("video")
            || kind_raw.contains("file")
            || kind_raw.contains("truncat"))
    {
        return OpenAiEntryClassification::IgnoreNonReasoning;
    }

    OpenAiEntryClassification::Count(ReasoningDropKind::Other, reason)
}

fn parse_binding_reason(value: Option<&str>) -> ReasoningDropReason {
    match value {
        Some("prefix_binding_mismatch") => ReasoningDropReason::PrefixBindingMismatch,
        Some("model_binding_mismatch") => ReasoningDropReason::ModelBindingMismatch,
        Some("organization_binding_mismatch") => ReasoningDropReason::OrganizationBindingMismatch,
        _ => ReasoningDropReason::Other,
    }
}

/// Replaces any previous `input_transformations` counts with `incoming` while
/// preserving `prefix_mismatch_header_present`.
pub(crate) fn update_observation(
    slot: &mut Option<ReasoningDropObservation>,
    incoming: ReasoningDropObservation,
) {
    let header_present = slot
        .as_ref()
        .is_some_and(|existing| existing.prefix_mismatch_header_present);
    *slot = Some(ReasoningDropObservation {
        source: incoming.source,
        counts: incoming.counts,
        prefix_mismatch_header_present: header_present || incoming.prefix_mismatch_header_present,
    });
}

/// Records only whether `anthropic-thinking-prefix-mismatch` was present on the
/// HTTP response headers; never parses its value.
pub(crate) fn record_prefix_mismatch_header(
    slot: &mut Option<ReasoningDropObservation>,
    present: bool,
) {
    if !present {
        return;
    }
    match slot {
        Some(existing) => existing.prefix_mismatch_header_present = true,
        None => {
            *slot = Some(ReasoningDropObservation {
                source: None,
                counts: Default::default(),
                prefix_mismatch_header_present: true,
            });
        }
    }
}
