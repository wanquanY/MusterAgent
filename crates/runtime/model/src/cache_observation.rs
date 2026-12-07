//! Observation-only cache and reasoning-drop telemetry types.
//!
//! These types are deliberately separate from billing [`crate::ModelUsage`] and
//! [`crate::UsageRecorded`]. They never enter `ModelEventBatch`, the Ledger,
//! `ModelCompletionCommit`, or billing Outbox payloads.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use musteragent_content_ref::Sha256;

/// Closed identifier of the usage decoder that produced a [`CacheObservation`].
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum UsageDecoderKey {
    AnthropicMessages,
    BedrockInvokeModel,
    BedrockConverse,
    OpenAiResponses,
    OpenAiChat,
    GoogleGenerateContent,
    GoogleInteractions,
    DeepSeekChat,
    QwenChat,
    KimiChat,
    GlmChat,
    MiniMaxChat,
    ArkMessages,
    ArkBatch,
}

impl UsageDecoderKey {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AnthropicMessages => "anthropic.messages@1",
            Self::BedrockInvokeModel => "aws-bedrock.invoke-model@1",
            Self::BedrockConverse => "aws-bedrock.converse@1",
            Self::OpenAiResponses => "openai.responses@1",
            Self::OpenAiChat => "openai.chat@1",
            Self::GoogleGenerateContent => "google.generate-content@1",
            Self::GoogleInteractions => "google.interactions@1",
            Self::DeepSeekChat => "deepseek.chat@1",
            Self::QwenChat => "qwen.chat@1",
            Self::KimiChat => "kimi.chat@1",
            Self::GlmChat => "glm.chat@1",
            Self::MiniMaxChat => "minimax.chat@1",
            Self::ArkMessages => "ark.messages@1",
            Self::ArkBatch => "ark.batch@1",
        }
    }

    #[must_use]
    pub fn from_safe_key(value: &str) -> Option<Self> {
        [
            Self::AnthropicMessages,
            Self::BedrockInvokeModel,
            Self::BedrockConverse,
            Self::OpenAiResponses,
            Self::OpenAiChat,
            Self::GoogleGenerateContent,
            Self::GoogleInteractions,
            Self::DeepSeekChat,
            Self::QwenChat,
            Self::KimiChat,
            Self::GlmChat,
            Self::MiniMaxChat,
            Self::ArkMessages,
            Self::ArkBatch,
        ]
        .into_iter()
        .find(|key| key.as_str() == value)
    }
}

/// Observation-only cache accounting for one physical model call.
///
/// Separate from [`crate::ModelUsage`]: `None` means the protocol does not
/// report the counter (or the reported value is known untrusted, such as
/// Ark Messages' constant-zero `cache_creation_input_tokens`) and must never
/// be coerced to `0`.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct CacheObservation {
    /// Total input tokens processed by the model (including cached tokens).
    pub input_total: u64,
    /// Tokens read from provider prefix cache, or `None` when not reported.
    pub cache_read: Option<u64>,
    /// Tokens written to provider prefix cache, or `None` when not reported / untrusted.
    pub cache_write: Option<u64>,
    /// Closed decoder identity that produced this observation.
    pub reported_by: UsageDecoderKey,
    /// `true` when the dialect was inferred from disjoint wire usage fields
    /// rather than an explicit signed route capability or exact `ApiFormat`.
    pub inferred: bool,
}

/// Which provider protocol channel produced a [`ReasoningDropObservation`].
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum ReasoningDropSource {
    AnthropicInputTransformations,
    OpenAiInputTransformations,
}

impl ReasoningDropSource {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AnthropicInputTransformations => "anthropic.input_transformations",
            Self::OpenAiInputTransformations => "openai.input_transformations",
        }
    }
}

/// Closed entry `type` reported inside `input_transformations`.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum ReasoningDropKind {
    /// Provider dropped one or more replayed thinking/reasoning blocks.
    ThinkingDropped,
    /// Record-only mode: provider detected a thinking-binding mismatch but did
    /// not drop the block (accounts where enforcement is off).
    ThinkingMismatchAllowed,
    /// Unrecognized `type` value; never fails normalization.
    Other,
}

impl ReasoningDropKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ThinkingDropped => "thinking_dropped",
            Self::ThinkingMismatchAllowed => "thinking_mismatch_allowed",
            Self::Other => "other",
        }
    }
}

/// Closed entry `reason` reported inside `input_transformations`.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum ReasoningDropReason {
    PrefixBindingMismatch,
    ModelBindingMismatch,
    OrganizationBindingMismatch,
    Other,
}

impl ReasoningDropReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PrefixBindingMismatch => "prefix_binding_mismatch",
            Self::ModelBindingMismatch => "model_binding_mismatch",
            Self::OrganizationBindingMismatch => "organization_binding_mismatch",
            Self::Other => "other",
        }
    }
}

/// Per-call reasoning-drop and mismatch-binding counts from `input_transformations`.
#[derive(Debug, Clone, Eq, PartialEq, Default)]
pub struct ReasoningDropObservation {
    pub source: Option<ReasoningDropSource>,
    /// Counts grouped by `(type, reason)`. Empty when `input_transformations`
    /// is absent or `[]`.
    pub counts: BTreeMap<(ReasoningDropKind, ReasoningDropReason), u32>,
    /// Presence-only boolean for Anthropic's unpublished
    /// `anthropic-thinking-prefix-mismatch` response header. Never parsed or
    /// depended upon for control flow.
    pub prefix_mismatch_header_present: bool,
}

impl ReasoningDropObservation {
    /// Increments the count for `(kind, reason)` with saturating arithmetic.
    pub fn increment(&mut self, kind: ReasoningDropKind, reason: ReasoningDropReason) {
        let entry = self.counts.entry((kind, reason)).or_insert(0);
        *entry = entry.saturating_add(1);
    }

    /// Count for one exact `(kind, reason)` pair.
    #[must_use]
    pub fn count(&self, kind: ReasoningDropKind, reason: ReasoningDropReason) -> u32 {
        self.counts.get(&(kind, reason)).copied().unwrap_or(0)
    }

    /// Total transformation entries recorded across all `(kind, reason)` pairs.
    #[must_use]
    pub fn total_entries(&self) -> u32 {
        self.counts
            .values()
            .copied()
            .fold(0_u32, u32::saturating_add)
    }

    /// Total entries where thinking/reasoning was actually dropped.
    #[must_use]
    pub fn dropped_count(&self) -> u32 {
        self.counts
            .iter()
            .filter(|((kind, _), _)| *kind == ReasoningDropKind::ThinkingDropped)
            .map(|(_, count)| *count)
            .fold(0_u32, u32::saturating_add)
    }

    /// True when no entries were recorded and the mismatch header was absent.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.counts.is_empty() && !self.prefix_mismatch_header_present
    }
}

/// Wire-byte segment hashes captured in a single pass while `NativeWireBody`
/// serializes the exact request body sent to the provider (with sliding history
/// `cache_control` / `cachePoint` markers excluded from history hashes).
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct WireSegmentHashes {
    /// SHA-256 of the serialized wire tools segment (empty digest when absent).
    pub tools: Sha256,
    /// SHA-256 of the serialized wire system segment (empty digest when absent).
    pub system: Sha256,
    /// Running SHA-256 chain after each history item in wire order. `history[i]`
    /// covers items `0..=i`, so a later call extends this call's wire history
    /// iff `next.history.get(prev.history.len() - 1) == prev.history.last()`.
    pub history: Vec<Sha256>,
}

impl WireSegmentHashes {
    /// Whether every wire history item of `previous` is reproduced byte-for-byte
    /// in place at the start of `self`.
    #[must_use]
    pub fn extends(&self, previous: &Self) -> bool {
        match previous.history.len().checked_sub(1) {
            None => true,
            Some(last) => self.history.get(last) == previous.history.last(),
        }
    }

    /// Number of leading wire history items shared with `previous`.
    #[must_use]
    pub fn shared_history(&self, previous: &Self) -> usize {
        self.history
            .iter()
            .zip(&previous.history)
            .take_while(|(left, right)| left == right)
            .count()
    }
}

/// Complete side-channel observation captured for one physical model call.
#[derive(Debug, Default, Clone, Eq, PartialEq)]
pub struct ModelCallObservation {
    pub wire_segments: Option<WireSegmentHashes>,
    pub cache_observation: Option<CacheObservation>,
    pub reasoning_dropped: Option<ReasoningDropObservation>,
}

/// Shared set-once side-channel handle owned by one [`crate::ModelExecution`].
///
/// Each observation field may be set at most once per physical invocation; a
/// second set logs an invariant violation and preserves the original value
/// without panicking.
#[derive(Debug, Default, Clone)]
pub struct ModelCallObservationHandle {
    inner: Arc<Mutex<ModelCallObservation>>,
}

impl ModelCallObservationHandle {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records the wire-byte [`WireSegmentHashes`] for this call. Returns `true`
    /// on the first write; a second write logs an invariant violation and
    /// returns `false` while keeping the first value.
    pub fn record_wire_segments(&self, segments: WireSegmentHashes) -> bool {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.wire_segments.is_some() {
            tracing::error!(
                observation.field = "wire_segments",
                "ModelCallObservationHandle::record_wire_segments called more than once for one physical invocation"
            );
            return false;
        }
        guard.wire_segments = Some(segments);
        true
    }

    /// Records the final [`CacheObservation`] for this call. Returns `true` on
    /// the first write; a second write logs an invariant violation and returns
    /// `false` while keeping the first value.
    pub fn record_cache_observation(&self, observation: CacheObservation) -> bool {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.cache_observation.is_some() {
            tracing::error!(
                observation.field = "cache_observation",
                "ModelCallObservationHandle::record_cache_observation called more than once for one physical invocation"
            );
            return false;
        }
        guard.cache_observation = Some(observation);
        true
    }

    /// Records the final [`ReasoningDropObservation`] for this call. Returns
    /// `true` on the first write; a second write logs an invariant violation
    /// and returns `false` while keeping the first value.
    pub fn record_reasoning_dropped(&self, observation: ReasoningDropObservation) -> bool {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.reasoning_dropped.is_some() {
            tracing::error!(
                observation.field = "reasoning_dropped",
                "ModelCallObservationHandle::record_reasoning_dropped called more than once for one physical invocation"
            );
            return false;
        }
        guard.reasoning_dropped = Some(observation);
        true
    }

    /// Returns a cloned snapshot of every observation recorded so far.
    #[must_use]
    pub fn snapshot(&self) -> ModelCallObservation {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoder_keys_round_trip_closed_vocabulary() {
        for key in [
            UsageDecoderKey::AnthropicMessages,
            UsageDecoderKey::BedrockInvokeModel,
            UsageDecoderKey::BedrockConverse,
            UsageDecoderKey::OpenAiResponses,
            UsageDecoderKey::OpenAiChat,
            UsageDecoderKey::GoogleGenerateContent,
            UsageDecoderKey::GoogleInteractions,
            UsageDecoderKey::DeepSeekChat,
            UsageDecoderKey::QwenChat,
            UsageDecoderKey::KimiChat,
            UsageDecoderKey::GlmChat,
            UsageDecoderKey::MiniMaxChat,
            UsageDecoderKey::ArkMessages,
            UsageDecoderKey::ArkBatch,
        ] {
            assert_eq!(UsageDecoderKey::from_safe_key(key.as_str()), Some(key));
        }
        assert_eq!(UsageDecoderKey::from_safe_key("unknown@1"), None);
    }

    #[test]
    fn observation_handle_enforces_set_once_without_panicking() {
        let handle = ModelCallObservationHandle::new();
        let first = CacheObservation {
            input_total: 100,
            cache_read: Some(80),
            cache_write: None,
            reported_by: UsageDecoderKey::DeepSeekChat,
            inferred: false,
        };
        let second = CacheObservation {
            input_total: 200,
            cache_read: Some(0),
            cache_write: Some(10),
            reported_by: UsageDecoderKey::OpenAiChat,
            inferred: true,
        };
        assert!(handle.record_cache_observation(first));
        assert!(!handle.record_cache_observation(second));
        assert_eq!(handle.snapshot().cache_observation, Some(first));

        let mut drop_first = ReasoningDropObservation {
            source: Some(ReasoningDropSource::AnthropicInputTransformations),
            counts: BTreeMap::new(),
            prefix_mismatch_header_present: true,
        };
        drop_first.increment(
            ReasoningDropKind::ThinkingDropped,
            ReasoningDropReason::OrganizationBindingMismatch,
        );
        let drop_second = ReasoningDropObservation::default();
        assert!(handle.record_reasoning_dropped(drop_first.clone()));
        assert!(!handle.record_reasoning_dropped(drop_second));
        assert_eq!(handle.snapshot().reasoning_dropped, Some(drop_first));

        let wire_first = WireSegmentHashes {
            tools: Sha256::digest(b"tools-1"),
            system: Sha256::digest(b"system-1"),
            history: vec![Sha256::digest(b"item-0")],
        };
        let wire_second = WireSegmentHashes {
            tools: Sha256::digest(b"tools-2"),
            system: Sha256::digest(b"system-2"),
            history: vec![Sha256::digest(b"item-0"), Sha256::digest(b"item-1")],
        };
        assert!(handle.record_wire_segments(wire_first.clone()));
        assert!(!handle.record_wire_segments(wire_second.clone()));
        assert_eq!(handle.snapshot().wire_segments, Some(wire_first.clone()));
        assert!(wire_second.extends(&wire_first));
        assert!(!wire_first.extends(&wire_second));
    }
}
