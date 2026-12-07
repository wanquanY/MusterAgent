//! Record-only request segment hashing for provider prefix-cache diagnosis.
//!
//! This module hashes the segments of an already planned
//! [`CanonicalModelRequest`] and classifies why a provider prefix cache could
//! not be reused relative to the previous main call. It never changes the
//! request, its layout, or any Snapshot bytes.
use std::fmt::{self, Debug, Write as _};

use musteragent_content_ref::Sha256;
use musteragent_runtime_model::{
    CacheObservation, CanonicalMessage, CanonicalModelRequest, WireSegmentHashes,
};
use sha2::Digest as _;

/// Identity of the segment scheme below.
pub const REQUEST_SEGMENT_SCHEME: &str = "musteragent.context-segments@1";

/// Segment hashes of one main model request, in provider prefix order.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RequestSegmentHashes {
    /// Route identity: a different route never shares a provider cache.
    pub route: Sha256,
    /// Segment 1: tool definitions, in request order.
    pub tools: Sha256,
    /// Segment 2: system instructions.
    pub system: Sha256,
    /// Segment 3: context baseline (empty when the request has none).
    pub baseline: Sha256,
    /// Segment 4: running hash after each input message. `history[i]` covers
    /// messages `0..=i`, so a later call extends this call's history exactly
    /// when its own running hash at `history.len() - 1` equals the last entry.
    pub history: Vec<Sha256>,
    /// Segment 5: runtime events appended after history. Recorded, never
    /// compared: the tail is expected to change on every call.
    pub tail: Sha256,
    /// Optional wire-byte segment hashes over the exact bytes serialized by
    /// `NativeWireBody` (with sliding history cache markers excluded). When
    /// present on both consecutive calls, prefix comparison checks the wire
    /// chain as well as the canonical segments.
    pub wire: Option<WireSegmentHashes>,
}

/// Why the provider prefix cache can (not) be reused, relative to the previous
/// main call of the same session. Ordered by provider prefix position: the
/// first segment that differs decides.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum CacheMissReason {
    FirstCall,
    RouteChanged,
    ToolsChanged,
    SystemChanged,
    BaselineChanged,
    /// A message that the previous call sent was changed or removed.
    HistoryRewritten,
    /// Prefix is structurally reusable but the provider reported no cache
    /// read (TTL expiry or eviction). Only [`refine_with_usage`] produces it.
    TtlOrEviction,
    /// The previous request is an exact prefix of this one.
    PrefixStable,
}

impl CacheMissReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FirstCall => "first_call",
            Self::RouteChanged => "route_changed",
            Self::ToolsChanged => "tools_changed",
            Self::SystemChanged => "system_changed",
            Self::BaselineChanged => "baseline_changed",
            Self::HistoryRewritten => "history_rewritten",
            Self::TtlOrEviction => "ttl_or_eviction",
            Self::PrefixStable => "prefix_stable",
        }
    }
}

/// Streams `Debug` output into a SHA-256 without materializing it.
struct DigestWriter(sha2::Sha256);

impl fmt::Write for DigestWriter {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.0.update(value.as_bytes());
        Ok(())
    }
}

fn digest_debug(value: &impl Debug) -> Sha256 {
    let mut writer = DigestWriter(sha2::Sha256::new());
    write!(writer, "{value:?}").expect("digest writer is infallible");
    Sha256::from_bytes(writer.0.finalize()).expect("sha256 output length")
}

fn chain(previous: Option<&Sha256>, message: &CanonicalMessage) -> Sha256 {
    let mut hasher = sha2::Sha256::new();
    if let Some(previous) = previous {
        hasher.update(previous.into_bytes());
    }
    hasher.update(digest_debug(message).into_bytes());
    Sha256::from_bytes(hasher.finalize()).expect("sha256 output length")
}

impl RequestSegmentHashes {
    #[must_use]
    pub fn of(request: &CanonicalModelRequest) -> Self {
        Self::from_parts(
            &(
                request.route.route_ref.as_str(),
                &request.route.resolved_model_key,
                request.route.api_format,
            ),
            &request.tools,
            &request.instructions,
            &request.input,
            &request.runtime_events,
        )
    }

    pub(crate) fn from_parts(
        route: &impl Debug,
        tools: &impl Debug,
        system: &impl Debug,
        input: &[CanonicalMessage],
        tail: &impl Debug,
    ) -> Self {
        Self::from_segments(route, tools, system, &[], input, tail)
    }

    /// Hashes explicit segments. An empty baseline hashes as `()` and a
    /// one-message baseline as that message.
    pub(crate) fn from_segments(
        route: &impl Debug,
        tools: &impl Debug,
        system: &impl Debug,
        baseline: &[CanonicalMessage],
        input: &[CanonicalMessage],
        tail: &impl Debug,
    ) -> Self {
        let baseline = match baseline {
            [] => digest_debug(&()),
            [only] => digest_debug(only),
            several => digest_debug(&several),
        };
        let mut history = Vec::with_capacity(input.len());
        for message in input {
            let next = chain(history.last(), message);
            history.push(next);
        }
        Self {
            route: digest_debug(route),
            tools: digest_debug(tools),
            system: digest_debug(system),
            baseline,
            history,
            tail: digest_debug(tail),
            wire: None,
        }
    }

    /// Attaches wire-byte segment hashes captured while serializing the exact
    /// outbound request body.
    #[must_use]
    pub fn with_wire(mut self, wire: WireSegmentHashes) -> Self {
        self.wire = Some(wire);
        self
    }

    /// Structural reason relative to `previous`, the last main call of the
    /// same session (`None` for its first call).
    #[must_use]
    pub fn miss_reason(&self, previous: Option<&Self>) -> CacheMissReason {
        let Some(previous) = previous else {
            return CacheMissReason::FirstCall;
        };
        let wire_pair = self.wire.as_ref().zip(previous.wire.as_ref());
        if self.route != previous.route {
            CacheMissReason::RouteChanged
        } else if self.tools != previous.tools
            || wire_pair.is_some_and(|(cur, prev)| cur.tools != prev.tools)
        {
            CacheMissReason::ToolsChanged
        } else if self.system != previous.system
            || wire_pair.is_some_and(|(cur, prev)| cur.system != prev.system)
        {
            CacheMissReason::SystemChanged
        } else if self.baseline != previous.baseline {
            CacheMissReason::BaselineChanged
        } else if self.extends(previous) {
            CacheMissReason::PrefixStable
        } else {
            CacheMissReason::HistoryRewritten
        }
    }

    /// Whether every message of `previous` is reproduced, in place, here.
    /// When wire hashes are present on both calls, the wire history chain must
    /// also extend byte-for-byte.
    #[must_use]
    pub fn extends(&self, previous: &Self) -> bool {
        let canonical_extends = match previous.history.len().checked_sub(1) {
            None => true,
            Some(last) => self.history.get(last) == previous.history.last(),
        };
        let wire_extends = match (self.wire.as_ref(), previous.wire.as_ref()) {
            (Some(cur), Some(prev)) => cur.extends(prev),
            _ => true,
        };
        canonical_extends && wire_extends
    }

    /// Number of history items observed (wire history items when wire hashes
    /// were captured, otherwise canonical history messages).
    #[must_use]
    pub fn history_items(&self) -> usize {
        self.wire
            .as_ref()
            .map_or(self.history.len(), |wire| wire.history.len())
    }

    /// Number of leading history messages shared with `previous`.
    #[must_use]
    pub fn shared_history(&self, previous: &Self) -> usize {
        self.history
            .iter()
            .zip(&previous.history)
            .take_while(|(left, right)| left == right)
            .count()
    }

    #[must_use]
    pub fn history_head(&self) -> Option<&Sha256> {
        self.history.last()
    }
}

/// Splits a structurally reusable prefix into hit or TTL/eviction once the
/// provider has reported usage. Structural misses are kept as they are.
#[must_use]
pub fn refine_with_usage(
    reason: CacheMissReason,
    provider_cache_read_tokens: u64,
) -> CacheMissReason {
    match reason {
        CacheMissReason::PrefixStable if provider_cache_read_tokens == 0 => {
            CacheMissReason::TtlOrEviction
        }
        other => other,
    }
}

/// Refines a structural [`CacheMissReason`] with a [`CacheObservation`].
///
/// When `observation` is absent or `observation.cache_read` is `None` (the
/// protocol does not report cache reads), `PrefixStable` never becomes
/// `TtlOrEviction`.
#[must_use]
pub fn refine_with_cache_observation(
    reason: CacheMissReason,
    observation: Option<&CacheObservation>,
) -> CacheMissReason {
    match observation.and_then(|obs| obs.cache_read) {
        Some(read) => refine_with_usage(reason, read),
        None => reason,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use musteragent_runtime_model::{CanonicalContentPart, CanonicalRole, ModelText};

    fn message(role: CanonicalRole, text: &str) -> CanonicalMessage {
        CanonicalMessage {
            role,
            content: vec![CanonicalContentPart::Text(ModelText::new(text).unwrap())],
            tool_calls: Vec::new(),
            tool_call_id: None,
            tool_name: None,
            reasoning: None,
        }
    }

    fn segments(
        route: &str,
        tools: &str,
        system: &str,
        input: &[&str],
        tail: &str,
    ) -> RequestSegmentHashes {
        let input = input
            .iter()
            .enumerate()
            .map(|(index, text)| {
                message(
                    if index % 2 == 0 {
                        CanonicalRole::User
                    } else {
                        CanonicalRole::Assistant
                    },
                    text,
                )
            })
            .collect::<Vec<_>>();
        RequestSegmentHashes::from_parts(&route, &tools, &system, &input, &tail)
    }

    #[test]
    fn first_differing_segment_in_prefix_order_decides_the_reason() {
        let base = segments("r", "t", "s", &["u1", "a1"], "e1");
        assert_eq!(base.miss_reason(None), CacheMissReason::FirstCall);
        let appended = segments("r", "t", "s", &["u1", "a1", "u2"], "e2");
        assert_eq!(
            appended.miss_reason(Some(&base)),
            CacheMissReason::PrefixStable
        );
        assert_eq!(appended.shared_history(&base), 2);
        assert_eq!(base.miss_reason(Some(&base)), CacheMissReason::PrefixStable);
        for (changed, reason) in [
            (
                segments("r2", "t2", "s2", &["x"], "e"),
                CacheMissReason::RouteChanged,
            ),
            (
                segments("r", "t2", "s2", &["x"], "e"),
                CacheMissReason::ToolsChanged,
            ),
            (
                segments("r", "t", "s2", &["u1", "a1", "u2"], "e"),
                CacheMissReason::SystemChanged,
            ),
            (
                segments("r", "t", "s", &["summary+u1", "a1", "u2"], "e"),
                CacheMissReason::HistoryRewritten,
            ),
            (
                segments("r", "t", "s", &["u1"], "e"),
                CacheMissReason::HistoryRewritten,
            ),
        ] {
            assert_eq!(changed.miss_reason(Some(&base)), reason);
        }
    }

    #[test]
    fn usage_only_refines_a_structurally_stable_prefix() {
        assert_eq!(
            refine_with_usage(CacheMissReason::PrefixStable, 0),
            CacheMissReason::TtlOrEviction
        );
        assert_eq!(
            refine_with_usage(CacheMissReason::PrefixStable, 10),
            CacheMissReason::PrefixStable
        );
        assert_eq!(
            refine_with_usage(CacheMissReason::SystemChanged, 0),
            CacheMissReason::SystemChanged
        );
    }

    #[test]
    fn wire_segments_detect_mapping_and_tail_rewrites_when_canonical_matches() {
        let base_wire = WireSegmentHashes {
            tools: Sha256::digest(b"tools-wire"),
            system: Sha256::digest(b"system-wire"),
            history: vec![Sha256::digest(b"h0"), Sha256::digest(b"h0+tail1")],
        };
        let base = segments("r", "t", "s", &["u1"], "e1").with_wire(base_wire);

        let extended_wire = WireSegmentHashes {
            tools: Sha256::digest(b"tools-wire"),
            system: Sha256::digest(b"system-wire"),
            history: vec![
                Sha256::digest(b"h0"),
                Sha256::digest(b"h0+tail1"),
                Sha256::digest(b"h0+tail1+a1"),
            ],
        };
        let extended = segments("r", "t", "s", &["u1", "a1"], "e2").with_wire(extended_wire);
        assert_eq!(
            extended.miss_reason(Some(&base)),
            CacheMissReason::PrefixStable
        );
        assert_eq!(extended.history_items(), 3);

        let rewritten_wire = WireSegmentHashes {
            tools: Sha256::digest(b"tools-wire"),
            system: Sha256::digest(b"system-wire"),
            history: vec![
                Sha256::digest(b"h0"),
                Sha256::digest(b"h0+a1"),
                Sha256::digest(b"h0+a1+u2"),
            ],
        };
        let rewritten = segments("r", "t", "s", &["u1", "a1"], "e3").with_wire(rewritten_wire);
        assert_eq!(
            rewritten.miss_reason(Some(&base)),
            CacheMissReason::HistoryRewritten
        );

        let tools_changed = segments("r", "t", "s", &["u1"], "e1").with_wire(WireSegmentHashes {
            tools: Sha256::digest(b"tools-wire-v2"),
            system: Sha256::digest(b"system-wire"),
            history: vec![Sha256::digest(b"h0"), Sha256::digest(b"h0+tail1")],
        });
        assert_eq!(
            tools_changed.miss_reason(Some(&base)),
            CacheMissReason::ToolsChanged
        );
        let system_changed = segments("r", "t", "s", &["u1"], "e1").with_wire(WireSegmentHashes {
            tools: Sha256::digest(b"tools-wire"),
            system: Sha256::digest(b"system-wire-v2"),
            history: vec![Sha256::digest(b"h0"), Sha256::digest(b"h0+tail1")],
        });
        assert_eq!(
            system_changed.miss_reason(Some(&base)),
            CacheMissReason::SystemChanged
        );
    }

    #[test]
    fn refine_with_cache_observation_never_turns_none_into_ttl_or_eviction() {
        use musteragent_runtime_model::UsageDecoderKey;

        let none_read = CacheObservation {
            input_total: 1000,
            cache_read: None,
            cache_write: None,
            reported_by: UsageDecoderKey::OpenAiChat,
            inferred: false,
        };
        assert_eq!(
            refine_with_cache_observation(CacheMissReason::PrefixStable, Some(&none_read)),
            CacheMissReason::PrefixStable
        );
        assert_eq!(
            refine_with_cache_observation(CacheMissReason::PrefixStable, None),
            CacheMissReason::PrefixStable
        );

        let zero_read = CacheObservation {
            input_total: 1000,
            cache_read: Some(0),
            cache_write: Some(1000),
            reported_by: UsageDecoderKey::AnthropicMessages,
            inferred: false,
        };
        assert_eq!(
            refine_with_cache_observation(CacheMissReason::PrefixStable, Some(&zero_read)),
            CacheMissReason::TtlOrEviction
        );
        assert_eq!(
            refine_with_cache_observation(CacheMissReason::HistoryRewritten, Some(&zero_read)),
            CacheMissReason::HistoryRewritten
        );

        let positive_read = CacheObservation {
            input_total: 1000,
            cache_read: Some(800),
            cache_write: None,
            reported_by: UsageDecoderKey::DeepSeekChat,
            inferred: true,
        };
        assert_eq!(
            refine_with_cache_observation(CacheMissReason::PrefixStable, Some(&positive_read)),
            CacheMissReason::PrefixStable
        );
    }
}
