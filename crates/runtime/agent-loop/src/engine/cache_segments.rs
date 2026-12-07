//! Record-only cache observation per dispatched model call.
//!
//! Each main model call that is actually dispatched is compared with the
//! previous main call of the same attempt using wire-byte segment hashes
//! captured during `NativeWireBody` serialization, refined with
//! `CacheObservation`, and emitted as one structured trace event containing
//! closed enums and integers only (no hashes, no text).
use musteragent_context::ModelIteration;
use musteragent_context::request_segments::{RequestSegmentHashes, refine_with_cache_observation};
use musteragent_run::AttemptContext;
use musteragent_runtime_model::{ModelCallObservation, ReasoningDropKind, ReasoningDropReason};

/// Trace target for per-call cache segment and observation records.
pub(crate) const CACHE_SEGMENT_TRACE_TARGET: &str = "musteragent.context.segments";

#[derive(Default)]
pub(super) struct CacheSegmentTracker {
    previous: Option<RequestSegmentHashes>,
}

impl CacheSegmentTracker {
    pub(super) fn observe(
        &mut self,
        attempt: &AttemptContext,
        iteration: &ModelIteration,
        observation: &ModelCallObservation,
    ) {
        let mut current = RequestSegmentHashes::of(&iteration.request);
        if let Some(wire) = observation.wire_segments.clone() {
            current = current.with_wire(wire);
        }
        let structural = current.miss_reason(self.previous.as_ref());
        let reason =
            refine_with_cache_observation(structural, observation.cache_observation.as_ref());
        let history_items = u64::try_from(current.history_items()).unwrap_or(u64::MAX);

        let cache = observation.cache_observation;
        let usage_decoder = cache.map(|obs| obs.reported_by.as_str());
        let inferred = cache.map(|obs| obs.inferred);
        let input_total = cache.map(|obs| obs.input_total);
        let cache_read = cache.and_then(|obs| obs.cache_read);
        let cache_write = cache.and_then(|obs| obs.cache_write);

        let drop_count =
            |kind: ReasoningDropKind, drop_reason: ReasoningDropReason| -> Option<u64> {
                observation
                    .reasoning_dropped
                    .as_ref()
                    .map(|obs| obs.count(kind, drop_reason))
                    .filter(|count| *count > 0)
                    .map(u64::from)
            };

        let run_id = attempt.run_id.to_string();
        let invocation_id = iteration.invocation_id.to_string();

        // Pass typed strings (`&str`), booleans, and integers only (never `%`
        // or `?`) so `SafeJsonEventFormatter` preserves every field cleanly.
        tracing::info!(
            target: CACHE_SEGMENT_TRACE_TARGET,
            run_id = run_id.as_str(),
            invocation_id = invocation_id.as_str(),
            api_format = iteration.request.route.api_format.as_str(),
            usage_decoder = usage_decoder,
            inferred = inferred,
            input_total = input_total,
            cache_read = cache_read,
            cache_write = cache_write,
            miss_reason = reason.as_str(),
            history_items = history_items,
            "reasoning_drop.thinking_dropped.prefix_binding_mismatch" = drop_count(
                ReasoningDropKind::ThinkingDropped,
                ReasoningDropReason::PrefixBindingMismatch,
            ),
            "reasoning_drop.thinking_dropped.model_binding_mismatch" = drop_count(
                ReasoningDropKind::ThinkingDropped,
                ReasoningDropReason::ModelBindingMismatch,
            ),
            "reasoning_drop.thinking_dropped.organization_binding_mismatch" = drop_count(
                ReasoningDropKind::ThinkingDropped,
                ReasoningDropReason::OrganizationBindingMismatch,
            ),
            "reasoning_drop.thinking_dropped.other" = drop_count(
                ReasoningDropKind::ThinkingDropped,
                ReasoningDropReason::Other,
            ),
            "reasoning_drop.thinking_mismatch_allowed.prefix_binding_mismatch" = drop_count(
                ReasoningDropKind::ThinkingMismatchAllowed,
                ReasoningDropReason::PrefixBindingMismatch,
            ),
            "reasoning_drop.thinking_mismatch_allowed.model_binding_mismatch" = drop_count(
                ReasoningDropKind::ThinkingMismatchAllowed,
                ReasoningDropReason::ModelBindingMismatch,
            ),
            "reasoning_drop.thinking_mismatch_allowed.organization_binding_mismatch" = drop_count(
                ReasoningDropKind::ThinkingMismatchAllowed,
                ReasoningDropReason::OrganizationBindingMismatch,
            ),
            "reasoning_drop.thinking_mismatch_allowed.other" = drop_count(
                ReasoningDropKind::ThinkingMismatchAllowed,
                ReasoningDropReason::Other,
            ),
            "reasoning_drop.other.prefix_binding_mismatch" = drop_count(
                ReasoningDropKind::Other,
                ReasoningDropReason::PrefixBindingMismatch,
            ),
            "reasoning_drop.other.model_binding_mismatch" = drop_count(
                ReasoningDropKind::Other,
                ReasoningDropReason::ModelBindingMismatch,
            ),
            "reasoning_drop.other.organization_binding_mismatch" = drop_count(
                ReasoningDropKind::Other,
                ReasoningDropReason::OrganizationBindingMismatch,
            ),
            "reasoning_drop.other.other" = drop_count(
                ReasoningDropKind::Other,
                ReasoningDropReason::Other,
            ),
            "context request segments",
        );
        self.previous = Some(current);
    }
}
