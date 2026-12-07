//! Unified wire-byte media budget (`MediaBudget`).
//!
//! This module is the sole owner deciding which inline binary parts (`Image`,
//! `File`, `Audio`, `Video`) remain inline in a planned [`CanonicalModelRequest`]
//! and which are demoted to deterministic text cards. It also performs the sole
//! `source_ref -> rendition_ref` substitution for admitted images while keeping
//! persisted ledger / Tool messages on the original `ContentRef`.

mod admission;
mod blocks;
mod candidates;
mod card;
mod materialize;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use musteragent_content_ref::ContentRef;
use musteragent_identity::{ContentId, RunId};
use musteragent_model::VisionInputProfile;
use musteragent_runtime_content::ModelImageRenditionEntry;
use musteragent_runtime_model::{
    CanonicalContentPart, CanonicalMessage, CanonicalModelRequest, EncodedRequestSizeError,
    EncodedRequestSizer, ModelText, media_body_budget_cap,
};

use crate::ContextPlanError;
use crate::planner::incremental_material::EntryMediaTier;

use admission::{AdmissionState, admit_tier_messages, demote_lowest_priority, mark_block_demoted};
use candidates::{collect_candidates, resolve_message_tiers};
use card::{DemotionReason, MediaKind, MediaReader};
use materialize::materialize_request;

/// Resolved 4-tier priority bucket for a message inside a single planned
/// request.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
enum MessageMediaTier {
    /// Tier 1: the latest Tool batch's mounts and screenshots in this Run.
    LatestToolBatch,
    /// Tier 2: current user-turn parts.
    CurrentUserTurn,
    /// Tier 3: older Tool mounts/screenshots in this Run.
    OlderRunTool,
    /// Tier 4: earlier session turns and foreign dialogue history.
    History,
}

pub(super) struct MediaBudgetInput<'a> {
    pub run_id: RunId,
    pub image_renditions: &'a BTreeMap<ContentId, ModelImageRenditionEntry>,
    pub attachment_display_names: &'a BTreeMap<ContentId, String>,
    pub message_tiers: &'a [EntryMediaTier],
    pub effective_max_body_bytes: u64,
    pub sizer: &'a dyn EncodedRequestSizer,
    pub has_media_inspect: bool,
    pub has_video_narrate: bool,
    pub has_aux_vision: bool,
    /// When true, `MediaBudgetOutcome::final_encoded_body_bytes` is populated
    /// even if zero media candidates remained inline (used by 413 recovery so
    /// it reuses the measurement instead of re-sizing).
    pub need_final_body_bytes: bool,
    /// The previous request could not load an inline attachment: every
    /// binary part becomes a reference card so the conversation never stalls.
    pub inline_content_unavailable: bool,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(super) struct MediaBudgetOutcome {
    pub request_base_bytes: u64,
    pub final_encoded_body_bytes: Option<u64>,
    pub inline_count: usize,
    pub inline_bytes: u64,
    pub demoted_by_reason: BTreeMap<DemotionReason, usize>,
    pub dropped_history_blocks: usize,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
enum CandidateDisposition {
    Pending,
    Admitted,
    Demoted(DemotionReason),
}

impl CandidateDisposition {
    #[must_use]
    const fn is_admitted(self) -> bool {
        matches!(self, Self::Admitted)
    }

    #[must_use]
    const fn is_pending(self) -> bool {
        matches!(self, Self::Pending)
    }
}

struct Candidate {
    message_index: usize,
    part_index: usize,
    tier: MessageMediaTier,
    kind: MediaKind,
    source_ref: ContentRef,
    effective_ref: ContentRef,
    dimensions: Option<(u32, u32)>,
    display_name: String,
    preceding_attachment_label_index: Option<usize>,
    wire_bytes: u64,
    reader: MediaReader,
    disposition: CandidateDisposition,
}

/// Returns true when any message in `messages` carries an inline binary part.
#[must_use]
pub(super) fn has_binary_media(messages: &[CanonicalMessage]) -> bool {
    messages.iter().any(|message| {
        message.content.iter().any(|part| {
            matches!(
                part,
                CanonicalContentPart::Image(_)
                    | CanonicalContentPart::File(_)
                    | CanonicalContentPart::Audio(_)
                    | CanonicalContentPart::Video(_)
            )
        })
    })
}

/// Builds a copy of `request` with all inline binary parts removed and measures
/// its wire-encoded size. Used both by [`apply`] and by 413 recovery to decide
/// whether media demotion alone can satisfy the reduced body target.
pub(super) async fn measure_stripped_base_bytes(
    request: &CanonicalModelRequest,
    sizer: &dyn EncodedRequestSizer,
) -> Result<u64, ContextPlanError> {
    let stripped = strip_binary_parts(request)?;
    size_request(sizer, &stripped).await
}

/// Probes whether a pre-measured stripped base body size satisfies the reduced
/// 413 target (using the same 95% [`media_body_budget_cap`] as `MediaBudget`)
/// and shrinks below any previously rejected wire body size.
#[must_use]
pub(super) fn stripped_base_satisfies_body_limit(
    stripped_bytes: u64,
    target_max_body_bytes: u64,
    rejected_encoded_body_bytes: Option<u64>,
) -> bool {
    stripped_bytes <= media_body_budget_cap(target_max_body_bytes)
        && rejected_encoded_body_bytes.is_none_or(|previous| stripped_bytes < previous)
}

/// Applies the unified [`MediaBudget`] to `request` in place.
pub(super) async fn apply(
    request: &mut CanonicalModelRequest,
    input: MediaBudgetInput<'_>,
) -> Result<MediaBudgetOutcome, ContextPlanError> {
    apply_inner(request, input, true).await
}

/// Runs the exact same `MediaBudget` decision without emitting final-request
/// telemetry, used before compaction/token-budget evaluation so oversized
/// media that will become cards (e.g. a 20 MiB PDF or 30 current-turn images)
/// do not falsely inflate token counts and trigger compaction or quota failure.
pub(super) async fn preview_for_token_estimate(
    request: &mut CanonicalModelRequest,
    input: MediaBudgetInput<'_>,
) -> Result<MediaBudgetOutcome, ContextPlanError> {
    apply_inner(request, input, false).await
}

async fn apply_inner(
    request: &mut CanonicalModelRequest,
    input: MediaBudgetInput<'_>,
    emit_telemetry: bool,
) -> Result<MediaBudgetOutcome, ContextPlanError> {
    if input.message_tiers.len() != request.input.len() {
        return Err(ContextPlanError::invariant());
    }
    if !has_binary_media(&request.input) {
        super::dialogue::validate_route_acceptance(&request.route, &request.input)?;
        let request_base_bytes = size_request(input.sizer, request).await?;
        return Ok(MediaBudgetOutcome {
            request_base_bytes,
            final_encoded_body_bytes: Some(request_base_bytes),
            inline_count: 0,
            inline_bytes: 0,
            demoted_by_reason: BTreeMap::new(),
            dropped_history_blocks: 0,
        });
    }
    let resolved_tiers = resolve_message_tiers(input.message_tiers);
    let has_native_vision = request.route.accepts_native_image();
    let vision_profile = if has_native_vision {
        Some(
            VisionInputProfile::from_route(&request.route)
                .map_err(|_| ContextPlanError::invariant())?,
        )
    } else {
        None
    };

    let request_base_bytes = measure_stripped_base_bytes(request, input.sizer).await?;
    let body_cap = media_body_budget_cap(input.effective_max_body_bytes);
    let available = body_cap.saturating_sub(request_base_bytes);

    let mut candidates =
        collect_candidates(request, &resolved_tiers, &input, vision_profile, body_cap)?;
    if input.inline_content_unavailable {
        for candidate in &mut candidates {
            candidate.disposition = CandidateDisposition::Demoted(DemotionReason::InlineLoadFailed);
        }
    }

    if candidates.is_empty() {
        super::dialogue::validate_route_acceptance(&request.route, &request.input)?;
        return Ok(MediaBudgetOutcome {
            request_base_bytes,
            final_encoded_body_bytes: Some(request_base_bytes),
            inline_count: 0,
            inline_bytes: 0,
            demoted_by_reason: BTreeMap::new(),
            dropped_history_blocks: 0,
        });
    }

    let mut admission = AdmissionState {
        available,
        vision_profile,
        used_wire_bytes: 0,
        used_images: 0,
        used_image_wire_bytes: 0,
    };

    // Tier 1: Latest Tool batch's mounts and screenshots.
    admit_tier_messages(
        &mut candidates,
        &resolved_tiers,
        MessageMediaTier::LatestToolBatch,
        false,
        &mut admission,
    );
    // Tier 2: Current user-turn parts.
    admit_tier_messages(
        &mut candidates,
        &resolved_tiers,
        MessageMediaTier::CurrentUserTurn,
        true,
        &mut admission,
    );
    // Tier 3: Older Tool mounts in this Run.
    admit_tier_messages(
        &mut candidates,
        &resolved_tiers,
        MessageMediaTier::OlderRunTool,
        true,
        &mut admission,
    );

    // Tier 4: History by static prefix-stable block (newest blocks first).
    let block_bytes = blocks::history_block_bytes(input.effective_max_body_bytes, vision_profile);
    let eligible_history: Vec<(usize, u64, bool)> = candidates
        .iter()
        .enumerate()
        .filter(|(_, candidate)| {
            candidate.tier == MessageMediaTier::History && candidate.disposition.is_pending()
        })
        .map(|(index, candidate)| {
            (
                index,
                candidate.wire_bytes,
                candidate.kind == MediaKind::Image,
            )
        })
        .collect();
    let history_blocks = blocks::partition_history_blocks(&eligible_history, block_bytes);
    let mut admitted_history_block_indices = Vec::new();
    let mut dropped_history_blocks = 0_usize;
    let mut history_stopped = false;
    for (block_idx, block) in history_blocks.iter().enumerate().rev() {
        if history_stopped {
            mark_block_demoted(&mut candidates, block, DemotionReason::RequestBudget);
            dropped_history_blocks = dropped_history_blocks.saturating_add(1);
            continue;
        }
        match admission.try_admit_block(block) {
            Ok(()) => {
                for &cand_idx in &block.candidate_indices {
                    candidates[cand_idx].disposition = CandidateDisposition::Admitted;
                }
                admitted_history_block_indices.push(block_idx);
            }
            Err(reason) => {
                mark_block_demoted(&mut candidates, block, reason);
                dropped_history_blocks = dropped_history_blocks.saturating_add(1);
                history_stopped = true;
            }
        }
    }
    admitted_history_block_indices.reverse();

    let original_input = request.input.clone();
    let original_instructions = request.instructions.clone();

    materialize_request(
        request,
        &original_input,
        &original_instructions,
        &candidates,
    )?;

    let any_admitted = candidates
        .iter()
        .any(|candidate| candidate.disposition.is_admitted());
    let final_encoded_body_bytes = if any_admitted {
        loop {
            let actual_bytes = size_request(input.sizer, request).await?;
            if actual_bytes <= input.effective_max_body_bytes {
                break Some(actual_bytes);
            }
            let demoted_any = demote_lowest_priority(
                &mut candidates,
                &history_blocks,
                &mut admitted_history_block_indices,
                &mut dropped_history_blocks,
            );
            if !demoted_any {
                break Some(actual_bytes);
            }
            materialize_request(
                request,
                &original_input,
                &original_instructions,
                &candidates,
            )?;
        }
    } else if input.need_final_body_bytes {
        Some(size_request(input.sizer, request).await?)
    } else {
        None
    };

    // Post-budget route-acceptance invariant (no second capacity selector).
    super::dialogue::validate_route_acceptance(&request.route, &request.input)?;

    let mut inline_count = 0_usize;
    let mut inline_bytes = 0_u64;
    let mut demoted_by_reason: BTreeMap<DemotionReason, usize> = BTreeMap::new();
    for candidate in &candidates {
        match candidate.disposition {
            CandidateDisposition::Admitted => {
                inline_count = inline_count.saturating_add(1);
                inline_bytes = inline_bytes.saturating_add(candidate.wire_bytes);
            }
            CandidateDisposition::Demoted(reason) => {
                *demoted_by_reason.entry(reason).or_insert(0) += 1;
            }
            CandidateDisposition::Pending => {
                return Err(ContextPlanError::invariant());
            }
        }
    }
    let total_demoted: usize = demoted_by_reason.values().copied().sum();

    if emit_telemetry {
        tracing::info!(
            target: "musteragent.context.media_budget",
            run_id = %input.run_id,
            route_ref = request.route.route_ref.as_str(),
            model.request.max_body_bytes = input.effective_max_body_bytes,
            model.request.base_bytes = request_base_bytes,
            media.inline.count = inline_count as u64,
            media.inline.bytes = inline_bytes,
            media.demoted.count = total_demoted as u64,
            media.demoted.request_budget = demoted_by_reason
                .get(&DemotionReason::RequestBudget)
                .copied()
                .unwrap_or(0) as u64,
            media.demoted.image_count = demoted_by_reason
                .get(&DemotionReason::ImageCount)
                .copied()
                .unwrap_or(0) as u64,
            media.demoted.exceeds_route_limit = demoted_by_reason
                .get(&DemotionReason::ExceedsRouteLimit)
                .copied()
                .unwrap_or(0) as u64,
            media.demoted.no_vision_route = demoted_by_reason
                .get(&DemotionReason::NoVisionRoute)
                .copied()
                .unwrap_or(0) as u64,
            media.demoted.unsupported_image = demoted_by_reason
                .get(&DemotionReason::UnsupportedImage)
                .copied()
                .unwrap_or(0) as u64,
            media.demoted.unsupported_media_type = demoted_by_reason
                .get(&DemotionReason::UnsupportedMediaType)
                .copied()
                .unwrap_or(0) as u64,
            media.demoted.deferred_to_media_inspect = demoted_by_reason
                .get(&DemotionReason::DeferredToMediaInspect)
                .copied()
                .unwrap_or(0) as u64,
            media.demoted.inline_load_failed = demoted_by_reason
                .get(&DemotionReason::InlineLoadFailed)
                .copied()
                .unwrap_or(0) as u64,
            media.history_block.shift = dropped_history_blocks as u64,
            "MediaBudget planned request media"
        );
    }

    Ok(MediaBudgetOutcome {
        request_base_bytes,
        final_encoded_body_bytes,
        inline_count,
        inline_bytes,
        demoted_by_reason,
        dropped_history_blocks,
    })
}

fn strip_binary_parts(
    request: &CanonicalModelRequest,
) -> Result<CanonicalModelRequest, ContextPlanError> {
    let mut stripped = request.clone();
    let placeholder = ModelText::new(" ").map_err(|_| ContextPlanError::invariant())?;
    for message in &mut stripped.input {
        message
            .content
            .retain(|part| matches!(part, CanonicalContentPart::Text(_)));
        if message.content.is_empty()
            && message.tool_calls.is_empty()
            && message.reasoning.is_none()
        {
            message
                .content
                .push(CanonicalContentPart::Text(placeholder.clone()));
        }
    }
    Ok(stripped)
}

async fn size_request(
    sizer: &dyn EncodedRequestSizer,
    request: &CanonicalModelRequest,
) -> Result<u64, ContextPlanError> {
    let bytes = sizer
        .encoded_body_bytes(request)
        .await
        .map_err(map_sizer_error)?;
    Ok(bytes.max(1))
}

fn map_sizer_error(error: EncodedRequestSizeError) -> ContextPlanError {
    match error {
        EncodedRequestSizeError::ContentUnavailable => ContextPlanError::unavailable(),
        EncodedRequestSizeError::UnsupportedMedia | EncodedRequestSizeError::InvalidRequest => {
            ContextPlanError::invariant()
        }
    }
}
