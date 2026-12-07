//! Four-tier priority admission and post-rewrite demotion for `MediaBudget`.

use std::collections::BTreeMap;

use musteragent_model::VisionInputProfile;

use super::blocks::HistoryBlock;
use super::card::{DemotionReason, MediaKind};
use super::{Candidate, CandidateDisposition, MessageMediaTier};

pub(super) struct AdmissionState {
    pub(super) available: u64,
    pub(super) vision_profile: Option<VisionInputProfile>,
    pub(super) used_wire_bytes: u64,
    pub(super) used_images: usize,
    pub(super) used_image_wire_bytes: u64,
}

impl AdmissionState {
    fn try_admit(&mut self, candidate: &Candidate) -> Result<(), DemotionReason> {
        if candidate.kind == MediaKind::Image {
            let profile = self.vision_profile.ok_or(DemotionReason::NoVisionRoute)?;
            if self.used_images.saturating_add(1) > profile.max_images_per_request {
                return Err(DemotionReason::ImageCount);
            }
            if self
                .used_image_wire_bytes
                .saturating_add(candidate.wire_bytes)
                > profile.max_total_image_bytes
            {
                return Err(DemotionReason::RequestBudget);
            }
        }
        if self.used_wire_bytes.saturating_add(candidate.wire_bytes) > self.available {
            return Err(DemotionReason::RequestBudget);
        }
        self.used_wire_bytes = self.used_wire_bytes.saturating_add(candidate.wire_bytes);
        if candidate.kind == MediaKind::Image {
            self.used_images = self.used_images.saturating_add(1);
            self.used_image_wire_bytes = self
                .used_image_wire_bytes
                .saturating_add(candidate.wire_bytes);
        }
        Ok(())
    }

    pub(super) fn try_admit_block(&mut self, block: &HistoryBlock) -> Result<(), DemotionReason> {
        let bytes_fit =
            self.used_wire_bytes.saturating_add(block.total_wire_bytes) <= self.available;
        if block.image_count > 0 {
            let profile = self.vision_profile.ok_or(DemotionReason::NoVisionRoute)?;
            let count_fits = self.used_images.saturating_add(block.image_count)
                <= profile.max_images_per_request;
            let image_bytes_fit = self
                .used_image_wire_bytes
                .saturating_add(block.image_wire_bytes)
                <= profile.max_total_image_bytes;
            if !count_fits && bytes_fit && image_bytes_fit {
                return Err(DemotionReason::ImageCount);
            }
            if !bytes_fit || !image_bytes_fit || !count_fits {
                return Err(DemotionReason::RequestBudget);
            }
        } else if !bytes_fit {
            return Err(DemotionReason::RequestBudget);
        }

        self.used_wire_bytes = self.used_wire_bytes.saturating_add(block.total_wire_bytes);
        self.used_images = self.used_images.saturating_add(block.image_count);
        self.used_image_wire_bytes = self
            .used_image_wire_bytes
            .saturating_add(block.image_wire_bytes);
        Ok(())
    }
}

pub(super) fn admit_tier_messages(
    candidates: &mut [Candidate],
    resolved_tiers: &[MessageMediaTier],
    target_tier: MessageMediaTier,
    newest_message_first: bool,
    admission: &mut AdmissionState,
) {
    let mut message_indices: Vec<usize> = resolved_tiers
        .iter()
        .enumerate()
        .filter_map(|(index, &tier)| (tier == target_tier).then_some(index))
        .collect();
    if newest_message_first {
        message_indices.reverse();
    }
    for message_index in message_indices {
        // Within one message, keep attachment order per modality so overflow
        // produces a contiguous tail rather than skipping over larger items.
        let mut stopped_modalities: BTreeMap<MediaKind, DemotionReason> = BTreeMap::new();
        for candidate in candidates
            .iter_mut()
            .filter(|candidate| candidate.message_index == message_index)
        {
            if !candidate.disposition.is_pending() {
                continue;
            }
            if let Some(&stop_reason) = stopped_modalities.get(&candidate.kind) {
                candidate.disposition = CandidateDisposition::Demoted(stop_reason);
                continue;
            }
            match admission.try_admit(candidate) {
                Ok(()) => candidate.disposition = CandidateDisposition::Admitted,
                Err(reason) => {
                    candidate.disposition = CandidateDisposition::Demoted(reason);
                    stopped_modalities.insert(candidate.kind, reason);
                }
            }
        }
    }
}

pub(super) fn mark_block_demoted(
    candidates: &mut [Candidate],
    block: &HistoryBlock,
    reason: DemotionReason,
) {
    for &cand_idx in &block.candidate_indices {
        let effective_reason = if reason == DemotionReason::ImageCount
            && candidates[cand_idx].kind != MediaKind::Image
        {
            DemotionReason::RequestBudget
        } else {
            reason
        };
        candidates[cand_idx].disposition = CandidateDisposition::Demoted(effective_reason);
    }
}

pub(super) fn demote_lowest_priority(
    candidates: &mut [Candidate],
    history_blocks: &[HistoryBlock],
    admitted_history_block_indices: &mut Vec<usize>,
    dropped_history_blocks: &mut usize,
) -> bool {
    if !admitted_history_block_indices.is_empty() {
        let oldest_block_idx = admitted_history_block_indices.remove(0);
        mark_block_demoted(
            candidates,
            &history_blocks[oldest_block_idx],
            DemotionReason::RequestBudget,
        );
        *dropped_history_blocks = dropped_history_blocks.saturating_add(1);
        return true;
    }
    // Next: oldest admitted OlderRunTool.
    if let Some(candidate) = candidates.iter_mut().find(|candidate| {
        candidate.disposition.is_admitted() && candidate.tier == MessageMediaTier::OlderRunTool
    }) {
        candidate.disposition = CandidateDisposition::Demoted(DemotionReason::RequestBudget);
        return true;
    }
    // Next: last admitted CurrentUserTurn.
    if let Some(candidate) = candidates.iter_mut().rev().find(|candidate| {
        candidate.disposition.is_admitted() && candidate.tier == MessageMediaTier::CurrentUserTurn
    }) {
        candidate.disposition = CandidateDisposition::Demoted(DemotionReason::RequestBudget);
        return true;
    }
    // Finally: last admitted LatestToolBatch.
    if let Some(candidate) = candidates.iter_mut().rev().find(|candidate| {
        candidate.disposition.is_admitted() && candidate.tier == MessageMediaTier::LatestToolBatch
    }) {
        candidate.disposition = CandidateDisposition::Demoted(DemotionReason::RequestBudget);
        return true;
    }
    false
}
