//! Static history block partitioning for prefix-stable media demotion.
//!
//! History binary parts are accumulated chronologically (oldest to newest) into
//! blocks whose boundary depends solely on the fixed order and wire-encoded
//! sizes of earlier parts plus the route's static budget (`block_bytes`).
//! Because earlier block boundaries never move as new history arrives, dropping
//! whole oldest blocks keeps the model-request prefix byte-identical across
//! turns between shifts and bounds shifts by `ceil(added_bytes / block_bytes)`.

use musteragent_model::VisionInputProfile;
use musteragent_runtime_model::media_body_budget_cap;

/// Static block size: 25% of `min(media_body_budget_cap(effective_max_body_bytes), profile.max_total_image_bytes)`
/// (or 25% of `media_body_budget_cap(effective_max_body_bytes)` on non-visual routes), floored at 1 byte.
#[must_use]
pub(super) fn history_block_bytes(
    effective_max_body_bytes: u64,
    vision_profile: Option<VisionInputProfile>,
) -> u64 {
    let body_budget = media_body_budget_cap(effective_max_body_bytes);
    let cap = match vision_profile {
        Some(profile) => body_budget.min(profile.max_total_image_bytes),
        None => body_budget,
    };
    (cap / 4).max(1)
}

/// One chronological slice of eligible historical binary parts that is admitted
/// or demoted as a single unit.
#[derive(Debug, Default, Clone, Eq, PartialEq)]
pub(super) struct HistoryBlock {
    pub(super) candidate_indices: Vec<usize>,
    pub(super) total_wire_bytes: u64,
    pub(super) image_count: usize,
    pub(super) image_wire_bytes: u64,
}

impl HistoryBlock {
    fn push(&mut self, candidate_index: usize, wire_bytes: u64, is_image: bool) {
        self.candidate_indices.push(candidate_index);
        self.total_wire_bytes = self.total_wire_bytes.saturating_add(wire_bytes);
        if is_image {
            self.image_count = self.image_count.saturating_add(1);
            self.image_wire_bytes = self.image_wire_bytes.saturating_add(wire_bytes);
        }
    }
}

/// Partition eligible historical candidates (already ordered oldest-to-newest)
/// into prefix-stable blocks. A block closes as soon as its accumulated wire
/// bytes reach `block_bytes`.
#[must_use]
pub(super) fn partition_history_blocks(
    history_candidates: &[(usize, u64, bool)],
    block_bytes: u64,
) -> Vec<HistoryBlock> {
    let threshold = block_bytes.max(1);
    let mut blocks = Vec::new();
    let mut current = HistoryBlock::default();
    for &(candidate_index, wire_bytes, is_image) in history_candidates {
        current.push(candidate_index, wire_bytes, is_image);
        if current.total_wire_bytes >= threshold {
            blocks.push(std::mem::take(&mut current));
        }
    }
    if !current.candidate_indices.is_empty() {
        blocks.push(current);
    }
    blocks
}
