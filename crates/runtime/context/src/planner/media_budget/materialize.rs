//! Request rewriting for `MediaBudget`: inlining renditions, rendering cards,
//! collapsing duplicate attachment labels, and appending current-turn reminders.

use std::collections::{BTreeMap, BTreeSet};

use musteragent_runtime_model::{
    CanonicalContentPart, CanonicalMessage, CanonicalModelRequest, ModelText,
};

use crate::ContextPlanError;

use super::card::{
    CardSpec, DemotionReason, MediaKind, MediaReader, build_current_turn_reminder, render_card,
};
use super::{Candidate, CandidateDisposition, MessageMediaTier};

pub(super) fn materialize_request(
    request: &mut CanonicalModelRequest,
    original_input: &[CanonicalMessage],
    original_instructions: &[ModelText],
    candidates: &[Candidate],
) -> Result<(), ContextPlanError> {
    let mut by_location: BTreeMap<(usize, usize), usize> = BTreeMap::new();
    let mut dropped_labels: BTreeSet<(usize, usize)> = BTreeSet::new();
    let mut demoted_current_images = 0_usize;
    let mut demoted_current_documents = 0_usize;

    for (index, candidate) in candidates.iter().enumerate() {
        by_location.insert((candidate.message_index, candidate.part_index), index);
        match candidate.disposition {
            CandidateDisposition::Admitted => {}
            CandidateDisposition::Demoted(reason) => {
                if let Some(label_idx) = candidate.preceding_attachment_label_index {
                    dropped_labels.insert((candidate.message_index, label_idx));
                }
                // A card for content that could not load states that itself;
                // the reminder would send the agent to open it first.
                if candidate.tier == MessageMediaTier::CurrentUserTurn
                    && reason != DemotionReason::InlineLoadFailed
                {
                    match candidate.kind {
                        MediaKind::Image if candidate.reader == MediaReader::VisionAnalyze => {
                            demoted_current_images = demoted_current_images.saturating_add(1);
                        }
                        MediaKind::Document => {
                            demoted_current_documents = demoted_current_documents.saturating_add(1);
                        }
                        _ => {}
                    }
                }
            }
            CandidateDisposition::Pending => {
                return Err(ContextPlanError::invariant());
            }
        }
    }

    let mut rewritten_input = Vec::with_capacity(original_input.len());
    for (message_index, original_message) in original_input.iter().enumerate() {
        let mut message = original_message.clone();
        let mut content = Vec::with_capacity(original_message.content.len());
        for (part_index, part) in original_message.content.iter().enumerate() {
            if dropped_labels.contains(&(message_index, part_index)) {
                continue;
            }
            if let Some(&cand_idx) = by_location.get(&(message_index, part_index)) {
                let candidate = &candidates[cand_idx];
                match candidate.disposition {
                    CandidateDisposition::Admitted => {
                        let inlined = match candidate.kind {
                            // Sole `source_ref -> rendition_ref` substitution site.
                            MediaKind::Image => {
                                CanonicalContentPart::Image(candidate.effective_ref.clone())
                            }
                            MediaKind::Document => {
                                CanonicalContentPart::File(candidate.effective_ref.clone())
                            }
                            MediaKind::Audio => {
                                CanonicalContentPart::Audio(candidate.effective_ref.clone())
                            }
                            MediaKind::Video => {
                                CanonicalContentPart::Video(candidate.effective_ref.clone())
                            }
                        };
                        content.push(inlined);
                    }
                    CandidateDisposition::Demoted(reason) => {
                        let card_text = render_card(&CardSpec {
                            kind: candidate.kind,
                            source_ref: &candidate.source_ref,
                            display_name: &candidate.display_name,
                            dimensions: candidate.dimensions,
                            reason,
                            reader: candidate.reader,
                        })?;
                        content.push(CanonicalContentPart::Text(card_text));
                    }
                    CandidateDisposition::Pending => {
                        return Err(ContextPlanError::invariant());
                    }
                }
            } else {
                content.push(part.clone());
            }
        }
        message.content = content;
        message
            .validate()
            .map_err(|_| ContextPlanError::invariant())?;
        rewritten_input.push(message);
    }

    request.input = rewritten_input;
    request.instructions = original_instructions.to_vec();

    if let Some(reminder_text) =
        build_current_turn_reminder(demoted_current_images, demoted_current_documents)
    {
        let instruction =
            ModelText::new(reminder_text).map_err(|_| ContextPlanError::invariant())?;
        request.instructions.push(instruction);
    }

    Ok(())
}
