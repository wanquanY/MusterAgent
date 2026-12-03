//! Request material bounded by the compaction baseline that seeds the request.
//!
//! A reusable baseline summary replaces every record it summarized, so those
//! records never reach the model request. A material source that selects the
//! baseline before reading content may leave such entries unhydrated. It still
//! names each one with its identity, order and authority shape, so the planner
//! applies exactly the provenance, protection and ordering rules it applies to
//! complete material. Only Context Core decides which entries a request needs
//! ([`ContextBaselineAdmission`]); a source never infers it.

use musteragent_identity::{ConversationSeq, InvocationId, LedgerRecordId, RunId};
use musteragent_runtime_snapshot::RuntimeSnapshotContent;

use crate::{
    ConsumedStimulusCut, ContextEntry, ContextPlanError, ContextPresentationOrder,
    MaterializedContextBaseline, MaterializedModelActionRejection,
};

/// Identity, order and authority shape of one plain message or Tool-exchange
/// entry whose content a source did not read. Every field equals the field of
/// the entry complete material would carry; a history page or a private
/// Runtime observation is never left unhydrated.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ContextEntryOutline {
    pub source_sequence: ConversationSeq,
    pub presentation_order: ContextPresentationOrder,
    pub source_record_ids: Vec<LedgerRecordId>,
    pub source_run_id: Option<RunId>,
    /// Whether the entry's message role opens a turn (User or Runtime).
    pub opens_turn: bool,
    pub continuation_delta_for: Option<InvocationId>,
    /// Invocation of the entry's material Assistant origin, before any model
    /// view projection.
    pub assistant_invocation_id: Option<InvocationId>,
}

impl ContextEntryOutline {
    /// The outline of a plain entry; `None` for a history page or a private
    /// Runtime observation, which a source always hydrates.
    #[must_use]
    pub fn of(entry: &ContextEntry) -> Option<Self> {
        if entry.history_page.is_some() || !entry.runtime_events.is_empty() {
            return None;
        }
        Some(Self {
            source_sequence: entry.source_sequence,
            presentation_order: entry.presentation_order,
            source_record_ids: entry.source_record_ids.clone(),
            source_run_id: entry.source_run_id,
            opens_turn: entry.message.role == musteragent_runtime_model::CanonicalRole::User,
            continuation_delta_for: entry.continuation_delta_for,
            assistant_invocation_id: entry
                .assistant_origin
                .as_ref()
                .map(|origin| origin.invocation_id),
        })
    }
}

/// Everything Context Core needs to decide, before any history content is
/// read, whether `baseline` seeds the request and which entries the request
/// can still use.
#[derive(Debug, Clone, Copy)]
pub struct ContextBaselineCandidate<'a> {
    pub runtime_snapshot: &'a RuntimeSnapshotContent,
    pub run_id: RunId,
    pub admitted_sequence: ConversationSeq,
    pub retry_stimulus_record_id: Option<LedgerRecordId>,
    pub consumed_stimulus_cuts: &'a [ConsumedStimulusCut],
    pub model_action_rejection: Option<&'a MaterializedModelActionRejection>,
    /// The planning input's continuation anchor: its Tool-result delta is read
    /// from the material directly, not through the baseline.
    pub continuation_source_invocation_id: Option<InvocationId>,
    pub baseline: &'a MaterializedContextBaseline,
    /// Entries the source hydrates in any case (history pages, Runtime
    /// observations, reconstructed interrupted exchanges, coordination input).
    pub hydrated: &'a [ContextEntry],
    /// Every other entry of complete material.
    pub outlines: &'a [ContextEntryOutline],
}

/// Context Core's baseline decision, handed to a material source that reads
/// its baseline before hydrating history.
pub trait ContextBaselineAdmission: Send + Sync {
    /// `Some(flags)`, one per `candidate.outlines` entry (`true`: hydrate),
    /// when `candidate.baseline` seeds this request. `None` when it does not:
    /// the source then hydrates complete material.
    fn hydration(
        &self,
        candidate: &ContextBaselineCandidate<'_>,
    ) -> Result<Option<Vec<bool>>, ContextPlanError>;
}
