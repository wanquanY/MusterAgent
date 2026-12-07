//! Exact assignment and lifecycle facts remain outside lossy narrative history.
//! The source Owner already selected the authorized Ledger cut. This projection
//! does not infer a new assignment or approval from public text or a summary.
use super::*;
pub(super) mod approval;
pub(super) mod execution;
pub(super) mod reply;
use musteragent_runtime_model::{CanonicalRole, CanonicalRuntimeEvent};

pub(super) fn protected(material: &ContextMaterial, entry: &ContextEntry) -> bool {
    entry
        .runtime_events
        .iter()
        .any(|event| matches!(event, CanonicalRuntimeEvent::ToolApprovalResolved(_)))
        || assigned_input(material, entry)
}

pub(super) fn assigned_input(material: &ContextMaterial, entry: &ContextEntry) -> bool {
    assigned(
        entry,
        material.run_context.run_id,
        material.admitted_sequence,
        material.retry_stimulus_record_id,
        &material.consumed_stimulus_cuts,
    )
}

/// [`protected`] over a baseline candidate's entries, hydrated or not.
#[derive(Clone, Copy)]
pub(super) struct ProtectionScope<'a> {
    pub(super) run_id: musteragent_identity::RunId,
    pub(super) admitted_sequence: musteragent_identity::ConversationSeq,
    pub(super) retry_stimulus_record_id: Option<musteragent_identity::LedgerRecordId>,
    pub(super) consumed_stimulus_cuts: &'a [crate::ConsumedStimulusCut],
}

impl<'a> ProtectionScope<'a> {
    pub(super) fn of(candidate: &crate::ContextBaselineCandidate<'a>) -> Self {
        Self {
            run_id: candidate.run_id,
            admitted_sequence: candidate.admitted_sequence,
            retry_stimulus_record_id: candidate.retry_stimulus_record_id,
            consumed_stimulus_cuts: candidate.consumed_stimulus_cuts,
        }
    }

    pub(super) fn entry(&self, entry: &ContextEntry) -> bool {
        entry
            .runtime_events
            .iter()
            .any(|event| matches!(event, CanonicalRuntimeEvent::ToolApprovalResolved(_)))
            || assigned(
                entry,
                self.run_id,
                self.admitted_sequence,
                self.retry_stimulus_record_id,
                self.consumed_stimulus_cuts,
            )
    }

    /// An entry left unhydrated by a bounded source is never a Runtime
    /// observation or a history page.
    pub(super) fn outline(&self, outline: &crate::ContextEntryOutline) -> bool {
        outline.opens_turn
            && assigned_source(
                outline.source_run_id,
                &outline.source_record_ids,
                outline.source_sequence,
                self.run_id,
                self.admitted_sequence,
                self.retry_stimulus_record_id,
                self.consumed_stimulus_cuts,
            )
    }
}

fn assigned(
    entry: &ContextEntry,
    run: musteragent_identity::RunId,
    admitted: musteragent_identity::ConversationSeq,
    retry: Option<musteragent_identity::LedgerRecordId>,
    controls: &[crate::ConsumedStimulusCut],
) -> bool {
    // A Dialogue history page has a User sizing view, but is not an accepted
    // input. Only real source messages with the original admission/control
    // binding can define what this Run is responsible for.
    if entry.history_page.is_some()
        || !entry.runtime_events.is_empty()
        || entry.message.role != CanonicalRole::User
    {
        return false;
    }
    assigned_source(
        entry.source_run_id,
        &entry.source_record_ids,
        entry.source_sequence,
        run,
        admitted,
        retry,
        controls,
    )
}

fn assigned_source(
    source_run_id: Option<musteragent_identity::RunId>,
    source_record_ids: &[musteragent_identity::LedgerRecordId],
    source_sequence: musteragent_identity::ConversationSeq,
    run: musteragent_identity::RunId,
    admitted: musteragent_identity::ConversationSeq,
    retry: Option<musteragent_identity::LedgerRecordId>,
    controls: &[crate::ConsumedStimulusCut],
) -> bool {
    ((source_run_id == Some(run) || retry.is_some_and(|id| source_record_ids.contains(&id)))
        && source_sequence <= admitted)
        || controls
            .iter()
            .any(|cut| source_record_ids.contains(&cut.stimulus_record_id))
}

/// Bind an explicit selection to the original accepted input. A later steering
/// message must not inherit a reply target it did not select.
pub(super) fn bind_selected_reply(material: &mut ContextMaterial) -> Result<(), ContextPlanError> {
    let Some(binding) = material
        .dialogue_execution_context
        .as_ref()
        .and_then(|v| v.reply_binding.as_ref())
    else {
        return Ok(());
    };
    let mut roots = material.entries.iter_mut().filter(|entry| {
        assigned(
            entry,
            material.run_context.run_id,
            material.admitted_sequence,
            material.retry_stimulus_record_id,
            &[],
        )
    });
    let root = roots.next().ok_or_else(ContextPlanError::invariant)?;
    if roots.next().is_some() {
        return Err(ContextPlanError::invariant());
    }
    root.message
        .content
        .insert(0, CanonicalContentPart::Text(reply::material(binding)?));
    Ok(())
}

pub(super) fn retain<'a>(
    material: &ContextMaterial,
    logical: &[&'a ContextEntry],
    retained: Vec<&'a ContextEntry>,
    compacted: Vec<&'a ContextEntry>,
) -> Result<(Vec<&'a ContextEntry>, Vec<&'a ContextEntry>), ContextPlanError> {
    retain_units(logical, retained, compacted, |entry| {
        protected(material, entry)
    })
}

fn retain_units<'a>(
    logical: &[&'a ContextEntry],
    retained: Vec<&'a ContextEntry>,
    compacted: Vec<&'a ContextEntry>,
    protected: impl Fn(&ContextEntry) -> bool,
) -> Result<(Vec<&'a ContextEntry>, Vec<&'a ContextEntry>), ContextPlanError> {
    if compacted.is_empty() {
        return Ok((retained, compacted));
    }
    let mut keep = retained
        .iter()
        .map(|entry| entry.source_sequence)
        .collect::<BTreeSet<_>>();
    for unit in atomic_context_units(logical, false)? {
        if logical[unit.start..unit.end]
            .iter()
            .any(|entry| protected(entry))
        {
            keep.extend(
                logical[unit.start..unit.end]
                    .iter()
                    .map(|e| e.source_sequence),
            );
        }
    }
    Ok(logical
        .iter()
        .copied()
        .partition(|entry| keep.contains(&entry.source_sequence)))
}

#[cfg(test)]
mod tests;
