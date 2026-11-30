//! Summary provenance is part of context isolation. Cache reuse is permitted
//! only after the source selector and current branch have selected its inputs.
use std::collections::BTreeSet;
use std::sync::Arc;

use musteragent_identity::{ConversationSeq, InvocationId, LedgerRecordId};
use musteragent_runtime_snapshot::ContextSourceSelectionPolicy;

use super::authority::ProtectionScope;

use crate::{
    CONTEXT_SUMMARY_SCHEMA, ContextBaselineCandidate, ContextEntryOutline, ContextMaterial,
    ContextPlanError, ContextSummaryDocument, ISOLATED_CONTEXT_SUMMARY_SCHEMA,
    MaterializedModelActionRejection,
};

pub(super) fn summary_schema(material: &ContextMaterial) -> &'static str {
    summary_schema_for(&material.runtime_snapshot)
}

fn summary_schema_for(
    snapshot: &musteragent_runtime_snapshot::RuntimeSnapshotContent,
) -> &'static str {
    if musteragent_runtime_snapshot::uses_native_history(
        snapshot.context_policy.compaction_policy_ref.as_str(),
    ) {
        return crate::NATIVE_CONTEXT_SUMMARY_SCHEMA;
    }
    match snapshot.context_policy.effective_source_selection() {
        ContextSourceSelectionPolicy::LegacyAdmissionV1 => CONTEXT_SUMMARY_SCHEMA,
        ContextSourceSelectionPolicy::ExecutionIsolatedV1 => ISOLATED_CONTEXT_SUMMARY_SCHEMA,
    }
}

/// The baseline decision over this material, hydrated and omitted entries
/// alike. Material without a baseline has nothing to reuse or reject.
pub(super) fn can_reuse(
    material: &ContextMaterial,
    summary: Option<&ContextSummaryDocument>,
) -> bool {
    let Some(baseline) = material.previous_context.as_ref() else {
        return true;
    };
    reusable(&candidate(material, baseline, None), summary)
}

/// The candidate this material describes: the same decisions a bounded
/// source asked for before hydrating, over the entries it returned.
pub(super) fn candidate<'a>(
    material: &'a ContextMaterial,
    baseline: &'a crate::MaterializedContextBaseline,
    continuation_source_invocation_id: Option<musteragent_identity::InvocationId>,
) -> ContextBaselineCandidate<'a> {
    ContextBaselineCandidate {
        runtime_snapshot: &material.runtime_snapshot,
        run_id: material.run_context.run_id,
        admitted_sequence: material.admitted_sequence,
        retry_stimulus_record_id: material.retry_stimulus_record_id,
        consumed_stimulus_cuts: &material.consumed_stimulus_cuts,
        model_action_rejection: material.model_action_rejection.as_ref(),
        continuation_source_invocation_id,
        baseline,
        hydrated: &material.entries,
        outlines: &material.omitted_entries,
    }
}

fn reusable(
    candidate: &ContextBaselineCandidate<'_>,
    summary: Option<&ContextSummaryDocument>,
) -> bool {
    reusable_under(
        summary_schema_for(candidate.runtime_snapshot),
        ProtectionScope::of(candidate),
        candidate.hydrated,
        candidate.outlines,
        &candidate.baseline.retained_record_ids,
        summary,
    )
}

fn reusable_under(
    schema: &'static str,
    scope: ProtectionScope<'_>,
    hydrated: &[crate::ContextEntry],
    outlines: &[ContextEntryOutline],
    retained: &[LedgerRecordId],
    summary: Option<&ContextSummaryDocument>,
) -> bool {
    // An older summary may have absorbed the original assignment or a real
    // approval observation. Rebuild from authorized source instead of treating
    // that model-generated text as an equivalent lifecycle fact.
    if let Some(summary) = summary {
        let summarized = summary
            .summarized_record_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        let summarizes =
            |records: &[LedgerRecordId]| records.iter().any(|id| summarized.contains(id));
        if hydrated
            .iter()
            .any(|entry| scope.entry(entry) && summarizes(&entry.source_record_ids))
            || outlines
                .iter()
                .any(|outline| scope.outline(outline) && summarizes(&outline.source_record_ids))
        {
            return false;
        }
    }
    if schema == CONTEXT_SUMMARY_SCHEMA {
        return true;
    }
    let Some(summary) = summary else { return true };
    if summary.schema_version != schema {
        return false;
    }
    let visible = hydrated
        .iter()
        .flat_map(|entry| entry.source_record_ids.iter().copied())
        .chain(
            outlines
                .iter()
                .flat_map(|outline| outline.source_record_ids.iter().copied()),
        )
        .collect::<BTreeSet<_>>();
    // Check the complete provenance, not the bounded display excerpts. This
    // rejects a sibling/child checkpoint and an ancestor invalidated by edits.
    provenance_visible(&visible, &summary.summarized_record_ids, retained)
}

/// Which entries a request seeded by `candidate.baseline` can still use.
/// Every other entry is summarized, or was already excluded, at or before the
/// baseline's cut, and `resolve_context_baseline` would only drop it.
pub(super) struct HydrationRule<'a> {
    scope: ProtectionScope<'a>,
    source_seq_to: ConversationSeq,
    retained: BTreeSet<LedgerRecordId>,
    continuation_source_invocation_id: Option<InvocationId>,
    /// A delivery repair quotes every current-Run input and checks that its
    /// rejected candidate is no durable entry, over the whole material.
    current_run: bool,
}

impl<'a> HydrationRule<'a> {
    pub(super) fn new(candidate: &ContextBaselineCandidate<'a>) -> Self {
        Self {
            scope: ProtectionScope::of(candidate),
            source_seq_to: candidate.baseline.source_seq_to,
            retained: candidate
                .baseline
                .retained_record_ids
                .iter()
                .copied()
                .collect(),
            continuation_source_invocation_id: candidate.continuation_source_invocation_id,
            current_run: matches!(
                candidate.model_action_rejection,
                Some(MaterializedModelActionRejection::InvalidPublicDeliveryWithCandidate { .. })
            ),
        }
    }

    pub(super) fn requires(&self, outline: &ContextEntryOutline) -> bool {
        // Protected assignments are rebuilt verbatim and bind reply targets.
        self.scope.outline(outline)
            // The baseline keeps its retained records and everything after it.
            || outline.source_sequence > self.source_seq_to
            || outline
                .source_record_ids
                .iter()
                .any(|id| self.retained.contains(id))
            // An opaque continuation sends its anchor's delta from material.
            || self
                .continuation_source_invocation_id
                .is_some_and(|anchor| outline.continuation_delta_for == Some(anchor))
            || (self.current_run && outline.source_run_id == Some(self.scope.run_id))
    }
}

/// Context Core's baseline decision for a source that reads its baseline
/// first. The planner passes it to every request material read, and runs the
/// same rules again over the returned material in `prepare_request`.
pub struct ContextBaselineDecision {
    codec: Arc<dyn crate::ContextCodec>,
}

impl ContextBaselineDecision {
    #[must_use]
    pub fn new(codec: Arc<dyn crate::ContextCodec>) -> Self {
        Self { codec }
    }
}

impl crate::ContextBaselineAdmission for ContextBaselineDecision {
    fn hydration(
        &self,
        candidate: &ContextBaselineCandidate<'_>,
    ) -> Result<Option<Vec<bool>>, ContextPlanError> {
        let summary = &candidate.baseline.summary;
        musteragent_runtime_content::verify_content(&summary.content_ref, &summary.bytes)
            .map_err(|_| ContextPlanError::invariant())?;
        let summary = self.codec.decode_summary(&summary.bytes)?;
        if !reusable(candidate, Some(&summary)) {
            return Ok(None);
        }
        let rule = HydrationRule::new(candidate);
        Ok(Some(
            candidate
                .outlines
                .iter()
                .map(|outline| rule.requires(outline))
                .collect(),
        ))
    }
}

/// Entries a bounded source left unhydrated must be exactly what the reused
/// baseline drops. `validate_material` already proved none is retained,
/// protected or after the cut; like complete material in
/// `resolve_context_baseline`, none may be partially summarized either.
pub(super) fn validate_omitted(
    material: &ContextMaterial,
    summary: &ContextSummaryDocument,
) -> Result<(), ContextPlanError> {
    let summarized = summary
        .summarized_record_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    for outline in &material.omitted_entries {
        let count = outline
            .source_record_ids
            .iter()
            .filter(|id| summarized.contains(id))
            .count();
        if count > 0 && count != outline.source_record_ids.len() {
            return Err(ContextPlanError::invariant());
        }
    }
    Ok(())
}

fn provenance_visible(
    visible: &BTreeSet<musteragent_identity::LedgerRecordId>,
    summarized: &[musteragent_identity::LedgerRecordId],
    retained: &[musteragent_identity::LedgerRecordId],
) -> bool {
    !summarized.is_empty()
        && !retained.is_empty()
        && summarized
            .iter()
            .chain(retained)
            .all(|id| visible.contains(id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use musteragent_identity::LedgerRecordId;

    #[test]
    fn checkpoint_reuse_requires_every_source_not_only_recent_excerpts() {
        let old_root = LedgerRecordId::generate();
        let recent_root = LedgerRecordId::generate();
        let child = LedgerRecordId::generate();
        let selected = BTreeSet::from([old_root, recent_root]);
        assert!(provenance_visible(&selected, &[old_root], &[recent_root]));
        assert!(!provenance_visible(
            &selected,
            &[old_root, child],
            &[recent_root]
        ));
        assert!(!provenance_visible(&selected, &[old_root], &[child]));
        // A branch edit/revocation invalidates the earlier checkpoint even
        // when its retained suffix remains visible.
        assert!(!provenance_visible(
            &BTreeSet::from([recent_root]),
            &[old_root],
            &[recent_root]
        ));
        assert!(!provenance_visible(&selected, &[], &[recent_root]));
    }

    fn outline(
        sequence: u64,
        run: Option<musteragent_identity::RunId>,
    ) -> ContextEntryOutline {
        let sequence = ConversationSeq::new(sequence).expect("sequence");
        ContextEntryOutline {
            source_sequence: sequence,
            presentation_order: crate::ContextPresentationOrder::ledger(sequence),
            source_record_ids: vec![LedgerRecordId::generate()],
            source_run_id: run,
            opens_turn: true,
            continuation_delta_for: None,
            assistant_invocation_id: None,
        }
    }

    fn summary(schema: &'static str, summarized: Vec<LedgerRecordId>) -> ContextSummaryDocument {
        ContextSummaryDocument {
            schema_version: schema,
            compacted: true,
            source_seq_from: ConversationSeq::new(1).expect("from"),
            source_seq_to: ConversationSeq::new(10).expect("to"),
            summary: Some("earlier work".to_owned()),
            generator_invocation_id: None,
            previous_summary_ref: None,
            summarized_record_ids: summarized,
            file_operations: Default::default(),
            items: Vec::new(),
            omitted_item_count: 0,
        }
    }

    #[test]
    fn baseline_decision_reads_unhydrated_entries_like_hydrated_ones() {
        let run = musteragent_identity::RunId::generate();
        let scope = ProtectionScope {
            run_id: run,
            admitted_sequence: ConversationSeq::new(20).expect("admitted"),
            retry_stimulus_record_id: None,
            consumed_stimulus_cuts: &[],
        };
        let older = outline(2, Some(musteragent_identity::RunId::generate()));
        let assignment = outline(15, Some(run));
        let retained = outline(16, None);
        let outlines = vec![older.clone(), assignment.clone(), retained.clone()];
        // The summary covers only unprotected history: reusable, and an
        // isolated summary is reusable only while every record it names is
        // still visible, hydrated or not.
        let older_summary = summary(
            ISOLATED_CONTEXT_SUMMARY_SCHEMA,
            older.source_record_ids.clone(),
        );
        assert!(reusable_under(
            ISOLATED_CONTEXT_SUMMARY_SCHEMA,
            scope,
            &[],
            &outlines,
            &retained.source_record_ids,
            Some(&older_summary),
        ));
        assert!(!reusable_under(
            ISOLATED_CONTEXT_SUMMARY_SCHEMA,
            scope,
            &[],
            &outlines[1..],
            &retained.source_record_ids,
            Some(&older_summary),
        ));
        // A summary that absorbed the Run's own assignment is never reused,
        // whether or not the source hydrated that assignment.
        let absorbing = summary(
            CONTEXT_SUMMARY_SCHEMA,
            [
                older.source_record_ids.clone(),
                assignment.source_record_ids.clone(),
            ]
            .concat(),
        );
        assert!(!reusable_under(
            CONTEXT_SUMMARY_SCHEMA,
            scope,
            &[],
            &outlines,
            &retained.source_record_ids,
            Some(&absorbing),
        ));
    }

    #[test]
    fn hydration_keeps_everything_the_request_reads_beside_the_baseline() {
        let run = musteragent_identity::RunId::generate();
        let anchor = InvocationId::generate();
        let older = outline(2, Some(musteragent_identity::RunId::generate()));
        let retained = outline(3, None);
        let rule = |current_run| HydrationRule {
            scope: ProtectionScope {
                run_id: run,
                admitted_sequence: ConversationSeq::new(4).expect("admitted"),
                retry_stimulus_record_id: None,
                consumed_stimulus_cuts: &[],
            },
            source_seq_to: ConversationSeq::new(10).expect("cut"),
            retained: retained.source_record_ids.iter().copied().collect(),
            continuation_source_invocation_id: Some(anchor),
            current_run,
        };
        let plain = rule(false);
        assert!(!plain.requires(&older), "summarized history stays unread");
        assert!(plain.requires(&retained), "retained records are history");
        assert!(plain.requires(&outline(11, None)), "the tail after the cut");
        assert!(
            plain.requires(&outline(4, Some(run))),
            "the Run's own assignment is protected"
        );
        let mut own_result = outline(6, Some(run));
        own_result.opens_turn = false;
        assert!(!plain.requires(&own_result));
        own_result.continuation_delta_for = Some(anchor);
        assert!(
            plain.requires(&own_result),
            "an opaque continuation reads its delta from material"
        );
        own_result.continuation_delta_for = None;
        assert!(
            rule(true).requires(&own_result),
            "a delivery repair quotes every current-Run input"
        );
    }
}
