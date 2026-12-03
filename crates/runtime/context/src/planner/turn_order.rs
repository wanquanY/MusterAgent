//! Presentation order for serialized root Chat turns and consumed Run-control
//! stimuli.

use std::collections::BTreeMap;

use musteragent_activity::ActivityKind;
use musteragent_identity::{ConversationSeq, LedgerRecordId, RunId};
use musteragent_runtime_model::CanonicalRole;

use crate::{ConsumedStimulusCut, ContextEntry, ContextEntryOutline, ContextMaterial};

/// What turn ordering reads from one entry. Bounded material orders its
/// hydrated entries together with the entries it left unhydrated, so the
/// hydrated ones keep exactly the positions complete material gives them.
pub(super) trait TurnSource<'a>: Copy {
    fn sequence(self) -> ConversationSeq;
    fn run(self) -> Option<RunId>;
    fn records(self) -> &'a [LedgerRecordId];
    fn opens_turn(self) -> bool;
}

impl<'a> TurnSource<'a> for &'a ContextEntry {
    fn sequence(self) -> ConversationSeq {
        self.source_sequence
    }
    fn run(self) -> Option<RunId> {
        self.source_run_id
    }
    fn records(self) -> &'a [LedgerRecordId] {
        &self.source_record_ids
    }
    fn opens_turn(self) -> bool {
        self.message.role == CanonicalRole::User
    }
}

#[derive(Clone, Copy)]
enum MaterialEntry<'a> {
    Hydrated(&'a ContextEntry),
    Omitted(&'a ContextEntryOutline),
}

impl<'a> TurnSource<'a> for MaterialEntry<'a> {
    fn sequence(self) -> ConversationSeq {
        match self {
            Self::Hydrated(entry) => entry.source_sequence,
            Self::Omitted(outline) => outline.source_sequence,
        }
    }
    fn run(self) -> Option<RunId> {
        match self {
            Self::Hydrated(entry) => entry.source_run_id,
            Self::Omitted(outline) => outline.source_run_id,
        }
    }
    fn records(self) -> &'a [LedgerRecordId] {
        match self {
            Self::Hydrated(entry) => &entry.source_record_ids,
            Self::Omitted(outline) => &outline.source_record_ids,
        }
    }
    fn opens_turn(self) -> bool {
        match self {
            Self::Hydrated(entry) => entry.message.role == CanonicalRole::User,
            Self::Omitted(outline) => outline.opens_turn,
        }
    }
}

/// Hydrated and omitted entries in one presentation order, as complete
/// material holds them. Both lists are in presentation order already.
fn material_entries<'a>(
    entries: &'a [ContextEntry],
    omitted: &'a [ContextEntryOutline],
) -> Vec<MaterialEntry<'a>> {
    let mut merged = Vec::with_capacity(entries.len() + omitted.len());
    let mut omitted = omitted.iter().peekable();
    for entry in entries {
        while let Some(outline) =
            omitted.next_if(|outline| outline.presentation_order < entry.presentation_order)
        {
            merged.push(MaterialEntry::Omitted(outline));
        }
        merged.push(MaterialEntry::Hydrated(entry));
    }
    merged.extend(omitted.map(MaterialEntry::Omitted));
    merged
}

/// Restores execution-turn order without rewriting immutable Ledger order.
///
/// Root Chat Runs are serialized, but several user turns may be durably
/// admitted before the predecessor Run commits its answer. The target Run's
/// admission stimulus must therefore be presented after predecessor suffixes
/// and before its own model/tool suffix. Other activity kinds retain exact
/// Ledger presentation order for their admission.
///
/// Independently of the admission case, a typed Run-control stimulus
/// (follow-up or steering) may be durably admitted while an older model
/// invocation is still in flight and then consumed only after that invocation
/// committed its reply. The immutable Ledger therefore orders the stimulus
/// *before* the old reply, while causally it belongs to the next logical turn.
/// The durable `ControlConsumed` cut anchors the stimulus' presentation to its
/// real consumption boundary so the next model request does not end in
/// Assistant history. Consumption is confirmed only by a successful
/// submission; an unconsumed control message never reaches the material, and a
/// consumed one survives retries and replanning because the cut is reloaded
/// from the Ledger every iteration.
pub(super) fn order_entries_for_run_turn(material: &ContextMaterial) -> Vec<&ContextEntry> {
    order_for_run_turn(
        &material.entries,
        &material.omitted_entries,
        TurnScope {
            serial_chat: material.run_context.activity_kind == ActivityKind::Chat
                && (material.run_context.parent_run_id.is_none()
                    || material.retry_stimulus_record_id.is_some()),
            run_id: material.run_context.run_id,
            admitted_sequence: material.admitted_sequence,
            retry_stimulus_record_id: material.retry_stimulus_record_id,
            consumed_stimulus_cuts: &material.consumed_stimulus_cuts,
        },
    )
}

/// What [`order_entries_for_run_turn`] reads from the material besides its
/// entries.
pub(super) struct TurnScope<'a> {
    pub(super) serial_chat: bool,
    pub(super) run_id: RunId,
    pub(super) admitted_sequence: ConversationSeq,
    pub(super) retry_stimulus_record_id: Option<LedgerRecordId>,
    pub(super) consumed_stimulus_cuts: &'a [ConsumedStimulusCut],
}

/// Orders `entries` among the `omitted` entries complete material would also
/// hold, then leaves the omitted ones out: each hydrated entry keeps exactly
/// the position complete material gives it.
pub(super) fn order_for_run_turn<'a>(
    entries: &'a [ContextEntry],
    omitted: &'a [ContextEntryOutline],
    scope: TurnScope<'_>,
) -> Vec<&'a ContextEntry> {
    let entries = material_entries(entries, omitted);
    let ordered = if scope.serial_chat {
        order_serial_chat_turn(
            entries,
            scope.run_id,
            scope.admitted_sequence,
            scope.retry_stimulus_record_id,
        )
    } else {
        entries
    };
    // Omitted entries never reach the request: the reused baseline drops them.
    let mut ordered = order_consumed_stimuli(ordered, scope.consumed_stimulus_cuts)
        .into_iter()
        .filter_map(|entry| match entry {
            MaterialEntry::Hydrated(entry) => Some(entry),
            MaterialEntry::Omitted(_) => None,
        })
        .collect::<Vec<_>>();
    // Importing an earlier dialogue page appends a ledger record to the current Run.
    // Select, compact and present that page at its original dialogue position.
    ordered.sort_by_key(|entry| {
        entry
            .history_page
            .as_ref()
            .map_or((1, 0), |page| (0, page.from_seq))
    });
    ordered
}

/// Presents each consumed control stimulus at its durable consumption cut.
///
/// Only the Run's own consumed follow-up/steering messages carry a cut, so
/// sibling Runs and other sources keep their exact positions. Relative order
/// between multiple stimuli follows their consumption cuts (and stable Ledger
/// order within one cut); everything durable before a cut, including the reply
/// of the invocation the stimulus interrupted, stays ahead of it.
pub(super) fn order_consumed_stimuli<'entry, T: TurnSource<'entry>>(
    entries: Vec<T>,
    cuts: &[ConsumedStimulusCut],
) -> Vec<T> {
    if cuts.is_empty() {
        return entries;
    }
    let cut_by_record = cuts
        .iter()
        .map(|cut| (cut.stimulus_record_id, cut.consumed_sequence))
        .collect::<BTreeMap<_, _>>();
    let mut positioned = Vec::with_capacity(entries.len());
    let mut deferred = Vec::new();
    for entry in entries {
        let cut = entry
            .opens_turn()
            .then(|| {
                entry
                    .records()
                    .iter()
                    .find_map(|record_id| cut_by_record.get(record_id).copied())
            })
            .flatten();
        match cut {
            // The stimulus is anchored at its consumption boundary, not at its
            // earlier durable admission position.
            Some(cut) => deferred.push((cut, entry)),
            None => positioned.push((entry.sequence(), entry)),
        }
    }
    for (cut, entry) in deferred {
        // Insert after the last entry anchored at or before the cut. No kept
        // entry can share the cut's exact sequence (the consumption record is
        // not a message entry), so `<=` only ties with stimuli consumed by the
        // same fence, preserving their stable Ledger order.
        let insertion = positioned
            .iter()
            .rposition(|(anchor, _)| *anchor <= cut)
            .map_or(0, |index| index + 1);
        positioned.insert(insertion, (cut, entry));
    }
    positioned.into_iter().map(|(_, entry)| entry).collect()
}

pub(super) fn order_serial_chat_turn<'entry, T: TurnSource<'entry>>(
    entries: impl IntoIterator<Item = T>,
    target_run_id: RunId,
    admitted_sequence: ConversationSeq,
    retry_stimulus_record_id: Option<LedgerRecordId>,
) -> Vec<T> {
    let mut stimuli = Vec::new();
    let mut ordered = Vec::new();
    for entry in entries {
        if (entry.run() == Some(target_run_id)
            || retry_stimulus_record_id.is_some_and(|id| entry.records().contains(&id)))
            && entry.sequence() <= admitted_sequence
            && entry.opens_turn()
        {
            stimuli.push(entry);
        } else {
            ordered.push(entry);
        }
    }
    if stimuli.is_empty() {
        return ordered;
    }
    let insertion = ordered
        .iter()
        .position(|entry| {
            entry.run() == Some(target_run_id) && entry.sequence() > admitted_sequence
        })
        .unwrap_or(ordered.len());
    ordered.splice(insertion..insertion, stimuli);
    ordered
}
