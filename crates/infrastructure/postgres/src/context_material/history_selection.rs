//! Bounded history: describe every entry from folded facts and durable rows,
//! let Context Core decide whether the compaction baseline seeds the request,
//! and hydrate only the entries that request can use.
use super::tool_exchanges::ToolExchangeSources;
use super::*;
use musteragent_context::{
    ContextBaselineAdmission, ContextBaselineCandidate, ContextEntryOutline,
};

/// Every entry of complete material that a request may leave unhydrated:
/// plain messages and Tool-exchange turns and results, in one order with their sources.
pub(super) struct HistoryOutline {
    pub(super) outlines: Vec<ContextEntryOutline>,
    messages: usize,
    exchange_parts: usize,
}

impl HistoryOutline {
    pub(super) fn new(
        messages: &BTreeMap<MessageId, MessageSource>,
        exchanges: &ToolExchangeSources,
        excluded_assistant_content: &BTreeSet<ContentId>,
        model_completions: &BTreeMap<InvocationId, ModelCompletionSource>,
        assistant_origins: &BTreeMap<InvocationId, AssistantOrigin>,
    ) -> Self {
        let mut outlines = messages
            .values()
            .filter(|source| message_is_history(source, excluded_assistant_content))
            .map(|source| message_outline(source, model_completions, assistant_origins))
            .collect::<Vec<_>>();
        let message_count = outlines.len();
        outlines.extend(exchanges.outlines(assistant_origins));
        let exchange_parts = outlines.len() - message_count;
        Self {
            outlines,
            messages: message_count,
            exchange_parts,
        }
    }

    /// Context Core's hydration flags for this outline, or all of it when no
    /// reusable baseline seeds the request. `required` names records this
    /// source itself needs as entries (an accepted template's input).
    pub(super) fn select(
        &self,
        admission: Option<&dyn ContextBaselineAdmission>,
        candidate: Option<ContextBaselineCandidate<'_>>,
        required: &BTreeSet<LedgerRecordId>,
    ) -> Result<HistorySelection, PostgresContextMaterialError> {
        let flags = match (admission, candidate) {
            (Some(admission), Some(candidate)) => admission
                .hydration(&candidate)
                .map_err(PostgresContextMaterialError::Planning)?,
            _ => None,
        };
        let Some(mut flags) = flags else {
            return Ok(HistorySelection {
                flags: vec![true; self.outlines.len()],
                messages: self.messages,
                exchange_parts: self.exchange_parts,
            });
        };
        if flags.len() != self.outlines.len() {
            return Err(PostgresContextMaterialError::CorruptStateAt(
                "history_hydration_flags",
            ));
        }
        for (flag, outline) in flags.iter_mut().zip(&self.outlines) {
            *flag |= outline
                .source_record_ids
                .iter()
                .any(|record| required.contains(record));
        }
        Ok(HistorySelection {
            flags,
            messages: self.messages,
            exchange_parts: self.exchange_parts,
        })
    }
}

/// Hydration flags in [`HistoryOutline`] order.
pub(super) struct HistorySelection {
    flags: Vec<bool>,
    messages: usize,
    exchange_parts: usize,
}

impl HistorySelection {
    pub(super) fn exchange_flags(&self) -> &[bool] {
        &self.flags[self.messages..self.messages + self.exchange_parts]
    }

    /// The selected message sources; every other visible message is left out
    /// or belongs to an exchange.
    pub(super) fn messages(
        &self,
        messages: BTreeMap<MessageId, MessageSource>,
        excluded_assistant_content: &BTreeSet<ContentId>,
    ) -> BTreeMap<MessageId, MessageSource> {
        let mut flags = self.flags[..self.messages].iter();
        messages
            .into_iter()
            .filter(|(_, source)| {
                !message_is_history(source, excluded_assistant_content)
                    || flags.next().copied().unwrap_or(true)
            })
            .collect()
    }

    /// Outlines of the entries left out, in presentation order.
    pub(super) fn omitted(&self, outline: HistoryOutline) -> Vec<ContextEntryOutline> {
        let mut omitted = outline
            .outlines
            .into_iter()
            .zip(&self.flags)
            .filter_map(|(outline, hydrate)| (!hydrate).then_some(outline))
            .collect::<Vec<_>>();
        omitted.sort_by_key(|outline| outline.presentation_order);
        omitted
    }
}

/// A message is its own history entry unless an exchange or continuation owns
/// its Assistant response (`materialize_messages` skips it the same way).
fn message_is_history(source: &MessageSource, excluded: &BTreeSet<ContentId>) -> bool {
    source.role != CanonicalRole::Assistant || !excluded.contains(&source.content_ref.content_id)
}

fn message_outline(
    source: &MessageSource,
    model_completions: &BTreeMap<InvocationId, ModelCompletionSource>,
    assistant_origins: &BTreeMap<InvocationId, AssistantOrigin>,
) -> ContextEntryOutline {
    // A partial response is quoted as Runtime-owned User evidence with no
    // origin (`materialize_messages`).
    let partial = source.partial_reason.is_some();
    ContextEntryOutline {
        source_sequence: source.sequence,
        presentation_order: ContextPresentationOrder::ledger(source.sequence),
        source_record_ids: vec![source.record_id],
        source_run_id: source.source_run_id,
        opens_turn: partial || source.role == CanonicalRole::User,
        continuation_delta_for: None,
        assistant_invocation_id: if partial {
            None
        } else {
            message_assistant_origin(source, model_completions, assistant_origins)
                .map(|origin| origin.invocation_id)
        },
    }
}
