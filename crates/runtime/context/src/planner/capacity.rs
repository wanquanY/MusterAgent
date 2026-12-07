//! Recovery selection is structural. Local token estimates never authorize a
//! capacity retry under @7; @8 also admits measured-input threshold compaction.
use super::*;
use musteragent_runtime_contract::ErrorCode;
use musteragent_runtime_model::CanonicalRole;

pub(super) fn select<'a>(
    entries: &[&'a ContextEntry],
) -> Result<(Vec<&'a ContextEntry>, Vec<&'a ContextEntry>), ContextPlanError> {
    let units = atomic_context_units(entries, false)?;
    // Keep the most recent complete exchange and progressively summarize the
    // older half. No call/result pair can straddle this boundary.
    let split = if units.len() > 1 {
        units[units.len().div_ceil(2)].start
    } else {
        0
    };
    Ok((entries[split..].to_vec(), entries[..split].to_vec()))
}

/// A soft trigger may compact closed history. Only hard capacity pressure
/// permits summarizing completed exchanges within the still-active turn.
pub(super) fn select_native<'a>(
    protected: impl Fn(&ContextEntry) -> bool,
    entries: &[&'a ContextEntry],
    recover: bool,
    required_savings: u64,
) -> Result<(Vec<&'a ContextEntry>, Vec<&'a ContextEntry>), ContextPlanError> {
    // Dialogue pages and host events have separate owners. Their placement
    // before the assignment cannot turn them into an old, compactable turn.
    let all = entries;
    let ledger: Vec<_> = all
        .iter()
        .copied()
        .filter(|entry| entry.history_page.is_none() && entry.runtime_events.is_empty())
        .collect();
    let entries = ledger.as_slice();
    let units = atomic_context_units(entries, false)?;
    let partition = |split: usize| {
        let compacted: BTreeSet<_> = entries[..split].iter().map(|e| e.source_sequence).collect();
        all.iter()
            .copied()
            .partition(|entry| !compacted.contains(&entry.source_sequence))
    };
    let eligible = |entry: &ContextEntry| !protected(entry);
    let active = units.iter().position(|unit| {
        entries[unit.start..unit.end]
            .iter()
            .any(|entry| !eligible(entry))
    });
    if let Some(start) = active.map(|index| units[index].start)
        && entries[..start].iter().any(|entry| eligible(entry))
    {
        let mut last_for_run = std::collections::BTreeMap::new();
        for (index, entry) in entries[..start].iter().enumerate() {
            if let Some(run) = entry.source_run_id {
                last_for_run.insert(run, index + 1);
            }
        }
        let mut source_tokens = 0u64;
        let mut complete_through = 0;
        let mut split = start;
        for unit in units.iter().take_while(|unit| unit.end <= start) {
            let group = &entries[unit.start..unit.end];
            source_tokens = source_tokens.saturating_add(estimate_entries(group));
            for entry in group {
                if let Some(end) = entry.source_run_id.and_then(|run| last_for_run.get(&run)) {
                    complete_through = complete_through.max(*end);
                }
            }
            let next_turn =
                unit.end == start || entries[unit.end].message.role == CanonicalRole::User;
            if next_turn
                && unit.end >= complete_through
                && enough_summary_savings(source_tokens, required_savings)
            {
                split = unit.end;
                break;
            }
        }
        return Ok(partition(split));
    }
    if !recover {
        return Ok(partition(0));
    }
    let Some(newest) = units.last() else {
        return Ok(partition(0));
    };
    let mut saved = 0;
    let mut split = newest.start;
    for unit in units.iter().take_while(|unit| unit.end <= newest.start) {
        let group = &entries[unit.start..unit.end];
        if group.iter().any(|entry| protected(entry)) {
            continue;
        }
        saved = u64::saturating_add(saved, estimate_entries(group));
        if enough_summary_savings(saved, required_savings) {
            split = unit.end;
            break;
        }
    }
    Ok(partition(split))
}

// The model-capacity policy targets a quarter of the selected source for its summary.
pub(super) fn enough_summary_savings(source_tokens: u64, required_savings: u64) -> bool {
    source_tokens.saturating_sub((source_tokens / 4).max(1)) >= required_savings.max(1)
}

/// Capacity recovery moves large text into `context_read` references; the
/// originals stay stored and readable. A tool result over 4 KiB always moves.
/// A user message moves when its text alone exceeds `user_text_limit` (half
/// the body target): it cannot travel inline beside the instructions, tools
/// and history.
pub(super) fn bounded_entries(
    entries: &[&ContextEntry],
    user_text_limit: u64,
) -> Result<Vec<ContextEntry>, ContextPlanError> {
    let mut output = entries
        .iter()
        .map(|entry| (*entry).clone())
        .collect::<Vec<_>>();
    for entry in &mut output {
        if !entry.runtime_events.is_empty() || entry.history_page.is_some() {
            continue;
        }
        let mut bytes = 0u64;
        for part in &entry.message.content {
            if let CanonicalContentPart::Text(text) = part {
                bytes = bytes.saturating_add(text.as_str().len() as u64);
            }
        }
        let (schema_version, reason, instruction) = match entry.message.role {
            CanonicalRole::Tool if bytes > 4096 => (
                "musteragent.context.tool-result-reference.v1",
                "Provider context capacity recovery; the original tool outcome remains stored.",
                "Use context_read with this record_id, offset 0 and max_bytes to inspect the original result. Follow next_offset for more. This reference is not a new execution or a success claim.",
            ),
            CanonicalRole::User if bytes > user_text_limit => (
                "musteragent.context.user-message-reference.v1",
                "This user message is too large to send inline; the original message remains stored.",
                "Use context_read with this record_id, offset 0 and max_bytes to read the user's message. Follow next_offset for more before you answer it.",
            ),
            _ => continue,
        };
        let record_id = entry
            .source_record_ids
            .last()
            .ok_or_else(ContextPlanError::invariant)?;
        let mut card = serde_json::json!({
            "schema_version": schema_version,
            "omitted_from_inline_context": true,
            "reason": reason,
            "record_id": record_id.to_string(),
            "instruction": instruction,
        });
        if entry.message.role == CanonicalRole::User {
            card["byte_length"] = bytes.into();
        }
        let message = serde_json::to_string(&card).map_err(|_| ContextPlanError::invariant())?;
        let mut reference = Some(CanonicalContentPart::Text(
            ModelText::new(message).map_err(|_| ContextPlanError::invariant())?,
        ));
        // Offload only text. Image/file parts retain their original identity and
        // order; a text-size recovery must not silently discard other evidence.
        entry.message.content = std::mem::take(&mut entry.message.content)
            .into_iter()
            .filter_map(|part| match part {
                CanonicalContentPart::Text(_) => reference.take(),
                other => Some(other),
            })
            .collect();
        entry.continuation_delta_for = None;
    }
    Ok(output)
}

pub(super) fn exceeded() -> ContextPlanError {
    ContextPlanError {
        early_provider_cause: None,
        code: ErrorCode::ModelContextExceeded,
        retryable: false,
        retry_after_ms: None,
    }
}

/// Effective wire-encoded request body budget for the next model invocation.
///
/// A verified capacity rejection teaches the Run a smaller budget:
/// `min(route_limit, floor(0.70 * rejected_encoded_body_bytes))`.
/// - An HTTP 413 (`RequestBodyTooLarge`) is a fact of the whole Run: the
///   smallest rejected body bounds every later plan.
/// - An explicit context-window overflow bounds the recovery plan only.
///
/// Each further rejection is smaller than the last, so recovery shrinks the
/// request geometrically until it fits or nothing is left to shrink. Before any
/// rejection, returns the route's signed `request.max_body_bytes` (defaulting
/// to `DEFAULT_MAX_REQUEST_BODY_BYTES` for snapshots without the parameter).
#[must_use]
pub fn effective_max_body_bytes(
    route: &musteragent_model::ModelRoute,
    material: &crate::ContextMaterial,
) -> u64 {
    let learned_rejected = learned_rejected_body_bytes(
        material.run_request_too_large_rejected_bytes,
        material.context_capacity_cause,
        material.rejected_encoded_body_bytes,
    );
    effective_max_body_bytes_for(route, learned_rejected)
}

fn learned_rejected_body_bytes(
    run_request_too_large_rejected_bytes: Option<u64>,
    cause: Option<crate::ContextCapacityCause>,
    active_rejected_encoded_body_bytes: Option<u64>,
) -> Option<u64> {
    let active_rejected = cause.and(active_rejected_encoded_body_bytes);
    match (run_request_too_large_rejected_bytes, active_rejected) {
        (Some(run_min), Some(active)) => Some(run_min.min(active)),
        (run_min, active) => run_min.or(active),
    }
}

fn effective_max_body_bytes_for(
    route: &musteragent_model::ModelRoute,
    learned_rejected_encoded_body_bytes: Option<u64>,
) -> u64 {
    let route_limit = musteragent_model::RequestBodyProfile::from_route(route).map_or(
        musteragent_model::DEFAULT_MAX_REQUEST_BODY_BYTES,
        |profile| profile.max_body_bytes,
    );
    if let Some(rejected) = learned_rejected_encoded_body_bytes {
        let reduced = ((u128::from(rejected) * 7) / 10) as u64;
        return route_limit.min(reduced);
    }
    route_limit
}

/// No local delta, output tokens, or cumulative billing count enters this gate.
pub(super) fn measured_trigger(
    entries: &[&ContextEntry],
    measured: Option<&crate::MeasuredContextUsage>,
    route: &musteragent_model::ModelRoute,
    threshold: u64,
) -> Result<bool, ContextPlanError> {
    // Aggregated physical request costs cannot authorize context compaction.
    if route
        .capabilities
        .iter()
        .any(|flag| flag.as_str() == "usage_aggregates_requests")
    {
        return Ok(false);
    }
    let Some(measured) = measured else {
        return Ok(false);
    };
    if measured.input_tokens < threshold {
        return Ok(false);
    }
    if let Some(origin) = &measured.recovery_origin {
        let hash = musteragent_model::SignedModelRouteHash::digest(route)
            .map_err(|_| ContextPlanError::invariant())?;
        return Ok(origin.model_route_ref == route.route_ref
            && origin.route_identity_hash == hash
            && origin.requested_model_key.as_str() == route.resolved_model_key
            && origin.response_model_key.as_str() == route.resolved_model_key);
    }
    target_route_owns_usage_anchor(entries, measured.source_sequence, route)
}

#[cfg(test)]
mod tests {
    use super::super::tests::{assistant_tool_entry, content_ref, user_entry};
    use super::*;
    #[test]
    fn closed_tail_replays_free_assistant_output_once_after_a_proven_publication() {
        let mut result = user_entry(3, "published");
        result.message.role = CanonicalRole::Tool;
        let receipt = result.source_record_ids[0];
        let mut private = user_entry(4, "after the visible bubble");
        private.message.role = CanonicalRole::Assistant;
        let entries = vec![result.clone(), private.clone()];
        assert_eq!(
            crate::conversation_history_segment(&entries, None, Some(receipt), false),
            Some(vec![result.clone()])
        );
        assert_eq!(
            crate::conversation_history_segment(&entries, None, Some(receipt), true),
            Some(entries.clone())
        );
        assert_eq!(
            crate::conversation_history_segment(
                &entries,
                Some(result.source_sequence),
                Some(receipt),
                true
            ),
            Some(vec![private])
        );
        assert_eq!(
            crate::conversation_history_segment(&entries, None, None, true),
            Some(entries.clone())
        );
        assert!(crate::conversation_history_segment(&entries, None, None, false).is_none());
        assert!(
            crate::conversation_history_segment(
                &entries,
                None,
                Some(musteragent_identity::LedgerRecordId::generate()),
                true
            )
            .is_none()
        );
    }

    #[test]
    fn structural_selection_preserves_atomic_calls_and_durable_large_results() {
        let user = user_entry(1, &"constraint ".repeat(5000));
        let call = assistant_tool_entry(2, &["call-a"]);
        let mut result = user_entry(3, &"🦀 oversized result ".repeat(5000));
        result.message.role = CanonicalRole::Tool;
        result.message.tool_call_id = Some(call.message.tool_calls[0].call_id.clone());
        let image = CanonicalContentPart::Image(content_ref(b"original image"));
        result.message.content.push(image.clone());
        let refs = vec![&user, &call, &result];
        let (tail, prefix) = select(&refs).expect("valid context capacity fixture");
        assert_eq!(prefix.len(), 1);
        assert_eq!(tail.len(), 2);
        let bounded = bounded_entries(&tail, u64::MAX).expect("valid context capacity fixture");
        assert_eq!(bounded[0], call);
        assert_eq!(bounded[1].message.tool_call_id, result.message.tool_call_id);
        assert_eq!(bounded[1].source_record_ids, result.source_record_ids);
        assert_eq!(bounded[1].message.content[1], image);
        let CanonicalContentPart::Text(text) = &bounded[1].message.content[0] else {
            panic!()
        };
        let reference: serde_json::Value =
            serde_json::from_str(text.as_str()).expect("valid context capacity fixture");
        assert_eq!(
            reference["record_id"],
            result
                .source_record_ids
                .last()
                .expect("valid context capacity fixture")
                .to_string()
        );
        let all = vec![&user, &call, &result];
        let bounded = bounded_entries(&all, 4096).expect("valid context capacity fixture");
        let CanonicalContentPart::Text(text) = &bounded[0].message.content[0] else {
            panic!()
        };
        let card: serde_json::Value =
            serde_json::from_str(text.as_str()).expect("user message reference");
        assert_eq!(
            card["schema_version"],
            "musteragent.context.user-message-reference.v1"
        );
        assert_eq!(
            card["record_id"],
            user.source_record_ids
                .last()
                .expect("user record")
                .to_string()
        );
        assert_eq!(card["byte_length"], "constraint ".repeat(5000).len());
        assert_eq!(
            bounded_entries(&all, u64::MAX).expect("valid context capacity fixture")[0],
            user,
            "a user message within the limit stays inline"
        );
        assert_eq!(user.message.content[0], refs[0].message.content[0]);
        assert!(
            matches!(&result.message.content[0],CanonicalContentPart::Text(text) if text.as_str().len()>4096)
        );
    }

    #[test]
    fn effective_max_body_bytes_uses_route_limit_or_seventy_percent_after_a_rejection() {
        use crate::ContextCapacityCause;
        use musteragent_model::{
            DEFAULT_MAX_REQUEST_BODY_BYTES, MAX_REQUEST_BODY_BYTES_PARAMETER, ModelParameter,
        };

        let mut route = crate::planner::tests::model_route();
        // Absent parameter defaults to 16 MiB.
        assert_eq!(
            effective_max_body_bytes_for(&route, None),
            DEFAULT_MAX_REQUEST_BODY_BYTES
        );

        // Explicit signed limit (20 MiB).
        let twenty_mib = 20 * 1024 * 1024;
        route.parameters.insert(
            musteragent_identity::DottedKey::new(MAX_REQUEST_BODY_BYTES_PARAMETER)
                .expect("parameter key"),
            ModelParameter::Int(twenty_mib as i64),
        );
        assert_eq!(effective_max_body_bytes_for(&route, None), twenty_mib);

        // Learned 413 below route limit after 0.7x reduction uses 70% of rejected.
        assert_eq!(
            effective_max_body_bytes_for(&route, Some(10_000_000)),
            7_000_000
        );

        // Learned 413 whose 0.7x still exceeds route limit is capped at route limit.
        assert_eq!(
            effective_max_body_bytes_for(&route, Some(40_000_000)),
            twenty_mib
        );

        // 1. A token overflow bounds its recovery plan to 70% of the rejected body.
        assert_eq!(
            effective_max_body_bytes_for(
                &route,
                learned_rejected_body_bytes(
                    None,
                    Some(ContextCapacityCause::ContextWindowExceeded),
                    Some(10_000_000),
                ),
            ),
            7_000_000
        );
        // ...and teaches nothing once its recovery has cleared.
        assert_eq!(
            effective_max_body_bytes_for(
                &route,
                learned_rejected_body_bytes(None, None, Some(10_000_000)),
            ),
            twenty_mib
        );

        // 2. Active RequestBodyTooLarge without recorded encoded bytes falls back to route limit.
        assert_eq!(
            effective_max_body_bytes_for(
                &route,
                learned_rejected_body_bytes(
                    None,
                    Some(ContextCapacityCause::RequestBodyTooLarge),
                    None,
                ),
            ),
            twenty_mib
        );

        // 3. Run-scoped 413 limit persists for later plans AFTER recovery clears.
        assert_eq!(
            effective_max_body_bytes_for(
                &route,
                learned_rejected_body_bytes(Some(18_000_000), None, None),
            ),
            12_600_000
        );

        // 4. Both Run-scoped and active 413 present -> takes the tighter minimum.
        assert_eq!(
            effective_max_body_bytes_for(
                &route,
                learned_rejected_body_bytes(
                    Some(18_000_000),
                    Some(ContextCapacityCause::RequestBodyTooLarge),
                    Some(15_000_000),
                ),
            ),
            10_500_000
        );
    }
}
