//! Bounded material orders its hydrated entries among the entries it left
//! unhydrated, so every hydrated entry keeps the position complete material
//! gives it, whichever subset a source hydrates.
use super::*;
use crate::ContextEntryOutline;
use crate::planner::turn_order::{TurnScope, order_for_run_turn};

/// A predecessor's suffix interleaved with the target's admission, a
/// consumed steering message, a Tool exchange and the final answer.
fn conversation(
    target: RunId,
    predecessor: RunId,
) -> (Vec<ContextEntry>, Vec<ConsumedStimulusCut>) {
    let mut predecessor_input = user_entry(1, "predecessor input");
    predecessor_input.source_run_id = Some(predecessor);
    let mut target_input = user_entry(4, "target input");
    target_input.source_run_id = Some(target);
    let mut predecessor_answer = portable_assistant_entry(10, "predecessor answer");
    predecessor_answer.source_run_id = Some(predecessor);
    let mut steering = user_entry(11, "only do the square");
    steering.source_run_id = Some(target);
    let mut call = assistant_tool_entry(12, &["call-a"]);
    call.source_run_id = Some(target);
    let mut result = entry(13, None, "result");
    result.presentation_order = ContextPresentationOrder::tool_result(call.source_sequence, 0);
    result.source_run_id = Some(target);
    let mut answer = portable_assistant_entry(15, "answer");
    answer.source_run_id = Some(target);
    let cut = ConsumedStimulusCut {
        stimulus_record_id: steering.source_record_ids[0],
        consumed_sequence: ConversationSeq::new(14).expect("cut"),
        kind: musteragent_run::RunControlKind::Steering,
    };
    let mut entries = vec![
        predecessor_input,
        target_input,
        predecessor_answer,
        steering,
        call,
        result,
        answer,
    ];
    entries.sort_by_key(|entry| entry.presentation_order);
    (entries, vec![cut])
}

#[test]
fn every_hydrated_subset_keeps_the_complete_material_order() {
    let target = RunId::generate();
    let (entries, cuts) = conversation(target, RunId::generate());
    for serial_chat in [true, false] {
        for cuts in [&cuts[..], &[]] {
            let scope = || TurnScope {
                serial_chat,
                run_id: target,
                admitted_sequence: ConversationSeq::new(6).expect("admission"),
                retry_stimulus_record_id: None,
                consumed_stimulus_cuts: cuts,
            };
            let complete = order_for_run_turn(&entries, &[], scope())
                .into_iter()
                .map(|entry| entry.source_record_ids[0])
                .collect::<Vec<_>>();
            for mask in 0_u32..(1 << entries.len()) {
                let (hydrated, omitted): (Vec<_>, Vec<_>) = entries
                    .iter()
                    .enumerate()
                    .partition(|(index, _)| mask & (1 << index) != 0);
                let hydrated = hydrated
                    .into_iter()
                    .map(|(_, entry)| entry.clone())
                    .collect::<Vec<_>>();
                let omitted = omitted
                    .into_iter()
                    .map(|(_, entry)| ContextEntryOutline::of(entry).expect("plain entry"))
                    .collect::<Vec<_>>();
                let kept = hydrated
                    .iter()
                    .map(|entry| entry.source_record_ids[0])
                    .collect::<BTreeSet<_>>();
                let bounded = order_for_run_turn(&hydrated, &omitted, scope())
                    .into_iter()
                    .map(|entry| entry.source_record_ids[0])
                    .collect::<Vec<_>>();
                assert_eq!(
                    bounded,
                    complete
                        .iter()
                        .copied()
                        .filter(|record| kept.contains(record))
                        .collect::<Vec<_>>(),
                    "serial={serial_chat} cuts={} mask={mask:07b}",
                    cuts.len()
                );
            }
        }
    }
}

#[test]
fn an_outline_carries_exactly_the_hydrated_entry_identity() {
    let run = RunId::generate();
    let mut call = assistant_tool_entry(12, &["call-a"]);
    call.source_run_id = Some(run);
    let outline = ContextEntryOutline::of(&call).expect("plain entry");
    assert_eq!(outline.source_sequence, call.source_sequence);
    assert_eq!(outline.presentation_order, call.presentation_order);
    assert_eq!(outline.source_record_ids, call.source_record_ids);
    assert_eq!(outline.source_run_id, Some(run));
    assert!(!outline.opens_turn);
    let mut page = user_entry(3, "sizing view");
    page.runtime_events.push(
        musteragent_runtime_model::CanonicalRuntimeEvent::ModelRecovery {
            source_invocation_id: InvocationId::generate(),
        },
    );
    assert!(
        ContextEntryOutline::of(&page).is_none(),
        "a Runtime observation is always hydrated"
    );
}
