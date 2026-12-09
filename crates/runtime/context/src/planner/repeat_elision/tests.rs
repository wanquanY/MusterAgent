use super::super::tests::user_entry;
use super::*;
use musteragent_runtime_model::{CanonicalToolCall, JsonValue};
use musteragent_tool::WireName;

fn run(id: u128) -> RunId {
    RunId::from_uuid(uuid::Uuid::from_u128(id)).expect("run")
}

const EARLIER: u128 = 1;
const CURRENT: u128 = 2;

#[derive(Default)]
struct History {
    entries: Vec<ContextEntry>,
    next: u64,
}

impl History {
    fn push(&mut self, run_id: u128, role: CanonicalRole, text: &str) -> &mut ContextEntry {
        self.next += 1;
        let mut entry = user_entry(self.next, text);
        entry.message.role = role;
        entry.source_run_id = Some(run(run_id));
        self.entries.push(entry);
        self.entries.last_mut().expect("entry")
    }

    fn exchange(&mut self, run_id: u128, wire: &str, arguments: &str, result: &str) {
        let call_id =
            musteragent_identity::ToolCallId::new(format!("call-{}", self.next)).expect("id");
        let object = std::collections::BTreeMap::from([(
            "value".to_owned(),
            JsonValue::String(arguments.to_owned()),
        )]);
        let call = self.push(run_id, CanonicalRole::Assistant, "call");
        call.message.content.clear();
        call.message.tool_calls = vec![CanonicalToolCall {
            call_id: call_id.clone(),
            name: WireName::new(wire).expect("wire"),
            arguments: JsonValue::Object(object),
            provider_item_ref: None,
            provider_replay_ref: None,
        }];
        let entry = self.push(run_id, CanonicalRole::Tool, result);
        entry.message.tool_call_id = Some(call_id);
        entry.message.tool_name = Some(WireName::new(wire).expect("wire"));
    }

    /// Tool results of the provider history, in order.
    fn visible_results(&self) -> Vec<String> {
        let refs: Vec<_> = self.entries.iter().collect();
        visible(&refs, &[], run(CURRENT))
            .into_iter()
            .filter(|entry| entry.message.role == CanonicalRole::Tool)
            .map(|entry| text(&entry.message))
            .collect()
    }
}

#[test]
fn an_earlier_polling_loop_shows_only_its_latest_status_and_one_message() {
    let mut history = History::default();
    history.push(EARLIER, CanonicalRole::User, "make the warehouse report");
    history.exchange(EARLIER, "sessions_spawn", "warehouse-report", "spawned");
    for _ in 0..50 {
        history.exchange(EARLIER, "jobs_status", "", "running");
        history.exchange(EARLIER, "dialogue_publish", "standing by", "receipt");
    }
    history.exchange(EARLIER, "jobs_status", "", "done");
    history.push(CURRENT, CanonicalRole::User, "thanks");
    assert_eq!(
        history.visible_results(),
        ["spawned", "receipt", "done"],
        "one spawn, the first 'standing by', and the final status"
    );
}

#[test]
fn identical_work_is_shown_once_but_changed_results_stay() {
    let mut history = History::default();
    history.push(EARLIER, CanonicalRole::User, "read");
    history.exchange(EARLIER, "file_read", "a", "A1");
    history.exchange(EARLIER, "file_read", "a", "A1");
    history.exchange(EARLIER, "file_read", "a", "A2");
    history.exchange(EARLIER, "file_read", "b", "B");
    history.push(CURRENT, CanonicalRole::User, "next");
    assert_eq!(history.visible_results(), ["A1", "A2", "B"]);
}

#[test]
fn the_current_run_and_text_bearing_steps_are_never_elided() {
    let mut history = History::default();
    history.push(EARLIER, CanonicalRole::User, "first");
    history.exchange(EARLIER, "jobs_status", "", "running");
    history
        .push(EARLIER, CanonicalRole::Assistant, "I will check again")
        .message
        .tool_calls
        .clear();
    history.exchange(EARLIER, "jobs_status", "", "running");
    history.push(CURRENT, CanonicalRole::User, "second");
    for _ in 0..3 {
        history.exchange(CURRENT, "jobs_status", "", "running");
    }
    // Earlier Run: the superseded read goes; the current Run keeps all three.
    assert_eq!(history.visible_results(), ["running"; 4]);
}

#[test]
fn repeats_in_different_runs_are_judged_separately() {
    let mut history = History::default();
    history.push(EARLIER, CanonicalRole::User, "first");
    history.exchange(EARLIER, "dialogue_publish", "hello", "receipt-1");
    history.push(3, CanonicalRole::User, "second");
    history.exchange(3, "dialogue_publish", "hello", "receipt-2");
    history.push(CURRENT, CanonicalRole::User, "third");
    assert_eq!(history.visible_results(), ["receipt-1", "receipt-2"]);
}
