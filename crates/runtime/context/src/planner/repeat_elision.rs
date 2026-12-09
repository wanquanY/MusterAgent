//! Repeated Tool exchanges of earlier Runs are not shown to the model again
//! (`tool-driven-execution-and-delivery` §6.1).
//!
//! A model continues the patterns it sees in its own history. An earlier Run
//! that polled a status hundreds of times, or published the same "standing
//! by" message again and again, teaches every later Run to do the same. Those
//! repeats carry no information, so the provider history leaves them out:
//!
//! - an exchange whose every call and result equals an earlier exchange of
//!   the same Run is a pure repeat;
//! - a status read (`jobs.*`, `sessions.list`, `sessions.inspect`,
//!   `delegation.inspect`, `tasks.*`, `sandbox.operation.inspect`) describes
//!   one moment: only the latest read with the same arguments is kept;
//! - a publication with the same arguments as an earlier one of the same Run
//!   sent the user nothing new: only the first is kept.
//!
//! Only the provider projection changes. The Ledger, compaction coverage and
//! retained record identities keep every entry, so a summary or `context_read`
//! still covers them. The current Run is never elided: its own repeats are
//! what the no-progress fuse and the model itself must see. The decision reads
//! only entries before the current Run's first model output, which no later
//! fact changes, so every request of a Run renders the same bytes.

use std::collections::{BTreeMap, BTreeSet};

use musteragent_identity::RunId;
use musteragent_runtime_model::{CanonicalContentPart, CanonicalRole};

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Family {
    StateView,
    Publication,
    Other,
}

const STATE_VIEW_KEYS: &[&str] = &[
    "jobs.status",
    "sessions.list",
    "sessions.inspect",
    "delegation.inspect",
    "delegation.status",
    "sandbox.operation.inspect",
    "tasks.list",
    "tasks.inspect",
    "tasks.executions.list",
];
const STATE_VIEW_WIRES: &[&str] = &[
    "jobs_status",
    "sessions_list",
    "sessions_inspect",
    "delegation_inspect",
    "delegation_status",
    "sandbox_operation_inspect",
    "tasks_list",
    "tasks_inspect",
    "tasks_executions_list",
];
const PUBLICATION_KEYS: &[&str] = &["dialogue.publish"];
const PUBLICATION_WIRES: &[&str] = &["dialogue_publish"];

fn family(tools: &[CanonicalToolDefinition], wire: &str) -> Family {
    let logical = tools
        .iter()
        .find(|tool| tool.name.as_str() == wire || tool.model_name.as_str() == wire)
        .map(|tool| {
            let key = tool.key.as_str();
            key.split_once('@').map_or(key, |(logical, _)| logical)
        });
    let (keys, wires) = match logical {
        Some(key) => (
            STATE_VIEW_KEYS.contains(&key),
            PUBLICATION_KEYS.contains(&key),
        ),
        None => (
            STATE_VIEW_WIRES.contains(&wire),
            PUBLICATION_WIRES.contains(&wire),
        ),
    };
    match (keys, wires) {
        (true, _) => Family::StateView,
        (_, true) => Family::Publication,
        _ => Family::Other,
    }
}

fn text(message: &musteragent_runtime_model::CanonicalMessage) -> String {
    message
        .content
        .iter()
        .filter_map(|part| match part {
            CanonicalContentPart::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// One Assistant Tool-call entry and the indices of its Tool results.
struct Exchange {
    run: RunId,
    assistant: usize,
    results: Vec<usize>,
    calls: Vec<(String, String)>,
    outcome: Vec<String>,
}

/// The entries the provider history shows: `entries` minus the repeated
/// exchanges of Runs other than `current`.
pub(super) fn visible<'a>(
    entries: &[&'a ContextEntry],
    tools: &[CanonicalToolDefinition],
    current: RunId,
) -> Vec<&'a ContextEntry> {
    let elided = elided(entries, tools, current);
    if elided.is_empty() {
        return entries.to_vec();
    }
    entries
        .iter()
        .enumerate()
        .filter(|(index, _)| !elided.contains(index))
        .map(|(_, entry)| *entry)
        .collect()
}

fn elided(
    entries: &[&ContextEntry],
    tools: &[CanonicalToolDefinition],
    current: RunId,
) -> BTreeSet<usize> {
    // Facts before the current Run's first model output are fixed for the
    // whole Run.
    let horizon = entries
        .iter()
        .position(|entry| {
            entry.source_run_id == Some(current) && entry.message.role == CanonicalRole::Assistant
        })
        .unwrap_or(entries.len());
    let mut exchanges = Vec::new();
    let mut open: BTreeMap<String, usize> = BTreeMap::new();
    for (index, entry) in entries[..horizon].iter().enumerate() {
        if entry.history_page.is_some() || !entry.runtime_events.is_empty() {
            continue;
        }
        let Some(run) = entry.source_run_id.filter(|run| *run != current) else {
            continue;
        };
        let message = &entry.message;
        if message.role == CanonicalRole::Assistant && !message.tool_calls.is_empty() {
            // Visible text is something the model said; keep it.
            if !text(message).trim().is_empty() {
                continue;
            }
            for call in &message.tool_calls {
                open.insert(call.call_id.as_str().to_owned(), exchanges.len());
            }
            exchanges.push(Exchange {
                run,
                assistant: index,
                results: Vec::new(),
                calls: message
                    .tool_calls
                    .iter()
                    .map(|call| {
                        (
                            call.name.as_str().to_owned(),
                            // Objects are ordered maps: equal arguments print equally.
                            format!("{:?}", call.arguments),
                        )
                    })
                    .collect(),
                outcome: Vec::new(),
            });
        } else if message.role == CanonicalRole::Tool
            && let Some(call) = &message.tool_call_id
            && let Some(&exchange) = open.get(call.as_str())
            && exchanges[exchange].run == run
        {
            exchanges[exchange].results.push(index);
            exchanges[exchange].outcome.push(text(message));
        }
    }
    let mut elided = BTreeSet::new();
    let mut seen: BTreeSet<(CallsKey<'_>, &[String])> = BTreeSet::new();
    let mut first_publication: BTreeSet<CallsKey<'_>> = BTreeSet::new();
    let mut last_view: BTreeMap<CallsKey<'_>, usize> = BTreeMap::new();
    for (ordinal, exchange) in exchanges.iter().enumerate() {
        // A partial exchange (results missing) is never elided.
        if exchange.results.len() != exchange.calls.len() {
            continue;
        }
        let families: BTreeSet<_> = exchange
            .calls
            .iter()
            .map(|(wire, _)| family(tools, wire))
            .map(|family| family as u8)
            .collect();
        let calls = exchange.calls.as_slice();
        if families == BTreeSet::from([Family::StateView as u8]) {
            // A later read with the same arguments supersedes this one.
            if let Some(previous) = last_view.insert((exchange.run, calls), ordinal) {
                mark(&mut elided, &exchanges[previous]);
            }
            continue;
        }
        let repeat = !seen.insert(((exchange.run, calls), exchange.outcome.as_slice()));
        let publication_repeat = families == BTreeSet::from([Family::Publication as u8])
            && !first_publication.insert((exchange.run, calls));
        if repeat || publication_repeat {
            mark(&mut elided, exchange);
        }
    }
    elided
}

/// One Run's calls, each a (wire name, arguments) pair, in call order.
type CallsKey<'a> = (RunId, &'a [(String, String)]);

fn mark(elided: &mut BTreeSet<usize>, exchange: &Exchange) {
    elided.insert(exchange.assistant);
    elided.extend(exchange.results.iter().copied());
}

#[cfg(test)]
#[path = "repeat_elision/tests.rs"]
mod tests;
