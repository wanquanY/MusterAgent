//! The no-progress fuse (`tool-driven-execution-and-delivery` §6.1).
//!
//! An Agent that keeps calling tools without learning anything new spends a
//! model call per step and never ends its turn. The fuse reads committed Tool
//! facts only: a model step makes no progress when every call in it repeats a
//! call already made earlier in the window, with the same arguments and the
//! same outcome. Five such steps in a row pause the Run for the person.
//!
//! Anything new resets it: a different call, different arguments, a result
//! that changed (a job finished, a file was written, a new message id), or a
//! failure the Agent had not seen before. Long tasks that keep producing new
//! results never trip it, however many steps they take.

use std::collections::BTreeSet;

use musteragent_content_ref::Sha256;
use musteragent_runtime_contract::ErrorCode;

use crate::{ToolRecoveryStop, ToolRecoveryStopReason};

/// Consecutive model steps that changed nothing before the Run pauses.
pub const UNCHANGED_STEP_LIMIT: u32 = 5;
/// Tool calls a store reads back to evaluate the fuse. A step is judged
/// against what it could have seen earlier in this window.
pub const PROGRESS_WINDOW_CALLS: u32 = 48;

/// What one committed Tool call observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ToolObservation {
    Result(Sha256),
    Failed(ErrorCode),
    /// No settled outcome yet: always counts as new.
    Unsettled,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct CallFact {
    tool: String,
    request_hash: Sha256,
    observation: ToolObservation,
}

/// Committed calls in canonical order (oldest first), grouped by the model
/// step that requested them.
#[derive(Debug, Default)]
pub struct ToolProgressHistory {
    seen: BTreeSet<CallFact>,
    step: Vec<CallFact>,
    unchanged_steps: u32,
}

impl ToolProgressHistory {
    /// Adds one call of the current step.
    pub fn observe(&mut self, tool: &str, request_hash: Sha256, observation: ToolObservation) {
        self.step.push(CallFact {
            tool: tool.to_owned(),
            request_hash,
            observation,
        });
    }

    /// Closes the current step.
    pub fn end_step(&mut self) {
        if self.step.is_empty() {
            return;
        }
        let unchanged = self.step.iter().all(|fact| {
            fact.observation != ToolObservation::Unsettled && self.seen.contains(fact)
        });
        self.unchanged_steps = if unchanged {
            self.unchanged_steps.saturating_add(1)
        } else {
            0
        };
        self.seen.extend(self.step.drain(..));
    }

    /// The pause, when the latest steps changed nothing.
    #[must_use]
    pub fn stop(mut self) -> Option<ToolRecoveryStop> {
        self.end_step();
        (self.unchanged_steps >= UNCHANGED_STEP_LIMIT).then_some(ToolRecoveryStop {
            code: ErrorCode::AgentNoProgress,
            reason: ToolRecoveryStopReason::RepeatedWithoutProgress,
            observed_failures: self.unchanged_steps,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(value: u8) -> Sha256 {
        Sha256::digest([value])
    }

    fn step(history: &mut ToolProgressHistory, calls: &[(&str, u8, ToolObservation)]) {
        for (tool, request, observation) in calls {
            history.observe(tool, hash(*request), *observation);
        }
        history.end_step();
    }

    fn idle() -> ToolObservation {
        ToolObservation::Result(hash(7))
    }

    #[test]
    fn five_repeated_status_checks_pause_the_run() {
        let mut history = ToolProgressHistory::default();
        // The first check is new; four repeats are not yet enough.
        for _ in 0..UNCHANGED_STEP_LIMIT {
            step(&mut history, &[("jobs.status", 1, idle())]);
        }
        assert!(history.stop().is_none());
        let mut history = ToolProgressHistory::default();
        for _ in 0..=UNCHANGED_STEP_LIMIT {
            step(&mut history, &[("jobs.status", 1, idle())]);
        }
        let stop = history.stop().expect("paused");
        assert_eq!(stop.code, ErrorCode::AgentNoProgress);
        assert_eq!(stop.reason, ToolRecoveryStopReason::RepeatedWithoutProgress);
    }

    #[test]
    fn an_alternating_cycle_that_changes_nothing_also_pauses() {
        let mut history = ToolProgressHistory::default();
        let rejected = ToolObservation::Failed(ErrorCode::AgentNoProgress);
        for _ in 0..4 {
            step(&mut history, &[("jobs.status", 1, idle())]);
            step(&mut history, &[("dialogue.publish", 2, rejected)]);
        }
        assert!(history.stop().is_some());
    }

    #[test]
    fn a_changed_result_or_new_call_resets_the_count() {
        let mut history = ToolProgressHistory::default();
        for _ in 0..UNCHANGED_STEP_LIMIT {
            step(&mut history, &[("jobs.status", 1, idle())]);
        }
        // The job finished: its status changed.
        step(
            &mut history,
            &[("jobs.status", 1, ToolObservation::Result(hash(9)))],
        );
        for _ in 0..UNCHANGED_STEP_LIMIT - 1 {
            step(&mut history, &[("jobs.status", 1, idle())]);
        }
        assert!(history.stop().is_none());
    }

    #[test]
    fn long_work_that_keeps_learning_never_pauses() {
        let mut history = ToolProgressHistory::default();
        for page in 0..200u8 {
            step(
                &mut history,
                &[("files.read", page, ToolObservation::Result(hash(page)))],
            );
        }
        assert!(history.stop().is_none());
    }

    #[test]
    fn a_step_with_one_new_call_is_progress() {
        let mut history = ToolProgressHistory::default();
        for round in 0..10u8 {
            step(
                &mut history,
                &[
                    ("jobs.status", 1, idle()),
                    ("files.read", round, ToolObservation::Result(hash(round))),
                ],
            );
        }
        assert!(history.stop().is_none());
    }

    #[test]
    fn unsettled_calls_are_never_counted_as_repeats() {
        let mut history = ToolProgressHistory::default();
        for _ in 0..10 {
            step(
                &mut history,
                &[("browser.wait@1", 1, ToolObservation::Unsettled)],
            );
        }
        assert!(history.stop().is_none());
    }
}
