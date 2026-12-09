//! Closing a record its Run's terminal left Stopping. The stop acknowledgement
//! commits the Run terminal while an operation that holds a process or sandbox
//! is still Stopping; its record then outlives the Attempt and the lease. Such
//! a record admits one change only: closure. It cannot run, wait, recover or
//! move to another owner, so no fence of a live Attempt is needed to close it:
//! its own binding, its phase and its revision are the authority.
use crate::{
    ClockSample, Event, ExecutionRecord, LivenessError, Phase, RecordMutation, RecordTransition,
};

/// What closes a record its Run's terminal left Stopping.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum TerminalCleanup {
    /// The operation's stop control proved the operation stopped.
    StopConfirmed,
    /// The operation's stop control reported that no proof can arrive.
    StopUnconfirmable,
    /// The cleanup window may have passed: the cleanup task's timer, or the
    /// due pass of any process after a restart.
    CleanupDue,
}

impl ExecutionRecord {
    /// The closure `cleanup` makes of this Stopping record at `now`, or
    /// `None` while its cleanup window is still open (`CleanupDue` only).
    /// A returned transition is always `Closed`. In another clock epoch
    /// than the record's (a restarted or another process) the remaining
    /// window carries over by wall time, exactly as a passive rebind keeps
    /// it; the record keeps its owner.
    pub fn close_after_terminal(
        &self,
        cleanup: TerminalCleanup,
        now: ClockSample,
    ) -> Result<Option<RecordTransition>, LivenessError> {
        let Self::Checkpoint(checkpoint) = self else {
            return Err(LivenessError::InvalidPhase);
        };
        match checkpoint.state().phase() {
            Phase::Stopping { .. } => {}
            Phase::Closed(_) => return Err(LivenessError::ScopeClosed),
            _ => return Err(LivenessError::InvalidPhase),
        }
        let revision = self.revision();
        let mutation = match cleanup {
            TerminalCleanup::StopConfirmed => RecordMutation::Event(Event::StopConfirmed),
            TerminalCleanup::StopUnconfirmable => RecordMutation::Event(Event::StopUnconfirmable),
            TerminalCleanup::CleanupDue
                if now.monotonic.epoch == checkpoint.saved_at().monotonic.epoch =>
            {
                RecordMutation::Event(Event::CheckDue)
            }
            TerminalCleanup::CleanupDue => RecordMutation::RebindPassive {
                rebound: self.binding(),
            },
        };
        let transition = self.reduce(revision, mutation, now)?;
        Ok(transition.next.is_closed().then_some(transition))
    }
}
