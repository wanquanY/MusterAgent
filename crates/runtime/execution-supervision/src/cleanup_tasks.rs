//! The cleanup a reactor hands off when its owner reports `Pending`. A pending
//! owner (a process or sandbox that may still run) can give no more proof: its
//! record can only close as `StopUnconfirmed` once its cleanup window ends.
//! The reactor returns that closure at once, so the Run's acknowledgement
//! commits while the record is still Stopping (holding its workspace from the
//! next Run's process Tools), and the window's end closes the record from a
//! task of this set, after the Run's terminal
//! ([`FencedExecutionLivenessJournal::close_after_terminal`]). The set belongs
//! to the composition that runs the reactors, which joins it at shutdown; a
//! record whose task never ran closes by its Home's due pass.
use super::*;
use musteragent_execution_liveness::TerminalCleanup;
use std::sync::Mutex;
use tokio::task::JoinSet;

/// Times one closure retries a Run whose acknowledgement has not committed
/// yet, or a briefly unavailable Home, before leaving it to the due pass.
const CLOSE_ATTEMPTS: u32 = 3;

/// A composition's detached cleanup. Cloning shares the set.
#[derive(Clone)]
pub struct CleanupTasks {
    tasks: Arc<Mutex<Option<JoinSet<()>>>>,
}
impl Default for CleanupTasks {
    fn default() -> Self {
        Self::new()
    }
}
impl CleanupTasks {
    #[must_use]
    pub fn new() -> Self {
        Self {
            tasks: Arc::new(Mutex::new(Some(JoinSet::new()))),
        }
    }

    /// Closes the set to new cleanup and waits for every task in it. Each
    /// ends with its record's cleanup window; cleanup handed off after this
    /// is left to the due pass.
    pub async fn join(&self) {
        let tasks = self.tasks.lock().ok().and_then(|mut tasks| tasks.take());
        if let Some(mut tasks) = tasks {
            while tasks.join_next().await.is_some() {}
        }
    }

    /// Runs `cleanup` on the current runtime; `false` once the set joined.
    fn spawn(&self, cleanup: impl Future<Output = ()> + Send + 'static) -> bool {
        let Ok(mut tasks) = self.tasks.lock() else {
            return false;
        };
        let Some(tasks) = tasks.as_mut() else {
            return false;
        };
        while tasks.try_join_next().is_some() {}
        tasks.spawn(cleanup);
        true
    }
}

impl ExecutionReactor {
    /// Hands the rest of a pending owner's cleanup to the composition's
    /// set: the record, already Stopping, closes when its window ends. The
    /// closure is returned now; `record` is still Stopping.
    pub(super) fn hand_off_pending<T>(
        &self,
        tasks: &CleanupTasks,
        reason: StopReason,
    ) -> ExecutionSupervisionOutcome<T> {
        let journal = self.journal.clone();
        let clock = self.clock.clone();
        let record = self.record.clone();
        // A refused hand-off (the set joined at shutdown) leaves the record
        // Stopping for the due pass, exactly as a crash would.
        tasks.spawn(close_when_due(journal, clock, record));
        ExecutionSupervisionOutcome::Stopped {
            closure: Closure::StopUnconfirmed(reason),
            record: self.record.clone(),
        }
    }
}

/// Waits for the record's cleanup window, then closes it after its Run's
/// terminal. Anything else (the Run still owned, the record moved on, a
/// Home failure that outlasts the retries) leaves it to the due pass or to
/// the next owner's recovery.
async fn close_when_due(
    journal: Arc<dyn FencedExecutionLivenessJournal<Owner = AttemptContext>>,
    clock: Arc<dyn LivenessHomeClock>,
    record: ExecutionRecord,
) {
    let retry = record.policy().windows().observation_request;
    let mut attempts = 0;
    while attempts < CLOSE_ATTEMPTS {
        let Some(wait) = remaining_window(&record, clock.as_ref()) else {
            return;
        };
        tokio::time::sleep(wait).await;
        match journal
            .close_after_terminal(&record, TerminalCleanup::CleanupDue)
            .await
        {
            Ok(Some(_)) => return,
            // The window has not passed by the Home's clock yet.
            Ok(None) => {}
            Err(error) if error.retryable || error.code == ErrorCode::AttemptLeaseStale => {
                attempts += 1;
                tokio::time::sleep(retry).await;
            }
            Err(_) => return,
        }
    }
}

/// What is left of the record's cleanup window, or `None` when the record
/// is not Stopping or the clock cannot tell.
fn remaining_window(record: &ExecutionRecord, clock: &dyn LivenessHomeClock) -> Option<Duration> {
    let ExecutionRecord::Checkpoint(checkpoint) = record else {
        return None;
    };
    let Phase::Stopping { cleanup_due, .. } = checkpoint.state().phase() else {
        return None;
    };
    let now = clock.sample().ok()?.monotonic;
    (now.epoch == cleanup_due.epoch).then(|| cleanup_due.elapsed.saturating_sub(now.elapsed))
}

/// What one page of a Home's due pass closed, and the records it left for a
/// later pass with the error that kept each open.
#[derive(Debug, Default)]
pub struct DueCleanup {
    pub closed: usize,
    pub left: Vec<(ExecutionRecord, LivenessJournalError)>,
}

/// Why a due pass read nothing.
#[derive(Debug)]
pub enum DueCleanupError {
    /// The Home's clock gave no sample.
    Clock(LivenessError),
    /// The Home's due index could not be read.
    Due(LivenessJournalError),
}

/// One page of a Home's due pass: every record a Run's terminal left Stopping
/// whose cleanup window passed by the Home's clock, at most `limit`, closed as
/// `CleanupDue`. It closes what a [`CleanupTasks`] task never closed (its
/// process restarted, or its write failed), on any process of the Home; a
/// record whose window has not passed by the Home's own check stays for a
/// later pass. Every Home that hands cleanup to a [`CleanupTasks`] runs it.
pub async fn close_due_after_terminal<J>(
    journal: &J,
    clock: &dyn LivenessHomeClock,
    limit: std::num::NonZeroU16,
) -> Result<DueCleanup, DueCleanupError>
where
    J: FencedExecutionLivenessJournal<Owner = AttemptContext>
        + musteragent_execution_liveness::TerminalCleanupDue
        + ?Sized,
{
    let now = clock.sample().map_err(DueCleanupError::Clock)?.utc;
    let due = journal
        .terminal_cleanup_due(now, limit)
        .await
        .map_err(DueCleanupError::Due)?;
    let mut pass = DueCleanup::default();
    for record in due {
        match journal
            .close_after_terminal(&record, TerminalCleanup::CleanupDue)
            .await
        {
            Ok(Some(_)) => pass.closed += 1,
            Ok(None) => {}
            Err(error) => pass.left.push((record, error)),
        }
    }
    Ok(pass)
}
