//! Dispatch wake-up hints. A hint is only a latency optimization: durable rows
//! remain the authority, and the Scheduler's scans are the fallback for any
//! hint that is lost.

use musteragent_identity::RunId;
use musteragent_runtime_contract::ApplicationFuture;
use tokio::sync::Notify;

/// One wake-up hint for the dispatch Scheduler.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum DispatchWake {
    /// A Run entered the queue or a wait deadline was installed for it.
    /// Homes with designated claims claim it by id once it is due.
    Claimable { run_id: RunId },
    /// A Run is stopping. Only the Worker that owns its Attempt acts on it;
    /// it never causes a scan.
    Stopping { run_id: RunId },
    /// Durable dispatch state changed in a way only a scan observes: a lease
    /// was surrendered, waits must be re-validated, a Run was interrupted, or
    /// the hint subscription was (re)established and hints may be lost.
    Rescan,
}

/// Source of dispatch wake-up hints from admission, Interaction response,
/// retry scheduling or database notification.
pub trait ScheduleSignal: Send + Sync {
    fn wait(&self) -> ApplicationFuture<'_, DispatchWake>;
}

/// In-process hint for single-worker homes; every hint asks for a scan.
#[derive(Debug, Default)]
pub struct LocalScheduleSignal {
    notify: Notify,
}

impl LocalScheduleSignal {
    pub fn notify(&self) {
        self.notify.notify_one();
    }
}

impl ScheduleSignal for LocalScheduleSignal {
    fn wait(&self) -> ApplicationFuture<'_, DispatchWake> {
        Box::pin(async move {
            self.notify.notified().await;
            DispatchWake::Rescan
        })
    }
}
