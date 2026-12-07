use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

use thiserror::Error;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum CancellationCause {
    UserRequested,
    LeaseLost,
    ParentCancelled,
    SystemShutdown,
    CoordinationRequested,
}

#[derive(Debug, Clone)]
pub struct InvocationSupervisor {
    cancellation: CancellationToken,
    cause: Arc<AtomicU8>,
    lease: Arc<LeaseGate>,
}

/// Closed until the Worker has confirmed the claimed lease of the Attempt.
/// Execution may read while it is closed but commits no effect.
#[derive(Debug)]
struct LeaseGate {
    confirmed: AtomicBool,
    opened: Notify,
}

impl LeaseGate {
    fn new(confirmed: bool) -> Arc<Self> {
        Arc::new(Self {
            confirmed: AtomicBool::new(confirmed),
            opened: Notify::new(),
        })
    }
}

/// Held by the Worker that claimed an Attempt; confirming it opens the lease
/// gate of the Attempt's supervisor. Dropping it unconfirmed keeps the gate
/// closed for good, so the Worker must also drop the execution.
#[derive(Debug)]
pub struct LeaseConfirmation {
    gate: Arc<LeaseGate>,
}

impl LeaseConfirmation {
    pub fn confirm(self) {
        self.gate.confirmed.store(true, Ordering::SeqCst);
        self.gate.opened.notify_waiters();
    }
}

impl Default for InvocationSupervisor {
    fn default() -> Self {
        Self::new()
    }
}

impl InvocationSupervisor {
    /// A supervisor whose lease is already confirmed.
    #[must_use]
    pub fn new() -> Self {
        Self {
            cancellation: CancellationToken::new(),
            cause: Arc::new(AtomicU8::new(NO_CANCELLATION)),
            lease: LeaseGate::new(true),
        }
    }

    /// A supervisor for an Attempt whose lease the Worker confirms
    /// concurrently with the Attempt's first reads.
    #[must_use]
    pub fn awaiting_lease_confirmation() -> (Self, LeaseConfirmation) {
        let lease = LeaseGate::new(false);
        (
            Self {
                cancellation: CancellationToken::new(),
                cause: Arc::new(AtomicU8::new(NO_CANCELLATION)),
                lease: Arc::clone(&lease),
            },
            LeaseConfirmation { gate: lease },
        )
    }

    #[must_use]
    pub fn from_token(cancellation: CancellationToken) -> Self {
        Self {
            cancellation,
            cause: Arc::new(AtomicU8::new(NO_CANCELLATION)),
            lease: LeaseGate::new(true),
        }
    }

    #[must_use]
    pub fn child(&self) -> Self {
        Self {
            cancellation: self.cancellation.child_token(),
            cause: Arc::clone(&self.cause),
            lease: Arc::clone(&self.lease),
        }
    }

    /// Waits until the Worker confirmed the lease. Every effect of an
    /// Attempt, including a failure or cancellation commit, comes after it.
    pub async fn lease_confirmed(&self) {
        loop {
            if self.lease.confirmed.load(Ordering::SeqCst) {
                return;
            }
            let opened = self.lease.opened.notified();
            tokio::pin!(opened);
            opened.as_mut().enable();
            if self.lease.confirmed.load(Ordering::SeqCst) {
                return;
            }
            opened.await;
        }
    }

    pub fn cancel(&self) {
        self.cancel_with(CancellationCause::UserRequested);
    }

    pub fn cancel_with(&self, cause: CancellationCause) {
        let _ = self.cause.compare_exchange(
            NO_CANCELLATION,
            encode_cause(cause),
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
        self.cancellation.cancel();
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    #[must_use]
    pub fn cancellation_cause(&self) -> Option<CancellationCause> {
        decode_cause(self.cause.load(Ordering::SeqCst))
    }

    pub async fn run<F, T>(
        &self,
        cause: CancellationCause,
        invocation: F,
    ) -> Result<T, InvocationAborted>
    where
        F: Future<Output = T>,
    {
        tokio::select! {
            biased;
            () = self.cancellation.cancelled() => Err(InvocationAborted {
                cause: self.cancellation_cause().unwrap_or(cause),
            }),
            output = invocation => Ok(output),
        }
    }

    pub async fn cancelled(&self, fallback: CancellationCause) -> InvocationAborted {
        self.cancellation.cancelled().await;
        InvocationAborted {
            cause: self.cancellation_cause().unwrap_or(fallback),
        }
    }
}

const NO_CANCELLATION: u8 = 0;

const fn encode_cause(cause: CancellationCause) -> u8 {
    match cause {
        CancellationCause::UserRequested => 1,
        CancellationCause::LeaseLost => 2,
        CancellationCause::ParentCancelled => 3,
        CancellationCause::SystemShutdown => 4,
        CancellationCause::CoordinationRequested => 5,
    }
}

const fn decode_cause(value: u8) -> Option<CancellationCause> {
    match value {
        1 => Some(CancellationCause::UserRequested),
        2 => Some(CancellationCause::LeaseLost),
        3 => Some(CancellationCause::ParentCancelled),
        4 => Some(CancellationCause::SystemShutdown),
        5 => Some(CancellationCause::CoordinationRequested),
        _ => None,
    }
}

#[derive(Debug, Error, Copy, Clone, Eq, PartialEq)]
#[error("invocation was stopped: {cause:?}")]
pub struct InvocationAborted {
    pub cause: CancellationCause,
}

/// Owns every long-lived Runtime task and enforces a global in-flight ceiling.
#[derive(Debug, Clone)]
pub struct RuntimeTaskSupervisor {
    cancellation: CancellationToken,
    tracker: TaskTracker,
    permits: Arc<Semaphore>,
}

impl RuntimeTaskSupervisor {
    #[must_use]
    pub fn new(max_inflight_runs: NonZeroUsize) -> Self {
        Self {
            cancellation: CancellationToken::new(),
            tracker: TaskTracker::new(),
            permits: Arc::new(Semaphore::new(max_inflight_runs.get())),
        }
    }

    #[must_use]
    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation.child_token()
    }

    pub async fn spawn<F, T>(&self, future: F) -> Result<JoinHandle<T>, RuntimeTaskSupervisorError>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        if self.tracker.is_closed() {
            return Err(RuntimeTaskSupervisorError::Closed);
        }
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| RuntimeTaskSupervisorError::Closed)?;
        Ok(self.tracker.spawn(run_with_permit(permit, future)))
    }

    pub async fn shutdown(&self) {
        self.cancellation.cancel();
        self.tracker.close();
        self.tracker.wait().await;
    }
}

async fn run_with_permit<F, T>(_permit: OwnedSemaphorePermit, future: F) -> T
where
    F: Future<Output = T>,
{
    future.await
}

#[derive(Debug, Error, Copy, Clone, Eq, PartialEq)]
pub enum RuntimeTaskSupervisorError {
    #[error("Runtime task supervisor is closed")]
    Closed,
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::{CancellationCause, InvocationAborted, InvocationSupervisor};

    #[tokio::test]
    async fn the_lease_gate_holds_effects_until_the_worker_confirms() {
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(10),
                InvocationSupervisor::new().lease_confirmed()
            )
            .await
            .is_ok()
        );
        let (supervisor, confirmation) = InvocationSupervisor::awaiting_lease_confirmation();
        let child = supervisor.child();
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(10),
                child.lease_confirmed()
            )
            .await
            .is_err()
        );
        let waiter = tokio::spawn(async move { child.lease_confirmed().await });
        tokio::task::yield_now().await;
        confirmation.confirm();
        tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
            .await
            .expect("confirmation opens the gate")
            .expect("join waiter");
        supervisor.lease_confirmed().await;
    }

    struct DropEvidence(Arc<AtomicBool>);

    impl Drop for DropEvidence {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    async fn never_finishes(evidence: DropEvidence) {
        let _evidence = evidence;
        pending::<()>().await;
    }

    #[tokio::test]
    async fn cancellation_drops_provider_and_capability_futures() {
        for cause in [
            CancellationCause::UserRequested,
            CancellationCause::LeaseLost,
        ] {
            let supervisor = InvocationSupervisor::new();
            let provider_dropped = Arc::new(AtomicBool::new(false));
            let capability_dropped = Arc::new(AtomicBool::new(false));
            let provider = supervisor.run(
                cause,
                never_finishes(DropEvidence(Arc::clone(&provider_dropped))),
            );
            let capability = supervisor.run(
                cause,
                never_finishes(DropEvidence(Arc::clone(&capability_dropped))),
            );
            supervisor.cancel_with(cause);
            assert_eq!(
                tokio::join!(provider, capability),
                (
                    Err(InvocationAborted { cause }),
                    Err(InvocationAborted { cause })
                )
            );
            assert!(provider_dropped.load(Ordering::SeqCst));
            assert!(capability_dropped.load(Ordering::SeqCst));
        }
    }
}
