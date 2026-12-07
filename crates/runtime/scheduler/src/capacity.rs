//! Execution capacity shared by the Scheduler and the Worker runner.
//!
//! A claim reserves execution capacity before its transaction starts: the
//! Scheduler holds an [`ExecutionPermit`] while it claims and hands the permit
//! over together with the receipt. A Worker therefore never owns more claimed
//! Attempts (and never holds more unrenewed leases) than it can execute, and a
//! Worker without a free permit never claims.

use std::num::NonZeroUsize;
use std::sync::Arc;

use musteragent_ledger::ExecutionReceipt;
use thiserror::Error;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc};

/// Upper bound on concurrently executing Attempts in one Runtime process.
pub const MAX_EXECUTION_CAPACITY: usize = 10_000;

/// Creates the capacity a Scheduler claims against and the queue a Worker
/// runner executes from. Both ends are bound to the same permits.
pub fn execution_capacity(
    max_inflight_runs: NonZeroUsize,
) -> Result<(ExecutionCapacity, ClaimedAttempts), ExecutionCapacityError> {
    let total = max_inflight_runs.get();
    if total > MAX_EXECUTION_CAPACITY {
        return Err(ExecutionCapacityError::InvalidConcurrency);
    }
    // Every queued receipt holds one permit, so the hand-off queue can never
    // hold more entries than there are permits.
    let (tx, rx) = mpsc::channel(total);
    let shared = Arc::new(CapacityShared {
        permits: Arc::new(Semaphore::new(total)),
        released: Notify::new(),
        total,
    });
    Ok((ExecutionCapacity { shared, tx }, ClaimedAttempts { rx }))
}

#[derive(Debug, Error, Copy, Clone, Eq, PartialEq)]
pub enum ExecutionCapacityError {
    #[error("Worker concurrency exceeds the supported ceiling")]
    InvalidConcurrency,
}

#[derive(Debug)]
struct CapacityShared {
    permits: Arc<Semaphore>,
    released: Notify,
    total: usize,
}

/// Scheduler side of the execution capacity.
#[derive(Debug)]
pub struct ExecutionCapacity {
    shared: Arc<CapacityShared>,
    tx: mpsc::Sender<ClaimedAttempt>,
}

impl ExecutionCapacity {
    #[must_use]
    pub fn total(&self) -> usize {
        self.shared.total
    }

    /// Permits not held by a claim in progress, a queued receipt or an
    /// executing Attempt.
    #[must_use]
    pub fn free(&self) -> usize {
        self.shared.permits.available_permits()
    }

    /// Reserves one execution slot without waiting. `Ok(None)` means every
    /// permit is in use; the caller must not claim.
    pub fn try_acquire(&self) -> Result<Option<ExecutionPermit>, ExecutionQueueClosed> {
        let Ok(permit) = Arc::clone(&self.shared.permits).try_acquire_owned() else {
            return Ok(None);
        };
        let held = HeldPermit {
            permit: Some(permit),
            shared: Arc::clone(&self.shared),
        };
        match self.tx.clone().try_reserve_owned() {
            Ok(slot) => Ok(Some(ExecutionPermit { held, slot })),
            // Queue entries never exceed the permits they hold, so a full
            // queue with a free permit is impossible; only a closed runner
            // can refuse the reservation.
            Err(_) => Err(ExecutionQueueClosed),
        }
    }

    /// Resolves after an execution permit was returned. A return that happens
    /// while nobody waits is remembered once, so a waiter never misses it.
    pub async fn released(&self) {
        self.shared.released.notified().await;
    }
}

/// The Worker runner stopped receiving claimed Attempts.
#[derive(Debug, Error, Copy, Clone, Eq, PartialEq)]
#[error("Worker execution queue is closed")]
pub struct ExecutionQueueClosed;

/// One reserved execution slot. It is held across the claim transaction and
/// handed over with the receipt; dropping it returns the slot.
#[derive(Debug)]
pub struct ExecutionPermit {
    held: HeldPermit,
    slot: mpsc::OwnedPermit<ClaimedAttempt>,
}

impl ExecutionPermit {
    /// Hands the claimed Attempt and its permit to the Worker runner.
    pub fn hand_over(self, receipt: ExecutionReceipt) {
        let Self { held, slot } = self;
        slot.send(ClaimedAttempt {
            receipt,
            permit: held,
        });
    }
}

/// A claimed Attempt and the execution permit it was claimed under.
#[derive(Debug)]
pub struct ClaimedAttempt {
    pub receipt: ExecutionReceipt,
    permit: HeldPermit,
}

impl ClaimedAttempt {
    /// Separates the receipt from its permit. The permit must stay alive for
    /// as long as the Attempt executes.
    #[must_use]
    pub fn into_parts(self) -> (ExecutionReceipt, HeldPermit) {
        (self.receipt, self.permit)
    }
}

/// An execution permit owned by a claimed Attempt; dropping it frees the slot
/// and wakes a Scheduler waiting for capacity.
#[derive(Debug)]
pub struct HeldPermit {
    permit: Option<OwnedSemaphorePermit>,
    shared: Arc<CapacityShared>,
}

impl Drop for HeldPermit {
    fn drop(&mut self) {
        drop(self.permit.take());
        self.shared.released.notify_one();
    }
}

/// Worker runner side: claimed Attempts in claim order.
#[derive(Debug)]
pub struct ClaimedAttempts {
    rx: mpsc::Receiver<ClaimedAttempt>,
}

impl ClaimedAttempts {
    /// The next claimed Attempt, or `None` once the Scheduler is gone and the
    /// queue is drained.
    pub async fn recv(&mut self) -> Option<ClaimedAttempt> {
        self.rx.recv().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_above_the_ceiling_is_refused() {
        assert_eq!(
            execution_capacity(NonZeroUsize::new(MAX_EXECUTION_CAPACITY + 1).expect("non-zero"))
                .map(|_| ())
                .unwrap_err(),
            ExecutionCapacityError::InvalidConcurrency
        );
    }

    #[tokio::test]
    async fn permits_bound_reservations_and_return_on_drop() {
        let (capacity, _attempts) =
            execution_capacity(NonZeroUsize::new(2).expect("non-zero")).expect("capacity");
        let first = capacity.try_acquire().expect("open").expect("first permit");
        let second = capacity
            .try_acquire()
            .expect("open")
            .expect("second permit");
        assert_eq!(capacity.free(), 0);
        assert!(capacity.try_acquire().expect("open").is_none());
        drop(first);
        tokio::time::timeout(std::time::Duration::from_secs(1), capacity.released())
            .await
            .expect("a returned permit wakes the Scheduler");
        assert_eq!(capacity.free(), 1);
        drop(second);
        assert_eq!(capacity.free(), 2);
    }

    #[test]
    fn a_closed_runner_refuses_reservations() {
        let (capacity, attempts) =
            execution_capacity(NonZeroUsize::new(1).expect("non-zero")).expect("capacity");
        drop(attempts);
        assert_eq!(capacity.try_acquire().unwrap_err(), ExecutionQueueClosed);
        assert_eq!(capacity.free(), 1);
    }
}
