//! Supervised Scheduler loops.
//!
//! - the wake loop claims notified Runs by id (designated homes), routes a
//!   stop to the owned Attempt, and turns every other hint into a scan or
//!   maintenance request;
//! - the scan loop is the capacity-gated fallback: it claims ready and
//!   recoverable Runs at their database due time, at the idle ceiling, on a
//!   rescan hint and when capacity frees up behind a backlog;
//! - the maintenance loop advances scheduler-owned timers and drains the
//!   cancellation lane on its own timer, never in front of a claim;
//! - the membership loop records this Worker's liveness and free permits.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use musteragent_identity::{RunId, UtcTimestamp};
use musteragent_ledger::ExecutionReceipt;
use musteragent_run::{AttemptContext, WorkerId};
use tokio::sync::Notify;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::attempts::AttemptRegistry;
use crate::designation::{
    Designation, DesignationPolicy, ObservedMembership, TargetedClaim, TargetedDispatchStore,
    WorkerMembershipStore, designate,
};
use crate::{
    AttemptCancellationStore, AttemptControlError, ClaimOutcome, DispatchError, DispatchErrorClass,
    DispatchStore, DispatchWake, ExecutionCapacity, ExecutionPermit, ScheduleSignal,
    SchedulerPolicy, SchedulerPolicyError, SchedulerRunError,
};

/// How soon a targeted claim that lost an append race is retried.
const TARGETED_RACE_RETRY: Duration = Duration::from_millis(50);
/// Deferred targeted claims kept in memory; beyond this the scan takes over.
const MAX_DEFERRED_CLAIMS: usize = 4_096;
/// Bound on the best-effort membership removal at shutdown.
const MEMBERSHIP_LEAVE_TIMEOUT: Duration = Duration::from_secs(1);

/// Claims notified Runs by id, designated by rendezvous over live Workers.
pub struct DesignatedClaims {
    /// Process-unique membership identity of this Worker.
    pub member_id: WorkerId,
    pub claims: Arc<dyn TargetedDispatchStore>,
    pub membership: Arc<dyn WorkerMembershipStore>,
    pub policy: DesignationPolicy,
    /// Attempts executing in this process; stop hints are routed to them.
    pub attempts: AttemptRegistry,
}

/// Supervised Scheduler. It has no durable in-memory timer registry.
pub struct DurableScheduler {
    policy: SchedulerPolicy,
    worker_id: WorkerId,
    store: Arc<dyn DispatchStore>,
    signal: Arc<dyn ScheduleSignal>,
    capacity: ExecutionCapacity,
    dispatch_queue_observer: Arc<dyn Fn(i64) + Send + Sync>,
    cancellation_store: Option<Arc<dyn AttemptCancellationStore>>,
    designated: Option<DesignatedClaims>,
}

#[derive(Default)]
struct Triggers {
    scan: Notify,
    maintenance: Notify,
    membership: Mutex<Option<ObservedMembership>>,
}

impl DurableScheduler {
    pub fn new(
        policy: SchedulerPolicy,
        worker_id: WorkerId,
        store: Arc<dyn DispatchStore>,
        signal: Arc<dyn ScheduleSignal>,
        capacity: ExecutionCapacity,
    ) -> Result<Self, SchedulerPolicyError> {
        Ok(Self {
            policy: policy.validate()?,
            worker_id,
            store,
            signal,
            capacity,
            dispatch_queue_observer: Arc::new(|_| {}),
            cancellation_store: None,
            designated: None,
        })
    }

    /// Installs the control-plane recovery lane for expired cancelling Runs.
    ///
    /// Compositions must install this with their authoritative Agent Loop
    /// journal. The lane runs on the maintenance timer and needs no execution
    /// permit, so cancellation reaches a terminal state even when every
    /// execution slot is occupied.
    #[must_use]
    pub fn with_cancellation_recovery(mut self, store: Arc<dyn AttemptCancellationStore>) -> Self {
        self.cancellation_store = Some(store);
        self
    }

    /// Observes the exact in-process dispatch queue admission point. Database
    /// rows remain authoritative and observer work cannot influence claiming.
    #[must_use]
    pub fn with_dispatch_queue_observer(
        mut self,
        observer: Arc<dyn Fn(i64) + Send + Sync>,
    ) -> Self {
        self.dispatch_queue_observer = observer;
        self
    }

    /// Multi-Worker homes: claim each notified Run by id on its designated
    /// Worker instead of scanning on every hint.
    #[must_use]
    pub fn with_designated_claims(mut self, designated: DesignatedClaims) -> Self {
        self.designated = Some(designated);
        self
    }

    /// Runs until cancellation or a fatal contract violation.
    pub async fn run(self, cancellation: CancellationToken) -> Result<(), SchedulerRunError> {
        let triggers = Triggers::default();
        let outcome = tokio::try_join!(
            self.wake_loop(&triggers, &cancellation),
            self.scan_loop(&triggers, &cancellation),
            self.maintenance_loop(&triggers, &cancellation),
            self.membership_loop(&triggers, &cancellation),
        );
        if let Some(designated) = &self.designated {
            // Peers stop designating this Worker at once instead of after the
            // liveness window. Failure only delays that by the window.
            let _ = tokio::time::timeout(
                MEMBERSHIP_LEAVE_TIMEOUT,
                designated.membership.leave(&designated.member_id),
            )
            .await;
        }
        outcome.map(|_| ())
    }

    /// Starts tracked Scheduler work; shutdown waits for the task to finish.
    pub fn spawn(
        self,
        tracker: &TaskTracker,
        cancellation: CancellationToken,
    ) -> tokio::task::JoinHandle<Result<(), SchedulerRunError>> {
        tracker.spawn(self.run(cancellation))
    }

    async fn wake_loop(
        &self,
        triggers: &Triggers,
        cancellation: &CancellationToken,
    ) -> Result<(), SchedulerRunError> {
        let mut deferred = DeferredClaims::default();
        loop {
            let next_deferred = deferred.next_due();
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return Ok(()),
                () = sleep_until_some(next_deferred) => {
                    self.claim_due(triggers, &mut deferred).await?;
                }
                wake = self.signal.wait() => {
                    self.on_wake(triggers, &mut deferred, wake).await?;
                }
            }
        }
    }

    async fn on_wake(
        &self,
        triggers: &Triggers,
        deferred: &mut DeferredClaims,
        wake: DispatchWake,
    ) -> Result<(), SchedulerRunError> {
        let Some(designated) = &self.designated else {
            // A single-Worker home claims by scanning.
            if !matches!(wake, DispatchWake::Stopping { .. }) {
                triggers.scan.notify_one();
                triggers.maintenance.notify_one();
            }
            return Ok(());
        };
        match wake {
            DispatchWake::Stopping { run_id } => {
                designated.attempts.request_stop(run_id);
            }
            DispatchWake::Rescan => {
                triggers.scan.notify_one();
                triggers.maintenance.notify_one();
                self.reread_owned_stops(designated).await?;
            }
            DispatchWake::Claimable { run_id } => {
                let observed = triggers
                    .membership
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                let now = Instant::now();
                let designation = designate(
                    observed.as_ref(),
                    &designated.member_id,
                    self.capacity.free(),
                    run_id,
                    designated.policy,
                    now.into_std(),
                );
                let grace = designated.policy.grace;
                match designation {
                    Designation::Owner | Designation::OwnerStale => match self.reserve()? {
                        Some(permit) => {
                            self.claim_targeted(
                                designated,
                                triggers,
                                deferred,
                                permit,
                                DeferredClaim {
                                    run_id,
                                    grace: Duration::ZERO,
                                },
                            )
                            .await?;
                        }
                        None => deferred.defer(
                            now + grace,
                            DeferredClaim {
                                run_id,
                                grace: Duration::ZERO,
                            },
                            triggers,
                        ),
                    },
                    Designation::Other | Designation::Nobody => {
                        deferred.defer(now + grace, DeferredClaim { run_id, grace }, triggers);
                    }
                }
            }
        }
        Ok(())
    }

    /// Stop hints may be lost while the subscription was down: one statement
    /// re-reads which owned Runs are stopping.
    async fn reread_owned_stops(
        &self,
        designated: &DesignatedClaims,
    ) -> Result<(), SchedulerRunError> {
        let owned = designated.attempts.owned();
        if owned.is_empty() {
            return Ok(());
        }
        match designated.claims.stopping_runs(owned).await {
            Ok(stopping) => {
                for run_id in stopping {
                    designated.attempts.request_stop(run_id);
                }
            }
            Err(error) if error.class == DispatchErrorClass::ContractViolation => {
                return Err(SchedulerRunError::Dispatch(error));
            }
            Err(error) => {
                // The lease heartbeat still observes the stop.
                tracing::warn!(
                    failure.class = ?error.class,
                    "owned stop states could not be re-read after a hint gap"
                );
            }
        }
        Ok(())
    }

    /// Claims every deferred Run whose grace elapsed while capacity lasts; the
    /// remainder is left to the capacity-gated scan.
    async fn claim_due(
        &self,
        triggers: &Triggers,
        deferred: &mut DeferredClaims,
    ) -> Result<(), SchedulerRunError> {
        let Some(designated) = &self.designated else {
            return Ok(());
        };
        let now = Instant::now();
        while let Some(claim) = deferred.pop_due(now) {
            let Some(permit) = self.reserve()? else {
                deferred.clear_due(now);
                triggers.scan.notify_one();
                return Ok(());
            };
            self.claim_targeted(designated, triggers, deferred, permit, claim)
                .await?;
        }
        Ok(())
    }

    async fn claim_targeted(
        &self,
        designated: &DesignatedClaims,
        triggers: &Triggers,
        deferred: &mut DeferredClaims,
        permit: ExecutionPermit,
        claim: DeferredClaim,
    ) -> Result<(), SchedulerRunError> {
        let run_id = claim.run_id;
        match designated
            .claims
            .claim_run(run_id, &self.worker_id, self.policy.lease_duration)
            .await
        {
            Ok(TargetedClaim::Claimed(receipt)) => self.hand_over(permit, receipt),
            Ok(TargetedClaim::NotClaimable) => drop(permit),
            Ok(TargetedClaim::Raced) => {
                drop(permit);
                deferred.defer(Instant::now() + TARGETED_RACE_RETRY, claim, triggers);
            }
            Ok(TargetedClaim::NotDue {
                due_at,
                database_now,
            }) => {
                drop(permit);
                // The owner claims at the database due time; the others leave
                // it the same grace again.
                let wait = next_wait(Some(due_at), database_now, self.policy.idle_wakeup_ceiling);
                deferred.defer(Instant::now() + wait + claim.grace, claim, triggers);
            }
            Err(error) if error.class == DispatchErrorClass::ContractViolation => {
                return Err(SchedulerRunError::Dispatch(error));
            }
            Err(error) => {
                drop(permit);
                tracing::warn!(
                    failure.class = ?error.class,
                    %run_id,
                    "targeted claim is temporarily unavailable; the fallback scan retries it"
                );
                triggers.scan.notify_one();
            }
        }
        Ok(())
    }

    async fn scan_loop(
        &self,
        triggers: &Triggers,
        cancellation: &CancellationToken,
    ) -> Result<(), SchedulerRunError> {
        let mut next_scan = Instant::now();
        let mut awaiting_capacity = false;
        let mut consecutive_failures = 0_u32;
        loop {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return Ok(()),
                () = triggers.scan.notified() => {}
                () = self.capacity.released(), if awaiting_capacity => {}
                () = tokio::time::sleep_until(next_scan), if !awaiting_capacity => {
                    // Database due times include Interaction expiries and
                    // lease expiries that the maintenance lane advances.
                    triggers.maintenance.notify_one();
                }
            }
            let mut claims_in_turn = 0_usize;
            loop {
                let Some(permit) = self.reserve()? else {
                    awaiting_capacity = true;
                    break;
                };
                match self
                    .store
                    .claim_one(&self.worker_id, self.policy.lease_duration)
                    .await
                {
                    Ok(ClaimOutcome::Claimed(receipt)) => {
                        consecutive_failures = 0;
                        self.hand_over(permit, receipt);
                        claims_in_turn += 1;
                        if claims_in_turn == self.policy.claim_batch_size {
                            // Bound one turn so lease renewal, LISTEN and other
                            // supervised tasks cannot be starved by a deep queue.
                            claims_in_turn = 0;
                            tokio::task::yield_now().await;
                        }
                    }
                    Ok(ClaimOutcome::Idle {
                        next_due_at,
                        database_now,
                    }) => {
                        consecutive_failures = 0;
                        drop(permit);
                        awaiting_capacity = false;
                        next_scan = Instant::now()
                            + next_wait(next_due_at, database_now, self.policy.idle_wakeup_ceiling);
                        break;
                    }
                    Err(error) => {
                        drop(permit);
                        if !wait_after_transient_dispatch_failure(
                            error,
                            &mut consecutive_failures,
                            cancellation,
                        )
                        .await?
                        {
                            return Ok(());
                        }
                    }
                }
            }
        }
    }

    async fn maintenance_loop(
        &self,
        triggers: &Triggers,
        cancellation: &CancellationToken,
    ) -> Result<(), SchedulerRunError> {
        let mut consecutive_failures = 0_u32;
        loop {
            match self.maintenance_pass().await {
                Ok(advanced) => {
                    consecutive_failures = 0;
                    // An expired Interaction or a settled wait may have made a
                    // Run claimable; homes without Run hints only see it by
                    // scanning.
                    if advanced > 0 {
                        triggers.scan.notify_one();
                    }
                }
                Err(error) => {
                    if wait_after_transient_dispatch_failure(
                        error,
                        &mut consecutive_failures,
                        cancellation,
                    )
                    .await?
                    {
                        continue;
                    }
                    return Ok(());
                }
            }
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return Ok(()),
                () = triggers.maintenance.notified() => {}
                () = tokio::time::sleep(self.policy.idle_wakeup_ceiling) => {}
            }
        }
    }

    /// Returns how many scheduler-owned timers advanced.
    async fn maintenance_pass(&self) -> Result<u64, DispatchError> {
        let advanced = self.store.advance_due_work().await?;
        let Some(cancellations) = &self.cancellation_store else {
            return Ok(advanced);
        };
        while let Some(receipt) = self
            .store
            .claim_one_cancellation(&self.worker_id, self.policy.lease_duration)
            .await?
        {
            match cancellations
                .acknowledge_user_cancellation(&attempt_context(&receipt))
                .await
            {
                Ok(()) | Err(AttemptControlError::LeaseLost) => {}
                Err(AttemptControlError::DatabaseUnavailable) => {
                    return Err(DispatchError {
                        class: DispatchErrorClass::DatabaseUnavailable,
                    });
                }
                Err(AttemptControlError::ContractViolation) => {
                    return Err(DispatchError {
                        class: DispatchErrorClass::ContractViolation,
                    });
                }
            }
        }
        Ok(advanced)
    }

    async fn membership_loop(
        &self,
        triggers: &Triggers,
        cancellation: &CancellationToken,
    ) -> Result<(), SchedulerRunError> {
        let Some(designated) = &self.designated else {
            return Ok(());
        };
        let mut heartbeat = tokio::time::interval(designated.policy.heartbeat_interval);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return Ok(()),
                _ = heartbeat.tick() => {}
            }
            let free_permits = u32::try_from(self.capacity.free()).unwrap_or(u32::MAX);
            match designated
                .membership
                .heartbeat(
                    &designated.member_id,
                    free_permits,
                    designated.policy.liveness_window,
                )
                .await
            {
                Ok(view) => {
                    *triggers
                        .membership
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) =
                        Some(ObservedMembership {
                            view,
                            observed_at: Instant::now().into_std(),
                        });
                }
                Err(error) if error.class == DispatchErrorClass::ContractViolation => {
                    return Err(SchedulerRunError::Dispatch(error));
                }
                Err(error) => {
                    // The last view ages out: peers whose heartbeat looks
                    // stale are bypassed instead of waited for.
                    tracing::warn!(
                        failure.class = ?error.class,
                        "Worker membership heartbeat is temporarily unavailable"
                    );
                }
            }
        }
    }

    fn reserve(&self) -> Result<Option<ExecutionPermit>, SchedulerRunError> {
        self.capacity
            .try_acquire()
            .map_err(|_| SchedulerRunError::WorkerQueueClosed)
    }

    fn hand_over(&self, permit: ExecutionPermit, receipt: ExecutionReceipt) {
        (self.dispatch_queue_observer)(1);
        permit.hand_over(receipt);
    }
}

/// A targeted claim waiting for its grace, due time or race retry.
#[derive(Debug, Copy, Clone)]
struct DeferredClaim {
    run_id: RunId,
    /// Zero on the designated Worker; the grace on every other Worker.
    grace: Duration,
}

#[derive(Default)]
struct DeferredClaims {
    entries: BTreeMap<(Instant, u64), DeferredClaim>,
    sequence: u64,
}

impl DeferredClaims {
    fn defer(&mut self, due: Instant, claim: DeferredClaim, triggers: &Triggers) {
        if self.entries.len() >= MAX_DEFERRED_CLAIMS {
            triggers.scan.notify_one();
            return;
        }
        self.sequence = self.sequence.wrapping_add(1);
        self.entries.insert((due, self.sequence), claim);
    }

    fn next_due(&self) -> Option<Instant> {
        self.entries.keys().next().map(|(due, _)| *due)
    }

    fn pop_due(&mut self, now: Instant) -> Option<DeferredClaim> {
        let entry = self.entries.first_entry()?;
        if entry.key().0 > now {
            return None;
        }
        Some(entry.remove())
    }

    fn clear_due(&mut self, now: Instant) {
        while self.pop_due(now).is_some() {}
    }
}

async fn sleep_until_some(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

pub(crate) fn attempt_context(receipt: &ExecutionReceipt) -> AttemptContext {
    AttemptContext {
        attempt_id: receipt.fence.attempt_id,
        run_id: receipt.fence.run_id,
        attempt_number: receipt.fence.attempt_number,
        worker_id: receipt.fence.worker_id.clone(),
        lease_id: receipt.fence.lease_id,
        fencing_token: receipt.fence.fencing_token,
        lease_expires_at: receipt.lease_expires_at,
    }
}

async fn wait_after_transient_dispatch_failure(
    error: DispatchError,
    consecutive_failures: &mut u32,
    cancellation: &CancellationToken,
) -> Result<bool, SchedulerRunError> {
    let base_delay_ms = match error.class {
        DispatchErrorClass::DatabaseUnavailable => 100_u64,
        DispatchErrorClass::SerializationConflict => 10_u64,
        DispatchErrorClass::ContractViolation => {
            return Err(SchedulerRunError::Dispatch(error));
        }
    };
    *consecutive_failures = (*consecutive_failures).saturating_add(1);
    let exponent = (*consecutive_failures).saturating_sub(1).min(6);
    let delay_ms = base_delay_ms.saturating_mul(1_u64 << exponent).min(5_000);
    tracing::warn!(
        failure.class = ?error.class,
        consecutive_failures = *consecutive_failures,
        retry_after_ms = delay_ms,
        "Scheduler durable dispatch is temporarily unavailable; retrying without terminating the Runtime"
    );
    tokio::select! {
        biased;
        () = cancellation.cancelled() => Ok(false),
        () = tokio::time::sleep(Duration::from_millis(delay_ms)) => Ok(true),
    }
}

pub(crate) fn next_wait(
    next_due_at: Option<UtcTimestamp>,
    database_now: UtcTimestamp,
    ceiling: Duration,
) -> Duration {
    let Some(next_due_at) = next_due_at else {
        return ceiling;
    };
    let millis = next_due_at
        .unix_millis()
        .saturating_sub(database_now.unix_millis());
    let due = Duration::from_millis(u64::try_from(millis).unwrap_or(0));
    due.min(ceiling)
}
