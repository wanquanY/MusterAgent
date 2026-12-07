use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use musteragent_identity::{
    ActivityId, AttemptId, AttemptNumber, ConversationId, ConversationSeq, CorrelationId,
    FencingToken, HomeEpoch, LeaseId, RunId, TenantId, UtcTimestamp,
};
use musteragent_ledger::{AppendDisposition, AppendReceipt, AttemptFence, ExecutionReceipt};
use musteragent_runtime_contract::{ApplicationFuture, TraceContext, TraceParent};
use musteragent_telemetry::AttemptTelemetryContext;
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;

use super::durable::next_wait;
use super::*;

fn policy() -> SchedulerPolicy {
    SchedulerPolicy {
        claim_batch_size: 1,
        lease_duration: Duration::from_secs(30),
        idle_wakeup_ceiling: Duration::from_secs(30),
    }
}

fn capacity(slots: usize) -> (ExecutionCapacity, ClaimedAttempts) {
    execution_capacity(NonZeroUsize::new(slots).expect("non-zero")).expect("capacity")
}

fn worker(id: &str) -> WorkerId {
    WorkerId::new(id).expect("Worker ID")
}

fn idle() -> ClaimOutcome {
    ClaimOutcome::Idle {
        next_due_at: None,
        database_now: UtcTimestamp::from_unix_millis(1),
    }
}

/// Scans hand out scripted outcomes, then report Idle.
#[derive(Default)]
struct ScriptedStore {
    claims: Mutex<VecDeque<Result<ClaimOutcome, DispatchError>>>,
    cancellations: Mutex<Option<ExecutionReceipt>>,
    scans: AtomicUsize,
    maintenance: AtomicUsize,
}

impl ScriptedStore {
    fn with(claims: impl IntoIterator<Item = Result<ClaimOutcome, DispatchError>>) -> Self {
        Self {
            claims: Mutex::new(claims.into_iter().collect()),
            ..Self::default()
        }
    }
}

impl DispatchStore for ScriptedStore {
    fn advance_due_work(&self) -> ApplicationFuture<'_, Result<u64, DispatchError>> {
        self.maintenance.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(0) })
    }

    fn claim_one(
        &self,
        _worker_id: &WorkerId,
        _lease_duration: Duration,
    ) -> ApplicationFuture<'_, Result<ClaimOutcome, DispatchError>> {
        self.scans.fetch_add(1, Ordering::SeqCst);
        let next = self
            .claims
            .lock()
            .expect("scripted claims")
            .pop_front()
            .unwrap_or_else(|| Ok(idle()));
        Box::pin(async move { next })
    }

    fn claim_one_cancellation(
        &self,
        _worker_id: &WorkerId,
        _lease_duration: Duration,
    ) -> ApplicationFuture<'_, Result<Option<ExecutionReceipt>, DispatchError>> {
        let next = self.cancellations.lock().expect("cancellations").take();
        Box::pin(async move { Ok(next) })
    }
}

#[derive(Default)]
struct RecordingCancellationStore {
    attempts: Mutex<Vec<AttemptContext>>,
    observed: Notify,
}

impl AttemptCancellationStore for RecordingCancellationStore {
    fn acknowledge_user_cancellation(
        &self,
        attempt: &AttemptContext,
    ) -> ApplicationFuture<'_, Result<(), AttemptControlError>> {
        let attempt = attempt.clone();
        Box::pin(async move {
            self.attempts.lock().expect("attempts").push(attempt);
            self.observed.notify_one();
            Ok(())
        })
    }
}

/// Hints delivered in order, like a database notification queue.
struct ChannelSignal(tokio::sync::Mutex<mpsc::UnboundedReceiver<DispatchWake>>);

fn channel_signal() -> (mpsc::UnboundedSender<DispatchWake>, Arc<ChannelSignal>) {
    let (tx, rx) = mpsc::unbounded_channel();
    (tx, Arc::new(ChannelSignal(tokio::sync::Mutex::new(rx))))
}

impl ScheduleSignal for ChannelSignal {
    fn wait(&self) -> ApplicationFuture<'_, DispatchWake> {
        Box::pin(async move {
            match self.0.lock().await.recv().await {
                Some(wake) => wake,
                None => std::future::pending().await,
            }
        })
    }
}

/// One shared Run: the first claim transaction wins, every later attempt
/// finds it already claimed by its read.
#[derive(Default)]
struct SharedRun {
    claimed: Mutex<bool>,
    transactions: AtomicUsize,
    attempts: Mutex<Vec<String>>,
    stopping: Mutex<Vec<RunId>>,
}

struct TargetedStore {
    run: Arc<SharedRun>,
}

impl TargetedDispatchStore for TargetedStore {
    fn claim_run(
        &self,
        _run_id: RunId,
        worker_id: &WorkerId,
        _lease_duration: Duration,
    ) -> ApplicationFuture<'_, Result<TargetedClaim, DispatchError>> {
        let worker_id = worker_id.as_str().to_owned();
        Box::pin(async move {
            self.run
                .attempts
                .lock()
                .expect("attempts")
                .push(worker_id.clone());
            let mut claimed = self.run.claimed.lock().expect("claimed");
            if *claimed {
                return Ok(TargetedClaim::NotClaimable);
            }
            *claimed = true;
            self.run.transactions.fetch_add(1, Ordering::SeqCst);
            Ok(TargetedClaim::Claimed(execution_receipt_for(&worker_id)))
        })
    }

    fn stopping_runs(
        &self,
        run_ids: Vec<RunId>,
    ) -> ApplicationFuture<'_, Result<Vec<RunId>, DispatchError>> {
        let stopping = self.run.stopping.lock().expect("stopping").clone();
        Box::pin(async move {
            Ok(run_ids
                .into_iter()
                .filter(|run_id| stopping.contains(run_id))
                .collect())
        })
    }
}

struct FixedMembership {
    members: Vec<(String, u32)>,
}

impl WorkerMembershipStore for FixedMembership {
    fn heartbeat(
        &self,
        _member_id: &WorkerId,
        _free_permits: u32,
        _liveness_window: Duration,
    ) -> ApplicationFuture<'_, Result<MembershipView, DispatchError>> {
        let members = self
            .members
            .iter()
            .map(|(id, free_permits)| WorkerMember {
                member_id: worker(id),
                heartbeat_at: UtcTimestamp::from_unix_millis(99_000),
                free_permits: *free_permits,
            })
            .collect();
        Box::pin(async move {
            Ok(MembershipView {
                database_now: UtcTimestamp::from_unix_millis(100_000),
                members,
            })
        })
    }

    fn leave(&self, _member_id: &WorkerId) -> ApplicationFuture<'_, Result<(), DispatchError>> {
        Box::pin(async { Ok(()) })
    }
}

#[test]
fn next_wakeup_uses_database_time_and_a_bounded_ceiling() {
    let now = UtcTimestamp::from_unix_millis(10_000);
    assert_eq!(
        next_wait(
            Some(UtcTimestamp::from_unix_millis(10_125)),
            now,
            Duration::from_secs(60)
        ),
        Duration::from_millis(125)
    );
    assert_eq!(
        next_wait(
            Some(UtcTimestamp::from_unix_millis(100_000)),
            now,
            Duration::from_secs(10)
        ),
        Duration::from_secs(10)
    );
    assert_eq!(
        next_wait(
            Some(UtcTimestamp::from_unix_millis(9_000)),
            now,
            Duration::from_secs(10)
        ),
        Duration::ZERO
    );
}

#[tokio::test]
async fn scheduler_dispatch_observer_brackets_queue_publication() {
    let (capacity, mut attempts) = capacity(1);
    let deltas = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&deltas);
    let scheduler = DurableScheduler::new(
        policy(),
        worker("scheduler-metric-test"),
        Arc::new(ScriptedStore::with([Ok(ClaimOutcome::Claimed(
            execution_receipt(),
        ))])),
        Arc::new(LocalScheduleSignal::default()),
        capacity,
    )
    .expect("scheduler")
    .with_dispatch_queue_observer(Arc::new(move |delta| {
        observed.lock().expect("observer lock").push(delta);
    }));
    let cancellation = CancellationToken::new();
    let task = tokio::spawn(scheduler.run(cancellation.clone()));
    let _receipt = attempts.recv().await.expect("published receipt");
    assert_eq!(*deltas.lock().expect("observer lock"), vec![1]);
    cancellation.cancel();
    assert_eq!(task.await.expect("join scheduler"), Ok(()));
}

#[tokio::test]
async fn cancellation_recovery_bypasses_a_saturated_execution_queue() {
    let recovered = execution_receipt();
    let recovered_attempt_id = recovered.fence.attempt_id;
    let store = Arc::new(ScriptedStore::default());
    *store.cancellations.lock().expect("cancellations") = Some(recovered);
    let cancellations = Arc::new(RecordingCancellationStore::default());
    let (capacity, mut attempts) = capacity(1);
    capacity
        .try_acquire()
        .expect("open")
        .expect("saturating permit")
        .hand_over(execution_receipt());
    let scheduler = DurableScheduler::new(
        policy(),
        worker("scheduler-cancellation-recovery-test"),
        store.clone(),
        Arc::new(LocalScheduleSignal::default()),
        capacity,
    )
    .expect("scheduler")
    .with_cancellation_recovery(cancellations.clone());
    let cancellation = CancellationToken::new();
    let task = tokio::spawn(scheduler.run(cancellation.clone()));

    tokio::time::timeout(Duration::from_secs(1), cancellations.observed.notified())
        .await
        .expect("cancellation recovery must not wait for execution capacity");
    cancellation.cancel();
    assert_eq!(task.await.expect("join scheduler"), Ok(()));
    assert_eq!(
        cancellations.attempts.lock().expect("attempts")[0].attempt_id,
        recovered_attempt_id
    );
    // The saturated Worker never scanned for more work.
    assert_eq!(store.scans.load(Ordering::SeqCst), 0);
    let _queued = attempts.recv().await.expect("original queued receipt");
}

#[tokio::test]
async fn transient_dispatch_failures_back_off_without_terminating_the_runtime() {
    for class in [
        DispatchErrorClass::DatabaseUnavailable,
        DispatchErrorClass::SerializationConflict,
    ] {
        let (capacity, mut attempts) = capacity(1);
        let scheduler = DurableScheduler::new(
            policy(),
            worker("scheduler-recovery-test"),
            Arc::new(ScriptedStore::with([
                Err(DispatchError { class }),
                Ok(ClaimOutcome::Claimed(execution_receipt())),
            ])),
            Arc::new(LocalScheduleSignal::default()),
            capacity,
        )
        .expect("scheduler");
        let cancellation = CancellationToken::new();
        let task = tokio::spawn(scheduler.run(cancellation.clone()));

        let _receipt = tokio::time::timeout(Duration::from_secs(1), attempts.recv())
            .await
            .expect("transient recovery timeout")
            .expect("recovered dispatch receipt");
        cancellation.cancel();
        assert_eq!(task.await.expect("join scheduler"), Ok(()));
    }
}

#[tokio::test]
async fn contract_dispatch_failure_remains_fatal() {
    let (capacity, _attempts) = capacity(1);
    let scheduler = DurableScheduler::new(
        policy(),
        worker("scheduler-contract-test"),
        Arc::new(ScriptedStore::with([Err(DispatchError {
            class: DispatchErrorClass::ContractViolation,
        })])),
        Arc::new(LocalScheduleSignal::default()),
        capacity,
    )
    .expect("scheduler");

    assert_eq!(
        scheduler.run(CancellationToken::new()).await,
        Err(SchedulerRunError::Dispatch(DispatchError {
            class: DispatchErrorClass::ContractViolation,
        }))
    );
}

/// A Run becomes claimable only when maintenance expires its Interaction.
#[derive(Default)]
struct ExpiringInteractionStore {
    expired: std::sync::atomic::AtomicBool,
    scans: AtomicUsize,
}

impl DispatchStore for ExpiringInteractionStore {
    fn advance_due_work(&self) -> ApplicationFuture<'_, Result<u64, DispatchError>> {
        let first = !self.expired.swap(true, Ordering::SeqCst);
        Box::pin(async move { Ok(u64::from(first)) })
    }

    fn claim_one(
        &self,
        _worker_id: &WorkerId,
        _lease_duration: Duration,
    ) -> ApplicationFuture<'_, Result<ClaimOutcome, DispatchError>> {
        self.scans.fetch_add(1, Ordering::SeqCst);
        let ready = self.expired.load(Ordering::SeqCst);
        Box::pin(async move {
            Ok(if ready {
                ClaimOutcome::Claimed(execution_receipt())
            } else {
                idle()
            })
        })
    }
}

/// An expired Interaction makes its Run claimable without any Run hint; the
/// maintenance pass that advanced it asks for a scan at once.
#[tokio::test(start_paused = true)]
async fn work_advanced_by_maintenance_is_claimed_without_waiting_for_the_ceiling() {
    let store = Arc::new(ExpiringInteractionStore::default());
    let (capacity, mut attempts) = capacity(1);
    let scheduler = DurableScheduler::new(
        policy(),
        worker("scheduler-maintenance-scan-test"),
        store.clone(),
        Arc::new(LocalScheduleSignal::default()),
        capacity,
    )
    .expect("scheduler");
    let cancellation = CancellationToken::new();
    let task = tokio::spawn(scheduler.run(cancellation.clone()));
    let started = tokio::time::Instant::now();
    let _claimed = attempts.recv().await.expect("claimed after maintenance");
    assert!(started.elapsed() < Duration::from_secs(1));
    cancellation.cancel();
    assert_eq!(task.await.expect("join scheduler"), Ok(()));
}

#[tokio::test(start_paused = true)]
async fn permits_bound_claims_under_a_burst_of_two_hundred_runs() {
    let store = Arc::new(ScriptedStore::with(
        (0..200).map(|_| Ok(ClaimOutcome::Claimed(execution_receipt()))),
    ));
    let (capacity, mut attempts) = capacity(24);
    let scheduler = DurableScheduler::new(
        SchedulerPolicy {
            claim_batch_size: 8,
            ..policy()
        },
        worker("scheduler-burst-test"),
        store.clone(),
        Arc::new(LocalScheduleSignal::default()),
        capacity,
    )
    .expect("scheduler");
    let cancellation = CancellationToken::new();
    let task = tokio::spawn(scheduler.run(cancellation.clone()));
    tokio::time::sleep(Duration::from_secs(1)).await;
    // No claim transaction starts without a permit: 24 claims, no 25th scan.
    assert_eq!(store.scans.load(Ordering::SeqCst), 24);
    let mut held = Vec::new();
    for _ in 0..24 {
        held.push(attempts.recv().await.expect("claimed Attempt"));
    }
    // Finishing one Attempt frees exactly one more claim.
    drop(held.pop());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(store.scans.load(Ordering::SeqCst), 25);
    held.push(attempts.recv().await.expect("claimed after release"));
    cancellation.cancel();
    assert_eq!(task.await.expect("join scheduler"), Ok(()));
}

/// Three Workers receive the same notification. Only the designated one
/// claims at once; the others look after the grace and find it claimed.
#[tokio::test(start_paused = true)]
async fn one_notification_reaches_one_claim_transaction_across_three_workers() {
    let ids = ["worker-a", "worker-b", "worker-c"];
    let run_id = RunId::generate();
    let owner = ids
        .iter()
        .max_by_key(|id| rendezvous_score(run_id, &worker(id)))
        .expect("owner");
    let run = Arc::new(SharedRun::default());
    let cancellation = CancellationToken::new();
    let mut senders = Vec::new();
    let mut tasks = Vec::new();
    let mut queues = Vec::new();
    let mut stores = Vec::new();
    for id in ids {
        let (tx, signal) = channel_signal();
        let (capacity, attempts) = capacity(4);
        let store = Arc::new(ScriptedStore::default());
        let scheduler =
            DurableScheduler::new(policy(), worker(id), store.clone(), signal, capacity)
                .expect("scheduler")
                .with_designated_claims(DesignatedClaims {
                    member_id: worker(id),
                    claims: Arc::new(TargetedStore { run: run.clone() }),
                    membership: Arc::new(FixedMembership {
                        members: ids.iter().map(|id| ((*id).to_owned(), 4)).collect(),
                    }),
                    policy: DesignationPolicy::DEFAULT,
                    attempts: AttemptRegistry::new(),
                });
        tasks.push(tokio::spawn(scheduler.run(cancellation.clone())));
        senders.push(tx);
        queues.push(attempts);
        stores.push(store);
    }
    // Let every Worker read its membership view and finish its startup scan.
    tokio::time::sleep(Duration::from_millis(10)).await;
    let scans_before: Vec<_> = stores
        .iter()
        .map(|s| s.scans.load(Ordering::SeqCst))
        .collect();
    for tx in &senders {
        tx.send(DispatchWake::Claimable { run_id })
            .expect("deliver notification");
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        *run.attempts.lock().expect("attempts"),
        vec![(*owner).to_owned()],
        "only the designated Worker claims inside the grace"
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(run.transactions.load(Ordering::SeqCst), 1);
    assert_eq!(run.attempts.lock().expect("attempts").len(), 3);
    // A notification never triggers a scan on any Worker.
    let scans_after: Vec<_> = stores
        .iter()
        .map(|s| s.scans.load(Ordering::SeqCst))
        .collect();
    assert_eq!(scans_before, scans_after);
    let owner_index = ids.iter().position(|id| id == owner).expect("owner index");
    let claimed = queues[owner_index]
        .recv()
        .await
        .expect("owner received the claim");
    assert_eq!(claimed.receipt.fence.worker_id.as_str(), *owner);
    cancellation.cancel();
    for task in tasks {
        assert_eq!(task.await.expect("join scheduler"), Ok(()));
    }
}

#[tokio::test(start_paused = true)]
async fn a_worker_without_free_permits_never_claims_first() {
    let run = Arc::new(SharedRun::default());
    let (tx, signal) = channel_signal();
    let (capacity, mut attempts) = capacity(1);
    capacity
        .try_acquire()
        .expect("open")
        .expect("saturating permit")
        .hand_over(execution_receipt());
    let store = Arc::new(ScriptedStore::default());
    let scheduler = DurableScheduler::new(
        policy(),
        worker("worker-busy"),
        store.clone(),
        signal,
        capacity,
    )
    .expect("scheduler")
    .with_designated_claims(DesignatedClaims {
        member_id: worker("worker-busy"),
        claims: Arc::new(TargetedStore { run: run.clone() }),
        membership: Arc::new(FixedMembership {
            members: vec![("worker-busy".to_owned(), 0)],
        }),
        policy: DesignationPolicy::DEFAULT,
        attempts: AttemptRegistry::new(),
    });
    let cancellation = CancellationToken::new();
    let task = tokio::spawn(scheduler.run(cancellation.clone()));
    tokio::time::sleep(Duration::from_millis(10)).await;
    tx.send(DispatchWake::Claimable {
        run_id: RunId::generate(),
    })
    .expect("deliver notification");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(run.attempts.lock().expect("attempts").is_empty());
    assert_eq!(store.scans.load(Ordering::SeqCst), 0);
    // Capacity returns: the backlog drains through the fallback scan.
    drop(attempts.recv().await.expect("saturating Attempt"));
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(store.scans.load(Ordering::SeqCst), 1);
    cancellation.cancel();
    assert_eq!(task.await.expect("join scheduler"), Ok(()));
}

#[tokio::test(start_paused = true)]
async fn maintenance_runs_on_its_own_timer_not_in_front_of_claims() {
    let run = Arc::new(SharedRun::default());
    let (tx, signal) = channel_signal();
    let (capacity, mut attempts) = capacity(2);
    let store = Arc::new(ScriptedStore::default());
    let scheduler = DurableScheduler::new(
        policy(),
        worker("worker-solo"),
        store.clone(),
        signal,
        capacity,
    )
    .expect("scheduler")
    .with_designated_claims(DesignatedClaims {
        member_id: worker("worker-solo"),
        claims: Arc::new(TargetedStore { run: run.clone() }),
        membership: Arc::new(FixedMembership {
            members: vec![("worker-solo".to_owned(), 2)],
        }),
        policy: DesignationPolicy::DEFAULT,
        attempts: AttemptRegistry::new(),
    });
    let cancellation = CancellationToken::new();
    let task = tokio::spawn(scheduler.run(cancellation.clone()));
    tokio::time::sleep(Duration::from_millis(10)).await;
    let maintenance_before = store.maintenance.load(Ordering::SeqCst);
    tx.send(DispatchWake::Claimable {
        run_id: RunId::generate(),
    })
    .expect("deliver notification");
    let claimed = attempts.recv().await.expect("claimed by id");
    assert_eq!(claimed.receipt.fence.worker_id.as_str(), "worker-solo");
    assert_eq!(store.maintenance.load(Ordering::SeqCst), maintenance_before);
    // A rescan hint and the idle ceiling both reach maintenance.
    tx.send(DispatchWake::Rescan).expect("deliver rescan");
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(
        store.maintenance.load(Ordering::SeqCst),
        maintenance_before + 1
    );
    tokio::time::sleep(policy().idle_wakeup_ceiling).await;
    assert!(store.maintenance.load(Ordering::SeqCst) >= maintenance_before + 2);
    cancellation.cancel();
    assert_eq!(task.await.expect("join scheduler"), Ok(()));
}

#[tokio::test(start_paused = true)]
async fn a_stop_reaches_the_owned_attempt_and_never_scans() {
    let run = Arc::new(SharedRun::default());
    let (tx, signal) = channel_signal();
    let (capacity, _attempts) = capacity(2);
    let store = Arc::new(ScriptedStore::default());
    let registry = AttemptRegistry::new();
    let scheduler = DurableScheduler::new(
        policy(),
        worker("worker-owner"),
        store.clone(),
        signal,
        capacity,
    )
    .expect("scheduler")
    .with_designated_claims(DesignatedClaims {
        member_id: worker("worker-owner"),
        claims: Arc::new(TargetedStore { run: run.clone() }),
        membership: Arc::new(FixedMembership {
            members: vec![("worker-owner".to_owned(), 2)],
        }),
        policy: DesignationPolicy::DEFAULT,
        attempts: registry.clone(),
    });
    let cancellation = CancellationToken::new();
    let task = tokio::spawn(scheduler.run(cancellation.clone()));
    tokio::time::sleep(Duration::from_millis(10)).await;
    let scans = store.scans.load(Ordering::SeqCst);
    let maintenance = store.maintenance.load(Ordering::SeqCst);
    let owned = RunId::generate();
    let registration = registry.register(owned);
    tx.send(DispatchWake::Stopping {
        run_id: RunId::generate(),
    })
    .expect("foreign stop");
    tx.send(DispatchWake::Stopping { run_id: owned })
        .expect("owned stop");
    tokio::time::timeout(Duration::from_secs(1), registration.stop_requested())
        .await
        .expect("the stop reaches the owning Attempt");
    assert_eq!(store.scans.load(Ordering::SeqCst), scans);
    assert_eq!(store.maintenance.load(Ordering::SeqCst), maintenance);
    assert!(run.attempts.lock().expect("attempts").is_empty());
    // After a hint gap one read finds the stops that may have been missed.
    run.stopping.lock().expect("stopping").push(owned);
    tx.send(DispatchWake::Rescan).expect("deliver rescan");
    tokio::time::timeout(Duration::from_secs(1), registration.stop_requested())
        .await
        .expect("a missed stop is re-read after the gap");
    cancellation.cancel();
    assert_eq!(task.await.expect("join scheduler"), Ok(()));
}

/// A Run waiting for a deadline is claimed by id when due, not by a scan.
struct DueStore {
    due_at: UtcTimestamp,
    claims: Mutex<Vec<tokio::time::Instant>>,
}

impl TargetedDispatchStore for DueStore {
    fn claim_run(
        &self,
        _run_id: RunId,
        worker_id: &WorkerId,
        _lease_duration: Duration,
    ) -> ApplicationFuture<'_, Result<TargetedClaim, DispatchError>> {
        let worker_id = worker_id.as_str().to_owned();
        Box::pin(async move {
            let mut claims = self.claims.lock().expect("claims");
            claims.push(tokio::time::Instant::now());
            if claims.len() == 1 {
                Ok(TargetedClaim::NotDue {
                    due_at: self.due_at,
                    database_now: UtcTimestamp::from_unix_millis(self.due_at.unix_millis() - 2_000),
                })
            } else {
                Ok(TargetedClaim::Claimed(execution_receipt_for(&worker_id)))
            }
        })
    }

    fn stopping_runs(
        &self,
        _run_ids: Vec<RunId>,
    ) -> ApplicationFuture<'_, Result<Vec<RunId>, DispatchError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

#[tokio::test(start_paused = true)]
async fn a_waiting_run_is_claimed_by_id_at_its_database_due_time() {
    let (tx, signal) = channel_signal();
    let (capacity, mut attempts) = capacity(2);
    let store = Arc::new(ScriptedStore::default());
    let due = Arc::new(DueStore {
        due_at: UtcTimestamp::from_unix_millis(50_000),
        claims: Mutex::new(Vec::new()),
    });
    let scheduler = DurableScheduler::new(
        policy(),
        worker("worker-solo"),
        store.clone(),
        signal,
        capacity,
    )
    .expect("scheduler")
    .with_designated_claims(DesignatedClaims {
        member_id: worker("worker-solo"),
        claims: due.clone(),
        membership: Arc::new(FixedMembership {
            members: vec![("worker-solo".to_owned(), 2)],
        }),
        policy: DesignationPolicy::DEFAULT,
        attempts: AttemptRegistry::new(),
    });
    let cancellation = CancellationToken::new();
    let task = tokio::spawn(scheduler.run(cancellation.clone()));
    tokio::time::sleep(Duration::from_millis(10)).await;
    let scans = store.scans.load(Ordering::SeqCst);
    tx.send(DispatchWake::Claimable {
        run_id: RunId::generate(),
    })
    .expect("deliver notification");
    let claimed = attempts.recv().await.expect("claimed when due");
    assert_eq!(claimed.receipt.fence.worker_id.as_str(), "worker-solo");
    let claims = due.claims.lock().expect("claims").clone();
    assert_eq!(claims.len(), 2);
    assert_eq!(claims[1] - claims[0], Duration::from_secs(2));
    assert_eq!(store.scans.load(Ordering::SeqCst), scans);
    cancellation.cancel();
    assert_eq!(task.await.expect("join scheduler"), Ok(()));
}

fn execution_receipt() -> ExecutionReceipt {
    execution_receipt_for("worker-metric-test")
}

fn execution_receipt_for(worker_id: &str) -> ExecutionReceipt {
    let run_id = RunId::generate();
    let attempt_id = AttemptId::generate();
    let attempt_number = AttemptNumber::new(1).expect("attempt number");
    let fencing_token = FencingToken::new(1).expect("fencing token");
    ExecutionReceipt {
        ledger: AppendReceipt {
            disposition: AppendDisposition::Committed,
            first_sequence: ConversationSeq::new(1).expect("sequence"),
            last_sequence: ConversationSeq::new(2).expect("sequence"),
            committed_at: UtcTimestamp::from_unix_millis(1),
        },
        fence: AttemptFence {
            run_id,
            attempt_id,
            attempt_number,
            worker_id: worker(worker_id),
            lease_id: LeaseId::generate(),
            fencing_token,
            home_epoch: HomeEpoch::new(1).expect("home epoch"),
        },
        activity_kind: musteragent_activity::ActivityKind::Chat,
        lease_expires_at: UtcTimestamp::from_unix_millis(30_000),
        telemetry: Box::new(AttemptTelemetryContext {
            tenant_id: TenantId::generate(),
            conversation_id: ConversationId::generate(),
            activity_id: ActivityId::generate(),
            run_id,
            attempt_id,
            attempt_number,
            fencing_token,
            correlation_id: CorrelationId::generate(),
            trace_context: TraceContext {
                traceparent: TraceParent::new(
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                )
                .expect("traceparent"),
                tracestate: None,
            },
        }),
    }
}
