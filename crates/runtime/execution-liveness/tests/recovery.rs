mod support;

use musteragent_content_ref::Sha256;
use musteragent_execution_liveness::{
    Action, ClockSample, Closure, ControlStop, Event, ExecutionCheckpoint, ExecutionLiveness,
    ExecutionRecord, LivenessError, LocalInstant, Phase, RecordMutation, RecoveryTicket,
    StopReason,
};
use musteragent_identity::{
    AttemptId, FencingToken, HostClockEpochId, RunSeq, UtcTimestamp, VersionedKey,
};
use musteragent_runtime_contract::execution_liveness::{
    ActivitySource, BusinessDeadline, DurableWaitBinding, ExecutionLivenessPolicy,
};
use std::{sync::Arc, time::Duration};
use support::{Rig, positive};

fn sample(epoch: HostClockEpochId, mono: u64, utc: i64) -> ClockSample {
    ClockSample {
        monotonic: LocalInstant {
            epoch,
            elapsed: Duration::from_millis(mono),
        },
        utc: UtcTimestamp::from_unix_millis(utc),
    }
}
fn running(rig: &Rig, deadline: Option<i64>) -> ExecutionLiveness {
    let base = support::policy(100, &[ActivitySource::Stdout]);
    let mut windows = base.windows();
    windows.observation_request = Duration::from_millis(10);
    let policy = Arc::new(
        ExecutionLivenessPolicy::new(
            base.reference().key.clone(),
            windows,
            [ActivitySource::Stdout],
        )
        .expect("policy"),
    );
    let deadline = deadline.map(|at| BusinessDeadline {
        at: UtcTimestamp::from_unix_millis(at),
        source: VersionedKey::new("user.deadline@1").expect("source"),
    });
    let state = rig.admitted(policy, deadline);
    rig.apply(
        &state,
        0,
        Event::Started {
            observed_at: rig.at(0),
        },
    )
    .next
}
fn checkpoint(rig: &Rig, state: &ExecutionLiveness, time: u64) -> ExecutionCheckpoint {
    state
        .checkpoint(sample(
            rig.epoch,
            time,
            i64::try_from(time).expect("test clock"),
        ))
        .expect("checkpoint")
}
fn new_binding(rig: &Rig) -> musteragent_runtime_contract::execution_liveness::ExecutionBinding {
    let mut binding = rig.binding;
    binding.owner_attempt_id = AttemptId::generate();
    binding.owner_fence = FencingToken::new(2).expect("fence");
    binding
}

#[test]
fn checkpoint_round_trip_preserves_due_and_rejects_impossible_state() {
    let rig = Rig::new();
    let original = checkpoint(&rig, &rig.running(), 20);
    let decoded = ExecutionCheckpoint::from_parts(original.parts()).expect("validated state");
    assert_eq!(decoded, original);
    assert_eq!(
        decoded.next_due_utc().expect("index"),
        Some(UtcTimestamp::from_unix_millis(100))
    );
    assert_eq!(
        decoded
            .restore_local(rig.at(99))
            .expect("before due")
            .action,
        Action::None
    );
    assert_eq!(
        decoded.restore_local(rig.at(100)).expect("due").action,
        Action::RequestStop(StopReason::IdleExpired)
    );
    assert!(decoded.restore_local(rig.at(19)).is_err());
    let mut corrupted = original.parts();
    corrupted.phase = Phase::Running { due: rig.at(1000) };
    assert_eq!(
        ExecutionCheckpoint::from_parts(corrupted),
        Err(LivenessError::InvalidCheckpoint)
    );
    let mut corrupted = original.parts();
    corrupted.cursors[ActivitySource::Stdout.index()].sequence = 1;
    assert_eq!(
        ExecutionCheckpoint::from_parts(corrupted),
        Err(LivenessError::InvalidCheckpoint)
    );
    let mut corrupted = original.parts();
    corrupted.revision = 0;
    assert_eq!(
        ExecutionCheckpoint::from_parts(corrupted),
        Err(LivenessError::InvalidCheckpoint)
    );
}

#[test]
fn retained_result_recovery_ticket_validates_nonce_and_window_and_closes_terminal() {
    let rig = Rig::new();
    let state = rig
        .apply(
            &running(&rig, None),
            10,
            Event::Activity(rig.observation(10, 1, 1)),
        )
        .next;
    let checkpoint = checkpoint(&rig, &state, 20);
    let epoch = HostClockEpochId::generate();
    let now = sample(epoch, 5, 1000);
    let binding = new_binding(&rig);
    assert!(checkpoint.restore_local(now.monotonic).is_err());
    assert_eq!(
        checkpoint.rebind_passive(binding, now),
        Err(LivenessError::FreshRecoveryProofRequired)
    );
    let ticket = RecoveryTicket::begin(
        checkpoint,
        binding,
        Sha256::digest(b"unpredictable-challenge"),
        now,
    )
    .expect("ticket proposal");
    assert_eq!(
        ticket.confirm_terminal(
            binding,
            Sha256::digest(b"old-challenge"),
            sample(epoch, 7, 1002),
        ),
        Err(LivenessError::RecoveryProofMismatch)
    );
    assert_eq!(
        ticket.confirm_terminal(binding, ticket.nonce(), sample(epoch, 15, 1010)),
        Err(LivenessError::RecoveryWindowExpired)
    );
    let closed = ticket
        .confirm_terminal(binding, ticket.nonce(), sample(epoch, 7, 1002))
        .expect("retained terminal result");
    assert_eq!(closed.next.binding(), binding);
    assert_eq!(closed.next.dispatched_at(), state.dispatched_at());
    assert_eq!(closed.next.accepted_at(), state.accepted_at());
    assert_eq!(
        closed.next.phase(),
        Phase::Closed(Closure::TerminalObserved)
    );
    assert_eq!(closed.next.revision(), ticket.revision() + 1);
    let mut foreign = binding;
    foreign.producer_generation = positive(2);
    assert!(
        RecoveryTicket::begin(ticket.checkpoint().clone(), foreign, ticket.nonce(), now).is_err()
    );
}

#[test]
fn abandoning_a_recovery_ticket_closes_immediately_as_stop_unconfirmed() {
    let rig = Rig::new();
    let checkpoint = checkpoint(&rig, &running(&rig, None), 20);
    let epoch = HostClockEpochId::generate();
    let start = sample(epoch, 0, 100);
    let ticket = RecoveryTicket::begin(
        checkpoint,
        new_binding(&rig),
        Sha256::digest(b"challenge"),
        start,
    )
    .expect("ticket");
    let reloaded = RecoveryTicket::begin(
        ticket.checkpoint().clone(),
        ticket.binding(),
        ticket.nonce(),
        ticket.started_at(),
    )
    .expect("decode same committed ticket");
    assert_eq!(ticket, reloaded);
    // Same epoch before due closes immediately without waiting for the window.
    let immediate = ticket
        .abandon(sample(epoch, 1, 101))
        .expect("abandon closes at once");
    assert_eq!(
        immediate.action,
        Action::RecordUnconfirmedStop(StopReason::RecoveryUnverified)
    );
    assert_eq!(
        immediate.next.phase(),
        Phase::Closed(Closure::StopUnconfirmed(StopReason::RecoveryUnverified))
    );
    // Cross-epoch abandonment (older worker's persisted Recovering ticket) also
    // closes immediately as StopUnconfirmed.
    let second_epoch = HostClockEpochId::generate();
    let closed = reloaded
        .abandon(sample(second_epoch, 0, 105))
        .expect("interrupted verification closes at once");
    assert_eq!(
        closed.action,
        Action::RecordUnconfirmedStop(StopReason::RecoveryUnverified)
    );
    assert_eq!(
        closed.next.phase(),
        Phase::Closed(Closure::StopUnconfirmed(StopReason::RecoveryUnverified))
    );
    let closed_checkpoint = closed
        .next
        .checkpoint(sample(second_epoch, 0, 105))
        .expect("closed checkpoint");
    assert!(
        RecoveryTicket::begin(
            closed_checkpoint,
            ticket.binding(),
            Sha256::digest(b"second"),
            sample(second_epoch, 1, 106)
        )
        .is_err()
    );
}

#[test]
fn waiting_recovery_keeps_idle_remainder_and_new_epoch_activity_uses_new_clock() {
    let rig = Rig::new();
    let state = rig
        .apply(
            &running(&rig, None),
            10,
            Event::Activity(rig.observation(10, 1, 1)),
        )
        .next;
    let wait = DurableWaitBinding {
        checkpoint_sequence: RunSeq::new(1).expect("sequence"),
        identity: Sha256::digest(b"original-dependency-wait"),
    };
    let waiting = rig.apply(&state, 50, Event::EnterWait(wait)).next;
    let checkpoint = checkpoint(&rig, &waiting, 50);
    let epoch = HostClockEpochId::generate();
    let binding = new_binding(&rig);
    let rebound = checkpoint
        .rebind_passive(binding, sample(epoch, 0, 100000))
        .expect("same wait")
        .next;
    assert_eq!(
        rebound.phase(),
        Phase::Waiting {
            binding: wait,
            idle_remaining: Duration::from_millis(60)
        }
    );
    let command =
        |state: &ExecutionLiveness, millis, event| musteragent_execution_liveness::Command {
            binding,
            expected_revision: state.revision(),
            now: sample(epoch, millis, 100000).monotonic,
            event,
        };
    let resumed = rebound
        .reduce(command(&rebound, 1, Event::Resume(wait)))
        .expect("resume")
        .next;
    assert_eq!(
        resumed.next_due().expect("due").elapsed,
        Duration::from_millis(61)
    );
    let mut observed = rig.observation(2, 2, 2);
    observed.observed_at.epoch = epoch;
    let renewed = resumed
        .reduce(command(&resumed, 2, Event::Activity(observed)))
        .expect("new clock proof")
        .next;
    assert_eq!(
        renewed.next_due().expect("due").elapsed,
        Duration::from_millis(102)
    );
}

#[test]
fn recovery_does_not_extend_business_deadline_or_treat_clock_regression_as_activity() {
    let rig = Rig::new();
    let checkpoint = checkpoint(&rig, &running(&rig, Some(100)), 20);
    let epoch = HostClockEpochId::generate();
    let binding = new_binding(&rig);
    assert_eq!(
        RecoveryTicket::begin(
            checkpoint.clone(),
            binding,
            Sha256::digest(b"nonce"),
            sample(epoch, 0, 19)
        ),
        Err(LivenessError::ClockMovedBackwards)
    );
    let ticket = RecoveryTicket::begin(
        checkpoint,
        binding,
        Sha256::digest(b"nonce"),
        sample(epoch, 0, 90),
    )
    .expect("ticket");
    // Business deadline expired at 100 -> abandoning records BusinessDeadlineExpired.
    let expired = ticket
        .abandon(sample(epoch, 10, 100))
        .expect("business expiry closes unconfirmed");
    assert_eq!(
        expired.action,
        Action::RecordUnconfirmedStop(StopReason::BusinessDeadlineExpired)
    );
    assert_eq!(
        expired.next.phase(),
        Phase::Closed(Closure::StopUnconfirmed(
            StopReason::BusinessDeadlineExpired
        ))
    );
    let unknown = ticket
        .abandon(sample(HostClockEpochId::generate(), 0, 10))
        .expect("clock uncertainty closes unconfirmed");
    assert_eq!(
        unknown.action,
        Action::RecordUnconfirmedStop(StopReason::RecoveryUnverified)
    );
    assert_eq!(
        unknown.next.phase(),
        Phase::Closed(Closure::StopUnconfirmed(StopReason::RecoveryUnverified))
    );
}

#[test]
fn committed_recovery_kind_prevents_reissuing_a_challenge_even_with_a_new_nonce() {
    let rig = Rig::new();
    let record: ExecutionRecord = checkpoint(&rig, &running(&rig, None), 20).into();
    let binding = new_binding(&rig);
    let epoch = HostClockEpochId::generate();
    let issued = record
        .reduce(
            record.revision(),
            RecordMutation::BeginRecovery {
                rebound: binding,
                nonce: Sha256::digest(b"first"),
            },
            sample(epoch, 0, 100),
        )
        .expect("issue once")
        .next;
    assert_eq!(
        issued.reduce(
            issued.revision(),
            RecordMutation::BeginRecovery {
                rebound: binding,
                nonce: Sha256::digest(b"second"),
            },
            sample(epoch, 1, 101)
        ),
        Err(LivenessError::InvalidPhase)
    );
    assert_eq!(
        issued.reduce(
            record.revision(),
            RecordMutation::AbandonRecovery { rebound: binding },
            sample(HostClockEpochId::generate(), 0, 101)
        ),
        Err(LivenessError::RevisionMismatch)
    );
    assert!(
        issued
            .reduce(
                issued.revision(),
                RecordMutation::Event(Event::Started {
                    observed_at: rig.at(0)
                }),
                sample(epoch, 1, 101)
            )
            .is_err()
    );
    let closed = issued
        .reduce(
            issued.revision(),
            RecordMutation::AbandonRecovery { rebound: binding },
            sample(HostClockEpochId::generate(), 0, 101),
        )
        .expect("interrupted ticket closes at once");
    assert_eq!(
        closed.action,
        Action::RecordUnconfirmedStop(StopReason::RecoveryUnverified)
    );
    assert!(closed.next.is_closed());
}

#[test]
fn coalesced_activity_is_bounded_and_does_not_manufacture_extra_idle_time() {
    let rig = Rig::new();
    let record: ExecutionRecord = checkpoint(&rig, &rig.running(), 0).into();
    let mut stderr = rig.observation(90, 1, 20);
    stderr.source = ActivitySource::Stderr;
    let stdout = rig.observation(89, 1, 10);
    let now = sample(rig.epoch, 95, 95);
    let advanced = record
        .reduce(
            record.revision(),
            RecordMutation::ActivityBatch(vec![stdout, stderr]),
            now,
        )
        .expect("batched activity");
    assert_eq!(
        advanced.next.next_due_utc().expect("due"),
        Some(UtcTimestamp::from_unix_millis(190))
    );
    assert_eq!(advanced.next.revision(), record.revision() + 2);
    for batch in [
        vec![],
        vec![stdout, stdout],
        vec![stderr, stdout],
        vec![stdout; 7],
    ] {
        assert_eq!(
            record.reduce(record.revision(), RecordMutation::ActivityBatch(batch), now),
            Err(LivenessError::InvalidActivityBatch)
        );
    }
    let unchanged = record
        .reduce(
            record.revision(),
            RecordMutation::Event(Event::CheckDue),
            sample(rig.epoch, 20, 20),
        )
        .expect("not due");
    assert_eq!(unchanged.next, record);
}

#[test]
fn successor_abandons_original_recovery_immediately_and_rejects_stale_owner() {
    let rig = Rig::new();
    let binding = new_binding(&rig);
    let epoch = HostClockEpochId::generate();
    let ticket = RecoveryTicket::begin(
        checkpoint(&rig, &running(&rig, None), 20),
        binding,
        Sha256::digest(b"issued"),
        sample(epoch, 0, 100),
    )
    .expect("ticket");
    let mut successor = binding;
    successor.owner_attempt_id = musteragent_identity::AttemptId::generate();
    successor.owner_fence =
        musteragent_identity::FencingToken::new(binding.owner_fence.get() + 1).expect("fence");
    let closed = ticket
        .abandon_for(successor, sample(epoch, 1, 101))
        .expect("fenced successor closes at once");
    assert_eq!(closed.next.binding(), successor);
    assert_eq!(
        closed.action,
        Action::RecordUnconfirmedStop(StopReason::RecoveryUnverified)
    );
    assert_eq!(
        closed.next.phase(),
        Phase::Closed(Closure::StopUnconfirmed(StopReason::RecoveryUnverified))
    );
    let mut stale = successor;
    stale.owner_fence = binding.owner_fence;
    assert_eq!(
        ticket.abandon_for(stale, sample(epoch, 1, 101)),
        Err(LivenessError::BindingMismatch)
    );
}

#[test]
fn abandon_unobserved_closes_active_draining_and_stopping_checkpoints_at_once() {
    let rig = Rig::new();
    let epoch = HostClockEpochId::generate();
    let binding = new_binding(&rig);
    let now = sample(epoch, 5, 1000);

    // Starting -> Closed(StopUnconfirmed(RecoveryUnverified))
    let starting: ExecutionRecord = checkpoint(
        &rig,
        &rig.admitted(support::policy(100, &[ActivitySource::Stdout]), None),
        5,
    )
    .into();
    let closed_starting = starting
        .reduce(
            starting.revision(),
            RecordMutation::AbandonRecovery { rebound: binding },
            now,
        )
        .expect("close starting at once");
    assert_eq!(
        closed_starting.action,
        Action::RecordUnconfirmedStop(StopReason::RecoveryUnverified)
    );
    assert!(closed_starting.next.is_closed());

    // Running -> Closed(StopUnconfirmed(RecoveryUnverified))
    let running_rec: ExecutionRecord = checkpoint(&rig, &running(&rig, None), 20).into();
    let closed_running = running_rec
        .reduce(
            running_rec.revision(),
            RecordMutation::AbandonRecovery { rebound: binding },
            now,
        )
        .expect("close running at once");
    assert!(matches!(
        &closed_running.next,
        ExecutionRecord::Checkpoint(cp)
            if cp.state().phase() == Phase::Closed(Closure::StopUnconfirmed(StopReason::RecoveryUnverified))
    ));

    // Stopping (e.g. saved by an older worker) preserves its original StopReason.
    let stopping_state = rig
        .apply(
            &running(&rig, None),
            25,
            Event::Stop(ControlStop::UserCancelled),
        )
        .next;
    let stopping_rec: ExecutionRecord = checkpoint(&rig, &stopping_state, 25).into();
    let closed_stopping = stopping_rec
        .reduce(
            stopping_rec.revision(),
            RecordMutation::AbandonRecovery { rebound: binding },
            now,
        )
        .expect("close stopping at once");
    assert_eq!(
        closed_stopping.action,
        Action::RecordUnconfirmedStop(StopReason::UserCancelled)
    );
    assert!(matches!(
        &closed_stopping.next,
        ExecutionRecord::Checkpoint(cp)
            if cp.state().phase() == Phase::Closed(Closure::StopUnconfirmed(StopReason::UserCancelled))
    ));

    // Draining -> Closed(StopUnconfirmed(PostExitDrainExpired or ExecutionFailed))
    let draining_state = rig
        .apply(
            &running(&rig, None),
            20,
            Event::ExecutionEnded {
                observed_at: rig.at(20),
            },
        )
        .next;
    let draining_rec: ExecutionRecord = checkpoint(&rig, &draining_state, 20).into();
    let closed_draining = draining_rec
        .reduce(
            draining_rec.revision(),
            RecordMutation::AbandonRecovery { rebound: binding },
            sample(epoch, 5, 21),
        )
        .expect("close draining at once");
    assert_eq!(
        closed_draining.action,
        Action::RecordUnconfirmedStop(StopReason::ExecutionFailed)
    );
    assert!(closed_draining.next.is_closed());

    // Waiting is rejected with InvalidPhase.
    let wait = DurableWaitBinding {
        checkpoint_sequence: RunSeq::new(1).expect("sequence"),
        identity: Sha256::digest(b"durable-wait"),
    };
    let waiting_state = rig
        .apply(&running(&rig, None), 20, Event::EnterWait(wait))
        .next;
    let waiting_rec: ExecutionRecord = checkpoint(&rig, &waiting_state, 20).into();
    assert_eq!(
        waiting_rec.reduce(
            waiting_rec.revision(),
            RecordMutation::AbandonRecovery { rebound: binding },
            now
        ),
        Err(LivenessError::InvalidPhase)
    );
}
