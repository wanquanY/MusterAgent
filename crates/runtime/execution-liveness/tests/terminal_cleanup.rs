//! Closing a record its Run's terminal left Stopping: the only change such
//! a record admits is closure, in its own clock epoch or, after a restart,
//! by the wall time its cleanup window has left.
#[allow(dead_code)]
mod support;
use musteragent_execution_liveness::{
    ClockSample, Closure, ControlStop, Event, ExecutionRecord, LivenessError, LocalInstant, Phase,
    StopReason, TerminalCleanup,
};
use musteragent_identity::{HostClockEpochId, UtcTimestamp};
use std::time::Duration;
use support::Rig;

fn sample(epoch: HostClockEpochId, elapsed_ms: u64, utc_ms: i64) -> ClockSample {
    ClockSample {
        monotonic: LocalInstant {
            epoch,
            elapsed: Duration::from_millis(elapsed_ms),
        },
        utc: UtcTimestamp::from_unix_millis(utc_ms),
    }
}

/// A record stopped at 5 ms; its 10 ms cleanup window ends at 15 ms.
fn stopping(rig: &Rig) -> ExecutionRecord {
    rig.apply(&rig.running(), 5, Event::Stop(ControlStop::UserCancelled))
        .next
        .checkpoint(sample(rig.epoch, 5, 5))
        .expect("checkpoint")
        .into()
}

fn closure(record: &ExecutionRecord) -> Option<Closure> {
    match record {
        ExecutionRecord::Checkpoint(value) => match value.state().phase() {
            Phase::Closed(closure) => Some(closure),
            _ => None,
        },
        ExecutionRecord::Recovering(_) => None,
    }
}

#[test]
fn a_stopping_record_closes_by_proof_at_once_and_by_its_window_only_when_due() {
    let rig = Rig::new();
    let record = stopping(&rig);
    let reason = StopReason::UserCancelled;
    let confirmed = record
        .close_after_terminal(TerminalCleanup::StopConfirmed, sample(rig.epoch, 6, 6))
        .expect("proof")
        .expect("closed");
    assert_eq!(
        closure(&confirmed.next),
        Some(Closure::StopConfirmed(reason))
    );
    assert_eq!(confirmed.next.binding(), record.binding());
    let unconfirmable = record
        .close_after_terminal(TerminalCleanup::StopUnconfirmable, sample(rig.epoch, 6, 6))
        .expect("no proof can arrive")
        .expect("closed");
    assert_eq!(
        closure(&unconfirmable.next),
        Some(Closure::StopUnconfirmed(reason))
    );
    assert_eq!(
        record
            .close_after_terminal(TerminalCleanup::CleanupDue, sample(rig.epoch, 14, 14))
            .expect("not due"),
        None
    );
    let due = record
        .close_after_terminal(TerminalCleanup::CleanupDue, sample(rig.epoch, 15, 15))
        .expect("due")
        .expect("closed");
    assert_eq!(closure(&due.next), Some(Closure::StopUnconfirmed(reason)));
}

#[test]
fn another_clock_epoch_closes_by_the_wall_time_the_window_has_left() {
    let rig = Rig::new();
    let record = stopping(&rig);
    let restarted = HostClockEpochId::generate();
    assert_eq!(
        record
            .close_after_terminal(TerminalCleanup::CleanupDue, sample(restarted, 0, 14))
            .expect("not due by wall time"),
        None
    );
    let due = record
        .close_after_terminal(TerminalCleanup::CleanupDue, sample(restarted, 0, 15))
        .expect("due by wall time")
        .expect("closed");
    assert_eq!(
        closure(&due.next),
        Some(Closure::StopUnconfirmed(StopReason::UserCancelled))
    );
    assert_eq!(
        due.next.binding(),
        record.binding(),
        "the owner is unchanged"
    );
    // A proof exists only in the process whose control produced it.
    assert_eq!(
        record.close_after_terminal(TerminalCleanup::StopConfirmed, sample(restarted, 0, 15)),
        Err(LivenessError::ClockEpochChanged)
    );
}

#[test]
fn only_a_stopping_record_closes_after_its_terminal() {
    let rig = Rig::new();
    let running: ExecutionRecord = rig
        .running()
        .checkpoint(sample(rig.epoch, 1, 1))
        .expect("checkpoint")
        .into();
    assert_eq!(
        running.close_after_terminal(TerminalCleanup::CleanupDue, sample(rig.epoch, 100, 100)),
        Err(LivenessError::InvalidPhase)
    );
    let closed = stopping(&rig)
        .close_after_terminal(TerminalCleanup::StopConfirmed, sample(rig.epoch, 6, 6))
        .expect("proof")
        .expect("closed")
        .next;
    assert_eq!(
        closed.close_after_terminal(TerminalCleanup::CleanupDue, sample(rig.epoch, 100, 100)),
        Err(LivenessError::ScopeClosed)
    );
}
