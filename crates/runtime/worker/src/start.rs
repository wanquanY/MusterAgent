//! The first lease heartbeat overlaps the Attempt's read-only start.
//!
//! The claim transaction created the lease moments ago. Waiting for its first
//! renewal before reading anything put a database round trip in front of
//! every Attempt; instead the Attempt reads its policy and checkpoint while the
//! heartbeat confirms the lease and reports any stop intent. The Attempt's
//! supervisor keeps its lease gate closed until then, so no effect (not even a
//! failure or cancellation commit) precedes the confirmation, and an execution
//! that never passed the gate can be dropped without a durable trace.
use super::*;
use musteragent_ledger::AttemptFence;

pub(super) enum StartOutcome {
    Running {
        stop_intent: Option<AttemptStopIntent>,
        confirmed_lease: ConfirmedLease,
    },
    Exit(AgentLoopExit),
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn confirm_while_reading(
    execution: &mut AttemptFuture<'_>,
    confirmation: LeaseConfirmation,
    supervisor: &InvocationSupervisor,
    controls: &Arc<dyn AttemptControlStore>,
    cancellations: &Arc<dyn AttemptCancellationStore>,
    attempt: &AttemptContext,
    fence: &AttemptFence,
    policy: WorkerRunnerPolicy,
    process_cancellation: &CancellationToken,
) -> StartOutcome {
    let started = Instant::now();
    let heartbeat = controls.heartbeat(fence, policy.lease_duration);
    tokio::pin!(heartbeat);
    // Only an executor that ignores the gate can finish before confirmation.
    let mut early_exit = None;
    let observed = loop {
        tokio::select! {
            biased;
            () = process_cancellation.cancelled() => {
                return StartOutcome::Exit(
                    surrender_after_save_point(controls, fence, CancellationCause::SystemShutdown)
                        .await,
                );
            }
            observed = &mut heartbeat => break observed,
            exit = execution.as_mut(), if early_exit.is_none() => early_exit = Some(exit),
        }
    };
    let lease_lost = StartOutcome::Exit(AgentLoopExit::Interrupted {
        cause: CancellationCause::LeaseLost,
    });
    let Ok(observed) = observed else {
        return lease_lost;
    };
    let Ok(confirmed_lease) =
        ConfirmedLease::observe(&observed, started, policy.heartbeat_interval)
    else {
        return lease_lost;
    };
    tracing::info!(
        name: "runtime.worker.start.stage",
        run_id = fence.run_id.to_string().as_str(),
        worker.start.stage = "lease_confirmed",
        worker.start.elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
    );
    if let Some(exit) = early_exit {
        return StartOutcome::Exit(exit);
    }
    match observed.stop_intent {
        Some(AttemptStopIntent::UserCancellation) => {
            // The gate never opened: the execution only read. Drop it and
            // settle the stop without constructing model or Tool work.
            let mut confirmed = attempt.clone();
            confirmed.lease_expires_at = observed.lease_expires_at;
            StartOutcome::Exit(finalize_initial_user_cancellation(cancellations, &confirmed).await)
        }
        Some(intent @ AttemptStopIntent::CoordinationInterrupt { .. }) => {
            // Cancel first so the execution stops at its first check past
            // the gate instead of starting a step.
            supervisor.cancel_with(stop_intent_cause(intent));
            confirmation.confirm();
            StartOutcome::Running {
                stop_intent: Some(intent),
                confirmed_lease,
            }
        }
        None => {
            confirmation.confirm();
            StartOutcome::Running {
                stop_intent: None,
                confirmed_lease,
            }
        }
    }
}
