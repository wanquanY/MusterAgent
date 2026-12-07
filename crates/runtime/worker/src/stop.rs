//! Stopping an executing Attempt, whether the stop arrived as a routed hint
//! (confirmed by one fenced read) or with a lease heartbeat.
use super::*;
use musteragent_ledger::AttemptFence;
use musteragent_scheduler::AttemptRegistration;

pub(super) struct StopRouting {
    pub(super) registry: AttemptRegistry,
    pub(super) reader: Arc<dyn AttemptStopReader>,
}

impl StopRouting {
    pub(super) fn register(&self, run_id: musteragent_identity::RunId) -> RoutedStops {
        RoutedStops {
            registration: self.registry.register(run_id),
            reader: Arc::clone(&self.reader),
        }
    }
}

/// Stop hints routed to one executing Attempt.
pub(super) struct RoutedStops {
    registration: AttemptRegistration,
    reader: Arc<dyn AttemptStopReader>,
}

/// Resolves with the stop intent once a routed hint is confirmed under the
/// fence. Without routing it never resolves; the heartbeat still observes
/// every stop.
pub(super) async fn routed(stops: Option<&RoutedStops>, fence: &AttemptFence) -> AttemptStopIntent {
    let Some(stops) = stops else {
        return std::future::pending().await;
    };
    loop {
        stops.registration.stop_requested().await;
        match stops.reader.read_stop_intent(fence).await {
            Ok(Some(intent)) => return intent,
            // Not (or no longer) stopping, or the read failed: the lease
            // heartbeat remains the authority for both stop and lease.
            Ok(None) => {}
            Err(error) => tracing::debug!(
                run_id = %fence.run_id,
                attempt_id = %fence.attempt_id,
                ?error,
                "routed stop could not be confirmed; the heartbeat observes it"
            ),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn stop_execution(
    intent: AttemptStopIntent,
    execution: &mut AttemptFuture<'_>,
    supervisor: &InvocationSupervisor,
    controls: &Arc<dyn AttemptControlStore>,
    coordination_aborts: &Arc<dyn CoordinationForcedAbortStore>,
    fence: &AttemptFence,
    policy: WorkerRunnerPolicy,
    confirmed_lease: ConfirmedLease,
) -> AgentLoopExit {
    let cause = stop_intent_cause(intent);
    supervisor.cancel_with(cause);
    match intent {
        AttemptStopIntent::UserCancellation => {
            let exit =
                drain_cancelled_execution(execution, policy.shutdown_drain_timeout, cause).await;
            // The stop is durable but this Attempt did not settle it (drain
            // deadline, or the Loop could only interrupt). The Worker still
            // owns the lease: surrender it so the Scheduler's recovery settles
            // the cancellation now, not when the lease expires.
            if matches!(exit, AgentLoopExit::Interrupted { cause } if cause == CancellationCause::UserRequested)
            {
                surrender_after_save_point(controls, fence, cause).await
            } else {
                exit
            }
        }
        intent @ AttemptStopIntent::CoordinationInterrupt { .. } => {
            finish_coordination_interrupt(
                execution,
                controls,
                coordination_aborts,
                fence,
                policy,
                intent,
                confirmed_lease,
            )
            .await
        }
    }
}
