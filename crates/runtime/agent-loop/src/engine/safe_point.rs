//! Drain steering and Run completion at the Loop control safe point.

use super::*;

impl DurableAgentLoop {
    pub(super) async fn complete_at_control_boundary(
        &self,
        attempt: &AttemptContext,
        supervisor: &InvocationSupervisor,
        execution: PinnedRunExecutionPolicy,
    ) -> Option<AgentLoopExit> {
        loop {
            if supervisor.is_cancelled() {
                return Some(
                    self.stop_for_cancellation(
                        attempt,
                        supervisor,
                        CancellationCause::UserRequested,
                        None,
                    )
                    .await,
                );
            }
            let steering = match self.policy.drain_steering(attempt).await {
                Ok(count) => count,
                Err(error) => {
                    return Some(
                        self.fail_port(
                            attempt,
                            execution,
                            AgentLoopFailureStage::PolicyHook,
                            error,
                        )
                        .await,
                    );
                }
            };
            let follow_up = match self.policy.drain_follow_up(attempt).await {
                Ok(count) => count,
                Err(error) => {
                    return Some(
                        self.fail_port(
                            attempt,
                            execution,
                            AgentLoopFailureStage::PolicyHook,
                            error,
                        )
                        .await,
                    );
                }
            };
            if steering.saturating_add(follow_up) > 0 {
                return None;
            }
            match self.journal.complete(attempt).await {
                Ok(RunCompletionDisposition::Completed(_)) => {
                    return Some(AgentLoopExit::Completed {
                        receipt: DurableExecutionReceipt::new(
                            attempt,
                            DurableAttemptOutcome::Succeeded,
                            DurableRunOutcome::Completed,
                        ),
                    });
                }
                Ok(RunCompletionDisposition::Cancelled(_)) => {
                    return Some(AgentLoopExit::Cancelled {
                        receipt: DurableExecutionReceipt::new(
                            attempt,
                            DurableAttemptOutcome::Cancelled,
                            DurableRunOutcome::Cancelled,
                        ),
                    });
                }
                Ok(RunCompletionDisposition::DelegationCompletionsPending(_)) => {
                    return Some(AgentLoopExit::DelegationCompletionWaiting {
                        receipt: DurableExecutionReceipt::new(
                            attempt,
                            DurableAttemptOutcome::Waiting,
                            DurableRunOutcome::Waiting,
                        ),
                    });
                }
                Ok(
                    RunCompletionDisposition::ContextRefreshPending
                    | RunCompletionDisposition::RequiredWorkPending,
                ) => {
                    return None;
                }
                Ok(RunCompletionDisposition::ControlsPending) => {}
                Err(error) => {
                    return Some(
                        self.fail_port(
                            attempt,
                            execution,
                            AgentLoopFailureStage::CompleteRun,
                            error,
                        )
                        .await,
                    );
                }
            }
        }
    }
}
