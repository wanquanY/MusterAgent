//! The start of one model step: the policy gate and the controls a step
//! drains, then Context planning and the model begin.
use super::start_timing::StartTiming;
use super::*;

/// A model call begun for the step: its iteration and the checkpoint the begin
/// left (`ModelInFlight`).
pub(super) struct BegunStep {
    pub(super) iteration: ModelIteration,
    pub(super) started: DurableLoopCheckpoint,
}

pub(super) enum StepBegin {
    Begun(Box<BegunStep>),
    /// The step ended at a control boundary; the loop starts the next one.
    Continue,
    Exit(AgentLoopExit),
}

impl DurableAgentLoop {
    /// Gates, drains, plans and begins the next model call of `attempt`.
    #[allow(clippy::too_many_lines)]
    pub(super) async fn begin_step(
        &self,
        attempt: &AttemptContext,
        supervisor: &InvocationSupervisor,
        execution: PinnedRunExecutionPolicy,
        checkpoint: &DurableLoopCheckpoint,
        start: &mut StartTiming,
    ) -> StepBegin {
        if supervisor.is_cancelled() {
            return StepBegin::Exit(
                self.stop_for_cancellation(
                    attempt,
                    supervisor,
                    CancellationCause::UserRequested,
                    None,
                )
                .await,
            );
        }
        let step_context = StepContext {
            attempt: attempt.clone(),
            checkpoint: checkpoint.clone(),
            execution,
            now: self.clock.now(),
        };
        let verdict = match self.policy.gate(&step_context).await {
            Ok(verdict) => verdict,
            Err(error) => {
                return StepBegin::Exit(
                    self.fail_port(
                        attempt,
                        execution,
                        AgentLoopFailureStage::PolicyGate,
                        error,
                    )
                    .await,
                );
            }
        };
        match verdict {
            GateVerdict::Allow => {}
            GateVerdict::Complete => {
                match self
                    .native_completion_boundary(
                        attempt,
                        supervisor,
                        execution,
                        checkpoint,
                        TurnSummary {
                            assistant_text_emitted: false,
                            tool_call_count: 0,
                        },
                    )
                    .await
                {
                    CompletionBoundary::Ordinary => {
                        if let Some(exit) = self
                            .complete_at_control_boundary(attempt, supervisor, execution)
                            .await
                        {
                            return StepBegin::Exit(exit);
                        }
                        return StepBegin::Continue;
                    }
                    // The terminal transaction found required work: build a
                    // fresh context instead of spinning in the drain loop.
                    CompletionBoundary::Continue => {}
                    CompletionBoundary::Exit(exit) => return StepBegin::Exit(exit),
                }
            }
            GateVerdict::DeadlineExceeded => {
                return StepBegin::Exit(
                    self.fail(
                        attempt,
                        execution,
                        AgentLoopFailureStage::PolicyGate,
                        ErrorCode::DependencyTimeout,
                        false,
                    )
                    .await,
                );
            }
            GateVerdict::TerminalFailure { code } => {
                return StepBegin::Exit(
                    self.fail(
                        attempt,
                        execution,
                        AgentLoopFailureStage::PolicyGate,
                        code,
                        false,
                    )
                    .await,
                );
            }
        }
        if execution
            .snapshot
            .recovery_policy
            .terminal_limit()
            .is_some()
            && checkpoint.consecutive_empty_responses
                >= execution.snapshot.max_consecutive_empty_responses.get()
        {
            return StepBegin::Exit(
                self.fail(
                    attempt,
                    execution,
                    AgentLoopFailureStage::ModelExecution,
                    ErrorCode::DependencyUnavailable,
                    false,
                )
                .await,
            );
        }
        if checkpoint.validate(execution.snapshot).is_err() {
            return StepBegin::Exit(
                self.fail(
                    attempt,
                    execution,
                    AgentLoopFailureStage::ValidateCheckpoint,
                    ErrorCode::InternalInvariantViolated,
                    false,
                )
                .await,
            );
        }

        if let Err(error) = self.policy.drain_steering(attempt).await {
            return StepBegin::Exit(
                self.fail_port(
                    attempt,
                    execution,
                    AgentLoopFailureStage::PolicyHook,
                    error,
                )
                .await,
            );
        }
        // A FollowUp queued while the previous physical model invocation
        // or its Tools were running belongs to this next logical turn.
        // Consume it before Context planning, exactly like Steering, so
        // the MessageAccepted fact and its ControlConsumed fence are
        // observed together. Deferring consumption until completion can
        // make the just-answered FollowUp look newly pending and dispatch
        // a redundant model request whose history ends in an Assistant
        // message.
        if let Err(error) = self.policy.drain_follow_up(attempt).await {
            return StepBegin::Exit(
                self.fail_port(
                    attempt,
                    execution,
                    AgentLoopFailureStage::PolicyHook,
                    error,
                )
                .await,
            );
        }

        start.mark("drains");
        let invocation_timing = match execution.snapshot.model_invocation_timing(self.clock.now()) {
            Ok(timing) => timing,
            Err(_) => {
                return StepBegin::Exit(
                    self.fail(
                        attempt,
                        execution,
                        AgentLoopFailureStage::ContextPlanning,
                        ErrorCode::RuntimeSnapshotInvalid,
                        false,
                    )
                    .await,
                );
            }
        };
        // A durable Tool recovery stop closes the Run's Tools and plans
        // the turn's one final call without Tools; its reply ends the Run.
        let mut mode = match self.journal.open_tool_recovery_stop(attempt).await {
            Ok(Some(code)) => {
                tracing::info!(
                    run_id = %attempt.run_id,
                    code = code.as_str(),
                    "the Run's Tools reached a loop bound; planning the final call without Tools"
                );
                ContextPlanMode::FinalReply
            }
            Ok(None) => ContextPlanMode::ToolCapable,
            Err(error) => {
                return StepBegin::Exit(
                    self.fail_port(
                        attempt,
                        execution,
                        AgentLoopFailureStage::BeginModel,
                        error,
                    )
                    .await,
                );
            }
        };
        let (iteration, started) = loop {
            let context_input = ContextPlanInput {
                mode,
                attempt: attempt.clone(),
                next_iteration: checkpoint.iteration.saturating_add(1),
                active_model_route_ordinal: checkpoint.active_model_route_ordinal,
                invocation_timing: invocation_timing.clone(),
                continuation_ref: checkpoint.continuation_ref.clone(),
                continuation_source_invocation_id: checkpoint.continuation_source_invocation_id,
                consecutive_empty_responses: checkpoint.consecutive_empty_responses,
            };
            let iteration = match supervisor
                .run(
                    CancellationCause::UserRequested,
                    self.policy.transform_context(context_input),
                )
                .await
            {
                Err(aborted) => {
                    return StepBegin::Exit(
                        self.stop_for_cancellation(attempt, supervisor, aborted.cause, None)
                            .await,
                    );
                }
                Ok(Ok(iteration)) => iteration,
                Ok(Err(error)) => {
                    return StepBegin::Exit(
                        self.recover_dependency(
                            attempt,
                            execution,
                            AgentLoopFailureStage::ContextPlanning,
                            LoopPortError {
                                code: error.code,
                                retryable: error.retryable,
                            },
                            error.retry_after_ms,
                        )
                        .await,
                    );
                }
            };
            if !iteration_matches(attempt, checkpoint, &iteration) {
                return StepBegin::Exit(
                    self.fail(
                        attempt,
                        execution,
                        AgentLoopFailureStage::ValidateCheckpoint,
                        ErrorCode::InternalInvariantViolated,
                        false,
                    )
                    .await,
                );
            }
            start.mark("plan");
            let recovery_capability = self.model.recovery_capability(&iteration.request);
            match self
                .journal
                .begin_model_outcome(attempt, &iteration, recovery_capability)
                .await
            {
                Ok(ModelBegin::Committed(started))
                    if checkpoint_matches(attempt, &started)
                        && started.phase == LoopPhase::Cancelled =>
                {
                    return StepBegin::Exit(AgentLoopExit::Cancelled {
                        receipt: DurableExecutionReceipt::new(
                            attempt,
                            DurableAttemptOutcome::Cancelled,
                            DurableRunOutcome::Cancelled,
                        ),
                    });
                }
                Ok(ModelBegin::Committed(started)) => {
                    start.mark("begin_model");
                    start.first_step_done();
                    break (iteration, started);
                }
                Ok(ModelBegin::ToolsClosed { code }) if mode == ContextPlanMode::ToolCapable => {
                    tracing::info!(
                        run_id = %attempt.run_id,
                        code = code.as_str(),
                        "the Run's Tools reached a loop bound; planning the final call without Tools"
                    );
                    mode = ContextPlanMode::FinalReply;
                }
                Ok(ModelBegin::ToolsClosed { .. }) => {
                    return StepBegin::Exit(
                        self.fail(
                            attempt,
                            execution,
                            AgentLoopFailureStage::BeginModel,
                            ErrorCode::InternalInvariantViolated,
                            false,
                        )
                        .await,
                    );
                }
                Err(error) => {
                    return StepBegin::Exit(
                        self.fail_port(
                            attempt,
                            execution,
                            AgentLoopFailureStage::BeginModel,
                            error,
                        )
                        .await,
                    );
                }
            }
        };
        StepBegin::Begun(Box::new(BegunStep { iteration, started }))
    }
}
