mod action_rejection;
mod activity_model;
mod cache_segments;
mod completion;
mod delivery_repair;
mod failure;
mod gate_refusal;
mod model_commit;
mod model_execution;
mod model_recovery;
mod model_step;
mod progress_narration;
mod safe_point;
mod start_timing;
mod step_begin;
mod termination;
mod tool_batch;
mod tool_failure;

use completion::CompletionBoundary;
use failure::ClassifiedModelFailure;
pub use model_execution::{InvocationCompletionObserver, InvocationSpanFactory};
use model_execution::{ModelConsumption, model_telemetry_outcome};

use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use futures_util::StreamExt;
use futures_util::future::join_all;
use musteragent_identity::{InvocationId, UtcTimestamp};
use musteragent_run::AttemptContext;
use musteragent_runtime_contract::{ApplicationFuture, ErrorCode};
use musteragent_runtime_model::{ModelProvider, StopReason};
use musteragent_runtime_snapshot::ToolExecutionMode;
use musteragent_telemetry::{
    AttemptTelemetryContext, ErrorClass, InvocationOperation, InvocationTelemetryContext,
    RuntimeSpan, TelemetryOutcome,
};

use crate::engine_support::{
    checkpoint_matches, iteration_matches, model_failure_commit_exit, port, provider_error,
    recovery_matches,
};
use crate::state::ModelIterationOutcome;
use crate::{
    AgentLoopExit, AgentLoopFailureStage, AgentLoopJournal, CancellationCause, ContextPlanInput,
    ContextPlanMode, DurableAttemptOutcome, DurableExecutionReceipt, DurableLoopCheckpoint,
    DurableRunOutcome, FallbackDecision, GateVerdict, InvocationSupervisor, LoopPhase, LoopPolicy,
    LoopPortError, ModelBegin, ModelCompletionCommit, ModelCompletionKind, ModelEventBatch,
    ModelFailure, ModelFailureCommit, ModelFailureResolution, ModelInvocationObservation,
    ModelIteration, ModelRecoveryConstraints, NextTurnDecision, PinnedRunExecutionPolicy,
    PlannedToolCall, RecoveredLoopState, RecoveredModelCompletion, RunCompletionDisposition,
    StepContext, ToolCallPlanningFailure, ToolExecutionOutcome, ToolGate, ToolResultCommit,
    TurnSummary,
};

/// Provider-neutral Musteragent iteration engine.
pub struct DurableAgentLoop {
    clock: Arc<dyn AgentLoopClock>,
    policy: Arc<dyn LoopPolicy>,
    model: Arc<dyn ModelProvider>,
    journal: Arc<dyn AgentLoopJournal>,
    invocation_span: Arc<InvocationSpanFactory>,
    invocation_completion: Arc<InvocationCompletionObserver>,
    tool_concurrency_limit: Option<std::num::NonZeroUsize>,
    execution_supervision: Option<crate::ExecutionSupervision>,
}

impl DurableAgentLoop {
    #[must_use]
    pub fn new(
        clock: Arc<dyn AgentLoopClock>,
        policy: Arc<dyn LoopPolicy>,
        model: Arc<dyn ModelProvider>,
        journal: Arc<dyn AgentLoopJournal>,
    ) -> Self {
        Self {
            clock,
            policy,
            model,
            journal,
            invocation_span: Arc::new(|_, _| RuntimeSpan::none()),
            invocation_completion: Arc::new(|_, _, _, _, _, _, _| {}),
            tool_concurrency_limit: None,
            execution_supervision: None,
        }
    }

    #[must_use]
    pub fn with_execution_supervision(mut self, supervision: crate::ExecutionSupervision) -> Self {
        self.execution_supervision = Some(supervision);
        self
    }

    /// Restrict an admitted parallel policy to the deployment's actual effect
    /// capacity. This never turns a sequential Tool into a parallel one.
    #[must_use]
    pub fn with_tool_concurrency_limit(mut self, limit: std::num::NonZeroUsize) -> Self {
        self.tool_concurrency_limit = Some(limit);
        self
    }

    #[must_use]
    pub fn with_invocation_span_factory(mut self, factory: Arc<InvocationSpanFactory>) -> Self {
        self.invocation_span = factory;
        self
    }

    #[must_use]
    pub fn with_invocation_completion_observer(
        mut self,
        observer: Arc<InvocationCompletionObserver>,
    ) -> Self {
        self.invocation_completion = observer;
        self
    }

    pub async fn execute(
        &self,
        attempt: AttemptContext,
        telemetry: AttemptTelemetryContext,
        supervisor: InvocationSupervisor,
    ) -> AgentLoopExit {
        let start = start_timing::StartTiming::new(attempt.run_id);
        // The Worker confirms the claimed lease concurrently with these
        // reads. No effect, not even a failure or cancellation commit,
        // happens before that confirmation.
        let reads = self.read_attempt_start(&attempt, &supervisor, &start).await;
        supervisor.lease_confirmed().await;
        let (execution, loaded) = match reads {
            AttemptStart::Ready { execution, loaded } => (execution, loaded),
            AttemptStart::Cancelled(cause) => {
                return self
                    .stop_for_cancellation(&attempt, &supervisor, cause, None)
                    .await;
            }
            AttemptStart::PolicyFailure { code, retryable } => {
                return self
                    .fail_without_policy(
                        &attempt,
                        AgentLoopFailureStage::LoadPolicy,
                        code,
                        retryable,
                    )
                    .await;
            }
            AttemptStart::CheckpointFailure { execution, error } => {
                return self
                    .fail_port(
                        &attempt,
                        execution,
                        AgentLoopFailureStage::LoadCheckpoint,
                        error,
                    )
                    .await;
            }
            AttemptStart::CheckpointMismatch { execution } => {
                return self
                    .fail(
                        &attempt,
                        execution,
                        AgentLoopFailureStage::ValidateCheckpoint,
                        ErrorCode::InternalInvariantViolated,
                        false,
                    )
                    .await;
            }
        };
        if supervisor.is_cancelled() {
            return self
                .stop_for_cancellation(
                    &attempt,
                    &supervisor,
                    CancellationCause::UserRequested,
                    None,
                )
                .await;
        }
        let recovered = match self
            .journal
            .recover_checkpoint_with_provider(
                &attempt,
                loaded,
                ModelRecoveryConstraints {
                    recovery_policy: execution.snapshot.recovery_policy,
                },
                self.model.as_ref(),
            )
            .await
        {
            Ok(recovered) => recovered,
            Err(error) if error.retryable || error.code == ErrorCode::AttemptLeaseStale => {
                tracing::warn!(
                    run_id = %attempt.run_id,
                    attempt_id = %attempt.attempt_id,
                    stage = ?AgentLoopFailureStage::RecoverCheckpoint,
                    code = %error.code.as_str(),
                    retryable = error.retryable,
                    "Agent Loop recovery yielded without a durable terminal receipt"
                );
                return AgentLoopExit::Interrupted {
                    cause: if error.code == ErrorCode::AttemptLeaseStale {
                        CancellationCause::LeaseLost
                    } else {
                        CancellationCause::SystemShutdown
                    },
                };
            }
            Err(error) => {
                return self
                    .fail_port(
                        &attempt,
                        execution,
                        AgentLoopFailureStage::RecoverCheckpoint,
                        error,
                    )
                    .await;
            }
        };
        if !recovery_matches(&attempt, &recovered) {
            return self
                .fail(
                    &attempt,
                    execution,
                    AgentLoopFailureStage::ValidateCheckpoint,
                    ErrorCode::InternalInvariantViolated,
                    false,
                )
                .await;
        }
        start.mark("recovery");
        let RecoveredLoopState {
            mut checkpoint,
            mut pending_tool_calls,
            mut recovered_model_completion,
            pending_model_recovery,
            replacement_attempt_scheduled: _,
        } = recovered;
        if let Some(recovery) = pending_model_recovery {
            let context = model_step::ModelStepContext {
                attempt: &attempt,
                telemetry: &telemetry,
                iteration: &recovery.iteration,
                execution,
                supervisor: &supervisor,
                started: &checkpoint,
            };
            match self.execute_recovered_model_step(context, &recovery).await {
                model_step::ModelStep::Continue(next) => checkpoint = next,
                model_step::ModelStep::Completed {
                    checkpoint: next,
                    tool_calls,
                    assistant_text_emitted,
                } => {
                    checkpoint = next;
                    recovered_model_completion =
                        Some(if tool_calls.is_empty() && assistant_text_emitted {
                            RecoveredModelCompletion::AssistantResponse
                        } else {
                            RecoveredModelCompletion::ToolCalls
                        });
                    pending_tool_calls = tool_calls;
                }
                model_step::ModelStep::Exit(exit) => return exit,
            }
        }
        if checkpoint.phase.is_terminal() {
            return AgentLoopExit::AlreadyTerminal;
        }
        if checkpoint.active_model_route_ordinal >= execution.model_route_count.get() {
            return self
                .fail(
                    &attempt,
                    execution,
                    AgentLoopFailureStage::ValidateCheckpoint,
                    ErrorCode::InternalInvariantViolated,
                    false,
                )
                .await;
        }
        if let LoopPhase::Waiting { interaction_id } = checkpoint.phase {
            return AgentLoopExit::Waiting {
                interaction_id,
                receipt: None,
            };
        }
        if !pending_tool_calls.is_empty()
            && let Some(exit) = self
                .execute_tools(
                    &attempt,
                    &telemetry,
                    &supervisor,
                    execution,
                    &mut checkpoint,
                    pending_tool_calls,
                )
                .await
        {
            return exit;
        }
        let native_recovery = match self
            .native_completion_boundary(
                &attempt,
                &supervisor,
                execution,
                &checkpoint,
                TurnSummary {
                    assistant_text_emitted: recovered_model_completion
                        == Some(RecoveredModelCompletion::AssistantResponse),
                    tool_call_count: checkpoint.completed_tool_calls,
                },
            )
            .await
        {
            CompletionBoundary::Ordinary => false,
            CompletionBoundary::Continue => true,
            CompletionBoundary::Exit(exit) => return exit,
        };
        if matches!(
            recovered_model_completion,
            Some(
                RecoveredModelCompletion::AssistantContinuation
                    | RecoveredModelCompletion::ReasoningContinuation
            )
        ) {
            // The prior worker durably committed a trusted max-output segment
            // but crashed before dispatching its continuation. The checkpoint
            // already owns the continuation anchor and usage; immediately
            // resume the same logical Assistant response without consulting a
            // product stop policy or creating a public follow-up message.
        } else if !native_recovery
            && recovered_model_completion == Some(RecoveredModelCompletion::AssistantResponse)
        {
            let policy_context = StepContext {
                attempt: attempt.clone(),
                checkpoint: checkpoint.clone(),
                execution,
                now: self.clock.now(),
            };
            let should_stop = match self
                .policy
                .should_stop(
                    TurnSummary {
                        assistant_text_emitted: true,
                        tool_call_count: 0,
                    },
                    &policy_context,
                )
                .await
            {
                Ok(value) => value,
                Err(error) => {
                    return self
                        .fail_port(
                            &attempt,
                            execution,
                            AgentLoopFailureStage::PolicyHook,
                            error,
                        )
                        .await;
                }
            };
            if !should_stop {
                if let Err(error) = self.policy.drain_follow_up(&attempt).await {
                    return self
                        .fail_port(
                            &attempt,
                            execution,
                            AgentLoopFailureStage::PolicyHook,
                            error,
                        )
                        .await;
                }
            } else if let Some(exit) = self
                .complete_at_control_boundary(&attempt, &supervisor, execution)
                .await
            {
                return exit;
            }
        }

        self.run_steps(attempt, telemetry, supervisor, execution, checkpoint, start)
            .await
    }

    /// Runs the Attempt's turn loop as a heap future: the steps' state machine
    /// (every model step, Tool batch and control boundary) is the largest of an
    /// Attempt, and keeping it off `execute`'s stack bounds worker thread stack
    /// depth in unoptimized builds.
    fn run_steps<'a>(
        &'a self,
        attempt: AttemptContext,
        telemetry: AttemptTelemetryContext,
        supervisor: InvocationSupervisor,
        execution: PinnedRunExecutionPolicy,
        checkpoint: DurableLoopCheckpoint,
        start: start_timing::StartTiming,
    ) -> ApplicationFuture<'a, AgentLoopExit> {
        Box::pin(self.run_steps_inner(attempt, telemetry, supervisor, execution, checkpoint, start))
    }

    async fn run_steps_inner(
        &self,
        attempt: AttemptContext,
        telemetry: AttemptTelemetryContext,
        supervisor: InvocationSupervisor,
        execution: PinnedRunExecutionPolicy,
        mut checkpoint: DurableLoopCheckpoint,
        mut start: start_timing::StartTiming,
    ) -> AgentLoopExit {
        let mut cache_segments = cache_segments::CacheSegmentTracker::default();
        'steps: loop {
            let step_begin::BegunStep { iteration, started } = match self
                .begin_step(&attempt, &supervisor, execution, &checkpoint, &mut start)
                .await
            {
                step_begin::StepBegin::Begun(begun) => *begun,
                step_begin::StepBegin::Continue => continue 'steps,
                step_begin::StepBegin::Exit(exit) => return exit,
            };
            if !checkpoint_matches(&attempt, &started)
                || !matches!(
                    started.phase,
                    LoopPhase::ModelInFlight { invocation_id }
                        if invocation_id == iteration.invocation_id
                )
            {
                return self
                    .fail(
                        &attempt,
                        execution,
                        AgentLoopFailureStage::ValidateCheckpoint,
                        ErrorCode::InternalInvariantViolated,
                        false,
                    )
                    .await;
            }

            let (committed, tool_calls, assistant_text_emitted) = match self
                .execute_model_step(
                    &attempt,
                    &telemetry,
                    &iteration,
                    execution,
                    &supervisor,
                    &started,
                    &mut cache_segments,
                )
                .await
            {
                model_step::ModelStep::Continue(next) => {
                    checkpoint = next;
                    continue;
                }
                model_step::ModelStep::Exit(exit) => return exit,
                model_step::ModelStep::Completed {
                    checkpoint,
                    tool_calls,
                    assistant_text_emitted,
                } => (checkpoint, tool_calls, assistant_text_emitted),
            };
            checkpoint = committed;
            let has_tool_calls = !tool_calls.is_empty();

            if !has_tool_calls {
                match self
                    .native_completion_boundary(
                        &attempt,
                        &supervisor,
                        execution,
                        &checkpoint,
                        TurnSummary {
                            assistant_text_emitted,
                            tool_call_count: 0,
                        },
                    )
                    .await
                {
                    CompletionBoundary::Continue => continue 'steps,
                    CompletionBoundary::Ordinary => {}
                    CompletionBoundary::Exit(exit) => return exit,
                }
                let policy_context = StepContext {
                    attempt: attempt.clone(),
                    checkpoint: checkpoint.clone(),
                    execution,
                    now: self.clock.now(),
                };
                let turn = TurnSummary {
                    assistant_text_emitted,
                    tool_call_count: 0,
                };
                let should_stop = match self.policy.should_stop(turn, &policy_context).await {
                    Ok(should_stop) => should_stop,
                    Err(error) => {
                        return self
                            .fail_port(
                                &attempt,
                                execution,
                                AgentLoopFailureStage::PolicyHook,
                                error,
                            )
                            .await;
                    }
                };
                if !should_stop {
                    if let Err(error) = self.policy.drain_follow_up(&attempt).await {
                        return self
                            .fail_port(
                                &attempt,
                                execution,
                                AgentLoopFailureStage::PolicyHook,
                                error,
                            )
                            .await;
                    }
                    continue;
                }
                if let Some(exit) = self
                    .complete_at_control_boundary(&attempt, &supervisor, execution)
                    .await
                {
                    return exit;
                }
                continue 'steps;
            }

            if let Some(exit) = self
                .execute_tools(
                    &attempt,
                    &telemetry,
                    &supervisor,
                    execution,
                    &mut checkpoint,
                    tool_calls,
                )
                .await
            {
                return exit;
            }
            let policy_context = StepContext {
                attempt: attempt.clone(),
                checkpoint: checkpoint.clone(),
                execution,
                now: self.clock.now(),
            };
            let next_turn = match self
                .policy
                .prepare_next_turn(
                    TurnSummary {
                        assistant_text_emitted,
                        tool_call_count: checkpoint.completed_tool_calls,
                    },
                    &policy_context,
                )
                .await
            {
                Ok(decision) => decision,
                Err(error) => {
                    return self
                        .fail_port(
                            &attempt,
                            execution,
                            AgentLoopFailureStage::PolicyHook,
                            error,
                        )
                        .await;
                }
            };
            match self
                .native_completion_boundary(
                    &attempt,
                    &supervisor,
                    execution,
                    &checkpoint,
                    TurnSummary {
                        assistant_text_emitted,
                        tool_call_count: checkpoint.completed_tool_calls,
                    },
                )
                .await
            {
                CompletionBoundary::Continue => continue 'steps,
                CompletionBoundary::Ordinary => {}
                CompletionBoundary::Exit(exit) => return exit,
            }
            if next_turn == NextTurnDecision::Stop
                && let Some(exit) = self
                    .complete_at_control_boundary(&attempt, &supervisor, execution)
                    .await
            {
                return exit;
            }
        }
    }
}

/// Wall clock for canonical request and policy context timestamps.
/// Original Home supervision owns invocation startup and idle decisions.
///
/// Lease ownership remains database-clock authoritative and is independently
/// enforced by the Attempt fence on every durable transition.
pub trait AgentLoopClock: Send + Sync {
    fn now(&self) -> UtcTimestamp;
}

/// What the read-only start of an Attempt found, applied only after the
/// Worker confirmed the lease.
enum AttemptStart {
    Ready {
        execution: PinnedRunExecutionPolicy,
        loaded: DurableLoopCheckpoint,
    },
    Cancelled(CancellationCause),
    PolicyFailure {
        code: ErrorCode,
        retryable: bool,
    },
    CheckpointFailure {
        execution: PinnedRunExecutionPolicy,
        error: LoopPortError,
    },
    CheckpointMismatch {
        execution: PinnedRunExecutionPolicy,
    },
}

impl DurableAgentLoop {
    /// Loads the pinned execution policy and the checkpoint. Both are reads
    /// under the Attempt fence; every outcome is applied by the caller.
    async fn read_attempt_start(
        &self,
        attempt: &AttemptContext,
        supervisor: &InvocationSupervisor,
        start: &start_timing::StartTiming,
    ) -> AttemptStart {
        let execution = match supervisor
            .run(
                CancellationCause::UserRequested,
                tool_failure::control_request(self.policy.load_execution_policy(attempt)),
            )
            .await
        {
            Err(aborted) => return AttemptStart::Cancelled(aborted.cause),
            Ok(Ok(execution)) => execution,
            Ok(Err(error)) => {
                return AttemptStart::PolicyFailure {
                    code: error.code,
                    retryable: error.retryable,
                };
            }
        };
        // Archived snapshots remain readable, but the single execution engine
        // cannot dispatch an obsolete timing contract. Publish the existing
        // explicit compatibility failure instead of endlessly yielding shutdown.
        if execution.snapshot.liveness.is_none() {
            return AttemptStart::PolicyFailure {
                code: ErrorCode::UnsupportedSchemaVersion,
                retryable: false,
            };
        }
        start.mark("policy");
        if supervisor.is_cancelled() {
            return AttemptStart::Cancelled(CancellationCause::UserRequested);
        }
        let loaded = match self.journal.load_checkpoint(attempt).await {
            Ok(loaded) => loaded,
            Err(error) => return AttemptStart::CheckpointFailure { execution, error },
        };
        if loaded.run_id != attempt.run_id || loaded.attempt_id != attempt.attempt_id {
            return AttemptStart::CheckpointMismatch { execution };
        }
        start.mark("checkpoint");
        AttemptStart::Ready { execution, loaded }
    }
}

#[cfg(test)]
mod future_size_tests;
