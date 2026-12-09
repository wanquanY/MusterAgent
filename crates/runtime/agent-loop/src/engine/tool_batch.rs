//! Planned Tool batch execution, result commit and approval suspension.

use super::*;

/// Parameters of a deferred reconciliation wait reported by the Tool
/// executor. The Loop suspends only after sibling Tool results are committed.
#[derive(Debug, Clone, Copy)]
struct ReconciliationWait {
    invocation_id: InvocationId,
    observed_at: UtcTimestamp,
    resume_not_before: UtcTimestamp,
}

/// Result of processing one executed Tool from a planned batch.
enum ToolCommitStep {
    /// The Tool result was committed; the Loop may continue with the batch.
    Committed,
    /// The executor already committed a durable boundary, or ownership was lost.
    Exit(AgentLoopExit),
    /// Global failure and cancellation are realized only after sibling results.
    Failed {
        stage: AgentLoopFailureStage,
        error: LoopPortError,
    },
    Cancelled(CancellationCause),
    /// The Tool went indeterminate; suspend for reconciliation after every
    /// sibling result from the same parallel batch has been committed.
    AwaitReconciliation(ReconciliationWait),
    AwaitApproval(musteragent_approval::ApprovalRequest),
}

impl DurableAgentLoop {
    /// Executes one planned Tool batch as a heap future: the batch's gate,
    /// executions, result commits and suspensions stay out of the steps'
    /// state machine and, unoptimized, out of their poll frames.
    pub(super) fn execute_tools<'a>(
        &'a self,
        attempt: &'a AttemptContext,
        telemetry: &'a AttemptTelemetryContext,
        supervisor: &'a InvocationSupervisor,
        execution: PinnedRunExecutionPolicy,
        checkpoint: &'a mut DurableLoopCheckpoint,
        calls: Vec<PlannedToolCall>,
    ) -> ApplicationFuture<'a, Option<AgentLoopExit>> {
        Box::pin(
            self.execute_tools_inner(attempt, telemetry, supervisor, execution, checkpoint, calls),
        )
    }

    async fn execute_tools_inner(
        &self,
        attempt: &AttemptContext,
        telemetry: &AttemptTelemetryContext,
        supervisor: &InvocationSupervisor,
        execution: PinnedRunExecutionPolicy,
        checkpoint: &mut DurableLoopCheckpoint,
        calls: Vec<PlannedToolCall>,
    ) -> Option<AgentLoopExit> {
        // One gate for the whole batch, computed once per model completion
        // from the Attempt's Snapshot. A refused call is answered as not run
        // before any Tool of the batch starts; the others still run.
        let policy_context = StepContext {
            attempt: attempt.clone(),
            checkpoint: checkpoint.clone(),
            execution,
            now: self.clock.now(),
        };
        let gates = match supervisor
            .run(
                CancellationCause::UserRequested,
                tool_failure::control_request(self.policy.before_tools(&calls, &policy_context)),
            )
            .await
        {
            Err(aborted) => {
                return Some(
                    self.stop_for_cancellation(attempt, supervisor, aborted.cause, None)
                        .await,
                );
            }
            Ok(Ok(gates)) if gates.len() == calls.len() => gates,
            Ok(Ok(_)) => {
                return Some(
                    self.fail(
                        attempt,
                        execution,
                        AgentLoopFailureStage::PolicyGate,
                        ErrorCode::InternalInvariantViolated,
                        false,
                    )
                    .await,
                );
            }
            Ok(Err(error)) if error.code == ErrorCode::AttemptLeaseStale => {
                return Some(
                    self.stop_for_cancellation(
                        attempt,
                        supervisor,
                        CancellationCause::LeaseLost,
                        None,
                    )
                    .await,
                );
            }
            Ok(Err(error)) => {
                return Some(
                    self.fail(
                        attempt,
                        execution,
                        AgentLoopFailureStage::PolicyGate,
                        error.code,
                        error.retryable,
                    )
                    .await,
                );
            }
        };
        let mut planned = Vec::with_capacity(calls.len());
        let mut refused = Vec::new();
        for (call, gate) in calls.into_iter().zip(gates) {
            let execution_mode = match gate {
                ToolGate::Allow { execution_mode } => execution_mode,
                ToolGate::Block { code, retryable } => {
                    match gate_refusal::gate_refusal(&call, code, retryable) {
                        Ok(result) => refused.push(result),
                        Err(error) => {
                            return Some(
                                self.fail_port(
                                    attempt,
                                    execution,
                                    AgentLoopFailureStage::PolicyGate,
                                    error,
                                )
                                .await,
                            );
                        }
                    }
                    continue;
                }
            };
            // Runtime narration is public before any slower sibling starts.
            let execution_mode =
                if musteragent_execution_context::is_runtime_progress_call(call.call_id.as_str()) {
                    ToolExecutionMode::Sequential
                } else {
                    execution_mode
                };
            planned.push((call, execution_mode));
        }
        // A refused call is answered as not run before any Tool of the batch
        // starts; the batch's other calls still run.
        for result in refused {
            match self.journal.commit_tool_result(attempt, result).await {
                Ok(committed) => {
                    *checkpoint = committed;
                }
                Err(error) if error.code == ErrorCode::AttemptLeaseStale => {
                    return self
                        .finish_tool_step(
                            attempt,
                            supervisor,
                            execution,
                            ToolCommitStep::Cancelled(CancellationCause::LeaseLost),
                        )
                        .await;
                }
                Err(error) => {
                    return self
                        .finish_tool_step(
                            attempt,
                            supervisor,
                            execution,
                            ToolCommitStep::Failed {
                                stage: AgentLoopFailureStage::CommitToolResult,
                                error,
                            },
                        )
                        .await;
                }
            }
        }

        let mut index = 0;
        while index < planned.len() {
            if planned[index].1 == ToolExecutionMode::Sequential {
                let call = planned[index].0.clone();
                let executed = self
                    .execute_owned_tool(attempt, telemetry, supervisor, execution, call.clone())
                    .await;
                if let Some(exit) = self
                    .finish_tool_step(
                        attempt,
                        supervisor,
                        execution,
                        self.commit_executed_tool(attempt, execution, checkpoint, call, executed)
                            .await,
                    )
                    .await
                {
                    return Some(exit);
                }
                index += 1;
                continue;
            }

            let end = planned[index..]
                .iter()
                .position(|(_, mode)| *mode == ToolExecutionMode::Sequential)
                .map_or(planned.len(), |offset| index + offset);
            let end = self
                .tool_concurrency_limit
                .map_or(end, |limit| end.min(index.saturating_add(limit.get())));
            let mut executions = join_all(planned[index..end].iter().map(|(call, _)| {
                let call = call.clone();
                async move {
                    let executed = self
                        .execute_owned_tool(attempt, telemetry, supervisor, execution, call.clone())
                        .await;
                    (call, executed)
                }
            }))
            .await;
            // A parallel batch can mix asynchronous Tools with ordinary ones.
            // The reconciliation suspension must be the last durable
            // transition of the Attempt: defer it until every sibling Tool
            // result is committed, otherwise those commits hit the fence of
            // the already suspended Run and surface as spurious
            // `attempt_lease_stale` rejections.
            let mut deferred_wait = None;
            let mut deferred_approval = None;
            let mut deferred_exit = None;
            // All physical owners have joined. A policy or result-commit error
            // must not terminalize the Run before its siblings are adopted.
            executions.sort_by_key(|(_, result)| !matches!(result, Ok(Ok(_))));
            for (call, executed) in executions {
                match self
                    .commit_executed_tool(attempt, execution, checkpoint, call, executed)
                    .await
                {
                    ToolCommitStep::Committed => {}
                    ToolCommitStep::AwaitApproval(request) => {
                        deferred_approval.get_or_insert(request);
                    }
                    step @ (ToolCommitStep::Exit(_)
                    | ToolCommitStep::Failed { .. }
                    | ToolCommitStep::Cancelled(_)) => {
                        deferred_exit.get_or_insert(step);
                    }
                    ToolCommitStep::AwaitReconciliation(wait) => {
                        deferred_wait.get_or_insert(wait);
                    }
                }
            }
            if let Some(step) = deferred_exit {
                return self
                    .finish_tool_step(attempt, supervisor, execution, step)
                    .await;
            }
            if let Some(request) = deferred_approval {
                return Some(self.suspend_for_approval(attempt, execution, request).await);
            }
            if let Some(wait) = deferred_wait {
                return Some(
                    self.suspend_for_reconciliation(attempt, execution, wait)
                        .await,
                );
            }
            index = end;
        }
        None
    }

    async fn execute_owned_tool(
        &self,
        attempt: &AttemptContext,
        telemetry: &AttemptTelemetryContext,
        supervisor: &InvocationSupervisor,
        execution: PinnedRunExecutionPolicy,
        call: PlannedToolCall,
    ) -> Result<Result<ToolExecutionOutcome, LoopPortError>, crate::InvocationAborted> {
        let _ = execution;
        self.policy
            .execute_activity_tool(attempt, telemetry, supervisor, call)
            .await
    }

    async fn commit_executed_tool(
        &self,
        attempt: &AttemptContext,
        execution: PinnedRunExecutionPolicy,
        checkpoint: &mut DurableLoopCheckpoint,
        call: PlannedToolCall,
        executed: Result<Result<ToolExecutionOutcome, LoopPortError>, crate::InvocationAborted>,
    ) -> ToolCommitStep {
        let outcome = match executed {
            Err(aborted) => return ToolCommitStep::Cancelled(aborted.cause),
            Ok(Err(error)) if error.code == ErrorCode::AttemptLeaseStale => {
                return ToolCommitStep::Cancelled(CancellationCause::LeaseLost);
            }
            // Only the Tool owner can commit a terminal observation. A port
            // failure has no such receipt; fabricating a completed result here
            // makes the next Context disagree with the authoritative ledger.
            Ok(Err(error)) => {
                return ToolCommitStep::Failed {
                    stage: AgentLoopFailureStage::ToolExecution,
                    error,
                };
            }
            Ok(Ok(outcome)) => outcome,
        };
        let policy_context = StepContext {
            attempt: attempt.clone(),
            checkpoint: checkpoint.clone(),
            execution,
            now: self.clock.now(),
        };
        let outcome = match tool_failure::control_request(self.policy.after_tool(
            &call,
            outcome.clone(),
            &policy_context,
        ))
        .await
        {
            Ok(outcome) => outcome,
            Err(error) if error.code == ErrorCode::AttemptLeaseStale => {
                return ToolCommitStep::Cancelled(CancellationCause::LeaseLost);
            }
            Err(error) => tool_failure::postprocess_error(outcome, error),
        };
        let committed_observation = outcome.clone();
        match outcome {
            ToolExecutionOutcome::ApprovalRequired { request } => {
                ToolCommitStep::AwaitApproval(request)
            }
            ToolExecutionOutcome::Waiting { interaction_id } => {
                ToolCommitStep::Exit(AgentLoopExit::Waiting {
                    interaction_id,
                    receipt: Some(DurableExecutionReceipt::new(
                        attempt,
                        DurableAttemptOutcome::Waiting,
                        DurableRunOutcome::Waiting,
                    )),
                })
            }
            ToolExecutionOutcome::DelegationWaiting {
                delegation_id,
                child_activity_id,
                child_run_id,
            } => ToolCommitStep::Exit(AgentLoopExit::DelegationWaiting {
                delegation_id,
                child_activity_id,
                child_run_id,
                receipt: DurableExecutionReceipt::new(
                    attempt,
                    DurableAttemptOutcome::Waiting,
                    DurableRunOutcome::Waiting,
                ),
            }),
            ToolExecutionOutcome::DelegationGroupWaiting { group_id } => {
                ToolCommitStep::Exit(AgentLoopExit::DelegationGroupWaiting {
                    group_id,
                    receipt: DurableExecutionReceipt::new(
                        attempt,
                        DurableAttemptOutcome::Waiting,
                        DurableRunOutcome::Waiting,
                    ),
                })
            }
            ToolExecutionOutcome::ReconciliationWaiting {
                invocation_id,
                observed_at,
                resume_not_before,
            } => ToolCommitStep::AwaitReconciliation(ReconciliationWait {
                invocation_id,
                observed_at,
                resume_not_before,
            }),
            ToolExecutionOutcome::Completed { message, .. } => {
                match self
                    .journal
                    .commit_tool_result(
                        attempt,
                        ToolResultCommit {
                            call_id: call.call_id.clone(),
                            message: *message,
                        },
                    )
                    .await
                {
                    Ok(committed) => {
                        *checkpoint = committed;
                        let context = StepContext {
                            attempt: attempt.clone(),
                            checkpoint: checkpoint.clone(),
                            execution,
                            now: self.clock.now(),
                        };
                        match tool_failure::control_request(self.policy.tool_result_committed(
                            &call,
                            &committed_observation,
                            &context,
                        ))
                        .await
                        {
                            Ok(()) => ToolCommitStep::Committed,
                            Err(error) => ToolCommitStep::Failed {
                                stage: AgentLoopFailureStage::PolicyHook,
                                error,
                            },
                        }
                    }
                    Err(error) => ToolCommitStep::Failed {
                        stage: AgentLoopFailureStage::CommitToolResult,
                        error,
                    },
                }
            }
        }
    }

    /// Realizes a deferred commit step: plain steps pass through while a
    /// reconciliation wait is suspended durably only now — after every
    /// sibling Tool result from the same parallel batch has been committed.
    async fn finish_tool_step(
        &self,
        attempt: &AttemptContext,
        supervisor: &InvocationSupervisor,
        execution: PinnedRunExecutionPolicy,
        step: ToolCommitStep,
    ) -> Option<AgentLoopExit> {
        match step {
            ToolCommitStep::Committed => None,
            ToolCommitStep::AwaitApproval(request) => {
                Some(self.suspend_for_approval(attempt, execution, request).await)
            }
            ToolCommitStep::Exit(exit) => Some(exit),
            ToolCommitStep::Failed { stage, error } => {
                Some(self.fail_port(attempt, execution, stage, error).await)
            }
            ToolCommitStep::Cancelled(cause) => Some(
                self.stop_for_cancellation(attempt, supervisor, cause, None)
                    .await,
            ),
            ToolCommitStep::AwaitReconciliation(wait) => Some(
                self.suspend_for_reconciliation(attempt, execution, wait)
                    .await,
            ),
        }
    }

    async fn suspend_for_approval(
        &self,
        attempt: &AttemptContext,
        execution: PinnedRunExecutionPolicy,
        request: musteragent_approval::ApprovalRequest,
    ) -> AgentLoopExit {
        match self.policy.request_tool_approval(attempt, request).await {
            Ok(interaction_id) => AgentLoopExit::Waiting {
                interaction_id,
                receipt: Some(DurableExecutionReceipt::new(
                    attempt,
                    DurableAttemptOutcome::Waiting,
                    DurableRunOutcome::Waiting,
                )),
            },
            Err(error) => {
                self.fail_port(
                    attempt,
                    execution,
                    AgentLoopFailureStage::ToolExecution,
                    error,
                )
                .await
            }
        }
    }

    async fn suspend_for_reconciliation(
        &self,
        attempt: &AttemptContext,
        execution: PinnedRunExecutionPolicy,
        wait: ReconciliationWait,
    ) -> AgentLoopExit {
        match self
            .journal
            .wait_for_reconciliation(
                attempt,
                wait.invocation_id,
                wait.observed_at,
                wait.resume_not_before,
            )
            .await
        {
            Ok(()) => AgentLoopExit::ReconciliationWaiting {
                invocation_id: wait.invocation_id,
                receipt: DurableExecutionReceipt::new(
                    attempt,
                    DurableAttemptOutcome::Waiting,
                    DurableRunOutcome::Waiting,
                ),
            },
            Err(error) if error.code == ErrorCode::AttemptLeaseStale => {
                AgentLoopExit::Interrupted {
                    cause: CancellationCause::LeaseLost,
                }
            }
            Err(error) => {
                self.fail_port(
                    attempt,
                    execution,
                    AgentLoopFailureStage::ToolExecution,
                    error,
                )
                .await
            }
        }
    }
}
