//! The fake Home joins original Tool outcomes to committed canonical feedback,
//! just as the SQL adapters do. It never interprets model-visible message JSON.
use super::*;
use musteragent_loop::{ToolRecoveryHistory, ToolRecoveryOutcome};

#[derive(Default)]
pub(crate) struct OriginalToolFacts {
    records: Mutex<Vec<(ToolCallId, ToolRecoveryOutcome)>>,
    /// Whether the turn's final call without Tools began: the SQL adapter
    /// reads a stop as answered once that call's response called no Tool.
    final_begun: AtomicBool,
}

impl OriginalToolFacts {
    /// The stop the committed feedback shows, while it is unanswered.
    pub(super) fn open_stop(&self, journal: &FixtureJournal) -> Option<ErrorCode> {
        if self.final_begun.load(Ordering::SeqCst) {
            return None;
        }
        let records = lock(&self.records);
        let feedback = lock(&journal.tool_results);
        let mut history = ToolRecoveryHistory::default();
        for result in feedback.iter().rev() {
            let (_, outcome) = records
                .iter()
                .find(|(id, _)| id == &result.call_id)
                .expect("original outcome");
            if let Some(stop) =
                history.observe("files.list@4", Sha256::digest(b"same arguments"), *outcome)
            {
                return Some(stop.code);
            }
        }
        None
    }

    pub(super) fn begin_final(&self) {
        self.final_begun.store(true, Ordering::SeqCst);
    }
}

struct FailingTools {
    facts: Arc<OriginalToolFacts>,
}

impl ToolExecutor for FailingTools {
    fn execute(
        &self,
        _: &AttemptContext,
        _: PlannedToolCall,
    ) -> ApplicationFuture<'_, Result<ToolExecutionOutcome, LoopPortError>> {
        panic!("activity path required")
    }

    fn execute_activity_with_telemetry<'a>(
        &'a self,
        _: &'a AttemptContext,
        _: &'a AttemptTelemetryContext,
        _: &'a InvocationSupervisor,
        call: PlannedToolCall,
    ) -> ApplicationFuture<
        'a,
        Result<Result<ToolExecutionOutcome, LoopPortError>, musteragent_loop::InvocationAborted>,
    > {
        Box::pin(async move {
            lock(&self.facts.records).push((
                call.call_id.clone(),
                ToolRecoveryOutcome::Failed(ErrorCode::DependencyUnavailable),
            ));
            Ok(Ok(ToolExecutionOutcome::Completed {
                message: Box::new(feedback(call.call_id, call.name)),
                terminal: DurableToolCompletion::Failed {
                    code: ErrorCode::DependencyUnavailable,
                },
            }))
        })
    }
}

fn feedback(call_id: ToolCallId, name: WireName) -> CanonicalMessage {
    CanonicalMessage {
        role: CanonicalRole::Tool,
        content: vec![CanonicalContentPart::Text(model_text(
            "The original file query failed: dependency_unavailable.",
        ))],
        tool_call_id: Some(call_id),
        tool_name: Some(name),
        tool_calls: vec![],
        reasoning: None,
    }
}

/// Three failed calls in a row, then `last` answers the turn's final call.
async fn run_into_the_bound(
    last: Script,
) -> (
    AgentLoopExit,
    Vec<CanonicalModelRequest>,
    Arc<home::Journal>,
    Arc<OriginalToolFacts>,
) {
    let facts = Arc::new(OriginalToolFacts::default());
    let mut scripts: Vec<Script> = (0..3)
        .map(|round| named_tool_script(&format!("failure-{round}"), 1))
        .collect();
    scripts.push(last);
    let (fixture, runtime, journal, provider) = runtime_with_scripts(
        scripts,
        Duration::ZERO,
        true,
        Arc::new(FailingTools {
            facts: facts.clone(),
        }),
        ToolExecutionMode::Sequential,
    );
    *lock(&journal.tool_recovery) = Some(facts.clone());
    let exit = runtime
        .execute(
            fixture.attempt.clone(),
            fixture.telemetry(),
            InvocationSupervisor::new(),
        )
        .await;
    (exit, provider.scripts.requests(), journal, facts)
}

#[tokio::test]
async fn third_committed_failure_closes_the_tools_and_the_final_reply_answers_the_user() {
    let (exit, requests, journal, facts) = run_into_the_bound(Script::Events(assistant_events(
        "final-reply",
        "I could not list the files: the file service failed three times.",
    )))
    .await;
    assert!(matches!(exit, AgentLoopExit::Completed { .. }), "{exit:?}");
    assert_eq!(requests.len(), 4, "one final call after the bound");
    for (index, request) in requests.iter().enumerate() {
        assert_eq!(
            request
                .input
                .iter()
                .filter(|message| message.role == CanonicalRole::Tool)
                .count(),
            index
        );
    }
    // The final call keeps the Tool definitions, so the cached prefix holds.
    assert_eq!(requests[3].tools, requests[2].tools);
    assert_eq!(lock(&facts.records).len(), 3, "no fourth Tool dispatch");
    assert_eq!(lock(&journal.inner.tool_results).len(), 3);
    assert_eq!(
        journal.inner.completion_kinds().last(),
        Some(&ModelCompletionKind::AssistantResponse),
        "the final reply is the public answer"
    );
    assert!(journal.inner.failures().is_empty(), "no notice");
}

#[tokio::test]
async fn a_final_call_that_asks_for_a_tool_ends_with_the_plain_notice() {
    let (exit, requests, journal, facts) =
        run_into_the_bound(named_tool_script("after-bound", 1)).await;
    assert!(
        matches!(
            exit,
            AgentLoopExit::Failed {
                code: ErrorCode::ModelResponseInvalid,
                retryable: false,
                ..
            }
        ),
        "{exit:?}"
    );
    assert_eq!(requests.len(), 4, "the final call is not asked again");
    assert_eq!(lock(&facts.records).len(), 3, "nothing it asked for ran");
    assert_eq!(
        journal.inner.failures(),
        [(ErrorCode::ModelResponseInvalid, false)]
    );
}

#[tokio::test]
async fn a_final_call_with_nothing_to_say_ends_with_the_plain_notice() {
    let (exit, requests, journal, _) = run_into_the_bound(Script::Events(vec![
        started(),
        Ok(ModelStreamEvent::ResponseCompleted {
            stop_reason: StopReason::Stop,
        }),
    ]))
    .await;
    assert!(
        matches!(
            exit,
            AgentLoopExit::Failed {
                code: ErrorCode::ModelResponseInvalid,
                retryable: false,
                ..
            }
        ),
        "{exit:?}"
    );
    assert_eq!(requests.len(), 4, "the final call is not asked again");
    assert_eq!(
        journal.inner.failures(),
        [(ErrorCode::ModelResponseInvalid, false)]
    );
}

#[tokio::test]
async fn recovered_unknown_write_is_handed_to_the_model_instead_of_ending_the_run() {
    assert_recovered_unknown(ErrorCode::DependencyUnavailable).await;
}

#[tokio::test]
async fn historical_fence_observation_is_model_feedback_without_another_dispatch() {
    assert_recovered_unknown(ErrorCode::AttemptLeaseStale).await;
}

/// A Worker lost while a write was in flight leaves an unknown outcome. The
/// recovered Run gives the model that observation and lets it decide; it does
/// not re-dispatch the original Tool on its own and does not fail the Run.
async fn assert_recovered_unknown(observed_error: ErrorCode) {
    let facts = Arc::new(OriginalToolFacts::default());
    let (fixture, runtime, journal, provider) = runtime_with_scripts(
        vec![Script::Events(assistant_events(
            "inspect-before-repeating",
            "The earlier step may not have finished. I'll check its result before repeating it.",
        ))],
        Duration::ZERO,
        true,
        Arc::new(FailingTools {
            facts: facts.clone(),
        }),
        ToolExecutionMode::Sequential,
    );
    let call = tool_call_id("original-unknown-write");
    lock(&facts.records).push((
        call.clone(),
        ToolRecoveryOutcome::Indeterminate {
            observed_error: Some(observed_error),
            may_have_side_effect: true,
        },
    ));
    lock(&journal.inner.tool_results).push(ToolResultCommit {
        call_id: call.clone(),
        message: feedback(call, wire_name("visible_tool")),
    });
    {
        let mut checkpoint = lock(&journal.inner.checkpoint);
        checkpoint.iteration = 1;
        checkpoint.completed_tool_calls = 1;
    }
    journal
        .inner
        .use_native(&[musteragent_loop::RunCompletionReadiness::Ready]);
    *lock(&journal.tool_recovery) = Some(facts.clone());
    let exit = runtime
        .execute(
            fixture.attempt.clone(),
            fixture.telemetry(),
            InvocationSupervisor::new(),
        )
        .await;
    assert!(matches!(exit, AgentLoopExit::Completed { .. }), "{exit:?}");
    // The completed checkpoint needs no further model turn; nothing fails it.
    assert!(provider.scripts.requests().len() <= 1);
    assert!(journal.inner.failures().is_empty());
    assert_eq!(
        lock(&facts.records).len(),
        1,
        "no automatic second physical Tool dispatch"
    );
    assert_eq!(
        lock(&journal.inner.tool_results).len(),
        1,
        "unknown observation is retained"
    );
}
