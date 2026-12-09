//! A call the batch gate refuses is answered to the model as not run; the
//! batch's other calls still run and the Run goes on.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Grants every Tool but `web_search`, which this task may not use.
struct BlockingExecutionPolicy {
    execution: RunExecutionPolicySnapshot,
    batch_evaluations: Arc<AtomicUsize>,
    wrong_length: bool,
}

impl ExecutionPolicySource for BlockingExecutionPolicy {
    fn load(
        &self,
        _attempt: &AttemptContext,
    ) -> ApplicationFuture<'_, Result<PinnedRunExecutionPolicy, LoopPortError>> {
        let policy = PinnedRunExecutionPolicy {
            snapshot: activity_fixture::snapshot(self.execution),
            admitted_at: UtcTimestamp::from_unix_millis(1_000),
            model_route_count: NonZeroU32::MIN,
            sealed_snapshot: None,
        };
        Box::pin(async move { Ok(policy) })
    }

    fn tool_batch_policy<'a>(
        &'a self,
        _attempt: &'a AttemptContext,
        execution: &'a PinnedRunExecutionPolicy,
        wire_names: &'a [WireName],
    ) -> ApplicationFuture<'a, Result<Vec<ToolExecutionPolicyDecision>, LoopPortError>> {
        self.batch_evaluations.fetch_add(1, Ordering::SeqCst);
        let mode = execution.snapshot.default_tool_execution_mode;
        let mut decisions: Vec<_> = wire_names
            .iter()
            .map(|name| {
                if name.as_str() == "web_search" {
                    ToolExecutionPolicyDecision::Unavailable
                } else {
                    ToolExecutionPolicyDecision::Allowed(mode)
                }
            })
            .collect();
        if self.wrong_length {
            decisions.pop();
        }
        Box::pin(async move { Ok(decisions) })
    }
}

#[tokio::test]
async fn a_refused_call_is_answered_as_not_run_and_its_sibling_still_runs() {
    let fixture = Fixture::new();
    let allowed = tool_call_id("allowed-time");
    let refused = tool_call_id("refused-search");
    let journal = Arc::new(FixtureJournal::new(fixture.checkpoint()));
    let provider = Arc::new(ScriptedProvider::new(vec![
        Script::Events(tool_batch_events(&allowed, &refused)),
        Script::Events(assistant_events(
            "after-refusal",
            "Web search is not available here, so I answered from the current time.",
        )),
    ]));
    let mut execution = RunExecutionPolicySnapshot::production_defaults();
    execution.recovery_policy = non_zero_u32(8).into();
    execution.max_model_events_per_commit = non_zero_usize(2);
    let batch_evaluations = Arc::new(AtomicUsize::new(0));
    let policy = Arc::new(DefaultLoopPolicy::new(
        Arc::new(BlockingExecutionPolicy {
            execution,
            batch_evaluations: batch_evaluations.clone(),
            wrong_length: false,
        }),
        Arc::new(FixtureContext { run: fixture.run }),
        Arc::new(CompletingTools),
        Arc::new(EmptyControls),
    ));
    let runtime = activity_fixture::runtime(
        Arc::new(FixedClock),
        policy,
        provider.clone(),
        journal.clone(),
    );
    let exit = runtime
        .execute(
            fixture.attempt.clone(),
            fixture.telemetry(),
            InvocationSupervisor::new(),
        )
        .await;
    assert!(matches!(exit, AgentLoopExit::Completed { .. }), "{exit:?}");
    assert_eq!(
        batch_evaluations.load(Ordering::SeqCst),
        1,
        "one batch gate evaluation per model completion"
    );
    assert!(journal.failures().is_empty(), "no notice");
    assert_eq!(lock(&provider.requests).len(), 2, "the model answers next");
    // The refusal commits before any Tool of the batch starts.
    assert_eq!(
        journal.committed_tool_calls(),
        vec![refused.clone(), allowed]
    );
    let results = lock(&journal.tool_results);
    let refusal = results
        .iter()
        .find(|result| result.call_id == refused)
        .expect("the refused call has a result");
    assert_eq!(refusal.message.tool_call_id.as_ref(), Some(&refused));
    assert_eq!(
        refusal.message.tool_name.as_ref().map(WireName::as_str),
        Some("web_search")
    );
    let CanonicalContentPart::Text(text) = &refusal.message.content[0] else {
        panic!("a text result");
    };
    let feedback: serde_json::Value = serde_json::from_str(text.as_str()).expect("JSON result");
    assert_eq!(feedback["ok"], false);
    assert_eq!(feedback["execution"], "not_executed");
    assert_eq!(feedback["error"]["code"], "capability_unavailable");
}

#[tokio::test]
async fn parallel_siblings_execute_after_multiple_batch_refusals_and_bad_gate_len_fails_cleanly() {
    let fixture = Fixture::new();
    let first_allowed = tool_call_id("parallel-time-1");
    let first_refused = tool_call_id("refused-search-1");
    let second_allowed = tool_call_id("parallel-time-2");
    let second_refused = tool_call_id("refused-search-2");
    let batch_events = vec![
        Ok(ModelStreamEvent::ResponseStarted {
            response_ref: provider_ref("response-parallel-refusal"),
            response_model_key: model_key(),
        }),
        Ok(ModelStreamEvent::ToolCallStarted {
            output_index: 0,
            call_id: first_allowed.clone(),
            name: wire_name("current_time"),
            provider_item_ref: None,
            provider_replay: None,
        }),
        Ok(ModelStreamEvent::ToolCallCompleted {
            output_index: 0,
            call_id: first_allowed.clone(),
            arguments: JsonValue::Object(BTreeMap::new()),
        }),
        Ok(ModelStreamEvent::ToolCallStarted {
            output_index: 1,
            call_id: first_refused.clone(),
            name: wire_name("web_search"),
            provider_item_ref: None,
            provider_replay: None,
        }),
        Ok(ModelStreamEvent::ToolCallCompleted {
            output_index: 1,
            call_id: first_refused.clone(),
            arguments: JsonValue::Object(BTreeMap::new()),
        }),
        Ok(ModelStreamEvent::ToolCallStarted {
            output_index: 2,
            call_id: second_allowed.clone(),
            name: wire_name("current_time"),
            provider_item_ref: None,
            provider_replay: None,
        }),
        Ok(ModelStreamEvent::ToolCallCompleted {
            output_index: 2,
            call_id: second_allowed.clone(),
            arguments: JsonValue::Object(BTreeMap::new()),
        }),
        Ok(ModelStreamEvent::ToolCallStarted {
            output_index: 3,
            call_id: second_refused.clone(),
            name: wire_name("web_search"),
            provider_item_ref: None,
            provider_replay: None,
        }),
        Ok(ModelStreamEvent::ToolCallCompleted {
            output_index: 3,
            call_id: second_refused.clone(),
            arguments: JsonValue::Object(BTreeMap::new()),
        }),
        Ok(ModelStreamEvent::ResponseCompleted {
            stop_reason: StopReason::ToolCalls,
        }),
    ];
    let mut execution = RunExecutionPolicySnapshot::production_defaults();
    execution.default_tool_execution_mode = ToolExecutionMode::Parallel;
    execution.recovery_policy = non_zero_u32(8).into();
    execution.max_model_events_per_commit = non_zero_usize(2);
    let evaluations = Arc::new(AtomicUsize::new(0));
    let journal = Arc::new(FixtureJournal::new(fixture.checkpoint()));
    let provider = Arc::new(ScriptedProvider::new(vec![
        Script::Events(batch_events.clone()),
        Script::Events(assistant_events(
            "after-parallel-refusals",
            "Completed using available time checks.",
        )),
    ]));
    let runtime = activity_fixture::runtime(
        Arc::new(FixedClock),
        Arc::new(DefaultLoopPolicy::new(
            Arc::new(BlockingExecutionPolicy {
                execution,
                batch_evaluations: evaluations.clone(),
                wrong_length: false,
            }),
            Arc::new(FixtureContext { run: fixture.run }),
            Arc::new(CompletingTools),
            Arc::new(EmptyControls),
        )),
        provider,
        journal.clone(),
    );
    let exit = runtime
        .execute(
            fixture.attempt.clone(),
            fixture.telemetry(),
            InvocationSupervisor::new(),
        )
        .await;
    assert!(matches!(exit, AgentLoopExit::Completed { .. }), "{exit:?}");
    assert_eq!(evaluations.load(Ordering::SeqCst), 1);
    assert_eq!(
        journal.committed_tool_calls(),
        vec![first_refused, second_refused, first_allowed, second_allowed]
    );

    // A policy returning a mismatched gate vector fails at PolicyGate.
    let bad_journal = Arc::new(FixtureJournal::new(fixture.checkpoint()));
    let bad_runtime = activity_fixture::runtime(
        Arc::new(FixedClock),
        Arc::new(DefaultLoopPolicy::new(
            Arc::new(BlockingExecutionPolicy {
                execution,
                batch_evaluations: Arc::new(AtomicUsize::new(0)),
                wrong_length: true,
            }),
            Arc::new(FixtureContext { run: fixture.run }),
            Arc::new(CompletingTools),
            Arc::new(EmptyControls),
        )),
        Arc::new(ScriptedProvider::new(vec![Script::Events(batch_events)])),
        bad_journal,
    );
    let bad_exit = bad_runtime
        .execute(
            fixture.attempt.clone(),
            fixture.telemetry(),
            InvocationSupervisor::new(),
        )
        .await;
    assert!(
        matches!(
            bad_exit,
            AgentLoopExit::Failed {
                stage: AgentLoopFailureStage::PolicyGate,
                code: ErrorCode::InternalInvariantViolated,
                ..
            }
        ),
        "{bad_exit:?}"
    );
}
