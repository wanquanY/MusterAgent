//! A call the batch gate refuses is answered to the model as not run; the
//! batch's other calls still run and the Run goes on.
use super::*;

/// Grants every Tool but `web_search`, which this task may not use.
struct BlockingExecutionPolicy {
    execution: RunExecutionPolicySnapshot,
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

    fn tool_execution_policy(
        &self,
        _attempt: &AttemptContext,
        _execution: &PinnedRunExecutionPolicy,
        wire_name: &WireName,
        default_mode: ToolExecutionMode,
    ) -> ApplicationFuture<'_, Result<ToolExecutionPolicyDecision, LoopPortError>> {
        let decision = if wire_name.as_str() == "web_search" {
            ToolExecutionPolicyDecision::Unavailable
        } else {
            ToolExecutionPolicyDecision::Allowed(default_mode)
        };
        Box::pin(async move { Ok(decision) })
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
    let policy = Arc::new(DefaultLoopPolicy::new(
        Arc::new(BlockingExecutionPolicy { execution }),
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
