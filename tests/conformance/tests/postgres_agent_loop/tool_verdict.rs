//! Three committed failures of the same Tool operation close the Run's Tools:
//! the next Tool-capable call is not admitted (`ModelBegin::ToolsClosed`),
//! the turn's final call without Tools (`tools_closed: true`) is admitted, and
//! its Tool-free reply answers the stop so the Run completes cleanly.
use super::*;

#[tokio::test]
async fn a_repeated_tool_failure_closes_the_tools_until_the_final_reply() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");
    let keys = keyring();
    let content: Arc<dyn ContentStore> = Arc::new(PostgresContentStore::new(
        pool.clone(),
        Arc::new(MemoryBlobs::in_memory()),
        keys.clone(),
    ));
    let journal = audited_loop_journal(
        &pool,
        content.clone(),
        Arc::new(ProtobufLedgerPayloadCodec),
        keys,
        running_loop::recovery_keyring(),
    );
    let (fixture, attempt) = seed_running_loop(&pool).await;
    let request_hash = Sha256::digest(b"the same failing operation");
    for round in 1..=3_u32 {
        let iteration = stored_iteration(&content, fixture, &attempt, round).await;
        let begun = journal
            .begin_model_outcome(
                &attempt,
                &iteration,
                ProviderRecoveryCapability::NonResumable,
            )
            .await
            .expect("begin model");
        assert!(begun.checkpoint().is_some(), "round {round}: {begun:?}");
        journal
            .mark_model_dispatched(&attempt, iteration.invocation_id)
            .await
            .expect("mark dispatched");
        let call_id = ToolCallId::new(format!("call-{round}")).expect("call id");
        let name = WireName::new("search").expect("wire name");
        journal
            .append_model_events(
                &attempt,
                ModelEventBatch {
                    invocation_id: iteration.invocation_id,
                    iteration: round,
                    batch_index: 0,
                    events: vec![
                        ModelStreamEvent::ResponseStarted {
                            response_ref: provider_ref(&format!("response-{round}")),
                            response_model_key: response_model_key(),
                        },
                        ModelStreamEvent::ToolCallStarted {
                            output_index: 0,
                            call_id: call_id.clone(),
                            name: name.clone(),
                            provider_item_ref: None,
                            provider_replay: None,
                        },
                        ModelStreamEvent::ToolCallCompleted {
                            output_index: 0,
                            call_id: call_id.clone(),
                            arguments: JsonValue::Object(BTreeMap::new()),
                        },
                        ModelStreamEvent::ResponseCompleted {
                            stop_reason: StopReason::ToolCalls,
                        },
                    ],
                },
            )
            .await
            .expect("output batch");
        musteragent_conformance::fixtures::model_journal::finish_model(
            &journal,
            &attempt,
            ModelCompletionCommit {
                invocation_id: iteration.invocation_id,
                kind: ModelCompletionKind::ToolCalls,
                tool_calls: vec![PlannedToolCall {
                    argument_diagnostic: None,
                    call_id: call_id.clone(),
                    name: name.clone(),
                    arguments: JsonValue::Object(BTreeMap::new()),
                    provider_replay: None,
                    planning_failure: None,
                }],
                reasoning_replay: None,
                usage: None,
                provider_response_ref: provider_ref(&format!("response-{round}")),
                response_model_key: response_model_key(),
                continuation_ref: None,
            },
        )
        .await
        .expect("finish model");
        failed_tool(&pool, fixture, &attempt, &call_id, request_hash).await;
        let ready = journal
            .commit_tool_result(
                &attempt,
                ToolResultCommit {
                    call_id: call_id.clone(),
                    message: CanonicalMessage {
                        role: CanonicalRole::Tool,
                        content: vec![CanonicalContentPart::Text(
                            ModelText::new("The operation was refused.").expect("result"),
                        )],
                        tool_calls: Vec::new(),
                        tool_call_id: Some(call_id),
                        tool_name: Some(name),
                        reasoning: None,
                    },
                },
            )
            .await
            .expect("commit Tool result");
        assert_eq!(ready.phase, LoopPhase::ReadyForModel);
        let expected = (round == 3).then_some(ErrorCode::InvalidCommand);
        assert_eq!(
            journal
                .open_tool_recovery_stop(&attempt)
                .await
                .expect("open stop"),
            expected,
            "round {round}"
        );
    }

    let next = stored_iteration(&content, fixture, &attempt, 4).await;
    let closed = journal
        .begin_model_outcome(&attempt, &next, ProviderRecoveryCapability::NonResumable)
        .await
        .expect("the committed verdict closes the Tools");
    assert!(
        matches!(
            closed,
            musteragent_loop::ModelBegin::ToolsClosed {
                code: ErrorCode::InvalidCommand
            }
        ),
        "{closed:?}"
    );
    let started: i64 =
        sqlx::query_scalar("SELECT count(*) FROM runtime.model_invocations WHERE run_id = $1")
            .bind(fixture.run_id.into_uuid())
            .fetch_one(&pool)
            .await
            .expect("count invocations");
    assert_eq!(started, 3, "the Tool-capable call wrote nothing");
    assert_eq!(
        journal
            .completion_readiness(&attempt)
            .await
            .expect("readiness under the verdict"),
        musteragent_loop::RunCompletionReadiness::Continue,
        "the final call runs before the Run ends"
    );

    // The turn's final call without Tools is admitted under the verdict, and
    // its reply, which calls no Tool, answers it.
    let last = ModelIteration {
        tools_closed: true,
        ..next
    };
    let begun = journal
        .begin_model_outcome(&attempt, &last, ProviderRecoveryCapability::NonResumable)
        .await
        .expect("the final call is admitted");
    assert!(begun.checkpoint().is_some(), "{begun:?}");
    journal
        .mark_model_dispatched(&attempt, last.invocation_id)
        .await
        .expect("mark final call dispatched");
    journal
        .append_model_events(
            &attempt,
            ModelEventBatch {
                invocation_id: last.invocation_id,
                iteration: 4,
                batch_index: 0,
                events: vec![
                    ModelStreamEvent::ResponseStarted {
                        response_ref: provider_ref("final-reply"),
                        response_model_key: response_model_key(),
                    },
                    ModelStreamEvent::TextDelta {
                        output_index: 0,
                        delta: ModelText::new("The search kept failing, so here is what I know.")
                            .expect("reply"),
                    },
                    ModelStreamEvent::ResponseCompleted {
                        stop_reason: StopReason::Stop,
                    },
                ],
            },
        )
        .await
        .expect("final output batch");
    let answered = musteragent_conformance::fixtures::model_journal::finish_model(
        &journal,
        &attempt,
        ModelCompletionCommit {
            invocation_id: last.invocation_id,
            kind: ModelCompletionKind::AssistantResponse,
            tool_calls: Vec::new(),
            reasoning_replay: None,
            usage: None,
            provider_response_ref: provider_ref("final-reply"),
            response_model_key: response_model_key(),
            continuation_ref: None,
        },
    )
    .await
    .expect("finish the final call");
    assert_eq!(answered.phase, LoopPhase::ReadyForModel);
    assert_eq!(
        journal
            .open_tool_recovery_stop(&attempt)
            .await
            .expect("stop after final reply"),
        None,
        "the reply answers the stop"
    );
    assert_ne!(
        journal
            .completion_readiness(&attempt)
            .await
            .expect("readiness after the final reply"),
        musteragent_loop::RunCompletionReadiness::Continue
    );
    assert_eq!(
        completed_checkpoint(journal.complete(&attempt).await.expect("complete")).phase,
        LoopPhase::Completed,
        "the final reply ends the Run"
    );
}

async fn stored_iteration(
    content: &Arc<dyn ContentStore>,
    fixture: running_loop::Fixture,
    attempt: &AttemptContext,
    number: u32,
) -> ModelIteration {
    let request_ref = content
        .put(PutContent {
            tenant_id: fixture.tenant_id,
            media_type: MediaType::new("application/x-musteragent-model-request").expect("media"),
            bytes: format!("canonical request {number}").into_bytes(),
        })
        .await
        .expect("store request");
    let mut iteration = model_iteration(fixture, attempt.clone(), request_ref, number);
    musteragent_conformance::fixtures::model_journal::freeze_model_request(
        content.as_ref(),
        &mut iteration,
    )
    .await;
    iteration
}

/// The Tool executor's terminal fact for `call`: a refused operation.
async fn failed_tool(
    pool: &sqlx::PgPool,
    fixture: running_loop::Fixture,
    attempt: &AttemptContext,
    call: &ToolCallId,
    request_hash: Sha256,
) {
    let mut transaction = pool.begin().await.expect("begin Tool fixture");
    sqlx::query("SET LOCAL session_replication_role = replica")
        .execute(&mut *transaction)
        .await
        .expect("fixture role");
    sqlx::query(
        "INSERT INTO tool.tool_invocations (
             invocation_id, tenant_id, conversation_id, run_id, requested_by_attempt_id,
             execution_attempt_id, tool_call_id, tool_ref, capability_provider_id, status,
             effect, approval_policy, retry_contract, idempotency_key, request_content_id,
             deadline_ms, started_at_ms, finished_at_ms, terminal_error, request_hash)
         VALUES (gen_random_uuid(), $1, $2, $3, $4, $4, $5, 'search@1', gen_random_uuid(), 5,
                 1, 1, 1, 'tool:' || $5 || ':' || gen_random_uuid(), gen_random_uuid(),
                 4102444800000, 1, 2, convert_to('invalid_command', 'UTF8'), $6)",
    )
    .bind(fixture.tenant_id.into_uuid())
    .bind(fixture.conversation_id.into_uuid())
    .bind(fixture.run_id.into_uuid())
    .bind(attempt.attempt_id.into_uuid())
    .bind(call.as_str())
    .bind(request_hash.into_bytes().to_vec())
    .execute(&mut *transaction)
    .await
    .expect("failed Tool fact");
    transaction.commit().await.expect("commit Tool fixture");
}

#[tokio::test]
async fn five_repeated_unchanged_tool_steps_close_tools_with_agent_no_progress() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");
    let keys = keyring();
    let content: Arc<dyn ContentStore> = Arc::new(PostgresContentStore::new(
        pool.clone(),
        Arc::new(MemoryBlobs::in_memory()),
        keys.clone(),
    ));
    let journal = audited_loop_journal(
        &pool,
        content.clone(),
        Arc::new(ProtobufLedgerPayloadCodec),
        keys,
        running_loop::recovery_keyring(),
    );
    let (fixture, attempt) = seed_running_loop(&pool).await;
    let request_hash = Sha256::digest(b"warehouse job status poll");
    let running_hash = Sha256::digest(b"status: running");
    let updated_hash = Sha256::digest(b"status: step-2");

    // 1 initial + 4 repeats = 4 unchanged steps (< 5), then step 6 changes result
    // (resetting unchanged count to 0), then 5 repeats (steps 7..=11) hit 5 unchanged steps.
    for round in 1..=11_u32 {
        let iteration = stored_iteration(&content, fixture, &attempt, round).await;
        let begun = journal
            .begin_model_outcome(
                &attempt,
                &iteration,
                ProviderRecoveryCapability::NonResumable,
            )
            .await
            .expect("begin model");
        assert!(begun.checkpoint().is_some(), "round {round}: {begun:?}");
        journal
            .mark_model_dispatched(&attempt, iteration.invocation_id)
            .await
            .expect("mark dispatched");
        let call_id = ToolCallId::new(format!("poll-{round}")).expect("call id");
        let name = WireName::new("jobs_status").expect("wire name");
        journal
            .append_model_events(
                &attempt,
                ModelEventBatch {
                    invocation_id: iteration.invocation_id,
                    iteration: round,
                    batch_index: 0,
                    events: vec![
                        ModelStreamEvent::ResponseStarted {
                            response_ref: provider_ref(&format!("poll-resp-{round}")),
                            response_model_key: response_model_key(),
                        },
                        ModelStreamEvent::ToolCallStarted {
                            output_index: 0,
                            call_id: call_id.clone(),
                            name: name.clone(),
                            provider_item_ref: None,
                            provider_replay: None,
                        },
                        ModelStreamEvent::ToolCallCompleted {
                            output_index: 0,
                            call_id: call_id.clone(),
                            arguments: JsonValue::Object(BTreeMap::new()),
                        },
                        ModelStreamEvent::ResponseCompleted {
                            stop_reason: StopReason::ToolCalls,
                        },
                    ],
                },
            )
            .await
            .expect("output batch");
        musteragent_conformance::fixtures::model_journal::finish_model(
            &journal,
            &attempt,
            ModelCompletionCommit {
                invocation_id: iteration.invocation_id,
                kind: ModelCompletionKind::ToolCalls,
                tool_calls: vec![PlannedToolCall {
                    argument_diagnostic: None,
                    call_id: call_id.clone(),
                    name: name.clone(),
                    arguments: JsonValue::Object(BTreeMap::new()),
                    provider_replay: None,
                    planning_failure: None,
                }],
                reasoning_replay: None,
                usage: None,
                provider_response_ref: provider_ref(&format!("poll-resp-{round}")),
                response_model_key: response_model_key(),
                continuation_ref: None,
            },
        )
        .await
        .expect("finish model");
        let result_hash = if round >= 6 { updated_hash } else { running_hash };
        succeeded_tool(&pool, fixture, &attempt, &call_id, request_hash, result_hash).await;
        journal
            .commit_tool_result(
                &attempt,
                ToolResultCommit {
                    call_id: call_id.clone(),
                    message: CanonicalMessage {
                        role: CanonicalRole::Tool,
                        content: vec![CanonicalContentPart::Text(
                            ModelText::new("warehouse job running").expect("result"),
                        )],
                        tool_calls: Vec::new(),
                        tool_call_id: Some(call_id),
                        tool_name: Some(name),
                        reasoning: None,
                    },
                },
            )
            .await
            .expect("commit Tool result");
        let expected = (round == 11).then_some(ErrorCode::AgentNoProgress);
        assert_eq!(
            journal
                .open_tool_recovery_stop(&attempt)
                .await
                .expect("open stop"),
            expected,
            "round {round}"
        );
    }

    let next = stored_iteration(&content, fixture, &attempt, 12).await;
    let closed = journal
        .begin_model_outcome(&attempt, &next, ProviderRecoveryCapability::NonResumable)
        .await
        .expect("no-progress fuse closes Tools");
    assert!(
        matches!(
            closed,
            musteragent_loop::ModelBegin::ToolsClosed {
                code: ErrorCode::AgentNoProgress
            }
        ),
        "{closed:?}"
    );
}

async fn succeeded_tool(
    pool: &sqlx::PgPool,
    fixture: running_loop::Fixture,
    attempt: &AttemptContext,
    call: &ToolCallId,
    request_hash: Sha256,
    result_hash: Sha256,
) {
    let invocation_id = uuid::Uuid::now_v7();
    let result_content_id = uuid::Uuid::now_v7();
    let mut transaction = pool.begin().await.expect("begin Tool fixture");
    sqlx::query("SET LOCAL session_replication_role = replica")
        .execute(&mut *transaction)
        .await
        .expect("fixture role");
    sqlx::query(
        "INSERT INTO tool.tool_invocations (
             invocation_id, tenant_id, conversation_id, run_id, requested_by_attempt_id,
             execution_attempt_id, tool_call_id, tool_ref, capability_provider_id, status,
             effect, approval_policy, retry_contract, idempotency_key, request_content_id,
             result_content_id, deadline_ms, started_at_ms, finished_at_ms, request_hash)
         VALUES ($1, $2, $3, $4, $5, $5, $6, 'jobs.status@1', gen_random_uuid(), 4,
                 1, 1, 1, 'tool:' || $6 || ':' || gen_random_uuid(), gen_random_uuid(),
                 $7, 4102444800000, 1, 2, $8)",
    )
    .bind(invocation_id)
    .bind(fixture.tenant_id.into_uuid())
    .bind(fixture.conversation_id.into_uuid())
    .bind(fixture.run_id.into_uuid())
    .bind(attempt.attempt_id.into_uuid())
    .bind(call.as_str())
    .bind(result_content_id)
    .bind(request_hash.into_bytes().to_vec())
    .execute(&mut *transaction)
    .await
    .expect("succeeded Tool fact");
    sqlx::query(
        "INSERT INTO tool.tool_results (
             invocation_id, result_content_id, result_hash, committed_at_ms)
         VALUES ($1, $2, $3, 2)",
    )
    .bind(invocation_id)
    .bind(result_content_id)
    .bind(result_hash.into_bytes().to_vec())
    .execute(&mut *transaction)
    .await
    .expect("succeeded Tool result hash");
    transaction.commit().await.expect("commit Tool fixture");
}
