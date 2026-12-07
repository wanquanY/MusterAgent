use super::*;
use musteragent_policy::RequiredContext;
use musteragent_postgres::PostgresToolExecutionMaterialSource;
use musteragent_runtime_capability::ToolExecutionMaterialSource;
use musteragent_runtime_contract::{AttachmentRef, DisplayText};

#[tokio::test]
async fn follow_up_inherits_visible_attachments_but_retraction_revokes_them() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("PostgreSQL");
    let pool = postgres.pool().await.expect("pool");
    musteragent_conformance::migrate(&pool)
        .await
        .expect("migrate");
    let key_id = DottedKey::new("runtime.attachment.test").expect("key");
    let keys = Arc::new(OpaqueRefKeyring::new(key_id.clone(), [(key_id, [58; 32])]).expect("keys"));
    let content: Arc<dyn ContentStore> = Arc::new(PostgresContentStore::new(
        pool.clone(),
        Arc::new(ObjectStoreBlobStore::in_memory()),
        keys,
    ));
    let tenant_id = TenantId::generate();
    let first_id = RunId::generate();
    let policy = put_text(&content, tenant_id, FIXTURE_RUNTIME_POLICY_V1).await;
    let user = put_text(&content, tenant_id, "read attachment").await;
    let first = seed_running_context(&pool, tenant_id, first_id, &policy, &user, None, false).await;
    let attachment = put_text(&content, tenant_id, "private document body").await;
    let message_id = MessageId::generate();
    append_domain_events(
        &pool,
        DomainEventAppend {
            tenant_id,
            conversation_id: first.conversation_id,
            run_id: first_id,
            expected_offset: current_ledger_offset(&pool, tenant_id, first.conversation_id).await,
            run_seq_start: 2,
            events: vec![DomainEvent::Conversation(
                ConversationEvent::MessageAccepted {
                    project_task_target: None,

                    message_id,
                    role: MessageRole::User,
                    content_ref: user,
                    attachment_refs: vec![AttachmentRef {
                        content_ref: attachment.clone(),
                        display_name: DisplayText::new("document.txt").expect("name"),
                    }],
                    requested_skill_refs: Vec::new(),
                },
            )],
            participant_id: Some(first.requester_id),
            producer: Producer::RuntimeApi,
            idempotency_key: "attachments:first",
        },
    )
    .await;
    sqlx::query(
        "UPDATE runtime.runs SET status=6, finished_at_ms=$2, last_run_sequence=2 WHERE run_id=$1",
    )
    .bind(first_id.into_uuid())
    .bind(database_now(&pool).await.unix_millis())
    .execute(&pool)
    .await
    .expect("failed first run");
    let next_id = RunId::generate();
    let next = seed_additional_running_context(AdditionalRunningContextSeed {
        pool: &pool,
        tenant_id,
        conversation_id: first.conversation_id,
        run_id: next_id,
        policy_ref: &policy,
        route: openai_responses_route(),
        context_policy: None,
        device_tools: false,
        parallel_history_tools: false,
    })
    .await;
    let wire = WireName::new("read_attachment").expect("wire");
    sqlx::query("INSERT INTO runtime.loop_checkpoints (
        run_id, tenant_id, attempt_id, phase, iteration, updated_at_ms,
        conversation_id, remaining_tool_call_ids, completed_tool_calls, total_tokens, checkpoint_version
    ) VALUES ($1, $2, $3, 1, 0, $4, $5, '{}', 0, 0, 1)")
        .bind(next_id.into_uuid()).bind(tenant_id.into_uuid())
        .bind(next.attempt.attempt_id.into_uuid()).bind(database_now(&pool).await.unix_millis())
        .bind(next.conversation_id.into_uuid())
        .execute(&pool).await.expect("active tool execution checkpoint");
    let snapshot = RuntimeSnapshot::seal(
        next.runtime_snapshot_id,
        context_snapshot::snapshot_content_with_read_tool(next_id, policy, wire.as_str()),
        database_now(&pool).await,
        &ProtobufSnapshotCodec,
    )
    .expect("snapshot");
    sqlx::query("WITH body AS (INSERT INTO capability.runtime_snapshot_bodies (tenant_id, body_sha256, encoded_snapshot_body, created_at_ms) SELECT tenant_id, $3, $2, created_at_ms FROM capability.runtime_snapshots WHERE runtime_snapshot_id=$1 ON CONFLICT DO NOTHING) UPDATE capability.runtime_snapshots SET content_hash = $3, body_sha256 = $3, encoded_snapshot_envelope = ''::bytea WHERE runtime_snapshot_id=$1")
        .bind(next.runtime_snapshot_id.into_uuid()).bind(&snapshot.encoded_content)
        .bind(snapshot.content_hash.into_bytes().to_vec()).execute(&pool).await.expect("snapshot");
    let source = PostgresToolExecutionMaterialSource::new(
        pool.clone(),
        Arc::new(ProtobufSnapshotCodec),
        Arc::new(ProtobufLedgerPayloadCodec),
    );
    let before = source
        .load(&next.attempt, &wire)
        .await
        .expect("follow-up material");
    assert_eq!(before.authorized_content, vec![attachment]);
    assert!(
        before
            .authorization
            .available_contexts
            .contains(&RequiredContext::ConversationAttachments)
    );
    append_domain_events(
        &pool,
        DomainEventAppend {
            tenant_id,
            conversation_id: first.conversation_id,
            run_id: first_id,
            expected_offset: current_ledger_offset(&pool, tenant_id, first.conversation_id).await,
            run_seq_start: 3,
            events: vec![DomainEvent::Conversation(
                ConversationEvent::MessageRetracted {
                    message_id,
                    reason: SafeDisplayText::new("withdraw attachment").expect("reason"),
                    source_run_id: Some(first_id),
                },
            )],
            participant_id: Some(first.requester_id),
            producer: Producer::RuntimeApi,
            idempotency_key: "attachments:retract",
        },
    )
    .await;
    let after = source
        .load(&next.attempt, &wire)
        .await
        .expect("material after retraction");
    assert!(after.authorized_content.is_empty());
    assert!(
        !after
            .authorization
            .available_contexts
            .contains(&RequiredContext::ConversationAttachments)
    );
}

#[tokio::test]
async fn earlier_run_tool_image_is_readable_by_vision_analyze_while_retracted_pruned_and_unrelated_are_refused()
 {
    use musteragent_conformance::fixtures::vision_probe;
    use musteragent_context::ContextEvent;
    use musteragent_conversation::ContextBranchOrigin;
    use musteragent_identity::ContextBranchId;
    use musteragent_runtime_capability::VisionCapabilityError;
    use musteragent_tool::ToolEvent;

    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("PostgreSQL");
    let pool = postgres.pool().await.expect("pool");
    musteragent_conformance::migrate(&pool)
        .await
        .expect("migrate");
    let key_id = DottedKey::new("runtime.tool.img.test").expect("key");
    let keys = Arc::new(OpaqueRefKeyring::new(key_id.clone(), [(key_id, [59; 32])]).expect("keys"));
    let content: Arc<dyn ContentStore> = Arc::new(PostgresContentStore::new(
        pool.clone(),
        Arc::new(ObjectStoreBlobStore::in_memory()),
        keys,
    ));
    let tenant_id = TenantId::generate();
    let policy = put_text(&content, tenant_id, FIXTURE_RUNTIME_POLICY_V1).await;
    let user_body = put_text(&content, tenant_id, "take a screenshot").await;

    let first_id = RunId::generate();
    let first =
        seed_running_context(&pool, tenant_id, first_id, &policy, &user_body, None, false).await;

    let kept_screenshot = content
        .put(PutContent {
            tenant_id,
            media_type: MediaType::new("image/png").expect("media"),
            bytes: b"\x89PNG\r\n\x1a\nkept-tool-screenshot".to_vec(),
        })
        .await
        .expect("kept screenshot");
    let pruned_screenshot = content
        .put(PutContent {
            tenant_id,
            media_type: MediaType::new("image/png").expect("media"),
            bytes: b"\x89PNG\r\n\x1a\npruned-branch-screenshot".to_vec(),
        })
        .await
        .expect("pruned screenshot");
    let unrelated_image = content
        .put(PutContent {
            tenant_id,
            media_type: MediaType::new("image/png").expect("media"),
            bytes: b"\x89PNG\r\n\x1a\nunrelated-conversation".to_vec(),
        })
        .await
        .expect("unrelated image");
    let tool_result_kept = put_text(&content, tenant_id, r#"{"ok":true}"#).await;
    let tool_result_pruned = put_text(&content, tenant_id, r#"{"ok":true,"branch":"old"}"#).await;

    // Run 1 accepts a user message, succeeds a Tool producing `kept_screenshot`
    // (on the active prefix), and then succeeds a second Tool producing
    // `pruned_screenshot` (which will be pruned away by a branch fork).
    let message_id = MessageId::generate();
    append_domain_events(
        &pool,
        DomainEventAppend {
            tenant_id,
            conversation_id: first.conversation_id,
            run_id: first_id,
            expected_offset: current_ledger_offset(&pool, tenant_id, first.conversation_id).await,
            run_seq_start: 2,
            events: vec![
                DomainEvent::Conversation(ConversationEvent::MessageAccepted {
                    project_task_target: None,
                    message_id,
                    role: MessageRole::User,
                    content_ref: user_body,
                    attachment_refs: Vec::new(),
                    requested_skill_refs: Vec::new(),
                }),
                DomainEvent::Tool(ToolEvent::InvocationSucceeded {
                    invocation_id: InvocationId::generate(),
                    result_hash: tool_result_kept.sha256,
                    result_ref: tool_result_kept,
                    provider_request_ref: None,
                    authorized_content: vec![kept_screenshot.clone()],
                }),
            ],
            participant_id: Some(first.requester_id),
            producer: Producer::RuntimeApi,
            idempotency_key: "tool-img:kept",
        },
    )
    .await;

    // Capture the record_id right after `kept_screenshot` so we can fork here
    // and prune `pruned_screenshot` onto an inactive branch.
    let fork_record_id = LedgerRecordId::from_uuid(
        sqlx::query_scalar::<_, uuid::Uuid>(
            "SELECT record_id FROM event_store.ledger_records
             WHERE tenant_id = $1 AND conversation_id = $2
             ORDER BY conversation_seq DESC LIMIT 1",
        )
        .bind(tenant_id.into_uuid())
        .bind(first.conversation_id.into_uuid())
        .fetch_one(&pool)
        .await
        .expect("fork record"),
    )
    .expect("record id");

    let new_branch = ContextBranchId::generate();
    append_domain_events(
        &pool,
        DomainEventAppend {
            tenant_id,
            conversation_id: first.conversation_id,
            run_id: first_id,
            expected_offset: current_ledger_offset(&pool, tenant_id, first.conversation_id).await,
            run_seq_start: 4,
            events: vec![
                DomainEvent::Tool(ToolEvent::InvocationSucceeded {
                    invocation_id: InvocationId::generate(),
                    result_hash: tool_result_pruned.sha256,
                    result_ref: tool_result_pruned,
                    provider_request_ref: None,
                    authorized_content: vec![pruned_screenshot.clone()],
                }),
                DomainEvent::Context(ContextEvent::BranchCreated {
                    branch_id: new_branch,
                    parent_branch_id: None,
                    fork_from_record_id: fork_record_id,
                    branch_summary_ref: None,
                    origin: ContextBranchOrigin::Fork,
                    edit_group_id: None,
                    edit_target_message_id: None,
                    created_by: PrincipalId::generate(),
                }),
                DomainEvent::Context(ContextEvent::BranchActivated {
                    branch_id: new_branch,
                    activated_by: PrincipalId::generate(),
                }),
            ],
            participant_id: Some(first.requester_id),
            producer: Producer::RuntimeApi,
            idempotency_key: "tool-img:pruned-and-branch",
        },
    )
    .await;

    sqlx::query(
        "UPDATE runtime.runs SET status=5, finished_at_ms=$2, last_run_sequence=6 WHERE run_id=$1",
    )
    .bind(first_id.into_uuid())
    .bind(database_now(&pool).await.unix_millis())
    .execute(&pool)
    .await
    .expect("finish run 1");

    // Run 2 in the same conversation loads Tool execution material.
    let next_id = RunId::generate();
    let next = seed_additional_running_context(AdditionalRunningContextSeed {
        pool: &pool,
        tenant_id,
        conversation_id: first.conversation_id,
        run_id: next_id,
        policy_ref: &policy,
        route: openai_responses_route(),
        context_policy: None,
        device_tools: false,
        parallel_history_tools: false,
    })
    .await;
    let wire = WireName::new("read_attachment").expect("wire");
    sqlx::query(
        "INSERT INTO runtime.loop_checkpoints (
            run_id, tenant_id, attempt_id, phase, iteration, updated_at_ms,
            conversation_id, remaining_tool_call_ids, completed_tool_calls, total_tokens, checkpoint_version
        ) VALUES ($1, $2, $3, 1, 0, $4, $5, '{}', 0, 0, 1)",
    )
    .bind(next_id.into_uuid())
    .bind(tenant_id.into_uuid())
    .bind(next.attempt.attempt_id.into_uuid())
    .bind(database_now(&pool).await.unix_millis())
    .bind(next.conversation_id.into_uuid())
    .execute(&pool)
    .await
    .expect("checkpoint");
    let snapshot = RuntimeSnapshot::seal(
        next.runtime_snapshot_id,
        context_snapshot::snapshot_content_with_read_tool(next_id, policy, wire.as_str()),
        database_now(&pool).await,
        &ProtobufSnapshotCodec,
    )
    .expect("snapshot");
    sqlx::query("WITH body AS (INSERT INTO capability.runtime_snapshot_bodies (tenant_id, body_sha256, encoded_snapshot_body, created_at_ms) SELECT tenant_id, $3, $2, created_at_ms FROM capability.runtime_snapshots WHERE runtime_snapshot_id=$1 ON CONFLICT DO NOTHING) UPDATE capability.runtime_snapshots SET content_hash = $3, body_sha256 = $3, encoded_snapshot_envelope = ''::bytea WHERE runtime_snapshot_id=$1")
        .bind(next.runtime_snapshot_id.into_uuid())
        .bind(&snapshot.encoded_content)
        .bind(snapshot.content_hash.into_bytes().to_vec())
        .execute(&pool)
        .await
        .expect("snapshot");

    let source = PostgresToolExecutionMaterialSource::new(
        pool.clone(),
        Arc::new(ProtobufSnapshotCodec),
        Arc::new(ProtobufLedgerPayloadCodec),
    );
    let before = source
        .load(&next.attempt, &wire)
        .await
        .expect("run 2 material");
    assert_eq!(before.authorized_content, vec![kept_screenshot.clone()]);

    // Positive: vision_analyze succeeds on earlier Run's active-branch Tool image.
    assert_eq!(
        vision_probe::analyze_image(
            content.clone(),
            &next.attempt,
            &before,
            kept_screenshot.content_id,
        )
        .await
        .expect("vision_analyze accepts earlier Run's Tool image"),
        vec![kept_screenshot.clone()]
    );

    // Negative 1 & 2: pruned-branch Tool image and unrelated image are refused.
    for denied in [pruned_screenshot.content_id, unrelated_image.content_id] {
        assert_eq!(
            vision_probe::analyze_image(content.clone(), &next.attempt, &before, denied)
                .await
                .expect_err("unauthorized image must be refused"),
            VisionCapabilityError::UnauthorizedContent
        );
    }

    // Negative 3: retracting Run 1 revokes its Tool-produced image on the next load.
    append_domain_events(
        &pool,
        DomainEventAppend {
            tenant_id,
            conversation_id: first.conversation_id,
            run_id: first_id,
            expected_offset: current_ledger_offset(&pool, tenant_id, first.conversation_id).await,
            run_seq_start: 7,
            events: vec![DomainEvent::Conversation(
                ConversationEvent::MessageRetracted {
                    message_id,
                    reason: SafeDisplayText::new("retract run 1").expect("reason"),
                    source_run_id: Some(first_id),
                },
            )],
            participant_id: Some(first.requester_id),
            producer: Producer::RuntimeApi,
            idempotency_key: "tool-img:retract-run-1",
        },
    )
    .await;
    let after = source
        .load(&next.attempt, &wire)
        .await
        .expect("material after retraction");
    assert!(after.authorized_content.is_empty());
    assert_eq!(
        vision_probe::analyze_image(content, &next.attempt, &after, kept_screenshot.content_id)
            .await
            .expect_err("retracted run tool image must be refused"),
        VisionCapabilityError::UnauthorizedContent
    );
}
