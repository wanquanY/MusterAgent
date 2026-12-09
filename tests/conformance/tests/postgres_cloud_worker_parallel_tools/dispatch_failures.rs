use super::*;

struct RejectedDispatch(ErrorCode);
impl CapabilityDispatcher for RejectedDispatch {
    fn execution<'a>(
        &'a self,
        attempt: &'a AttemptContext,
        material: &'a ToolExecutionMaterial,
        durable: &'a DurableToolInvocation,
        invocation: CapabilityInvocation,
        binding: musteragent_runtime_contract::execution_liveness::ExecutionBinding,
    ) -> Result<musteragent_tool_executor::ToolPhysicalExecution<'a>, LoopPortError> {
        // The dispatcher rejects while preparing the physical operation.
        let _ = (attempt, material, durable, invocation, binding);
        Err(port(self.0, false))
    }

    fn invoke<'a>(
        &'a self,
        _attempt: &'a AttemptContext,
        _material: &'a ToolExecutionMaterial,
        _durable: &'a DurableToolInvocation,
        _invocation: CapabilityInvocation,
    ) -> ApplicationFuture<'a, Result<DispatchedCapabilityOutcome, LoopPortError>> {
        Box::pin(async move { Err(port(self.0, false)) })
    }
    fn reconcile<'a>(
        &'a self,
        _attempt: &'a AttemptContext,
        _material: &'a ToolExecutionMaterial,
        _durable: &'a DurableToolInvocation,
        _request: CapabilityReconciliation,
    ) -> ApplicationFuture<'a, Result<DispatchedReconciliationOutcome, LoopPortError>> {
        Box::pin(async move { Err(port(self.0, false)) })
    }
}

#[tokio::test]
async fn dispatch_failure_observation_preserves_root_cause_and_durable_rejections() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("isolated PostgreSQL");
    let pool = postgres.pool().await.expect("pool");
    migrate(&pool).await.expect("migrate");
    let codec = Arc::new(ProtobufLedgerPayloadCodec);
    let content: Arc<dyn ContentStore> = Arc::new(PostgresContentStore::new(
        pool.clone(),
        Arc::new(MemoryBlobs::in_memory()),
        keyring(),
    ));
    let (fixture, attempt) = seed_loop(&pool, &content).await;
    install_loop_context(&pool, content.clone(), fixture).await;
    let journal = Arc::new(
        PostgresFencedToolInvocationJournal::new(
            pool.clone(),
            codec.clone(),
            codec.clone(),
            keyring(),
        )
        .with_execution_liveness(
            Arc::new(musteragent_wire::ProtobufSnapshotCodec),
            live_runtime::clock(),
        ),
    );
    for code in [
        ErrorCode::InternalInvariantViolated,
        ErrorCode::DependencyUnavailable,
    ] {
        let executor = DurableToolExecutor::new(
            production_tool_material_source(&pool, codec.clone()),
            journal.clone(),
            content.clone(),
            Arc::new(RejectedDispatch(code)),
            Arc::new(FixedClock(database_now(&pool).await)),
            Arc::new(FixedTrace),
        )
        .with_execution_supervision(live_runtime::supervision(&pool));
        let outcome = executor
            .execute(&attempt, planned_call(code.as_str()))
            .await;
        if code == ErrorCode::InternalInvariantViolated {
            assert!(
                matches!(&outcome, Err(error) if error.code == code),
                "journal observation must not mask the original invariant failure: {outcome:?}"
            );
        } else {
            assert!(
                outcome.is_ok(),
                "read-only dependency rejection becomes model feedback: {outcome:?}"
            );
        }
        let status: i16 = sqlx::query_scalar(
            "SELECT status FROM tool.tool_invocations WHERE run_id=$1 AND tool_call_id=$2",
        )
        .bind(fixture.run_id.into_uuid())
        .bind(code.as_str())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            status,
            if code == ErrorCode::InternalInvariantViolated {
                3
            } else {
                5
            }
        );
    }
    pool.close().await;
}

struct CountingDispatch(Arc<AtomicUsize>);
impl CapabilityDispatcher for CountingDispatch {
    fn execution<'a>(
        &'a self,
        _attempt: &'a AttemptContext,
        _material: &'a ToolExecutionMaterial,
        _durable: &'a DurableToolInvocation,
        _invocation: CapabilityInvocation,
        _binding: musteragent_runtime_contract::execution_liveness::ExecutionBinding,
    ) -> Result<musteragent_tool_executor::ToolPhysicalExecution<'a>, LoopPortError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(port(ErrorCode::InternalInvariantViolated, false))
    }

    fn invoke<'a>(
        &'a self,
        _attempt: &'a AttemptContext,
        _material: &'a ToolExecutionMaterial,
        _durable: &'a DurableToolInvocation,
        _invocation: CapabilityInvocation,
    ) -> ApplicationFuture<'a, Result<DispatchedCapabilityOutcome, LoopPortError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(port(ErrorCode::InternalInvariantViolated, false)) })
    }

    fn reconcile<'a>(
        &'a self,
        _attempt: &'a AttemptContext,
        _material: &'a ToolExecutionMaterial,
        _durable: &'a DurableToolInvocation,
        _request: CapabilityReconciliation,
    ) -> ApplicationFuture<'a, Result<DispatchedReconciliationOutcome, LoopPortError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(port(ErrorCode::InternalInvariantViolated, false)) })
    }
}

#[tokio::test]
async fn historical_snapshot_goal_tool_returns_goal_retired_without_dispatch() {
    use musteragent_runtime_snapshot::SnapshotCodec as _;

    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("isolated PostgreSQL");
    let pool = postgres.pool().await.expect("pool");
    migrate(&pool).await.expect("migrate");
    let codec = Arc::new(ProtobufLedgerPayloadCodec);
    let content: Arc<dyn ContentStore> = Arc::new(PostgresContentStore::new(
        pool.clone(),
        Arc::new(MemoryBlobs::in_memory()),
        keyring(),
    ));
    let (fixture, attempt) = seed_loop(&pool, &content).await;
    install_loop_context(&pool, content.clone(), fixture).await;

    // Rewrite the sealed Snapshot in-place to simulate a historical pre-retirement
    // Snapshot that still discloses a `goal.*` Tool (`goal.list@1`).
    let bytes =
        musteragent_postgres::runtime_snapshot_store::test_support::encoded_snapshot_by_runtime_snapshot_id(
            &pool,
            fixture.runtime_snapshot_id.into_uuid(),
        )
        .await
        .expect("load sealed snapshot bytes");
    let mut historical = musteragent_wire::ProtobufSnapshotCodec
        .decode_content(&bytes)
        .expect("decode snapshot");
    let retired_cap_key = VersionedKey::new("goal.list@1").expect("retired goal capability");
    let retired_tool_key = ToolKey::from_versioned_key(retired_cap_key.clone());
    let retired_provider = CapabilityProviderId::generate();
    let retired_scope = BTreeSet::from([DottedKey::new("goal.read").expect("retired scope")]);
    historical.capabilities.push(CapabilityGrantSnapshot {
        key: CapabilityKey::from_versioned_key(retired_cap_key.clone()),
        provider_id: retired_provider,
        location: CapabilityLocation::Cloud,
        effect: Effect::Read,
        allowed_scopes: retired_scope.clone(),
        policy_decision: Decision::Allow,
    });
    historical.capabilities.sort_by(|a, b| a.key.cmp(&b.key));
    let mut retired_tool = historical.tools[0].clone();
    retired_tool.manifest.key = retired_tool_key.clone();
    retired_tool.manifest.wire_name = WireName::new("goal_list").expect("wire name");
    retired_tool.manifest.capability_key = retired_cap_key;
    retired_tool.manifest.capability_provider_id = retired_provider;
    retired_tool.manifest.required_scopes = retired_scope;
    historical.tools.push(retired_tool);
    historical
        .tools
        .sort_by(|a, b| a.manifest.key.cmp(&b.manifest.key));
    if let Some(discovery) = &mut historical.discovery {
        discovery
            .initial_exposed_tool_keys
            .push(retired_tool_key.clone());
        discovery.authorized_tool_catalog_hash =
            musteragent_runtime_snapshot::authorized_tool_catalog(
                &historical.tools,
                &historical.capabilities,
            )
            .expect("historical authorized catalog")
            .catalog_hash();
    }
    historical
        .validate_sealed()
        .expect("historical snapshot validates as sealed");
    let encoded = musteragent_wire::ProtobufSnapshotCodec
        .encode_content(&historical)
        .expect("encode historical snapshot");
    let hash = Sha256::digest(&encoded);
    sqlx::query(
        "WITH body AS (
             INSERT INTO capability.runtime_snapshot_bodies (tenant_id, body_sha256, encoded_snapshot_body, created_at_ms)
             SELECT tenant_id, $3, $2, created_at_ms
             FROM capability.runtime_snapshots
             WHERE runtime_snapshot_id = $1
             ON CONFLICT DO NOTHING
         )
         UPDATE capability.runtime_snapshots
         SET content_hash = $3, body_sha256 = $3, encoded_snapshot_envelope = ''::bytea
         WHERE runtime_snapshot_id = $1",
    )
    .bind(fixture.runtime_snapshot_id.into_uuid())
    .bind(&encoded)
    .bind(hash.into_bytes().as_slice())
    .execute(&pool)
    .await
    .expect("persist historical snapshot");

    let dispatches = Arc::new(AtomicUsize::new(0));
    let journal = Arc::new(
        PostgresFencedToolInvocationJournal::new(
            pool.clone(),
            codec.clone(),
            codec.clone(),
            keyring(),
        )
        .with_execution_liveness(
            Arc::new(musteragent_wire::ProtobufSnapshotCodec),
            live_runtime::clock(),
        ),
    );
    let executor = DurableToolExecutor::new(
        production_tool_material_source(&pool, codec.clone()),
        journal,
        content,
        Arc::new(CountingDispatch(dispatches.clone())),
        Arc::new(FixedClock(database_now(&pool).await)),
        Arc::new(FixedTrace),
    )
    .with_execution_supervision(live_runtime::supervision(&pool));

    let call = PlannedToolCall {
        argument_diagnostic: None,
        call_id: ToolCallId::new("retired_goal_call_1").expect("call id"),
        name: WireName::new("goal_list").expect("wire name"),
        arguments: JsonValue::Object(BTreeMap::new()),
        provider_replay: None,
        planning_failure: None,
    };
    let outcome = executor
        .execute(&attempt, call.clone())
        .await
        .expect("retired goal rejection returns model feedback");
    let ToolExecutionOutcome::Completed {
        message,
        terminal:
            musteragent_loop::DurableToolCompletion::Failed {
                code: ErrorCode::CapabilityUnavailable,
            },
    } = outcome
    else {
        panic!("expected CapabilityUnavailable failure outcome, got {outcome:?}");
    };
    let CanonicalContentPart::Text(text) = &message.content[0] else {
        panic!("expected text tool feedback");
    };
    let feedback: serde_json::Value =
        serde_json::from_str(text.as_str()).expect("feedback JSON");
    assert_eq!(feedback["ok"], false);
    assert!(
        text.as_str().contains("goal_retired"),
        "expected goal_retired safe_message, got: {feedback}"
    );
    assert_eq!(
        dispatches.load(Ordering::SeqCst),
        0,
        "retired Goal tool must never enter physical capability dispatch"
    );
    let row: (i16, Option<i64>, Option<uuid::Uuid>) = sqlx::query_as(
        "SELECT status, started_at_ms, execution_attempt_id
         FROM tool.tool_invocations
         WHERE run_id = $1 AND tool_call_id = 'retired_goal_call_1'",
    )
    .bind(fixture.run_id.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("tool_invocations row");
    assert_eq!(row, (5, None, None));

    // Replaying the same tool call returns the identical committed failure
    // receipt without dispatching or re-writing.
    let replay = executor
        .execute(&attempt, call)
        .await
        .expect("retired goal replay");
    let ToolExecutionOutcome::Completed {
        message: replay_message,
        terminal:
            musteragent_loop::DurableToolCompletion::Failed {
                code: ErrorCode::CapabilityUnavailable,
            },
    } = replay
    else {
        panic!("unexpected replay outcome: {replay:?}");
    };
    assert_eq!(replay_message, message);
    assert_eq!(dispatches.load(Ordering::SeqCst), 0);
    pool.close().await;
}
