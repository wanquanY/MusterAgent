//! Conformance: HTTP 413 (`request_too_large`) recovery through the existing
//! context-capacity chain on PostgreSQL.
//!
//! Covers:
//! 1. First call returns 413 -> durable `ContextCapacityCause::RequestBodyTooLarge`
//!    and `rejected_encoded_body_bytes` reach the planner (`effective_max_body_bytes`
//!    is `min(route_limit, rejected * 0.7)`), Run retries and succeeds.
//! 2. A second 413 (consecutive, or after a completed call) retries again with
//!    a target of 70% of the smaller rejected body, and the Run completes.
//! 3. Capacity cause survives a transient compaction 503.
//! 4. Media-heavy 413 is resolved by MediaBudget shrinking wire bytes below 70%
//!    without running text compaction.

use super::*;
use musteragent_cloud_worker::RuntimeModelContentResolver;
use musteragent_context::{
    ContextCapacityCause, ContextMaterial, ContextMaterialSource, DurableContextPlanner,
    effective_max_body_bytes,
};
use musteragent_ledger::DomainEvent;
use musteragent_model::{MAX_REQUEST_BODY_BYTES_PARAMETER, ModelParameter};
use musteragent_model_providers::ProviderEncodedRequestSizer;
use musteragent_postgres::{
    PostgresContextCompactionSlotStore, PostgresContextMaterialSource, PostgresContextPlanStore,
    PostgresFencedExecutionLivenessJournal,
};
use musteragent_runtime_model::{ProviderError, ProviderErrorCode, ProviderErrorKind};
use musteragent_runtime_snapshot::{CONTEXT_COMPACTION_POLICY_V8, ContextCompactionPolicyV8Spec};
use musteragent_wire::{CanonicalJsonContextCodec, ProtobufSnapshotCodec};

struct SpyMaterialSource {
    inner: Arc<dyn ContextMaterialSource>,
    observed: Arc<Mutex<Vec<ContextMaterial>>>,
}

struct BodyLimitExecutionPolicy {
    now: UtcTimestamp,
    policy_ref: VersionedKey,
}

impl ExecutionPolicySource for BodyLimitExecutionPolicy {
    fn load(
        &self,
        _attempt: &AttemptContext,
    ) -> ApplicationFuture<'_, Result<PinnedRunExecutionPolicy, LoopPortError>> {
        let mut snapshot = RunExecutionPolicySnapshot::production_defaults();
        snapshot.max_model_events_per_commit = NonZeroUsize::new(2).expect("non-zero");
        let now = self.now;
        Box::pin(async move {
            Ok(PinnedRunExecutionPolicy {
                snapshot,
                admitted_at: now,
                model_route_count: NonZeroU32::MIN,
                sealed_snapshot: None,
            })
        })
    }

    fn context_compaction_policy_ref(
        &self,
        _attempt: &AttemptContext,
    ) -> ApplicationFuture<'_, Result<Option<VersionedKey>, LoopPortError>> {
        let policy_ref = self.policy_ref.clone();
        Box::pin(async move { Ok(Some(policy_ref)) })
    }
}

impl ContextMaterialSource for SpyMaterialSource {
    fn load(
        &self,
        input: &ContextPlanInput,
    ) -> ApplicationFuture<'_, Result<ContextMaterial, ContextPlanError>> {
        let inner = self.inner.clone();
        let observed = self.observed.clone();
        let input = input.clone();
        Box::pin(async move {
            let material = inner.load(&input).await?;
            observed
                .lock()
                .expect("observed material lock")
                .push(material.clone());
            Ok(material)
        })
    }
}

struct BodyLimitProvider {
    first_failure_code: ProviderErrorCode,
    fail_second_attempt: bool,
    fail_first_compaction_503: bool,
    second_413_after_tool_step: bool,
    primary_calls: AtomicUsize,
    compressions: AtomicUsize,
    observed_effective_limits: Arc<Mutex<Vec<Option<u64>>>>,
}

impl ModelProvider for BodyLimitProvider {
    fn stream(&self, request: CanonicalModelRequest) -> ModelEventStream<'_> {
        if request.route.route_ref.as_str() == "cloud.aux-compression@1" {
            let compaction_attempt = self.compressions.fetch_add(1, Ordering::SeqCst);
            if self.fail_first_compaction_503 && compaction_attempt == 0 {
                return Box::pin(tokio_stream::iter(vec![Err(ProviderError {
                    kind: ProviderErrorKind::Server,
                    safe_code: ProviderErrorCode::ProviderServer,
                    retryable: true,
                    retry_after_ms: None,
                    diagnostic_ref: None,
                    encoded_body_bytes: None,
                })]));
            }
            let mut events =
                final_no_usage_events_for(&ModelKey::new("compression-model").expect("model key"));
            events.insert(
                events.len() - 1,
                ModelStreamEvent::Usage(ModelUsage {
                    input_tokens_uncached: 5,
                    output_tokens: 2,
                    total_tokens: Some(7),
                    ..Default::default()
                }),
            );
            for event in &mut events {
                if let ModelStreamEvent::TextDelta { delta, .. } = event {
                    *delta = ModelText::new(
                        "## Goal\nFinish the task after 413 body-size recovery.\n\n\
                         ## Constraints & Preferences\n- Preserve tool results.\n\n\
                         ## Progress\n### Done\n- [x] Earlier tool operations completed.\n\n\
                         ### In Progress\n- [ ] Produce the answer.\n\n\
                         ### Blocked\n- (none)\n\n\
                         ## Key Decisions\n- **Recovery**: Compact history after HTTP 413.\n\n\
                         ## Next Steps\n1. Answer the user.\n\n\
                         ## Critical Context\n- The completed tools returned success.",
                    )
                    .expect("summary text");
                }
            }
            return Box::pin(tokio_stream::iter(events.into_iter().map(Ok)));
        }
        let n = self.primary_calls.fetch_add(1, Ordering::SeqCst);
        self.observed_effective_limits
            .lock()
            .expect("effective limits lock")
            .push(request.effective_max_body_bytes);
        let model = ModelKey::new("gpt-context-test").expect("model key");
        if n < 3 {
            let mut events = tool_completion_events(&model);
            let id = ToolCallId::new(format!("body-history-{n}")).expect("tool call id");
            for event in &mut events {
                match event {
                    ModelStreamEvent::ToolCallStarted { call_id, .. } => *call_id = id.clone(),
                    ModelStreamEvent::ToolCallArgumentsDelta { call_id, delta, .. } => {
                        *call_id = id.clone();
                        *delta =
                            serde_json::json!({"notes": "historical body context ".repeat(2_000)})
                                .to_string();
                    }
                    ModelStreamEvent::ToolCallCompleted {
                        call_id, arguments, ..
                    } => {
                        *call_id = id.clone();
                        *arguments = JsonValue::Object(BTreeMap::from([(
                            "notes".into(),
                            JsonValue::String("historical body context ".repeat(2_000)),
                        )]));
                    }
                    _ => {}
                }
            }
            events.retain(|event| !matches!(event, ModelStreamEvent::Usage(_)));
            return Box::pin(tokio_stream::iter(events.into_iter().map(Ok)));
        }
        if n == 3 {
            return Box::pin(tokio_stream::iter(vec![Err(ProviderError {
                kind: ProviderErrorKind::InvalidRequest,
                safe_code: self.first_failure_code,
                retryable: false,
                retry_after_ms: None,
                diagnostic_ref: None,
                encoded_body_bytes: Some(18_000_000),
            })]));
        }
        if self.second_413_after_tool_step {
            if n == 4 {
                let mut events = tool_completion_events(&model);
                let id = ToolCallId::new("post-413-tool").expect("tool call id");
                for event in &mut events {
                    match event {
                        ModelStreamEvent::ToolCallStarted { call_id, .. }
                        | ModelStreamEvent::ToolCallArgumentsDelta { call_id, .. }
                        | ModelStreamEvent::ToolCallCompleted { call_id, .. } => {
                            *call_id = id.clone()
                        }
                        _ => {}
                    }
                }
                events.retain(|event| !matches!(event, ModelStreamEvent::Usage(_)));
                return Box::pin(tokio_stream::iter(events.into_iter().map(Ok)));
            }
            if n == 5 {
                return Box::pin(tokio_stream::iter(vec![Err(ProviderError {
                    kind: ProviderErrorKind::InvalidRequest,
                    safe_code: ProviderErrorCode::RequestTooLarge,
                    retryable: false,
                    retry_after_ms: None,
                    diagnostic_ref: None,
                    encoded_body_bytes: Some(12_000_000),
                })]));
            }
        }
        if self.fail_second_attempt && n == 4 {
            return Box::pin(tokio_stream::iter(vec![Err(ProviderError {
                kind: ProviderErrorKind::InvalidRequest,
                safe_code: ProviderErrorCode::RequestTooLarge,
                retryable: false,
                retry_after_ms: None,
                diagnostic_ref: None,
                encoded_body_bytes: Some(12_000_000),
            })]));
        }
        let success = if self.second_413_after_tool_step {
            6
        } else if self.fail_second_attempt {
            5
        } else {
            4
        };
        assert_eq!(
            n, success,
            "each 413 is followed by exactly one smaller retry"
        );
        Box::pin(tokio_stream::iter(
            final_no_usage_events_for(&model).into_iter().map(Ok),
        ))
    }
}

async fn run_postgres_413_scenario(
    first_failure_code: ProviderErrorCode,
    fail_second_attempt: bool,
    fail_first_compaction_503: bool,
    second_413_after_tool_step: bool,
) {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
        .with_test_writer()
        .try_init();
    let pg = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = pg.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");
    let blobs: Arc<dyn BlobStore> = Arc::new(MemoryBlobs::in_memory());
    let content_store = Arc::new(PostgresContentStore::new(
        pool.clone(),
        blobs.clone(),
        keyring(),
    ));
    let content: Arc<dyn ContentStore> = content_store.clone();
    let input = b"Use the tools, then finish the task after 413 recovery.";
    let (fixture, first) =
        running_loop::seed_running_loop_with_input(&pool, content.as_ref(), input).await;
    let mut controlled = context_snapshot::snapshot_content_with_read_tool(
        fixture.run_id,
        musteragent_conformance::fixtures::agent::fixture_runtime_policy_content_ref()
            .expect("policy ref"),
        "exact_recovery_tool",
    );
    controlled.model.route.context_window =
        std::num::NonZeroU64::new(32_768).expect("context window");
    controlled.model.route.max_output_tokens =
        std::num::NonZeroU64::new(4_096).expect("max output");
    let route_limit: u64 = 20 * 1024 * 1024;
    controlled.model.route.parameters.insert(
        DottedKey::new(MAX_REQUEST_BODY_BYTES_PARAMETER).expect("body param"),
        ModelParameter::Int(route_limit as i64),
    );
    let mut snapshot =
        runtime_fixture::upgrade_snapshot(content.clone(), fixture, controlled).await;
    let mut compression = snapshot.model.route.clone();
    compression.route_ref =
        VersionedKey::new("cloud.aux-compression@1").expect("compression route");
    compression.resolved_model_key = "compression-model".into();
    compression.capabilities.clear();
    compression.parameters.clear();
    compression.fallback_route_refs.clear();
    compression.provider_state_policy = musteragent_model::ProviderStatePolicy::Stateless;
    snapshot
        .auxiliary_models
        .push(musteragent_runtime_snapshot::PinnedAuxiliaryModelRoute {
            role: musteragent_model::AuxiliaryModelRole::Compression,
            model: musteragent_runtime_snapshot::PinnedModelRoute {
                route: compression,
                credential_grant_ref: snapshot.model.credential_grant_ref.clone(),
            },
        });
    snapshot.execution_policy = RunExecutionPolicySnapshot::production_defaults();
    let budgets = ContextCompactionPolicyV8Spec::resolve(&snapshot.model.route).expect("v8 spec");
    snapshot.context_policy.compaction_policy_ref =
        VersionedKey::new(CONTEXT_COMPACTION_POLICY_V8).expect("v8 policy");
    snapshot.context_policy.resolved_v2 = Some(budgets);
    snapshot.context_policy.max_input_tokens = budgets.hard_input_budget;
    snapshot.context_policy.compaction_trigger_tokens = budgets.trigger_budget;
    snapshot.context_policy.reserved_output_tokens = budgets.reserved_output_budget;
    let pinned_route = snapshot.model.route.clone();

    let observed_effective_limits = Arc::new(Mutex::new(Vec::<Option<u64>>::new()));
    let provider = Arc::new(BodyLimitProvider {
        first_failure_code,
        fail_second_attempt,
        fail_first_compaction_503,
        second_413_after_tool_step,
        primary_calls: AtomicUsize::new(0),
        compressions: AtomicUsize::new(0),
        observed_effective_limits: observed_effective_limits.clone(),
    });
    let model: Arc<dyn ModelProvider> =
        Arc::new(runtime_fixture::OwnedScriptedModel(provider.clone()));
    let owner = runtime_fixture::journal(&pool, content.clone(), running_loop::recovery_keyring());
    let supervision = runtime_fixture::supervision(&owner);
    let codec = Arc::new(ProtobufLedgerPayloadCodec);
    let liveness = Arc::new(PostgresFencedExecutionLivenessJournal::new(
        pool.clone(),
        Arc::new(ProtobufSnapshotCodec),
        codec.clone(),
        codec.clone(),
        runtime_fixture::clock(),
    ));
    let compactor = Arc::new(
        musteragent_cloud_worker::PersistedContextCompactor::new(
            model.clone(),
            PostgresContextCompactionSlotStore::new(pool.clone(), keyring())
                .with_execution_liveness(liveness),
            content.clone(),
            Arc::new(ProtobufMeteringPublicationEncoder),
            Arc::new(FixedClock(database_now(&pool).await)),
        )
        .with_execution_supervision(supervision.clone()),
    );
    let _ = production_context::install_production_context_with_compactor(
        &pool,
        content.clone(),
        fixture,
        codec.clone(),
        snapshot,
        input,
        compactor.clone(),
    )
    .await;
    let observed_materials = Arc::new(Mutex::new(Vec::<ContextMaterial>::new()));
    let spy_source: Arc<dyn ContextMaterialSource> = Arc::new(SpyMaterialSource {
        inner: Arc::new(PostgresContextMaterialSource::new(
            pool.clone(),
            content.clone(),
            Arc::new(ProtobufSnapshotCodec),
            codec.clone(),
        )),
        observed: observed_materials.clone(),
    });
    let planner: Arc<dyn ContextPlanner> = Arc::new(DurableContextPlanner::new(
        spy_source,
        content.clone(),
        Arc::new(PostgresContextPlanStore::new(pool.clone(), codec.clone())),
        Arc::new(CanonicalJsonContextCodec),
        compactor,
        Arc::new(ProviderEncodedRequestSizer::new(Arc::new(
            RuntimeModelContentResolver::new(content.clone()),
        ))),
    ));
    let tools = runtime_fixture::recording_tools(&pool, blobs).await;
    let now = database_now(&pool).await;
    let runtime = || {
        DurableAgentLoop::new(
            Arc::new(FixedClock(now)),
            Arc::new(DefaultLoopPolicy::new(
                Arc::new(BodyLimitExecutionPolicy {
                    now,
                    policy_ref: VersionedKey::new(CONTEXT_COMPACTION_POLICY_V8).expect("v8 policy"),
                }),
                planner.clone(),
                tools.clone(),
                Arc::new(EmptyControls),
            )),
            model.clone(),
            Arc::new(runtime_fixture::journal(
                &pool,
                content.clone(),
                running_loop::recovery_keyring(),
            )),
        )
        .with_execution_supervision(supervision.clone())
    };

    let exit_1 = runtime()
        .execute(
            first.clone(),
            attempt_telemetry(fixture, &first),
            InvocationSupervisor::new(),
        )
        .await;
    let expected_code = match first_failure_code {
        ProviderErrorCode::RequestTooLarge => ErrorCode::RequestTooLarge,
        ProviderErrorCode::ContextWindowExceeded => ErrorCode::ModelContextExceeded,
        other => panic!("unexpected test code {other:?}"),
    };
    let expected_cause = match first_failure_code {
        ProviderErrorCode::RequestTooLarge => ContextCapacityCause::RequestBodyTooLarge,
        ProviderErrorCode::ContextWindowExceeded => ContextCapacityCause::ContextWindowExceeded,
        other => panic!("unexpected test code {other:?}"),
    };
    assert!(
        matches!(
            exit_1,
            AgentLoopExit::Failed {
                code,
                retryable: true,
                failure_commit_error: None,
                ..
            } if code == expected_code
        ),
        "expected retryable {expected_code:?} on first capacity failure, got {exit_1:?}"
    );
    assert_eq!(provider.primary_calls.load(Ordering::SeqCst), 4);

    let claim_next = || async {
        sqlx::query("UPDATE runtime.runs SET not_before_ms = 0 WHERE run_id = $1")
            .bind(fixture.run_id.into_uuid())
            .execute(&pool)
            .await
            .expect("clear run backoff");
        let scheduler =
            PostgresDispatchStore::new(pool.clone(), Arc::new(ProtobufSchedulerEventEncoder));
        let ClaimOutcome::Claimed(claimed) = scheduler
            .claim_one(
                &WorkerId::new("recovery-413").expect("worker id"),
                Duration::from_secs(120),
            )
            .await
            .expect("claim next attempt")
        else {
            panic!("expected retry Attempt to be claimable");
        };
        AttemptContext {
            attempt_id: claimed.fence.attempt_id,
            run_id: claimed.fence.run_id,
            attempt_number: claimed.fence.attempt_number,
            worker_id: claimed.fence.worker_id,
            lease_id: claimed.fence.lease_id,
            fencing_token: claimed.fence.fencing_token,
            lease_expires_at: claimed.lease_expires_at,
        }
    };

    let second = claim_next().await;
    let exit_2 = runtime()
        .execute(
            second.clone(),
            attempt_telemetry(fixture, &second),
            InvocationSupervisor::new(),
        )
        .await;

    let final_exit = if fail_first_compaction_503 {
        assert!(
            matches!(
                exit_2,
                AgentLoopExit::Failed {
                    retryable: true,
                    failure_commit_error: None,
                    ..
                }
            ),
            "transient compaction 503 on Attempt 2 must schedule a retry, got {exit_2:?}"
        );
        assert_eq!(
            provider.primary_calls.load(Ordering::SeqCst),
            4,
            "Attempt 2 must not resend oversized request when compaction fails with 503"
        );
        sqlx::query(
            "UPDATE runtime.model_invocations SET retry_not_before_ms = 0
             WHERE run_id = $1 AND retry_not_before_ms IS NOT NULL",
        )
        .bind(fixture.run_id.into_uuid())
        .execute(&pool)
        .await
        .expect("clear invocation backoff");
        let third = claim_next().await;
        runtime()
            .execute(
                third.clone(),
                attempt_telemetry(fixture, &third),
                InvocationSupervisor::new(),
            )
            .await
    } else {
        exit_2
    };

    let all_materials = observed_materials
        .lock()
        .expect("observed material lock")
        .clone();
    if second_413_after_tool_step {
        let post_tool_material = all_materials
            .last()
            .expect("planner should have loaded material for post-tool step");
        assert!(
            !post_tool_material.context_capacity_exceeded,
            "post-tool step is not an active capacity recovery"
        );
        assert_eq!(post_tool_material.context_capacity_cause, None);
        assert_eq!(
            post_tool_material.run_request_too_large_rejected_bytes,
            Some(18_000_000)
        );
        assert_eq!(
            effective_max_body_bytes(&pinned_route, post_tool_material),
            12_600_000
        );
        let limits = observed_effective_limits
            .lock()
            .expect("effective limits lock")
            .clone();
        assert_eq!(
            limits,
            vec![
                Some(route_limit),
                Some(route_limit),
                Some(route_limit),
                Some(route_limit),
                Some(12_600_000),
                Some(12_600_000),
            ],
            "learned 413 limit must stay on every later request in the Run"
        );
        let persisted_limits: Vec<Option<i64>> = sqlx::query_scalar(
            "SELECT effective_max_body_bytes
             FROM runtime.context_plans
             WHERE run_id = $1
             ORDER BY committed_sequence ASC",
        )
        .bind(fixture.run_id.into_uuid())
        .fetch_all(&pool)
        .await
        .expect("query persisted effective_max_body_bytes");
        assert_eq!(
            persisted_limits,
            vec![
                Some(route_limit as i64),
                Some(route_limit as i64),
                Some(route_limit as i64),
                Some(route_limit as i64),
                Some(12_600_000),
                Some(12_600_000),
            ],
            "runtime.context_plans.effective_max_body_bytes must persist Run-scoped limit"
        );
        assert_eq!(provider.primary_calls.load(Ordering::SeqCst), 6);
        assert_eq!(provider.compressions.load(Ordering::SeqCst), 1);
    } else {
        let recovery_material = all_materials
            .last()
            .cloned()
            .expect("planner should have loaded material on recovery Attempt");
        assert!(recovery_material.context_capacity_exceeded);
        assert_eq!(
            recovery_material.context_capacity_cause,
            Some(expected_cause)
        );
        assert_eq!(
            recovery_material.rejected_encoded_body_bytes,
            Some(18_000_000)
        );
        if expected_cause == ContextCapacityCause::RequestBodyTooLarge {
            assert_eq!(
                effective_max_body_bytes(&pinned_route, &recovery_material),
                12_600_000,
                "effective_max_body_bytes must be min(20 MiB, 18_000_000 * 0.7)"
            );
        }
        assert_eq!(
            provider.primary_calls.load(Ordering::SeqCst),
            5,
            "final_exit={final_exit:?}, compressions={}",
            provider.compressions.load(Ordering::SeqCst)
        );
        assert_eq!(
            provider.compressions.load(Ordering::SeqCst),
            if fail_first_compaction_503 { 2 } else { 1 }
        );
    }

    if fail_second_attempt || second_413_after_tool_step {
        assert!(
            matches!(
                final_exit,
                AgentLoopExit::Failed {
                    code: ErrorCode::RequestTooLarge,
                    retryable: true,
                    failure_commit_error: None,
                    ..
                }
            ),
            "a second 413 retries with a smaller target, got {final_exit:?}"
        );
        let calls_before = provider.primary_calls.load(Ordering::SeqCst);
        let materials_before = observed_materials
            .lock()
            .expect("observed material lock")
            .len();
        let next = claim_next().await;
        let exit_next = runtime()
            .execute(
                next.clone(),
                attempt_telemetry(fixture, &next),
                InvocationSupervisor::new(),
            )
            .await;
        assert!(
            matches!(exit_next, AgentLoopExit::Completed { .. }),
            "the Run completes once the request fits, got {exit_next:?}"
        );
        assert_eq!(
            provider.primary_calls.load(Ordering::SeqCst),
            calls_before + 1
        );
        let retry_material = observed_materials.lock().expect("observed material lock")
            [materials_before..]
            .last()
            .cloned()
            .expect("material of the smaller retry");
        assert_eq!(
            effective_max_body_bytes(&pinned_route, &retry_material),
            8_400_000,
            "the retry uses 70% of the smaller (12 MB) rejected body"
        );
    } else {
        assert!(
            matches!(final_exit, AgentLoopExit::Completed { .. }),
            "expected Run to succeed after capacity recovery, got {final_exit:?}"
        );
    }
    pool.close().await;
}

#[tokio::test]
async fn postgres_413_recovers_once_and_delivers_limit_to_planner() {
    run_postgres_413_scenario(ProviderErrorCode::RequestTooLarge, false, false, false).await;
}

#[tokio::test]
async fn postgres_two_consecutive_413s_retry_with_a_smaller_target_and_complete() {
    run_postgres_413_scenario(ProviderErrorCode::RequestTooLarge, true, false, false).await;
}

#[tokio::test]
async fn postgres_413_capacity_cause_survives_transient_compaction_503() {
    run_postgres_413_scenario(ProviderErrorCode::RequestTooLarge, false, true, false).await;
}

#[tokio::test]
async fn postgres_context_overflow_capacity_cause_survives_transient_compaction_503() {
    run_postgres_413_scenario(ProviderErrorCode::ContextWindowExceeded, false, true, false).await;
}

#[tokio::test]
async fn postgres_413_limit_persists_across_tool_step_and_second_413_after_completion_retries() {
    run_postgres_413_scenario(ProviderErrorCode::RequestTooLarge, false, false, true).await;
}

#[tokio::test]
async fn postgres_media_413_shrinks_next_plan_below_70_percent_and_completes_run() {
    use musteragent_conversation::{ConversationEvent, MessageRole};
    use musteragent_event_envelope::{LedgerRecordKind, Producer};
    use musteragent_ledger::{AppendRequest, LedgerPayload, ProposedRecord};
    use musteragent_postgres::PostgresLedgerStore;
    use musteragent_runtime_contract::{AttachmentRef, DisplayText};
    use musteragent_runtime_model::EncodedRequestSizer;
    use musteragent_testkit::deterministic_jpeg_bytes;

    struct Media413Provider {
        sizer: Arc<dyn EncodedRequestSizer>,
        calls: AtomicUsize,
        observed_wire_bytes: Arc<Mutex<Vec<u64>>>,
    }

    impl ModelProvider for Media413Provider {
        fn stream(&self, request: CanonicalModelRequest) -> ModelEventStream<'_> {
            assert_ne!(
                request.route.route_ref.as_str(),
                "cloud.aux-compression@1",
                "media-heavy 413 must be solved by MediaBudget without text compaction"
            );
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            let sizer = self.sizer.clone();
            let observed = self.observed_wire_bytes.clone();
            let (tx, rx) = tokio::sync::mpsc::channel(16);
            tokio::spawn(async move {
                let wire_bytes = sizer
                    .encoded_body_bytes(&request)
                    .await
                    .expect("size wire body");
                observed
                    .lock()
                    .expect("observed wire bytes lock")
                    .push(wire_bytes);
                if call == 0 {
                    let _ = tx
                        .send(Err(ProviderError {
                            kind: ProviderErrorKind::InvalidRequest,
                            safe_code: ProviderErrorCode::RequestTooLarge,
                            retryable: false,
                            retry_after_ms: None,
                            diagnostic_ref: None,
                            encoded_body_bytes: Some(wire_bytes),
                        }))
                        .await;
                    return;
                }
                let model = ModelKey::new("gpt-context-test").expect("model key");
                for event in final_no_usage_events_for(&model) {
                    let _ = tx.send(Ok(event)).await;
                }
            });
            Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx))
        }
    }

    let pg = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = pg.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");
    let blobs: Arc<dyn BlobStore> = Arc::new(MemoryBlobs::in_memory());
    let content_store = Arc::new(PostgresContentStore::new(
        pool.clone(),
        blobs.clone(),
        keyring(),
    ));
    let content: Arc<dyn ContentStore> = content_store.clone();
    let input = b"Inspect all six attached images.";
    let (fixture, first) =
        running_loop::seed_running_loop_with_input(&pool, content.as_ref(), input).await;

    let mut controlled = context_snapshot::snapshot_content_with_read_tool(
        fixture.run_id,
        musteragent_conformance::fixtures::agent::fixture_runtime_policy_content_ref()
            .expect("policy ref"),
        "exact_recovery_tool",
    );
    controlled.model.route.context_window =
        std::num::NonZeroU64::new(128_000).expect("context window");
    controlled.model.route.max_output_tokens =
        std::num::NonZeroU64::new(4_096).expect("max output");
    controlled
        .model
        .route
        .capabilities
        .insert(DottedKey::new("vision").expect("vision cap"));
    controlled.model.route.parameters.insert(
        DottedKey::new(MAX_REQUEST_BODY_BYTES_PARAMETER).expect("body param"),
        ModelParameter::Int(16 * 1024 * 1024),
    );
    controlled.model.route.parameters.insert(
        DottedKey::new("vision.max_images_per_request").expect("max images param"),
        ModelParameter::Int(20),
    );
    controlled.model.route.parameters.insert(
        DottedKey::new("vision.max_bytes_per_image").expect("max image bytes param"),
        ModelParameter::Int(5 * 1024 * 1024),
    );
    controlled.model.route.parameters.insert(
        DottedKey::new("vision.max_total_image_bytes").expect("max total image bytes param"),
        ModelParameter::Int(16 * 1024 * 1024),
    );
    let mut snapshot =
        runtime_fixture::upgrade_snapshot(content.clone(), fixture, controlled).await;
    let mut compression = snapshot.model.route.clone();
    compression.route_ref =
        VersionedKey::new("cloud.aux-compression@1").expect("compression route");
    compression.resolved_model_key = "compression-model".into();
    compression.capabilities.clear();
    compression.parameters.clear();
    compression.fallback_route_refs.clear();
    compression.provider_state_policy = musteragent_model::ProviderStatePolicy::Stateless;
    snapshot
        .auxiliary_models
        .push(musteragent_runtime_snapshot::PinnedAuxiliaryModelRoute {
            role: musteragent_model::AuxiliaryModelRole::Compression,
            model: musteragent_runtime_snapshot::PinnedModelRoute {
                route: compression,
                credential_grant_ref: snapshot.model.credential_grant_ref.clone(),
            },
        });
    snapshot.execution_policy = RunExecutionPolicySnapshot::production_defaults();
    let budgets = ContextCompactionPolicyV8Spec::resolve(&snapshot.model.route).expect("v8 spec");
    snapshot.context_policy.compaction_policy_ref =
        VersionedKey::new(CONTEXT_COMPACTION_POLICY_V8).expect("v8 policy");
    snapshot.context_policy.resolved_v2 = Some(budgets);
    snapshot.context_policy.max_input_tokens = budgets.hard_input_budget;
    snapshot.context_policy.compaction_trigger_tokens = budgets.trigger_budget;
    snapshot.context_policy.reserved_output_tokens = budgets.reserved_output_budget;

    let sizer: Arc<dyn EncodedRequestSizer> = Arc::new(ProviderEncodedRequestSizer::new(Arc::new(
        RuntimeModelContentResolver::new(content.clone()),
    )));
    let observed_wire_bytes = Arc::new(Mutex::new(Vec::<u64>::new()));
    let provider = Arc::new(Media413Provider {
        sizer: sizer.clone(),
        calls: AtomicUsize::new(0),
        observed_wire_bytes: observed_wire_bytes.clone(),
    });
    let model: Arc<dyn ModelProvider> =
        Arc::new(runtime_fixture::OwnedScriptedModel(provider.clone()));
    let owner = runtime_fixture::journal(&pool, content.clone(), running_loop::recovery_keyring());
    let supervision = runtime_fixture::supervision(&owner);
    let codec = Arc::new(ProtobufLedgerPayloadCodec);
    let liveness = Arc::new(PostgresFencedExecutionLivenessJournal::new(
        pool.clone(),
        Arc::new(ProtobufSnapshotCodec),
        codec.clone(),
        codec.clone(),
        runtime_fixture::clock(),
    ));
    let compactor = Arc::new(
        musteragent_cloud_worker::PersistedContextCompactor::new(
            model.clone(),
            PostgresContextCompactionSlotStore::new(pool.clone(), keyring())
                .with_execution_liveness(liveness),
            content.clone(),
            Arc::new(ProtobufMeteringPublicationEncoder),
            Arc::new(FixedClock(database_now(&pool).await)),
        )
        .with_execution_supervision(supervision.clone()),
    );
    let _ = production_context::install_production_context_with_compactor(
        &pool,
        content.clone(),
        fixture,
        codec.clone(),
        snapshot,
        input,
        compactor.clone(),
    )
    .await;

    let now = database_now(&pool).await;
    let mut attachments = Vec::new();
    for i in 0..6_u64 {
        let img = content
            .put(PutContent {
                tenant_id: fixture.tenant_id,
                media_type: MediaType::new("image/jpeg").expect("jpeg mime"),
                bytes: deterministic_jpeg_bytes(600 + i, 512, 512, 1024 * 1024),
            })
            .await
            .expect("put jpeg");
        attachments.push(AttachmentRef {
            content_ref: img,
            display_name: DisplayText::new(format!("shot_{i}.jpg")).expect("display name"),
        });
    }
    let msg_body = content
        .put(PutContent {
            tenant_id: fixture.tenant_id,
            media_type: MediaType::new("text/plain;charset=utf-8").expect("text mime"),
            bytes: b"Here are the 6 photos.".to_vec(),
        })
        .await
        .expect("put message body");
    let last_seq: i64 = sqlx::query_scalar(
        "SELECT last_sequence FROM event_store.ledger_streams WHERE conversation_id = $1",
    )
    .bind(fixture.conversation_id.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("read last_sequence");
    let next_run_seq: i64 =
        sqlx::query_scalar("SELECT last_run_sequence + 1 FROM runtime.runs WHERE run_id = $1")
            .bind(fixture.run_id.into_uuid())
            .fetch_one(&pool)
            .await
            .expect("read next_run_seq");
    let msg_bytes = codec.encode(LedgerPayload::DomainEvent(DomainEvent::Conversation(
        ConversationEvent::MessageAccepted {
            project_task_target: None,
            message_id: musteragent_identity::MessageId::generate(),
            role: MessageRole::User,
            content_ref: msg_body,
            attachment_refs: attachments,
            requested_skill_refs: Vec::new(),
        },
    )));
    PostgresLedgerStore::new(pool.clone())
        .append(AppendRequest {
            tenant_id: fixture.tenant_id,
            conversation_id: fixture.conversation_id,
            expected_home_epoch: musteragent_identity::HomeEpoch::new(1).expect("home epoch"),
            expected_offset: musteragent_identity::LedgerOffset::new(last_seq as u64),
            idempotency_key: musteragent_identity::IdempotencyKey::new(format!(
                "media-413-photos:{}",
                fixture.run_id
            ))
            .expect("idem key"),
            command_fingerprint: Sha256::digest(&msg_bytes),
            records: vec![ProposedRecord {
                schema_version: DottedKey::new("musteragent.runtime.record.v1").expect("schema"),
                record_id: musteragent_identity::LedgerRecordId::generate(),
                record_kind: LedgerRecordKind::DomainEvent,
                activity_id: Some(fixture.activity_id),
                run_id: Some(fixture.run_id),
                run_seq: Some(musteragent_identity::RunSeq::new(next_run_seq as u64).expect("seq")),
                attempt_id: None,
                participant_id: None,
                causation_id: None,
                correlation_id: musteragent_identity::CorrelationId::generate(),
                producer: Producer::RuntimeApi,
                occurred_at: now,
                payload_hash: Sha256::digest(&msg_bytes),
                payload: msg_bytes,
            }],
            outbox: Vec::new(),
        })
        .await
        .expect("append media message");
    sqlx::query("UPDATE runtime.runs SET last_run_sequence = $1 WHERE run_id = $2")
        .bind(next_run_seq)
        .bind(fixture.run_id.into_uuid())
        .execute(&pool)
        .await
        .expect("advance last_run_sequence");

    let planner: Arc<dyn ContextPlanner> = Arc::new(DurableContextPlanner::new(
        Arc::new(PostgresContextMaterialSource::new(
            pool.clone(),
            content.clone(),
            Arc::new(ProtobufSnapshotCodec),
            codec.clone(),
        )),
        content.clone(),
        Arc::new(PostgresContextPlanStore::new(pool.clone(), codec.clone())),
        Arc::new(CanonicalJsonContextCodec),
        compactor,
        sizer,
    ));
    let tools = runtime_fixture::recording_tools(&pool, blobs).await;
    let runtime = || {
        DurableAgentLoop::new(
            Arc::new(FixedClock(now)),
            Arc::new(DefaultLoopPolicy::new(
                Arc::new(BodyLimitExecutionPolicy {
                    now,
                    policy_ref: VersionedKey::new(CONTEXT_COMPACTION_POLICY_V8).expect("v8 policy"),
                }),
                planner.clone(),
                tools.clone(),
                Arc::new(EmptyControls),
            )),
            model.clone(),
            Arc::new(runtime_fixture::journal(
                &pool,
                content.clone(),
                running_loop::recovery_keyring(),
            )),
        )
        .with_execution_supervision(supervision.clone())
    };

    let first_exit = runtime()
        .execute(
            first.clone(),
            attempt_telemetry(fixture, &first),
            InvocationSupervisor::new(),
        )
        .await;
    assert!(
        matches!(
            first_exit,
            AgentLoopExit::Failed {
                code: ErrorCode::RequestTooLarge,
                retryable: true,
                failure_commit_error: None,
                ..
            }
        ),
        "first attempt must schedule retry after 413, got {first_exit:?}"
    );
    sqlx::query("UPDATE runtime.runs SET not_before_ms = 0 WHERE run_id = $1")
        .bind(fixture.run_id.into_uuid())
        .execute(&pool)
        .await
        .expect("clear run backoff");
    let scheduler =
        PostgresDispatchStore::new(pool.clone(), Arc::new(ProtobufSchedulerEventEncoder));
    let ClaimOutcome::Claimed(claimed) = scheduler
        .claim_one(
            &WorkerId::new("media-413-worker-2").expect("worker id"),
            Duration::from_secs(120),
        )
        .await
        .expect("claim retry attempt")
    else {
        panic!("expected retry Attempt to be claimable");
    };
    let second = AttemptContext {
        attempt_id: claimed.fence.attempt_id,
        run_id: claimed.fence.run_id,
        attempt_number: claimed.fence.attempt_number,
        worker_id: claimed.fence.worker_id,
        lease_id: claimed.fence.lease_id,
        fencing_token: claimed.fence.fencing_token,
        lease_expires_at: claimed.lease_expires_at,
    };
    let second_exit = runtime()
        .execute(
            second.clone(),
            attempt_telemetry(fixture, &second),
            InvocationSupervisor::new(),
        )
        .await;
    assert!(
        matches!(second_exit, AgentLoopExit::Completed { .. }),
        "second attempt must complete after MediaBudget shrinks below 70%, got {second_exit:?}"
    );

    let sizes = observed_wire_bytes
        .lock()
        .expect("observed wire bytes lock")
        .clone();
    assert_eq!(sizes.len(), 2);
    let first_x = sizes[0];
    let second_y = sizes[1];
    assert!(
        second_y <= first_x * 70 / 100,
        "expected recovered wire body ({second_y}) <= 70% of rejected ({first_x})"
    );
    pool.close().await;
}
