use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};

use musteragent_activity::ActivityKind;
use musteragent_capability::CapabilityKey;
use musteragent_cloud_worker::RuntimeModelContentResolver;
use musteragent_conformance::MemoryBlobs;
use musteragent_content_ref::{ContentRef, MediaType, SchemaRef, Sha256};
use musteragent_event_envelope::{ExecutionScope, RuntimeHome};
use musteragent_identity::{
    ActivityId, Actor, AttemptId, AttemptNumber, CapabilityProviderId, ContentId, ConversationId,
    CorrelationId, DottedKey, FencingToken, HomeEpoch, IdempotencyKey, InvocationId, LeaseId,
    LedgerRecordId, ParticipantId, PrincipalId, PrincipalKind, RunId, RuntimeSnapshotId, TenantId,
    ToolCallId, UtcTimestamp, VersionedKey,
};
use musteragent_model::{
    ApiFormat, CredentialGrantRef, MAX_REQUEST_BODY_BYTES_PARAMETER, ModelEntryId, ModelParameter,
    ModelProviderId, ModelRoute, PricingVersionRef, ProviderStatePolicy,
};
use musteragent_model_providers::ProviderEncodedRequestSizer;
use musteragent_postgres::{PostgresContentStore, PostgresModelImageRenditions, migrate};
use musteragent_raster_image::ModelImageV1Encoder;
use musteragent_run::{AttemptContext, InvocationContext, RunContext, WorkerId};
use musteragent_runtime_capability::{
    BuiltinVisionCapability, CapabilityInvocation, VisionCapabilityError, VisionExecutionRequest,
    VisionModelInvocation, VisionModelInvoker, VisionModelResult,
};
use musteragent_runtime_content::{
    ContentStore, LoadSourceBytes, ModelImageEncodePriority, ModelImageEncoded, ModelImageEncoder,
    ModelImageRenditionEntry, ModelImageRenditionError, ModelImageRenditionProfile,
    ModelImageRenditions, PutContent,
};
use musteragent_runtime_contract::{
    ApplicationFuture, OpaqueExternalRef, TraceContext, TraceParent,
    execution_liveness::InvocationExecutionTiming,
};
use musteragent_runtime_snapshot::{PinnedModelRoute, RunExecutionPolicySnapshot};
use musteragent_storage_protection::OpaqueRefKeyring;
use musteragent_testkit::{IsolatedPostgres, deterministic_jpeg_bytes};
use musteragent_tool::ToolKey;
use serde_json::{Value, json};

struct VisionFixture {
    tenant_id: TenantId,
    conversation_id: ConversationId,
    activity_id: ActivityId,
    run_id: RunId,
    attempt_id: AttemptId,
    principal_id: PrincipalId,
    keys: Arc<OpaqueRefKeyring>,
}

fn fixture() -> VisionFixture {
    let key_id = DottedKey::new("runtime.vision.media-budget.test").expect("key id");
    let keys =
        Arc::new(OpaqueRefKeyring::new(key_id.clone(), [(key_id, [77_u8; 32])]).expect("keyring"));
    VisionFixture {
        tenant_id: TenantId::generate(),
        conversation_id: ConversationId::generate(),
        activity_id: ActivityId::generate(),
        run_id: RunId::generate(),
        attempt_id: AttemptId::generate(),
        principal_id: PrincipalId::generate(),
        keys,
    }
}

async fn put_json(
    content: &PostgresContentStore,
    tenant_id: TenantId,
    value: &Value,
) -> ContentRef {
    content
        .put(PutContent {
            tenant_id,
            media_type: MediaType::new("application/json").expect("json mime"),
            bytes: serde_json::to_vec(value).expect("encode json"),
        })
        .await
        .expect("put json")
}

fn capability(fixture: &VisionFixture, request_ref: ContentRef) -> CapabilityInvocation {
    CapabilityInvocation {
        actor: Actor {
            tenant_id: fixture.tenant_id,
            principal_id: fixture.principal_id,
            principal_kind: PrincipalKind::User,
        },
        tenant_id: fixture.tenant_id,
        conversation_id: fixture.conversation_id,
        run_id: fixture.run_id,
        requested_by_attempt_id: fixture.attempt_id,
        execution_attempt_id: fixture.attempt_id,
        execution_attempt_number: AttemptNumber::new(1).expect("attempt"),
        invocation_id: InvocationId::generate(),
        tool_call_id: ToolCallId::new("vision-media-budget-call").expect("call id"),
        tool_key: ToolKey::from_versioned_key(
            VersionedKey::new("vision.analyze@4").expect("tool key"),
        ),
        capability_key: CapabilityKey::from_versioned_key(
            VersionedKey::new("vision.analyze@4").expect("cap key"),
        ),
        capability_provider_id: CapabilityProviderId::generate(),
        idempotency_key: IdempotencyKey::new(format!("vision-media-budget:{}", fixture.run_id))
            .expect("idem"),
        request_ref,
        request_schema: SchemaRef {
            schema_key: VersionedKey::new("vision.analyze.input@4").expect("in schema"),
            schema_hash: Sha256::digest(b"vision-in"),
        },
        result_schema: SchemaRef {
            schema_key: VersionedKey::new("vision.analyze.output@4").expect("out schema"),
            schema_hash: Sha256::digest(b"vision-out"),
        },
        authorized_content: Vec::new(),
        workspace_id: None,
        timing: InvocationExecutionTiming::LegacyFixed {
            deadline: UtcTimestamp::from_unix_millis(i64::MAX / 2),
        },
        trace_context: TraceContext {
            traceparent: TraceParent::new(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            )
            .expect("traceparent"),
            tracestate: None,
        },
        execution_grant_proof: None,
    }
}

fn model_context(fixture: &VisionFixture) -> InvocationContext {
    InvocationContext {
        invocation_id: InvocationId::generate(),
        run_context: RunContext {
            tenant_id: fixture.tenant_id,
            conversation_id: fixture.conversation_id,
            activity_id: fixture.activity_id,
            activity_kind: ActivityKind::Chat,
            run_id: fixture.run_id,
            executor_participant_id: ParticipantId::generate(),
            requested_by_participant_id: ParticipantId::generate(),
            parent_run_id: None,
            delegation_id: None,
            execution_scope: ExecutionScope::Tenant {
                tenant_id: fixture.tenant_id,
            },
            control_home: RuntimeHome::Cloud,
            execution_home: RuntimeHome::Cloud,
            home_epoch: HomeEpoch::new(1).expect("epoch"),
            runtime_snapshot_id: RuntimeSnapshotId::generate(),
        },
        attempt_context: AttemptContext {
            attempt_id: fixture.attempt_id,
            run_id: fixture.run_id,
            attempt_number: AttemptNumber::new(1).expect("attempt"),
            worker_id: WorkerId::new("vision-media-budget-worker").expect("worker"),
            lease_id: LeaseId::generate(),
            fencing_token: FencingToken::new(1).expect("fence"),
            lease_expires_at: UtcTimestamp::from_unix_millis(i64::MAX / 2),
        },
        parent_invocation_id: Some(InvocationId::generate()),
        causation_id: LedgerRecordId::generate(),
        correlation_id: CorrelationId::generate(),
        timing: InvocationExecutionTiming::LegacyFixed {
            deadline: UtcTimestamp::from_unix_millis(i64::MAX / 2),
        },
    }
}

fn pinned_model(vision: bool) -> PinnedModelRoute {
    let mut capabilities = BTreeSet::new();
    if vision {
        capabilities.insert(DottedKey::new("vision").expect("vision cap"));
    }
    PinnedModelRoute {
        route: ModelRoute {
            route_ref: VersionedKey::new(if vision {
                "cloud.vision-route@1"
            } else {
                "cloud.text-route@1"
            })
            .expect("route ref"),
            resolved_model_key: if vision {
                "vision-model".to_owned()
            } else {
                "text-model".to_owned()
            },
            model_provider_id: ModelProviderId::from_uuid(uuid::Uuid::now_v7())
                .expect("provider id"),
            model_entry_id: ModelEntryId::from_uuid(uuid::Uuid::now_v7()).expect("entry id"),
            api_format: ApiFormat::AnthropicMessages,
            adapter_version: VersionedKey::new("anthropic.messages-adapter@1").expect("adapter"),
            protocol_version: VersionedKey::new("anthropic.messages@1").expect("protocol"),
            context_window: NonZeroU64::new(200_000).expect("window"),
            max_output_tokens: NonZeroU64::new(8_192).expect("output"),
            capabilities,
            parameters: BTreeMap::new(),
            fallback_route_refs: Vec::new(),
            pricing_version_ref: PricingVersionRef::new("catalog:pricing.vision@1")
                .expect("pricing"),
            provider_state_policy: ProviderStatePolicy::Stateless,
        },
        credential_grant_ref: CredentialGrantRef::new("grant_vision_test").expect("grant"),
    }
}

#[derive(Default)]
struct RecordingVisionModel {
    invocations: Mutex<Vec<VisionModelInvocation>>,
}

impl VisionModelInvoker for RecordingVisionModel {
    fn analyze(
        &self,
        request: VisionModelInvocation,
    ) -> ApplicationFuture<'_, Result<VisionModelResult, VisionCapabilityError>> {
        self.invocations
            .lock()
            .expect("vision invocation lock")
            .push(request);
        Box::pin(async {
            Ok(VisionModelResult {
                analysis: "Recorded vision analysis.".to_owned(),
                resolved_model_key: "vision-aux".to_owned(),
                provider_request_ref: Some(
                    OpaqueExternalRef::new("vision-recorded-1").expect("provider ref"),
                ),
            })
        })
    }
}

#[tokio::test]
async fn vision_native_mount_enforces_wire_body_budget_and_reports_max_fit() {
    let pg = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = pg.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");
    let fixture = fixture();
    let content = Arc::new(PostgresContentStore::new(
        pool.clone(),
        Arc::new(MemoryBlobs::in_memory()),
        fixture.keys.clone(),
    ));
    let renditions = Arc::new(PostgresModelImageRenditions::new(
        pool.clone(),
        (*content).clone(),
        Arc::new(ModelImageV1Encoder),
    ));
    let sizer = Arc::new(ProviderEncodedRequestSizer::new(Arc::new(
        RuntimeModelContentResolver::new(content.clone()),
    )));

    let mut images = Vec::new();
    for i in 0..4_u64 {
        let bytes = deterministic_jpeg_bytes(600 + i, 2048, 1536, 2 * 1024 * 1024);
        let src = content
            .put(PutContent {
                tenant_id: fixture.tenant_id,
                media_type: MediaType::new("image/jpeg").expect("jpeg"),
                bytes,
            })
            .await
            .expect("put jpeg");
        images.push(src);
    }

    let request_ref = put_json(
        &content,
        fixture.tenant_id,
        &json!({
            "images": images.iter().enumerate().map(|(i, r)| json!({
                "content_id": r.content_id.to_string(),
                "label": format!("img_{i}")
            })).collect::<Vec<_>>(),
            "question": "Compare all four high-resolution photos"
        }),
    )
    .await;
    let mut tool = capability(&fixture, request_ref);
    tool.authorized_content = images.clone();

    let mut primary = pinned_model(true);
    primary.route.parameters.insert(
        DottedKey::new("vision.max_images_per_request").expect("param"),
        ModelParameter::Int(10),
    );
    primary.route.parameters.insert(
        DottedKey::new("vision.max_bytes_per_image").expect("param"),
        ModelParameter::Int(5 * 1024 * 1024),
    );
    primary.route.parameters.insert(
        DottedKey::new("vision.max_total_image_bytes").expect("param"),
        ModelParameter::Int(16 * 1024 * 1024),
    );

    let runtime = BuiltinVisionCapability::new(
        content.clone(),
        Arc::new(RecordingVisionModel::default()),
        sizer.clone(),
    )
    .with_image_renditions(renditions.clone());

    let err = runtime
        .execute(VisionExecutionRequest {
            capability: tool.clone(),
            model_invocation_context: model_context(&fixture),
            primary_model: primary.clone(),
            auxiliary_models: vec![],
            stream_budget: RunExecutionPolicySnapshot::production_defaults().model_stream,
            task_context_refs: vec![],
            request_base_bytes: Some(500 * 1024),
            effective_max_body_bytes: Some(4 * 1024 * 1024),
        })
        .await
        .expect_err("4 large renditions must exceed 4 MiB wire budget");
    match err {
        VisionCapabilityError::JointInputLimit { max_fit, .. } => {
            assert!(
                (1..4).contains(&max_fit),
                "expected 1 <= max_fit < 4, got {max_fit}"
            );
        }
        other => panic!("expected JointInputLimit with max_fit, got {other:?}"),
    }

    let ok = runtime
        .execute(VisionExecutionRequest {
            capability: tool,
            model_invocation_context: model_context(&fixture),
            primary_model: primary,
            auxiliary_models: vec![],
            stream_budget: RunExecutionPolicySnapshot::production_defaults().model_stream,
            task_context_refs: vec![],
            request_base_bytes: None,
            effective_max_body_bytes: Some(16 * 1024 * 1024),
        })
        .await
        .expect("NULL request_base_bytes plan must still execute vision_analyze");
    let out: Value = serde_json::from_slice(
        &content
            .read(fixture.tenant_id, &ok.result_ref)
            .await
            .expect("read vision output"),
    )
    .expect("parse vision output");
    assert_eq!(out["mode"], "native_primary");
    assert_eq!(
        out["image_refs"][0]["content_id"],
        images[0].content_id.to_string()
    );
    pool.close().await;
}

#[tokio::test]
async fn vision_auxiliary_route_uses_renditions_on_wire_and_original_refs_in_output() {
    let pg = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = pg.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");
    let fixture = fixture();
    let content = Arc::new(PostgresContentStore::new(
        pool.clone(),
        Arc::new(MemoryBlobs::in_memory()),
        fixture.keys.clone(),
    ));
    let renditions = Arc::new(PostgresModelImageRenditions::new(
        pool.clone(),
        (*content).clone(),
        Arc::new(ModelImageV1Encoder),
    ));
    let sizer = Arc::new(ProviderEncodedRequestSizer::new(Arc::new(
        RuntimeModelContentResolver::new(content.clone()),
    )));

    let mut sources = Vec::new();
    let mut expected_rendition_ids = Vec::new();
    for i in 0..3_u64 {
        let bytes = deterministic_jpeg_bytes(700 + i, 2048, 1536, 3 * 1024 * 1024);
        let src = content
            .put(PutContent {
                tenant_id: fixture.tenant_id,
                media_type: MediaType::new("image/jpeg").expect("jpeg"),
                bytes,
            })
            .await
            .expect("put jpeg");
        let entry = renditions
            .ensure(
                fixture.tenant_id,
                &src,
                ModelImageRenditionProfile::ModelImageV1,
            )
            .await
            .expect("ensure rendition");
        let ModelImageRenditionEntry::Ready(r) = entry else {
            panic!("expected Ready rendition");
        };
        assert_ne!(r.content_ref.content_id, src.content_id);
        expected_rendition_ids.push(r.content_ref.content_id);
        sources.push(src);
    }

    let request_ref = put_json(
        &content,
        fixture.tenant_id,
        &json!({
            "images": sources.iter().enumerate().map(|(i, r)| json!({
                "content_id": r.content_id.to_string(),
                "label": format!("aux_{i}")
            })).collect::<Vec<_>>(),
            "question": "Describe each image independently",
            "analysis_mode": "independent"
        }),
    )
    .await;
    let mut tool = capability(&fixture, request_ref);
    tool.authorized_content = sources.clone();

    let primary = pinned_model(false);
    let mut aux = pinned_model(true);
    aux.route.parameters.insert(
        DottedKey::new(MAX_REQUEST_BODY_BYTES_PARAMETER).expect("body param"),
        ModelParameter::Int(3 * 1024 * 1024),
    );
    aux.route.parameters.insert(
        DottedKey::new("vision.max_images_per_request").expect("param"),
        ModelParameter::Int(10),
    );
    aux.route.parameters.insert(
        DottedKey::new("vision.max_bytes_per_image").expect("param"),
        ModelParameter::Int(5 * 1024 * 1024),
    );
    aux.route.parameters.insert(
        DottedKey::new("vision.max_total_image_bytes").expect("param"),
        ModelParameter::Int(16 * 1024 * 1024),
    );

    let recorded = Arc::new(RecordingVisionModel::default());
    let runtime = BuiltinVisionCapability::new(content.clone(), recorded.clone(), sizer.clone())
        .with_image_renditions(renditions.clone());

    let result = runtime
        .execute(VisionExecutionRequest {
            capability: tool,
            model_invocation_context: model_context(&fixture),
            primary_model: primary,
            auxiliary_models: vec![aux],
            stream_budget: RunExecutionPolicySnapshot::production_defaults().model_stream,
            task_context_refs: vec![],
            request_base_bytes: None,
            effective_max_body_bytes: None,
        })
        .await
        .expect("auxiliary vision analysis must partition by wire bytes and succeed");

    let invocations = recorded
        .invocations
        .lock()
        .expect("vision invocation lock")
        .clone();
    assert!(
        invocations.len() >= 2,
        "expected byte-based partitioning into >= 2 batches, got {}",
        invocations.len()
    );
    for inv in &invocations {
        for img in &inv.images {
            assert!(
                expected_rendition_ids.contains(&img.image_ref.content_id),
                "wire invocation must carry rendition id, got {}",
                img.image_ref.content_id
            );
            assert!(
                sources
                    .iter()
                    .any(|s| s.content_id == img.prompt_content_id()),
                "prompt_content_id must remain original source content_id"
            );
        }
    }

    let out: Value = serde_json::from_slice(
        &content
            .read(fixture.tenant_id, &result.result_ref)
            .await
            .expect("read vision output"),
    )
    .expect("parse vision output");
    assert_eq!(out["mode"], "auxiliary_vision");
    let reported_ids: Vec<String> = out["image_refs"]
        .as_array()
        .expect("image_refs array")
        .iter()
        .map(|entry| {
            entry["content_id"]
                .as_str()
                .expect("content_id str")
                .to_owned()
        })
        .collect();
    let expected_source_ids: Vec<String> =
        sources.iter().map(|s| s.content_id.to_string()).collect();
    assert_eq!(reported_ids, expected_source_ids);
    pool.close().await;
}

#[tokio::test]
async fn vision_analyze_succeeds_on_original_when_rendition_is_unavailable_or_quarantined() {
    struct FailingRenditions(ModelImageRenditionError);
    impl ModelImageRenditions for FailingRenditions {
        fn ensure_with_priority<'a>(
            &'a self,
            _tenant_id: TenantId,
            _source: &'a ContentRef,
            _profile: ModelImageRenditionProfile,
            _priority: ModelImageEncodePriority,
        ) -> ApplicationFuture<'a, Result<ModelImageRenditionEntry, ModelImageRenditionError>>
        {
            let err = self.0;
            Box::pin(async move { Err(err) })
        }

        fn lookup<'a>(
            &'a self,
            _tenant_id: TenantId,
            _source_content_id: ContentId,
            _profile: ModelImageRenditionProfile,
        ) -> ApplicationFuture<'a, Result<Option<ModelImageRenditionEntry>, ModelImageRenditionError>>
        {
            Box::pin(async { Ok(None) })
        }
    }

    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");
    let fixture = fixture();
    let content_store = PostgresContentStore::new(
        pool.clone(),
        Arc::new(MemoryBlobs::in_memory()),
        fixture.keys.clone(),
    );
    let content: Arc<dyn ContentStore> = Arc::new(content_store.clone());
    let sizer = Arc::new(ProviderEncodedRequestSizer::new(Arc::new(
        RuntimeModelContentResolver::new(content.clone()),
    )));

    let source = content
        .put(PutContent {
            tenant_id: fixture.tenant_id,
            media_type: MediaType::new("image/jpeg").expect("jpeg"),
            bytes: deterministic_jpeg_bytes(901, 512, 384, 64 * 1024),
        })
        .await
        .expect("put jpeg");

    let primary = pinned_model(false);
    let mut aux = pinned_model(true);
    aux.route.parameters.insert(
        DottedKey::new(MAX_REQUEST_BODY_BYTES_PARAMETER).expect("body param"),
        ModelParameter::Int(16 * 1024 * 1024),
    );
    aux.route.parameters.insert(
        DottedKey::new("vision.max_images_per_request").expect("param"),
        ModelParameter::Int(10),
    );
    aux.route.parameters.insert(
        DottedKey::new("vision.max_bytes_per_image").expect("param"),
        ModelParameter::Int(5 * 1024 * 1024),
    );
    aux.route.parameters.insert(
        DottedKey::new("vision.max_total_image_bytes").expect("param"),
        ModelParameter::Int(16 * 1024 * 1024),
    );

    let request_ref = put_json(
        &content_store,
        fixture.tenant_id,
        &json!({
            "images": [{"content_id": source.content_id.to_string(), "label": "photo"}],
            "question": "What is in this photo?",
            "analysis_mode": "independent"
        }),
    )
    .await;
    let mut tool = capability(&fixture, request_ref);
    tool.authorized_content = vec![source.clone()];

    let recorded_unavail = Arc::new(RecordingVisionModel::default());
    let runtime_unavail =
        BuiltinVisionCapability::new(content.clone(), recorded_unavail.clone(), sizer.clone())
            .with_image_renditions(Arc::new(FailingRenditions(
                ModelImageRenditionError::Unavailable,
            )));
    runtime_unavail
        .execute(VisionExecutionRequest {
            capability: tool.clone(),
            model_invocation_context: model_context(&fixture),
            primary_model: primary.clone(),
            auxiliary_models: vec![aux.clone()],
            stream_budget: RunExecutionPolicySnapshot::production_defaults().model_stream,
            task_context_refs: vec![],
            request_base_bytes: None,
            effective_max_body_bytes: None,
        })
        .await
        .expect("vision_analyze must succeed on original when rendition ensure is unavailable");
    let invs_unavail = recorded_unavail
        .invocations
        .lock()
        .expect("vision invocation lock")
        .clone();
    assert_eq!(invs_unavail.len(), 1);
    assert_eq!(
        invs_unavail[0].images[0].image_ref.content_id,
        source.content_id
    );
    assert_eq!(invs_unavail[0].images[0].source_content_id, None);

    struct FailingEncoder(ModelImageRenditionError);
    impl ModelImageEncoder for FailingEncoder {
        fn encode<'a>(
            &'a self,
            _profile: ModelImageRenditionProfile,
            _source: &'a ContentRef,
            _priority: ModelImageEncodePriority,
            _load_bytes: LoadSourceBytes<'a>,
        ) -> ApplicationFuture<'a, Result<ModelImageEncoded, ModelImageRenditionError>> {
            let err = self.0;
            Box::pin(async move { Err(err) })
        }
    }

    sqlx::query(
        "INSERT INTO artifact.model_image_renditions (
            rendition_entry_id, tenant_id, source_content_id, profile, status,
            rendition_content_id, width, height, created_at_ms,
            quarantined_rendition_content_id, quarantine_reason, quarantined_at_ms
        ) VALUES ($1, $2, $3, $4, 3, NULL, NULL, NULL, $5, NULL, 'hash_mismatch', $5)",
    )
    .bind(uuid::Uuid::now_v7())
    .bind(fixture.tenant_id.into_uuid())
    .bind(source.content_id.into_uuid())
    .bind(ModelImageRenditionProfile::ModelImageV1.as_str())
    .bind(1_700_000_000_000_i64)
    .execute(&pool)
    .await
    .expect("seed quarantined rendition row");
    let pg_renditions = Arc::new(PostgresModelImageRenditions::new(
        pool.clone(),
        content_store,
        Arc::new(FailingEncoder(ModelImageRenditionError::Corrupt)),
    ));
    let recorded_quarantined = Arc::new(RecordingVisionModel::default());
    let runtime_quarantined =
        BuiltinVisionCapability::new(content.clone(), recorded_quarantined.clone(), sizer.clone())
            .with_image_renditions(pg_renditions);
    runtime_quarantined
        .execute(VisionExecutionRequest {
            capability: tool,
            model_invocation_context: model_context(&fixture),
            primary_model: primary,
            auxiliary_models: vec![aux],
            stream_budget: RunExecutionPolicySnapshot::production_defaults().model_stream,
            task_context_refs: vec![],
            request_base_bytes: None,
            effective_max_body_bytes: None,
        })
        .await
        .expect("vision_analyze must succeed on original when rendition is quarantined");
    let invs_quarantined = recorded_quarantined
        .invocations
        .lock()
        .expect("vision invocation lock")
        .clone();
    assert_eq!(invs_quarantined.len(), 1);
    assert_eq!(
        invs_quarantined[0].images[0].image_ref.content_id,
        source.content_id
    );
    assert_eq!(invs_quarantined[0].images[0].source_content_id, None);
    pool.close().await;
}
