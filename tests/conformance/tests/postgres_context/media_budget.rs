//! Postgres conformance for MediaBudget:
//! - 9 x 5 MiB history JPEGs on a 16 MiB route -> wire body <= 16 MiB,
//!   newest inlined as renditions, older as cards with original `content_id`,
//!   `vision_analyze` on a card's `content_id` succeeds.
//! - 30 current-turn images, 20 MiB PDF on 16 MiB route, three 4 MiB PDFs +
//!   images fitting by priority.
//! - Non-visual primary route without `aux.vision`: current-turn and history
//!   images become cards with `no_vision_route` and no `vision_analyze` hint.
//! - Rolling release: plan row with `request_base_bytes = NULL` runs
//!   `vision_analyze` cleanly through `PostgresToolExecutionMaterialSource`.

use super::media_budget_fixture::{SeedMediaSpec, seed_media_conversation_with_tenant};
use super::*;
use musteragent_cloud_worker::RuntimeModelContentResolver;
use musteragent_content_ref::SchemaRef;
use musteragent_model_providers::ProviderEncodedRequestSizer;
use musteragent_postgres::PostgresModelImageRenditions;
use musteragent_raster_image::ModelImageV1Encoder;
use musteragent_runtime_capability::{
    BuiltinVisionCapability, CapabilityInvocation, VisionCapabilityError, VisionExecutionRequest,
    VisionModelInvocation, VisionModelInvoker, VisionModelResult,
};
use musteragent_runtime_content::{
    ModelImageRenditionEntry, ModelImageRenditionProfile, ModelImageRenditions,
};
use musteragent_runtime_contract::{TraceContext, TraceParent};
use musteragent_runtime_model::EncodedRequestSizer;
use musteragent_testkit::{deterministic_jpeg_bytes, deterministic_pdf_bytes};
use musteragent_tool::ToolKey;

fn media_test_keyring() -> Arc<OpaqueRefKeyring> {
    let key_id = DottedKey::new("runtime.context.media-budget.test").expect("key id");
    Arc::new(OpaqueRefKeyring::new(key_id.clone(), [(key_id, [41_u8; 32])]).expect("keyring"))
}

struct DummyVisionModel;
impl VisionModelInvoker for DummyVisionModel {
    fn analyze(
        &self,
        _request: VisionModelInvocation,
    ) -> ApplicationFuture<'_, Result<VisionModelResult, VisionCapabilityError>> {
        Box::pin(async {
            Ok(VisionModelResult {
                analysis: "Observed fixture image.".to_owned(),
                resolved_model_key: "vision-aux".to_owned(),
                provider_request_ref: Some(
                    OpaqueExternalRef::new("vision-req-1").expect("provider ref"),
                ),
            })
        })
    }
}

#[tokio::test]
async fn postgres_nine_5mib_history_images_on_16mib_route_uses_renditions_cards_and_vision_analyze()
{
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    musteragent_conformance::migrate(&pool)
        .await
        .expect("migrate");
    let content_store = PostgresContentStore::new(
        pool.clone(),
        Arc::new(ObjectStoreBlobStore::in_memory()),
        media_test_keyring(),
    );
    let content = Arc::new(content_store.clone());
    let renditions = Arc::new(PostgresModelImageRenditions::new(
        pool.clone(),
        content_store,
        Arc::new(ModelImageV1Encoder),
    ));

    let tenant_id = TenantId::generate();
    let mut history_turns = Vec::new();
    let mut source_refs = Vec::new();
    let mut rendition_ids = Vec::new();
    for i in 0..9_u64 {
        let bytes = deterministic_jpeg_bytes(100 + i, 1550, 1160, 5 * 1024 * 1024);
        assert_eq!(bytes.len(), 5 * 1024 * 1024);
        let src = content
            .put(PutContent {
                tenant_id,
                media_type: MediaType::new("image/jpeg").expect("jpeg"),
                bytes,
            })
            .await
            .expect("put 5 MiB jpeg");
        let entry = renditions
            .ensure(tenant_id, &src, ModelImageRenditionProfile::ModelImageV1)
            .await
            .expect("ensure rendition");
        let ModelImageRenditionEntry::Ready(r) = entry else {
            panic!("expected Ready rendition for valid 5 MiB JPEG");
        };
        assert_ne!(r.content_ref.content_id, src.content_id);
        source_refs.push(src.clone());
        rendition_ids.push(r.content_ref.content_id);
        history_turns.push((
            format!("Historical upload {i}"),
            vec![(src, format!("photo_{i}.jpg"))],
        ));
    }

    let fixture = seed_media_conversation_with_tenant(
        &pool,
        &content,
        SeedMediaSpec {
            tenant_id,
            history_turns,
            current_turn: ("Compare all uploaded photos".to_owned(), Vec::new()),
            max_body_bytes: 16 * 1024 * 1024,
            max_images: 20,
            with_vision: true,
            with_aux_vision: false,
        },
    )
    .await;

    let ledger_codec = Arc::new(ProtobufLedgerPayloadCodec);
    let sizer = Arc::new(ProviderEncodedRequestSizer::new(Arc::new(
        RuntimeModelContentResolver::new(content.clone()),
    )));
    let source = Arc::new(
        PostgresContextMaterialSource::new(
            pool.clone(),
            content.clone(),
            Arc::new(ProtobufSnapshotCodec),
            ledger_codec.clone(),
        )
        .with_image_renditions(renditions.clone()),
    );
    let plans = Arc::new(PostgresContextPlanStore::new(pool.clone(), ledger_codec));
    let planner = DurableContextPlanner::new(
        source,
        content.clone(),
        plans,
        Arc::new(CanonicalJsonContextCodec),
        Arc::new(FixtureContextCompactor),
        sizer.clone(),
    );

    let planned = planner
        .prepare_model_iteration(ContextPlanInput {
            mode: musteragent_context::ContextPlanMode::ToolCapable,
            active_model_route_ordinal: 0,
            attempt: fixture.attempt.clone(),
            next_iteration: 1,
            invocation_timing:
                musteragent_runtime_snapshot::RunExecutionPolicySnapshot::production_defaults()
                    .model_invocation_timing(UtcTimestamp::from_unix_millis(0))
                    .expect("current timing"),
            continuation_ref: None,
            continuation_source_invocation_id: None,
            consecutive_empty_responses: 0,
        })
        .await
        .expect("plan 9x5MiB history on 16MiB route");

    let wire_bytes = sizer
        .encoded_body_bytes(&planned.request)
        .await
        .expect("size planned request");
    assert!(
        wire_bytes <= 16 * 1024 * 1024,
        "wire bytes {wire_bytes} exceeded 16 MiB"
    );

    let (persisted_base_bytes, persisted_effective_max_body_bytes): (Option<i64>, Option<i64>) =
        sqlx::query_as(
            "SELECT request_base_bytes, effective_max_body_bytes
             FROM runtime.context_plans
             WHERE run_id = $1 AND invocation_id = $2",
        )
        .bind(fixture.attempt.run_id.into_uuid())
        .bind(planned.invocation_id.into_uuid())
        .fetch_one(&pool)
        .await
        .expect("query persisted context plan media budget fields");
    let base_bytes =
        u64::try_from(persisted_base_bytes.expect("request_base_bytes must be persisted"))
            .expect("non-negative request_base_bytes");
    assert!(base_bytes > 0 && base_bytes < 16 * 1024 * 1024);
    assert_eq!(persisted_effective_max_body_bytes, Some(16 * 1024 * 1024));

    let mut inlined_ids = Vec::new();
    let mut demoted_source_ids = Vec::new();
    for msg in &planned.request.input {
        for part in &msg.content {
            match part {
                CanonicalContentPart::Image(r) => inlined_ids.push(r.content_id),
                CanonicalContentPart::Text(t) if t.as_str().contains("[Image attachment:") => {
                    for src in &source_refs {
                        if t.as_str().contains(&src.content_id.to_string()) {
                            demoted_source_ids.push(src.content_id);
                        }
                    }
                }
                _ => {}
            }
        }
    }
    assert!(
        !inlined_ids.is_empty(),
        "newest history images must be inline"
    );
    assert!(
        !demoted_source_ids.is_empty(),
        "9x5MiB history images must demote oldest history blocks to cards on 16 MiB route (wire_bytes={wire_bytes}, inlined={})",
        inlined_ids.len()
    );
    for id in &inlined_ids {
        assert!(
            rendition_ids.contains(id),
            "inlined image {id} must be a rendition, not raw 5 MiB source"
        );
    }

    let target_src = demoted_source_ids
        .first()
        .and_then(|id| source_refs.iter().find(|r| r.content_id == *id))
        .unwrap_or(&source_refs[0])
        .clone();
    let req_bytes = serde_json::to_vec(&serde_json::json!({
        "images": [{ "content_id": target_src.content_id.to_string(), "label": "card_img" }],
        "question": "Inspect this historical photo"
    }))
    .expect("json");
    let req_ref = content
        .put(PutContent {
            tenant_id,
            media_type: MediaType::new("application/json").expect("json mime"),
            bytes: req_bytes,
        })
        .await
        .expect("put tool req");

    let vision =
        BuiltinVisionCapability::new(content.clone(), Arc::new(DummyVisionModel), sizer.clone())
            .with_image_renditions(renditions.clone());
    let tool_inv_id = InvocationId::generate();
    let timing =
        musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming::LegacyFixed {
            deadline: UtcTimestamp::from_unix_millis(i64::MAX),
        };
    let result = vision
        .execute(VisionExecutionRequest {
            capability: CapabilityInvocation {
                actor: musteragent_identity::Actor {
                    tenant_id,
                    principal_id: PrincipalId::generate(),
                    principal_kind: musteragent_identity::PrincipalKind::User,
                },
                tenant_id,
                conversation_id: fixture.conversation_id,
                run_id: fixture.attempt.run_id,
                requested_by_attempt_id: fixture.attempt.attempt_id,
                execution_attempt_id: fixture.attempt.attempt_id,
                execution_attempt_number: fixture.attempt.attempt_number,
                invocation_id: tool_inv_id,
                tool_call_id: ToolCallId::new("call_vision_card").expect("call"),
                tool_key: ToolKey::from_versioned_key(
                    VersionedKey::new("vision.analyze@4").expect("key"),
                ),
                capability_key: CapabilityKey::from_versioned_key(
                    VersionedKey::new("vision.analyze@4").expect("key"),
                ),
                capability_provider_id: CapabilityProviderId::generate(),
                idempotency_key: IdempotencyKey::new("idem-vision-card").expect("idem"),
                request_ref: req_ref,
                request_schema: SchemaRef {
                    schema_key: VersionedKey::new("vision.in@4").expect("s"),
                    schema_hash: Sha256::digest(b"in"),
                },
                result_schema: SchemaRef {
                    schema_key: VersionedKey::new("vision.out@4").expect("s"),
                    schema_hash: Sha256::digest(b"out"),
                },
                authorized_content: source_refs.clone(),
                workspace_id: None,
                timing: timing.clone(),
                trace_context: TraceContext {
                    traceparent: TraceParent::new(
                        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                    )
                    .expect("tp"),
                    tracestate: None,
                },
                execution_grant_proof: None,
            },
            model_invocation_context: InvocationContext {
                invocation_id: InvocationId::generate(),
                run_context: planned.request.invocation.run_context,
                attempt_context: fixture.attempt.clone(),
                parent_invocation_id: Some(tool_inv_id),
                causation_id: LedgerRecordId::generate(),
                correlation_id: CorrelationId::generate(),
                timing,
            },
            primary_model: PinnedModelRoute {
                route: planned.request.route.clone(),
                credential_grant_ref: planned.request.credential_grant_ref.clone(),
            },
            auxiliary_models: Vec::new(),
            stream_budget: planned.request.stream_budget,
            task_context_refs: Vec::new(),
            request_base_bytes: Some(base_bytes),
            effective_max_body_bytes: Some(16 * 1024 * 1024),
        })
        .await
        .expect("vision_analyze on card content_id must succeed");
    let out_bytes = content
        .read(tenant_id, &result.result_ref)
        .await
        .expect("read vision output");
    let out_json: serde_json::Value = serde_json::from_slice(&out_bytes).expect("json");
    assert_eq!(out_json["mode"], "native_primary");
    assert_eq!(
        out_json["image_refs"][0]["content_id"],
        target_src.content_id.to_string()
    );

    let model_inv_id = InvocationId::generate();
    let content_dyn: Arc<dyn ContentStore> = content.clone();
    let request_ref = put_text(&content_dyn, tenant_id, "iteration 1 request").await;
    let assistant_ref = put_text(&content_dyn, tenant_id, "").await;
    let call_id = ToolCallId::new("call_vision_card").expect("call");
    let wire_name = WireName::new("vision_analyze").expect("wire name");
    let tool_message_ref = content
        .put(PutContent {
            tenant_id,
            media_type: MediaType::new("application/vnd.musteragent.legacy.tool-result+json")
                .expect("mime"),
            bytes: serde_json::to_vec(&serde_json::json!({
                "schema": "musteragent.legacy.runtime.tool-result.v2",
                "role": "tool",
                "tool_call_id": call_id.as_str(),
                "tool_name": wire_name.as_str(),
                "content": [
                    {"type": "text", "text": "Mounted requested image for inspection."},
                    {
                        "type": "image",
                        "content_ref": {
                            "content_id": target_src.content_id.to_string(),
                            "media_type": target_src.media_type.as_str(),
                            "byte_length": target_src.byte_length,
                            "sha256": target_src.sha256.to_string(),
                        }
                    }
                ]
            }))
            .expect("tool result json"),
        })
        .await
        .expect("put tool message");
    let exchange = SeedToolExchange {
        tool_invocation_id: tool_inv_id,
        arguments: serde_json::json!({
            "images": [{"content_id": target_src.content_id.to_string(), "label": "card_img"}],
            "question": "Inspect this historical photo"
        }),
        call_id,
        wire_name,
        tool_ref: "vision.analyze@4",
        capability_result_ref: result.result_ref.clone(),
        tool_message_ref,
    };
    seed_completed_tool_exchange(
        &pool,
        tenant_id,
        &fixture,
        model_inv_id,
        &request_ref,
        &assistant_ref,
        std::slice::from_ref(&exchange),
    )
    .await;
    let current_offset: i64 = sqlx::query_scalar(
        "SELECT last_sequence FROM event_store.ledger_streams WHERE tenant_id = $1 AND conversation_id = $2",
    )
    .bind(tenant_id.into_uuid())
    .bind(fixture.conversation_id.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("read stream offset");
    let last_run_seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(run_seq), 0)::bigint FROM event_store.ledger_records WHERE tenant_id = $1 AND run_id = $2",
    )
    .bind(tenant_id.into_uuid())
    .bind(fixture.attempt.run_id.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("read last run_seq");
    append_domain_events(
        &pool,
        DomainEventAppend {
            tenant_id,
            conversation_id: fixture.conversation_id,
            run_id: fixture.attempt.run_id,
            expected_offset: LedgerOffset::new(current_offset as u64),
            run_seq_start: u64::try_from(last_run_seq + 1).expect("positive run_seq"),
            events: vec![
                DomainEvent::Model(musteragent_runtime_model::ModelEvent::InvocationCompleted {
                    invocation_id: model_inv_id,
                    response_ref: assistant_ref,
                    continuation_ref: None,
                }),
                DomainEvent::Tool(ToolEvent::InvocationSucceeded {
                    invocation_id: tool_inv_id,
                    result_ref: result.result_ref.clone(),
                    result_hash: result.result_ref.sha256,
                    provider_request_ref: None,
                    authorized_content: vec![target_src.clone()],
                }),
            ],
            participant_id: Some(fixture.executor_id),
            producer: Producer::Worker,
            idempotency_key: "media-budget:vision-mount-iter-2",
        },
    )
    .await;
    sqlx::query("UPDATE runtime.runs SET last_run_sequence = $2 WHERE run_id = $1")
        .bind(fixture.attempt.run_id.into_uuid())
        .bind(last_run_seq + 2)
        .execute(&pool)
        .await
        .expect("advance runtime.runs.last_run_sequence after appended tool events");
    let planned_iter2 = planner
        .prepare_model_iteration(ContextPlanInput {
            mode: musteragent_context::ContextPlanMode::ToolCapable,
            active_model_route_ordinal: 0,
            attempt: fixture.attempt.clone(),
            next_iteration: 2,
            invocation_timing:
                musteragent_runtime_snapshot::RunExecutionPolicySnapshot::production_defaults()
                    .model_invocation_timing(UtcTimestamp::from_unix_millis(0))
                    .expect("current timing"),
            continuation_ref: None,
            continuation_source_invocation_id: None,
            consecutive_empty_responses: 0,
        })
        .await
        .expect("plan iteration 2 after vision_analyze mount");
    let wire_bytes_iter2 = sizer
        .encoded_body_bytes(&planned_iter2.request)
        .await
        .expect("size iteration 2 request");
    assert!(
        wire_bytes_iter2 <= 16 * 1024 * 1024,
        "iteration 2 wire bytes {wire_bytes_iter2} exceeded 16 MiB after mount"
    );
    let target_rendition_id = source_refs
        .iter()
        .position(|r| r.content_id == target_src.content_id)
        .map(|idx| rendition_ids[idx])
        .expect("target rendition id");
    assert!(
        planned_iter2.request.input.iter().any(|m| {
            m.role == CanonicalRole::Tool
                && m.content.iter().any(|p| {
                    matches!(p, CanonicalContentPart::Image(r) if r.content_id == target_rendition_id)
                })
        }),
        "iteration 2 tool message must inline the mounted image rendition at priority 1"
    );
    pool.close().await;
}

#[tokio::test]
async fn postgres_current_turn_30_images_and_documents_budget_and_nonvisual_without_aux_vision() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    musteragent_conformance::migrate(&pool)
        .await
        .expect("migrate");
    let content_store = PostgresContentStore::new(
        pool.clone(),
        Arc::new(ObjectStoreBlobStore::in_memory()),
        media_test_keyring(),
    );
    let content = Arc::new(content_store.clone());
    let renditions = Arc::new(PostgresModelImageRenditions::new(
        pool.clone(),
        content_store,
        Arc::new(ModelImageV1Encoder),
    ));
    let ledger_codec = Arc::new(ProtobufLedgerPayloadCodec);
    let sizer = Arc::new(ProviderEncodedRequestSizer::new(Arc::new(
        RuntimeModelContentResolver::new(content.clone()),
    )));

    // Case A: 30 current-turn images -> first 10 inline, 20 cards, no capacity error.
    let tenant_a = TenantId::generate();
    let mut thirty_imgs = Vec::new();
    for i in 0..30_u64 {
        let bytes = deterministic_jpeg_bytes(200 + i, 64, 64, 4 * 1024);
        let src = content
            .put(PutContent {
                tenant_id: tenant_a,
                media_type: MediaType::new("image/jpeg").expect("jpeg"),
                bytes,
            })
            .await
            .expect("put img");
        thirty_imgs.push((src, format!("pic_{i}.jpg")));
    }
    let fix_a = seed_media_conversation_with_tenant(
        &pool,
        &content,
        SeedMediaSpec {
            tenant_id: tenant_a,
            history_turns: Vec::new(),
            current_turn: ("Inspect 30 images".to_owned(), thirty_imgs),
            max_body_bytes: 16 * 1024 * 1024,
            max_images: 10,
            with_vision: true,
            with_aux_vision: false,
        },
    )
    .await;
    let source_a = Arc::new(
        PostgresContextMaterialSource::new(
            pool.clone(),
            content.clone(),
            Arc::new(ProtobufSnapshotCodec),
            ledger_codec.clone(),
        )
        .with_image_renditions(renditions.clone()),
    );
    let planner = DurableContextPlanner::new(
        source_a,
        content.clone(),
        Arc::new(PostgresContextPlanStore::new(
            pool.clone(),
            ledger_codec.clone(),
        )),
        Arc::new(CanonicalJsonContextCodec),
        Arc::new(FixtureContextCompactor),
        sizer.clone(),
    );
    let plan_a = planner
        .prepare_model_iteration(ContextPlanInput {
            mode: musteragent_context::ContextPlanMode::ToolCapable,
            active_model_route_ordinal: 0,
            attempt: fix_a.attempt.clone(),
            next_iteration: 1,
            invocation_timing:
                musteragent_runtime_snapshot::RunExecutionPolicySnapshot::production_defaults()
                    .model_invocation_timing(UtcTimestamp::from_unix_millis(0))
                    .expect("current timing"),
            continuation_ref: None,
            continuation_source_invocation_id: None,
            consecutive_empty_responses: 0,
        })
        .await
        .expect("30 images must plan cleanly without capacity error");
    let inline_images = plan_a
        .request
        .input
        .iter()
        .flat_map(|m| &m.content)
        .filter(|p| matches!(p, CanonicalContentPart::Image(_)))
        .count();
    assert_eq!(inline_images, 10);

    // Case B: 20 MiB PDF on 16 MiB route -> card with exceeds_route_limit.
    // Share tenant across isolated conversations/runs because fixtures::agent::publish_persona
    // binds a fixed system persona ContentId per tenant.
    let tenant_b = tenant_a;
    let pdf_20mib = content
        .put(PutContent {
            tenant_id: tenant_b,
            media_type: MediaType::new("application/pdf").expect("pdf"),
            bytes: deterministic_pdf_bytes(1, 20 * 1024 * 1024),
        })
        .await
        .expect("put 20 MiB pdf");
    let fix_b = seed_media_conversation_with_tenant(
        &pool,
        &content,
        SeedMediaSpec {
            tenant_id: tenant_b,
            history_turns: Vec::new(),
            current_turn: (
                "Summarize this PDF".to_owned(),
                vec![(pdf_20mib.clone(), "huge.pdf".to_owned())],
            ),
            max_body_bytes: 16 * 1024 * 1024,
            max_images: 10,
            with_vision: true,
            with_aux_vision: false,
        },
    )
    .await;
    let plan_b = planner
        .prepare_model_iteration(ContextPlanInput {
            mode: musteragent_context::ContextPlanMode::ToolCapable,
            active_model_route_ordinal: 0,
            attempt: fix_b.attempt.clone(),
            next_iteration: 1,
            invocation_timing:
                musteragent_runtime_snapshot::RunExecutionPolicySnapshot::production_defaults()
                    .model_invocation_timing(UtcTimestamp::from_unix_millis(0))
                    .expect("current timing"),
            continuation_ref: None,
            continuation_source_invocation_id: None,
            consecutive_empty_responses: 0,
        })
        .await
        .expect("20 MiB PDF must become card, not fail");
    assert!(
        plan_b
            .request
            .input
            .iter()
            .flat_map(|m| &m.content)
            .any(|p| {
                matches!(p, CanonicalContentPart::Text(t)
            if t.as_str().contains(&pdf_20mib.content_id.to_string())
            && t.as_str().contains("exceeds_route_limit")
            && t.as_str().contains("name=huge.pdf"))
            })
    );
    assert!(
        sizer
            .encoded_body_bytes(&plan_b.request)
            .await
            .expect("size pdf plan")
            <= 16 * 1024 * 1024
    );

    // Case C: Non-visual primary without aux.vision -> current-turn and history
    // images become cards with no_vision_route and no vision_analyze hint.
    let tenant_c = tenant_a;
    let img_c = content
        .put(PutContent {
            tenant_id: tenant_c,
            media_type: MediaType::new("image/jpeg").expect("jpeg"),
            bytes: deterministic_jpeg_bytes(301, 64, 64, 4 * 1024),
        })
        .await
        .expect("put img c");
    let fix_c_cur = seed_media_conversation_with_tenant(
        &pool,
        &content,
        SeedMediaSpec {
            tenant_id: tenant_c,
            history_turns: Vec::new(),
            current_turn: (
                "What is in this photo?".to_owned(),
                vec![(img_c.clone(), "cur.jpg".to_owned())],
            ),
            max_body_bytes: 16 * 1024 * 1024,
            max_images: 10,
            with_vision: false,
            with_aux_vision: false,
        },
    )
    .await;
    let plan_c_cur = planner
        .prepare_model_iteration(ContextPlanInput {
            mode: musteragent_context::ContextPlanMode::ToolCapable,
            active_model_route_ordinal: 0,
            attempt: fix_c_cur.attempt.clone(),
            next_iteration: 1,
            invocation_timing:
                musteragent_runtime_snapshot::RunExecutionPolicySnapshot::production_defaults()
                    .model_invocation_timing(UtcTimestamp::from_unix_millis(0))
                    .expect("current timing"),
            continuation_ref: None,
            continuation_source_invocation_id: None,
            consecutive_empty_responses: 0,
        })
        .await
        .expect("current-turn image without vision route becomes a card");
    let cur_card = plan_c_cur
        .request
        .input
        .iter()
        .flat_map(|m| &m.content)
        .find_map(|p| match p {
            CanonicalContentPart::Text(t) if t.as_str().contains("no_vision_route") => {
                Some(t.as_str().to_owned())
            }
            _ => None,
        })
        .expect("current-turn image card");
    assert!(cur_card.contains(&img_c.content_id.to_string()));
    assert!(cur_card.contains("No image viewer is available in this run."));
    assert!(!cur_card.contains("vision_analyze"));
    assert!(
        plan_c_cur
            .request
            .input
            .iter()
            .flat_map(|m| &m.content)
            .all(|p| !matches!(p, CanonicalContentPart::Image(_))),
        "no image is sent inline to a route that cannot see"
    );

    let fix_c_hist = seed_media_conversation_with_tenant(
        &pool,
        &content,
        SeedMediaSpec {
            tenant_id: tenant_c,
            history_turns: vec![(
                "old photo".to_owned(),
                vec![(img_c.clone(), "old.jpg".to_owned())],
            )],
            current_turn: ("Just answer my text question".to_owned(), Vec::new()),
            max_body_bytes: 16 * 1024 * 1024,
            max_images: 10,
            with_vision: false,
            with_aux_vision: false,
        },
    )
    .await;
    let plan_c_hist = planner
        .prepare_model_iteration(ContextPlanInput {
            mode: musteragent_context::ContextPlanMode::ToolCapable,
            active_model_route_ordinal: 0,
            attempt: fix_c_hist.attempt.clone(),
            next_iteration: 1,
            invocation_timing:
                musteragent_runtime_snapshot::RunExecutionPolicySnapshot::production_defaults()
                    .model_invocation_timing(UtcTimestamp::from_unix_millis(0))
                    .expect("current timing"),
            continuation_ref: None,
            continuation_source_invocation_id: None,
            consecutive_empty_responses: 0,
        })
        .await
        .expect("history image without vision route becomes card");
    let hist_card = plan_c_hist
        .request
        .input
        .iter()
        .flat_map(|m| &m.content)
        .find_map(|p| match p {
            CanonicalContentPart::Text(t) if t.as_str().contains("no_vision_route") => {
                Some(t.as_str())
            }
            _ => None,
        })
        .expect("history no_vision_route card");
    assert!(hist_card.contains(&img_c.content_id.to_string()));
    assert!(!hist_card.contains("vision_analyze"));

    // Case D (Rolling release): plan row written with request_base_bytes = NULL
    // loads through PostgresToolExecutionMaterialSource with request_base_bytes = None
    // and executes vision_analyze cleanly.
    let (plan_a_base_bytes,): (Option<i64>,) = sqlx::query_as(
        "SELECT request_base_bytes
         FROM runtime.context_plans
         WHERE run_id = $1 AND invocation_id = $2",
    )
    .bind(fix_a.attempt.run_id.into_uuid())
    .bind(plan_a.invocation_id.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("query plan_a persisted request_base_bytes");
    assert!(
        plan_a_base_bytes.is_some(),
        "new planner populates request_base_bytes"
    );
    sqlx::query(
        "INSERT INTO runtime.loop_checkpoints (
             run_id, tenant_id, conversation_id, attempt_id, iteration, phase,
             model_invocation_id, remaining_tool_call_ids, waiting_interaction_id,
             completed_tool_calls, total_tokens, continuation_ref,
             continuation_invocation_id, checkpoint_version, updated_at_ms
         ) VALUES ($1, $2, $3, $4, 1, 1, NULL, '{}', NULL, 0, 0, NULL, NULL, 1, $5)",
    )
    .bind(fix_a.attempt.run_id.into_uuid())
    .bind(tenant_a.into_uuid())
    .bind(fix_a.conversation_id.into_uuid())
    .bind(fix_a.attempt.attempt_id.into_uuid())
    .bind(database_now(&pool).await.unix_millis())
    .execute(&pool)
    .await
    .expect("seed loop checkpoint for rolling-release material load");
    sqlx::query("ALTER TABLE runtime.context_plans DISABLE TRIGGER context_plan_lineage_guard")
        .execute(&pool)
        .await
        .expect("disable context_plan_lineage_guard to simulate pre-0017 row");
    sqlx::query(
        "UPDATE runtime.context_plans
         SET request_base_bytes = NULL, effective_max_body_bytes = $2
         WHERE run_id = $1",
    )
    .bind(fix_a.attempt.run_id.into_uuid())
    .bind(16_i64 * 1024 * 1024)
    .execute(&pool)
    .await
    .expect("set old-binary NULL request_base_bytes on persisted plan row");
    sqlx::query("ALTER TABLE runtime.context_plans ENABLE TRIGGER context_plan_lineage_guard")
        .execute(&pool)
        .await
        .expect("re-enable context_plan_lineage_guard");
    let saved_row: (Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT request_base_bytes, effective_max_body_bytes FROM runtime.context_plans WHERE run_id = $1",
    )
    .bind(fix_a.attempt.run_id.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("read plan row");
    assert_eq!(saved_row.0, None);
    assert_eq!(saved_row.1, Some(16 * 1024 * 1024));

    let vision_wire = WireName::new("vision_analyze").expect("vision_analyze");
    let material_source = musteragent_postgres::PostgresToolExecutionMaterialSource::new(
        pool.clone(),
        Arc::new(ProtobufSnapshotCodec),
        ledger_codec.clone(),
    );
    let material_d = musteragent_runtime_capability::ToolExecutionMaterialSource::load(
        &material_source,
        &fix_a.attempt,
        &vision_wire,
    )
    .await
    .expect("load ToolExecutionMaterial from NULL request_base_bytes plan row");
    assert_eq!(material_d.request_base_bytes, None);
    assert_eq!(material_d.effective_max_body_bytes, Some(16 * 1024 * 1024));
    assert!(
        !material_d.authorized_content.is_empty(),
        "material source must authorize the turn's image attachments"
    );

    let first_img_a = material_d
        .authorized_content
        .iter()
        .find(|r| r.media_type.as_str().starts_with("image/"))
        .expect("authorized image from material")
        .clone();
    let req_bytes_d = serde_json::to_vec(&serde_json::json!({
        "images": [{ "content_id": first_img_a.content_id.to_string(), "label": "rolling_img" }],
        "question": "Verify NULL request_base_bytes rolling release"
    }))
    .expect("json");
    let req_ref_d = content
        .put(PutContent {
            tenant_id: tenant_a,
            media_type: MediaType::new("application/json").expect("json mime"),
            bytes: req_bytes_d,
        })
        .await
        .expect("put tool req d");
    let vision_d =
        BuiltinVisionCapability::new(content.clone(), Arc::new(DummyVisionModel), sizer.clone())
            .with_image_renditions(renditions.clone());
    let tool_inv_d = InvocationId::generate();
    let timing_d =
        musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming::LegacyFixed {
            deadline: UtcTimestamp::from_unix_millis(i64::MAX),
        };
    let rolling_out = vision_d
        .execute(VisionExecutionRequest {
            capability: CapabilityInvocation {
                actor: material_d.actor,
                tenant_id: material_d.run_context.tenant_id,
                conversation_id: material_d.run_context.conversation_id,
                run_id: material_d.run_context.run_id,
                requested_by_attempt_id: fix_a.attempt.attempt_id,
                execution_attempt_id: fix_a.attempt.attempt_id,
                execution_attempt_number: fix_a.attempt.attempt_number,
                invocation_id: tool_inv_d,
                tool_call_id: ToolCallId::new("call_vision_rolling").expect("call"),
                tool_key: material_d.tool.manifest.key.clone(),
                capability_key: material_d.capability_grant.key.clone(),
                capability_provider_id: material_d.tool.manifest.capability_provider_id,
                idempotency_key: IdempotencyKey::new("idem-vision-rolling").expect("idem"),
                request_ref: req_ref_d,
                request_schema: material_d.tool.manifest.input_schema.clone(),
                result_schema: material_d.tool.manifest.output_schema.clone(),
                authorized_content: material_d.authorized_content.clone(),
                workspace_id: None,
                timing: timing_d.clone(),
                trace_context: TraceContext {
                    traceparent: TraceParent::new(
                        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                    )
                    .expect("tp"),
                    tracestate: None,
                },
                execution_grant_proof: material_d.execution_grant_proof.clone(),
            },
            model_invocation_context: InvocationContext {
                invocation_id: InvocationId::generate(),
                run_context: material_d.run_context,
                attempt_context: fix_a.attempt.clone(),
                parent_invocation_id: Some(tool_inv_d),
                causation_id: LedgerRecordId::generate(),
                correlation_id: CorrelationId::generate(),
                timing: timing_d,
            },
            primary_model: musteragent_runtime_capability::active_pinned_model(
                &material_d.model,
                material_d.active_model_route_ordinal,
            )
            .expect("active pinned model from material"),
            auxiliary_models: material_d
                .auxiliary_models
                .iter()
                .filter(|m| m.role == AuxiliaryModelRole::Vision)
                .map(|m| m.model.clone())
                .collect(),
            stream_budget: material_d.model_stream_budget,
            task_context_refs: Vec::new(),
            request_base_bytes: material_d.request_base_bytes,
            effective_max_body_bytes: material_d.effective_max_body_bytes,
        })
        .await
        .expect("vision_analyze must succeed when plan row has NULL request_base_bytes");
    let rolling_json: serde_json::Value = serde_json::from_slice(
        &content
            .read(tenant_a, &rolling_out.result_ref)
            .await
            .expect("read rolling output"),
    )
    .expect("json");
    assert_eq!(rolling_json["mode"], "native_primary");

    // Case E: three 4 MiB PDFs + 512 KiB history images on 16 MiB route.
    let tenant_e = tenant_a;
    let mut three_pdfs = Vec::new();
    for i in 0..3_u64 {
        let pdf = content
            .put(PutContent {
                tenant_id: tenant_e,
                media_type: MediaType::new("application/pdf").expect("pdf"),
                bytes: deterministic_pdf_bytes(10 + i, 4 * 1024 * 1024),
            })
            .await
            .expect("put 4 MiB pdf");
        three_pdfs.push((pdf, format!("report_{i}.pdf")));
    }
    let mut hist_imgs_e = Vec::new();
    for i in 0..3_u64 {
        let img = content
            .put(PutContent {
                tenant_id: tenant_e,
                media_type: MediaType::new("image/jpeg").expect("jpeg"),
                bytes: deterministic_jpeg_bytes(400 + i, 512, 512, 512 * 1024),
            })
            .await
            .expect("put history img e");
        hist_imgs_e.push((
            format!("History photo {i}"),
            vec![(img, format!("hist_{i}.jpg"))],
        ));
    }
    let fix_e = seed_media_conversation_with_tenant(
        &pool,
        &content,
        SeedMediaSpec {
            tenant_id: tenant_e,
            history_turns: hist_imgs_e,
            current_turn: (
                "Review these three 4 MiB PDFs".to_owned(),
                three_pdfs.clone(),
            ),
            max_body_bytes: 16 * 1024 * 1024,
            max_images: 10,
            with_vision: true,
            with_aux_vision: false,
        },
    )
    .await;
    let plan_e = planner
        .prepare_model_iteration(ContextPlanInput {
            mode: musteragent_context::ContextPlanMode::ToolCapable,
            active_model_route_ordinal: 0,
            attempt: fix_e.attempt.clone(),
            next_iteration: 1,
            invocation_timing:
                musteragent_runtime_snapshot::RunExecutionPolicySnapshot::production_defaults()
                    .model_invocation_timing(UtcTimestamp::from_unix_millis(0))
                    .expect("current timing"),
            continuation_ref: None,
            continuation_source_invocation_id: None,
            consecutive_empty_responses: 0,
        })
        .await
        .expect("three 4 MiB PDFs + images must plan cleanly by priority");
    let inline_files: Vec<ContentId> = plan_e
        .request
        .input
        .iter()
        .flat_map(|m| &m.content)
        .filter_map(|p| match p {
            CanonicalContentPart::File(r) => Some(r.content_id),
            _ => None,
        })
        .collect();
    assert_eq!(
        inline_files,
        vec![three_pdfs[0].0.content_id, three_pdfs[1].0.content_id],
        "first two 4 MiB PDFs fit in 15.2 MiB budget, third must be demoted in order"
    );
    assert!(
        plan_e
            .request
            .input
            .iter()
            .flat_map(|m| &m.content)
            .any(|p| {
                matches!(p, CanonicalContentPart::Text(t)
            if t.as_str().contains(&three_pdfs[2].0.content_id.to_string())
            && t.as_str().contains("request_budget")
            && t.as_str().contains("name=report_2.pdf"))
            })
    );
    let wire_bytes_e = sizer
        .encoded_body_bytes(&plan_e.request)
        .await
        .expect("size plan e");
    assert!(
        wire_bytes_e <= 16 * 1024 * 1024,
        "three PDFs + images wire bytes {wire_bytes_e} exceeded 16 MiB"
    );

    pool.close().await;
}
