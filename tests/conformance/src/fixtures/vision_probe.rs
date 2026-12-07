//! Executes the real `BuiltinVisionCapability` against a loaded
//! `ToolExecutionMaterial` and `ContentStore` with a recording `VisionModelInvoker`.
//! Verifies end-to-end that `vision_analyze` accepts authorized `content_id`s and
//! rejects unauthorized ones with `VisionCapabilityError::UnauthorizedContent`.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};

use musteragent_capability::CapabilityKey;
use musteragent_content_ref::{ContentRef, MediaType, SchemaRef, Sha256};
use musteragent_identity::{
    CapabilityProviderId, ContentId, CorrelationId, DottedKey, IdempotencyKey, InvocationId,
    LedgerRecordId, ToolCallId, UtcTimestamp, VersionedKey,
};
use musteragent_model::{
    ApiFormat, CredentialGrantRef, ModelRoute, PricingVersionRef, ProviderStatePolicy,
};
use musteragent_run::{AttemptContext, InvocationContext};
use musteragent_runtime_capability::{
    BuiltinVisionCapability, CapabilityInvocation, ToolExecutionMaterial, VisionCapabilityError,
    VisionExecutionRequest, VisionModelInvocation, VisionModelInvoker, VisionModelResult,
};
use musteragent_runtime_content::{ContentStore, PutContent};
use musteragent_runtime_contract::{
    ApplicationFuture, OpaqueExternalRef, TraceContext, TraceParent,
    execution_liveness::InvocationExecutionTiming,
};
use musteragent_runtime_snapshot::{PinnedModelRoute, RunExecutionPolicySnapshot};
use musteragent_tool::ToolKey;
use serde_json::json;

#[derive(Default)]
struct RecordingVisionModel {
    seen_images: Mutex<Vec<ContentRef>>,
}

impl VisionModelInvoker for RecordingVisionModel {
    fn analyze(
        &self,
        request: VisionModelInvocation,
    ) -> ApplicationFuture<'_, Result<VisionModelResult, VisionCapabilityError>> {
        Box::pin(async move {
            let mut seen = self.seen_images.lock().expect("vision model lock");
            for image in request.images {
                seen.push(image.image_ref);
            }
            Ok(VisionModelResult {
                analysis: "probe ok".to_owned(),
                resolved_model_key: "vision-probe".to_owned(),
                provider_request_ref: Some(
                    OpaqueExternalRef::new("vision-probe-1").expect("provider ref"),
                ),
            })
        })
    }
}

fn route(supports_vision: bool, grant_seed: &str) -> PinnedModelRoute {
    let mut capabilities = BTreeSet::new();
    if supports_vision {
        capabilities.insert(DottedKey::new("vision").expect("vision capability"));
    }
    PinnedModelRoute {
        route: ModelRoute {
            route_ref: VersionedKey::new(if supports_vision {
                "cloud.vision-probe@1"
            } else {
                "cloud.text-probe@1"
            })
            .expect("route ref"),
            resolved_model_key: if supports_vision {
                "vision-probe".to_owned()
            } else {
                "text-probe".to_owned()
            },
            model_provider_id: "019fa6de-38fd-7000-8000-000000000441"
                .parse()
                .expect("provider id"),
            model_entry_id: "019fa6de-38fd-7000-8000-000000000442"
                .parse()
                .expect("entry id"),
            api_format: ApiFormat::OpenAiResponses,
            adapter_version: VersionedKey::new("probe.adapter@1").expect("adapter"),
            protocol_version: VersionedKey::new("probe.protocol@1").expect("protocol"),
            context_window: NonZeroU64::new(32_768).expect("context window"),
            max_output_tokens: NonZeroU64::new(4_096).expect("max output"),
            capabilities,
            parameters: BTreeMap::new(),
            fallback_route_refs: Vec::new(),
            pricing_version_ref: PricingVersionRef::new("catalog:probe.pricing@1")
                .expect("pricing"),
            provider_state_policy: ProviderStatePolicy::Stateless,
        },
        credential_grant_ref: CredentialGrantRef::new(format!("grant_{grant_seed}"))
            .expect("grant ref"),
    }
}

/// Calls `BuiltinVisionCapability::execute` for `content_id` using the
/// `authorized_content` from `material`. Returns the exact `ContentRef`s sent
/// to the auxiliary vision model on success.
pub async fn analyze_image(
    content: Arc<dyn ContentStore>,
    attempt: &AttemptContext,
    material: &ToolExecutionMaterial,
    content_id: ContentId,
) -> Result<Vec<ContentRef>, VisionCapabilityError> {
    let request_ref = content
        .put(PutContent {
            tenant_id: material.run_context.tenant_id,
            media_type: MediaType::new("application/json").expect("media type"),
            bytes: serde_json::to_vec(&json!({
                "images": [{"content_id": content_id.to_string()}],
                "question": "Describe the image."
            }))
            .expect("encode vision request"),
        })
        .await
        .expect("store vision request");

    let model = Arc::new(RecordingVisionModel::default());
    let runtime = BuiltinVisionCapability::new(
        content,
        Arc::clone(&model) as Arc<dyn VisionModelInvoker>,
        Arc::new(musteragent_runtime_model::FixtureEncodedRequestSizer),
    );
    let timing = InvocationExecutionTiming::LegacyFixed {
        deadline: UtcTimestamp::from_unix_millis(i64::MAX / 2),
    };
    let invocation = CapabilityInvocation {
        actor: material.actor,
        tenant_id: material.run_context.tenant_id,
        conversation_id: material.run_context.conversation_id,
        run_id: material.run_context.run_id,
        requested_by_attempt_id: attempt.attempt_id,
        execution_attempt_id: attempt.attempt_id,
        execution_attempt_number: attempt.attempt_number,
        invocation_id: InvocationId::generate(),
        tool_call_id: ToolCallId::new("vision-probe-call").expect("tool call id"),
        tool_key: ToolKey::from_versioned_key(
            VersionedKey::new("vision.analyze@3").expect("tool key"),
        ),
        capability_key: CapabilityKey::from_versioned_key(
            VersionedKey::new("vision.analyze@3").expect("capability key"),
        ),
        capability_provider_id: CapabilityProviderId::generate(),
        idempotency_key: IdempotencyKey::new(format!("vision-probe:{content_id}"))
            .expect("idempotency"),
        request_ref,
        request_schema: SchemaRef {
            schema_key: VersionedKey::new("vision.analyze.input@3").expect("input schema"),
            schema_hash: Sha256::digest(b"vision-probe-input"),
        },
        result_schema: SchemaRef {
            schema_key: VersionedKey::new("vision.analyze.output@3").expect("output schema"),
            schema_hash: Sha256::digest(b"vision-probe-output"),
        },
        authorized_content: material.authorized_content.clone(),
        workspace_id: None,
        timing: timing.clone(),
        trace_context: TraceContext {
            traceparent: TraceParent::new(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            )
            .expect("traceparent"),
            tracestate: None,
        },
        execution_grant_proof: None,
    };
    let model_invocation_context = InvocationContext {
        invocation_id: InvocationId::generate(),
        run_context: material.run_context,
        attempt_context: attempt.clone(),
        parent_invocation_id: None,
        causation_id: LedgerRecordId::generate(),
        correlation_id: CorrelationId::generate(),
        timing,
    };
    let seed = material.run_context.run_id.to_string();
    runtime
        .execute(VisionExecutionRequest {
            capability: invocation,
            model_invocation_context,
            primary_model: route(false, &seed),
            auxiliary_models: vec![route(true, &seed)],
            stream_budget: RunExecutionPolicySnapshot::production_defaults().model_stream,
            task_context_refs: Vec::new(),
            request_base_bytes: None,
            effective_max_body_bytes: None,
        })
        .await?;
    Ok(model.seen_images.lock().expect("vision model lock").clone())
}
