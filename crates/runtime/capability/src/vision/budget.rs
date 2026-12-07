//! Wire-byte budgeting, rendition resolution, and batch partitioning for
//! `vision_analyze` (both native-primary mounts and auxiliary vision routes).

use musteragent_content_ref::ContentRef;
use musteragent_identity::TenantId;
use musteragent_model::{DEFAULT_MAX_REQUEST_BODY_BYTES, ModelRoute, RequestBodyProfile};
use musteragent_runtime_content::{
    ContentStoreError, ModelImageEncodePriority, ModelImageRenditionError,
    ModelImageRenditionProfile, ModelImageRenditions, ResolvedModelImage,
    resolve_model_image_rendition,
};
use musteragent_runtime_model::{
    CanonicalContentPart, EncodedRequestSizeError, EncodedRequestSizer, media_body_budget_cap,
};
use musteragent_runtime_snapshot::PinnedModelRoute;

use super::{
    VisionAnalysisMode, VisionCapabilityError, VisionExecutionRequest, VisionInput,
    VisionModelImage, VisionModelInvocation, VisionPartition, pinned_model_supports_vision,
    vision_input_profile,
};

/// Resolves foreground model-image renditions when `renditions` is configured.
///
/// The returned `VisionModelImage`s carry the rendition `ContentRef` as
/// `image_ref` (for wire sizing and auxiliary invocation) and preserve the
/// original `source_content_id` so prompt labels still reference the original
/// source identity.
pub(super) async fn resolve_renditions(
    renditions: Option<&dyn ModelImageRenditions>,
    tenant_id: TenantId,
    source_images: &[VisionModelImage],
) -> Result<Vec<VisionModelImage>, VisionCapabilityError> {
    let mut resolved = Vec::with_capacity(source_images.len());
    for source in source_images {
        match resolve_model_image_rendition(
            renditions,
            tenant_id,
            &source.image_ref,
            ModelImageRenditionProfile::ModelImageV1,
            ModelImageEncodePriority::Foreground,
        )
        .await
        {
            Ok(ResolvedModelImage::Rendition(rendition)) => {
                resolved.push(VisionModelImage {
                    image_ref: rendition.content_ref,
                    source_content_id: Some(source.image_ref.content_id),
                    label: source.label.clone(),
                });
            }
            Ok(ResolvedModelImage::Original {
                content_ref,
                degraded,
            }) => {
                match degraded {
                    Some(
                        musteragent_runtime_content::ModelImageDegradationReason::RenditionCorrupt,
                    ) => {
                        tracing::error!(
                            tenant_id = %tenant_id,
                            source_content_id = %source.image_ref.content_id,
                            media.rendition.integrity_violation = 1u64,
                            media.rendition.image.degraded = 1u64,
                            reason = "rendition_corrupt",
                            "vision_analyze falling back to source image after derived rendition integrity failure"
                        );
                    }
                    Some(musteragent_runtime_content::ModelImageDegradationReason::Unavailable) => {
                        tracing::warn!(
                            tenant_id = %tenant_id,
                            source_content_id = %source.image_ref.content_id,
                            media.rendition.image.degraded = 1u64,
                            reason = "unavailable",
                            "vision_analyze falling back to source image after transient rendition failure"
                        );
                    }
                    None => {}
                }
                resolved.push(VisionModelImage {
                    image_ref: content_ref,
                    source_content_id: None,
                    label: source.label.clone(),
                });
            }
            Ok(ResolvedModelImage::Unsupported) | Err(ModelImageRenditionError::SourceCorrupt) => {
                return Err(VisionCapabilityError::UnsupportedImageContent);
            }
            Err(ModelImageRenditionError::NotFound) => {
                return Err(VisionCapabilityError::Content(ContentStoreError::NotFound));
            }
            Err(ModelImageRenditionError::Unauthorized) => {
                return Err(VisionCapabilityError::UnauthorizedContent);
            }
            Err(ModelImageRenditionError::Corrupt | ModelImageRenditionError::Unavailable) => {
                unreachable!("resolve_model_image_rendition degrades Unavailable and Corrupt");
            }
        }
    }
    Ok(resolved)
}

/// Validates that `effective_images` fit into the next primary-route request's
/// native-mount budget (`effective_max_body_bytes * 95 / 100 - request_base_bytes`
/// capped by `profile.max_total_image_bytes`, plus `max_images_per_request` and
/// `max_bytes_per_image`).
///
/// Rolling release: when `request.request_base_bytes` is `None` (a plan row
/// committed by an older binary), `base_bytes` defaults to `0` so the call is
/// not blocked; the next iteration's `MediaBudget` and pre-send adapter guard
/// still enforce the exact wire limit.
pub(super) fn check_native_primary_mount(
    request: &VisionExecutionRequest,
    input: &VisionInput,
    effective_images: &[VisionModelImage],
    sizer: &dyn EncodedRequestSizer,
) -> Result<Vec<VisionPartition>, VisionCapabilityError> {
    if effective_images.is_empty() {
        return Err(VisionCapabilityError::InvalidInput);
    }
    let profile = vision_input_profile(&request.primary_model)?;
    if profile.max_images_per_request == 0 {
        return Err(VisionCapabilityError::InvalidInput);
    }
    let effective_limit = request.effective_max_body_bytes.unwrap_or_else(|| {
        RequestBodyProfile::from_route(&request.primary_model.route)
            .map_or(DEFAULT_MAX_REQUEST_BODY_BYTES, |profile| {
                profile.max_body_bytes
            })
    });
    let base_bytes = request.request_base_bytes.unwrap_or(0);
    let mount_budget = media_body_budget_cap(effective_limit)
        .saturating_sub(base_bytes)
        .min(profile.max_total_image_bytes);

    let mut max_fit = 0_usize;
    let mut used_bytes = 0_u64;
    let mut oversized_single = false;
    for (index, image) in effective_images.iter().enumerate() {
        let wire_bytes = image_wire_bytes(sizer, &request.primary_model.route, &image.image_ref)?;
        if wire_bytes > profile.max_bytes_per_image || wire_bytes > mount_budget {
            oversized_single = true;
            break;
        }
        let next_bytes = used_bytes.saturating_add(wire_bytes);
        if index < profile.max_images_per_request && next_bytes <= mount_budget {
            used_bytes = next_bytes;
            max_fit = index + 1;
        } else {
            break;
        }
    }
    if oversized_single || max_fit < effective_images.len() {
        return Err(match input.analysis_mode {
            VisionAnalysisMode::Joint => VisionCapabilityError::JointInputLimit {
                max_fit,
                oversized_single,
            },
            VisionAnalysisMode::Independent => VisionCapabilityError::InputLimit {
                max_fit,
                oversized_single,
            },
        });
    }
    Ok(vec![VisionPartition {
        start: 0,
        count: effective_images.len(),
    }])
}

/// Partitions `effective_images` for one auxiliary vision route against both
/// `VisionInputProfile` and `(aux_route_limit * 95 / 100 - aux_base_bytes)`
/// measured on `vision_model::canonical_request` with empty images.
pub(super) async fn partition_auxiliary_images(
    candidate: &PinnedModelRoute,
    base_invocation: &VisionModelInvocation,
    effective_images: &[VisionModelImage],
    input: &VisionInput,
    sizer: &dyn EncodedRequestSizer,
) -> Result<Vec<VisionPartition>, VisionCapabilityError> {
    if !pinned_model_supports_vision(candidate) {
        return Err(VisionCapabilityError::AuxiliaryRouteInvalid);
    }
    if effective_images.is_empty() {
        return Err(VisionCapabilityError::InvalidInput);
    }
    let profile = vision_input_profile(candidate)?;
    if profile.max_images_per_request == 0 {
        return Err(VisionCapabilityError::InvalidInput);
    }
    let aux_route_limit = RequestBodyProfile::from_route(&candidate.route)
        .map_or(DEFAULT_MAX_REQUEST_BODY_BYTES, |profile| {
            profile.max_body_bytes
        });
    let aux_base_bytes = measure_aux_base_bytes(base_invocation, sizer).await?;
    let aux_budget = media_body_budget_cap(aux_route_limit)
        .saturating_sub(aux_base_bytes)
        .min(profile.max_total_image_bytes);

    let mut per_image_costs = Vec::with_capacity(effective_images.len());
    for (index, image) in effective_images.iter().enumerate() {
        let wire_bytes = image_wire_bytes(sizer, &candidate.route, &image.image_ref)?;
        let label_overhead = image_label_overhead(index, image);
        let entry_cost = wire_bytes.saturating_add(label_overhead);
        if wire_bytes > profile.max_bytes_per_image
            || wire_bytes > profile.max_total_image_bytes
            || entry_cost > aux_budget
        {
            return Err(match input.analysis_mode {
                VisionAnalysisMode::Joint => VisionCapabilityError::JointInputLimit {
                    max_fit: 0,
                    oversized_single: true,
                },
                VisionAnalysisMode::Independent => VisionCapabilityError::InputLimit {
                    max_fit: 0,
                    oversized_single: true,
                },
            });
        }
        per_image_costs.push((wire_bytes, entry_cost));
    }

    let mut partitions = Vec::new();
    let mut start = 0_usize;
    let mut count = 0_usize;
    let mut batch_wire_bytes = 0_u64;
    let mut batch_total_cost = 0_u64;
    for (index, &(wire_bytes, entry_cost)) in per_image_costs.iter().enumerate() {
        let next_wire = batch_wire_bytes.saturating_add(wire_bytes);
        let next_total = batch_total_cost.saturating_add(entry_cost);
        if count > 0
            && (count == profile.max_images_per_request
                || next_wire > profile.max_total_image_bytes
                || next_total > aux_budget)
        {
            partitions.push(VisionPartition { start, count });
            start = index;
            count = 0;
            batch_wire_bytes = 0;
            batch_total_cost = 0;
        }
        batch_wire_bytes = batch_wire_bytes.saturating_add(wire_bytes);
        batch_total_cost = batch_total_cost.saturating_add(entry_cost);
        count += 1;
    }
    if count > 0 {
        partitions.push(VisionPartition { start, count });
    }

    if partitions.len() > 1
        && input.analysis_mode == VisionAnalysisMode::Joint
        && !input.allow_degraded_joint_context
    {
        let max_fit = partitions.first().map_or(0, |partition| partition.count);
        return Err(VisionCapabilityError::JointInputLimit {
            max_fit,
            oversized_single: false,
        });
    }
    Ok(partitions)
}

async fn measure_aux_base_bytes(
    base_invocation: &VisionModelInvocation,
    sizer: &dyn EncodedRequestSizer,
) -> Result<u64, VisionCapabilityError> {
    let mut empty = base_invocation.clone();
    empty.images.clear();
    let canonical = crate::vision_model::canonical_request(&empty)?;
    sizer
        .encoded_body_bytes(&canonical)
        .await
        .map_err(map_sizer_error)
}

fn image_wire_bytes(
    sizer: &dyn EncodedRequestSizer,
    route: &ModelRoute,
    reference: &ContentRef,
) -> Result<u64, VisionCapabilityError> {
    sizer
        .encoded_part_bytes(route, &CanonicalContentPart::Image(reference.clone()))
        .map_err(map_sizer_error)
}

fn image_label_overhead(index: usize, image: &VisionModelImage) -> u64 {
    let label_len = image.label.as_deref().map_or(12, str::len);
    (128 + label_len + index.to_string().len()) as u64
}

fn map_sizer_error(error: EncodedRequestSizeError) -> VisionCapabilityError {
    match error {
        EncodedRequestSizeError::ContentUnavailable => {
            VisionCapabilityError::Content(ContentStoreError::Unavailable)
        }
        EncodedRequestSizeError::UnsupportedMedia => VisionCapabilityError::UnsupportedImageContent,
        EncodedRequestSizeError::InvalidRequest => VisionCapabilityError::RouteProfileInvalid,
    }
}

#[cfg(test)]
mod tests {
    use musteragent_runtime_content::ModelImageRenditionError;
    use std::collections::{BTreeMap, BTreeSet};
    use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

    use musteragent_activity::ActivityKind;
    use musteragent_capability::CapabilityKey;
    use musteragent_content_ref::{ContentRef, MediaType, SchemaRef, Sha256};
    use musteragent_event_envelope::{ExecutionScope, RuntimeHome};
    use musteragent_identity::{
        ActivityId, Actor, AttemptId, AttemptNumber, CapabilityProviderId, ContentId,
        ConversationId, CorrelationId, DottedKey, FencingToken, HomeEpoch, IdempotencyKey,
        InvocationId, LeaseId, LedgerRecordId, ParticipantId, PrincipalId, PrincipalKind, RunId,
        RuntimeSnapshotId, TenantId, ToolCallId, UtcTimestamp, VersionedKey, WorkspaceId,
    };
    use musteragent_model::{
        ApiFormat, CredentialGrantRef, ModelEntryId, ModelParameter, ModelProviderId, ModelRoute,
        PricingVersionRef, ProviderStatePolicy,
    };
    use musteragent_run::{AttemptContext, InvocationContext, RunContext, WorkerId};
    use musteragent_runtime_content::{ModelImageRendition, ModelImageRenditionEntry};
    use musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming;
    use musteragent_runtime_contract::{ApplicationFuture, TraceContext, TraceParent};
    use musteragent_runtime_model::base64_encoded_len;
    use musteragent_runtime_model::{CanonicalModelRequest, EncodedRequestSizer};
    use musteragent_runtime_snapshot::ModelStreamBudgetSnapshot;
    use musteragent_tool::ToolKey;

    use super::*;
    use crate::CapabilityInvocation;
    use crate::vision::{VisionDetail, VisionInputImage};

    struct FixedSizer {
        base_bytes: u64,
        part_overhead: u64,
    }

    impl EncodedRequestSizer for FixedSizer {
        fn encoded_body_bytes<'a>(
            &'a self,
            _request: &'a CanonicalModelRequest,
        ) -> ApplicationFuture<'a, Result<u64, EncodedRequestSizeError>> {
            Box::pin(async move { Ok(self.base_bytes) })
        }

        fn encoded_part_bytes(
            &self,
            _route: &ModelRoute,
            part: &CanonicalContentPart,
        ) -> Result<u64, EncodedRequestSizeError> {
            match part {
                CanonicalContentPart::Image(reference) => {
                    Ok(base64_encoded_len(reference.byte_length) + self.part_overhead)
                }
                _ => Ok(0),
            }
        }

        fn new_plan_session(&self) -> Box<dyn EncodedRequestSizer> {
            Box::new(Self {
                base_bytes: self.base_bytes,
                part_overhead: self.part_overhead,
            })
        }
    }

    struct StaticRenditions {
        entries: BTreeMap<ContentId, ModelImageRenditionEntry>,
    }

    impl ModelImageRenditions for StaticRenditions {
        fn ensure_with_priority<'a>(
            &'a self,
            _tenant_id: TenantId,
            source: &'a ContentRef,
            _profile: ModelImageRenditionProfile,
            _priority: musteragent_runtime_content::ModelImageEncodePriority,
        ) -> ApplicationFuture<'a, Result<ModelImageRenditionEntry, ModelImageRenditionError>>
        {
            let value = self
                .entries
                .get(&source.content_id)
                .cloned()
                .ok_or(ModelImageRenditionError::NotFound);
            Box::pin(async move { value })
        }

        fn lookup<'a>(
            &'a self,
            _tenant_id: TenantId,
            source_content_id: ContentId,
            _profile: ModelImageRenditionProfile,
        ) -> ApplicationFuture<'a, Result<Option<ModelImageRenditionEntry>, ModelImageRenditionError>>
        {
            let value = self.entries.get(&source_content_id).cloned();
            Box::pin(async move { Ok(value) })
        }

        fn lookup_batch<'a>(
            &'a self,
            _tenant_id: TenantId,
            source_content_ids: &'a [ContentId],
            _profile: ModelImageRenditionProfile,
        ) -> ApplicationFuture<
            'a,
            Result<BTreeMap<ContentId, ModelImageRenditionEntry>, ModelImageRenditionError>,
        > {
            let mut out = BTreeMap::new();
            for id in source_content_ids {
                if let Some(entry) = self.entries.get(id) {
                    out.insert(*id, entry.clone());
                }
            }
            Box::pin(async move { Ok(out) })
        }
    }

    fn route_with_limits(
        max_body_bytes: i64,
        max_images: i64,
        max_per_image: i64,
        max_total_images: i64,
    ) -> PinnedModelRoute {
        let mut parameters = BTreeMap::new();
        parameters.insert(
            DottedKey::new("request.max_body_bytes").expect("key"),
            ModelParameter::Int(max_body_bytes),
        );
        parameters.insert(
            DottedKey::new("vision.max_images_per_request").expect("key"),
            ModelParameter::Int(max_images),
        );
        parameters.insert(
            DottedKey::new("vision.max_bytes_per_image").expect("key"),
            ModelParameter::Int(max_per_image),
        );
        parameters.insert(
            DottedKey::new("vision.max_total_image_bytes").expect("key"),
            ModelParameter::Int(max_total_images),
        );
        PinnedModelRoute {
            route: ModelRoute {
                route_ref: VersionedKey::new("model.vision.test@1").expect("ref"),
                resolved_model_key: "vision-test".to_owned(),
                model_provider_id: ModelProviderId::from_uuid(uuid::Uuid::from_u128(
                    0x1111_1111_1111_4111_8111_1111_1111_1111,
                ))
                .expect("provider"),
                model_entry_id: ModelEntryId::from_uuid(uuid::Uuid::from_u128(
                    0x2222_2222_2222_4222_8222_2222_2222_2222,
                ))
                .expect("entry"),
                api_format: ApiFormat::AnthropicMessages,
                adapter_version: VersionedKey::new("anthropic.messages@1").expect("adapter"),
                protocol_version: VersionedKey::new("anthropic.messages@1").expect("protocol"),
                context_window: NonZeroU64::new(128_000).expect("ctx"),
                max_output_tokens: NonZeroU64::new(4_096).expect("out"),
                capabilities: BTreeSet::from([DottedKey::new("vision").expect("vision")]),
                parameters,
                fallback_route_refs: Vec::new(),
                pricing_version_ref: PricingVersionRef::new("catalog:test@1").expect("pricing"),
                provider_state_policy: ProviderStatePolicy::Stateless,
            },
            credential_grant_ref: CredentialGrantRef::new("grant_vision_test").expect("cred"),
        }
    }

    fn image_ref(byte_length: u64, seed: u8) -> ContentRef {
        ContentRef {
            content_id: ContentId::generate(),
            media_type: MediaType::new("image/jpeg").expect("mime"),
            byte_length,
            sha256: Sha256::digest([seed]),
        }
    }

    fn exec_request(
        primary: PinnedModelRoute,
        request_base_bytes: Option<u64>,
        effective_max_body_bytes: Option<u64>,
    ) -> VisionExecutionRequest {
        let tenant_id = TenantId::generate();
        let conversation_id = ConversationId::generate();
        let run_id = RunId::generate();
        let attempt_id = AttemptId::generate();
        let attempt_number = AttemptNumber::new(1).expect("attempt");
        let timing = InvocationExecutionTiming::LegacyFixed {
            deadline: UtcTimestamp::from_unix_millis(i64::MAX),
        };
        let run_context = RunContext {
            tenant_id,
            conversation_id,
            activity_id: ActivityId::generate(),
            activity_kind: ActivityKind::Chat,
            run_id,
            executor_participant_id: ParticipantId::generate(),
            requested_by_participant_id: ParticipantId::generate(),
            parent_run_id: None,
            delegation_id: None,
            execution_scope: ExecutionScope::Workspace {
                workspace_id: WorkspaceId::generate(),
            },
            control_home: RuntimeHome::Cloud,
            execution_home: RuntimeHome::Cloud,
            home_epoch: HomeEpoch::new(1).expect("epoch"),
            runtime_snapshot_id: RuntimeSnapshotId::generate(),
        };
        let invocation_context = InvocationContext {
            invocation_id: InvocationId::generate(),
            run_context,
            attempt_context: AttemptContext {
                run_id,
                attempt_id,
                attempt_number,
                worker_id: WorkerId::new("vision-budget-test").expect("worker"),
                lease_id: LeaseId::generate(),
                fencing_token: FencingToken::new(1).expect("fence"),
                lease_expires_at: UtcTimestamp::from_unix_millis(i64::MAX),
            },
            parent_invocation_id: None,
            causation_id: LedgerRecordId::generate(),
            correlation_id: CorrelationId::generate(),
            timing: timing.clone(),
        };
        let req_ref = image_ref(16, 0);
        VisionExecutionRequest {
            capability: CapabilityInvocation {
                invocation_id: InvocationId::generate(),
                tenant_id,
                conversation_id,
                run_id,
                requested_by_attempt_id: attempt_id,
                execution_attempt_id: attempt_id,
                execution_attempt_number: attempt_number,
                actor: Actor {
                    tenant_id,
                    principal_id: PrincipalId::generate(),
                    principal_kind: PrincipalKind::User,
                },
                tool_call_id: ToolCallId::new("call_1").expect("call"),
                tool_key: ToolKey::from_versioned_key(
                    VersionedKey::new("vision.analyze@4").expect("tool"),
                ),
                capability_key: CapabilityKey::from_versioned_key(
                    VersionedKey::new("vision.analyze@4").expect("cap"),
                ),
                capability_provider_id: CapabilityProviderId::generate(),
                idempotency_key: IdempotencyKey::new("idem-1").expect("idem"),
                request_ref: req_ref,
                request_schema: SchemaRef {
                    schema_key: VersionedKey::new("schema.in@1").expect("schema"),
                    schema_hash: Sha256::digest(b"in"),
                },
                result_schema: SchemaRef {
                    schema_key: VersionedKey::new("schema.out@1").expect("schema"),
                    schema_hash: Sha256::digest(b"out"),
                },
                authorized_content: Vec::new(),
                workspace_id: None,
                timing,
                trace_context: TraceContext {
                    traceparent: TraceParent::new(
                        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                    )
                    .expect("traceparent"),
                    tracestate: None,
                },
                execution_grant_proof: None,
            },
            model_invocation_context: invocation_context,
            primary_model: primary,
            auxiliary_models: Vec::new(),
            stream_budget: ModelStreamBudgetSnapshot {
                max_event_bytes: NonZeroUsize::new(1_048_576).expect("ev"),
                max_events: NonZeroU32::new(1000).expect("n"),
                max_total_bytes: NonZeroU64::new(16_777_216).expect("tot"),
                max_tool_calls: NonZeroU32::new(8).expect("tc"),
                max_tool_argument_bytes: NonZeroUsize::new(1024).expect("arg"),
                max_reasoning_replay_bytes: NonZeroUsize::new(1024).expect("r"),
            },
            task_context_refs: Vec::new(),
            request_base_bytes,
            effective_max_body_bytes,
        }
    }

    fn vision_input(count: usize, mode: VisionAnalysisMode) -> VisionInput {
        VisionInput {
            images: (0..count)
                .map(|_| VisionInputImage {
                    content_id: ContentId::generate().to_string(),
                    label: None,
                })
                .collect(),
            question: "Describe".to_owned(),
            detail: VisionDetail::Auto,
            analysis_mode: mode,
            allow_degraded_joint_context: false,
        }
    }

    #[test]
    fn native_mount_returns_exact_max_fit_against_body_budget_minus_base_bytes() {
        let primary = route_with_limits(8 * 1024 * 1024, 10, 5 * 1024 * 1024, 20 * 1024 * 1024);
        let req = exec_request(primary, Some(2 * 1024 * 1024), Some(8 * 1024 * 1024));
        let sizer = FixedSizer {
            base_bytes: 0,
            part_overhead: 64,
        };
        let images: Vec<_> = (0..4_u8)
            .map(|i| VisionModelImage {
                image_ref: image_ref(1_536 * 1024, i + 1),
                source_content_id: None,
                label: None,
            })
            .collect();

        let err = check_native_primary_mount(
            &req,
            &vision_input(4, VisionAnalysisMode::Independent),
            &images,
            &sizer,
        )
        .expect_err("4 images exceed 5.6 MiB mount budget");
        assert_eq!(
            err,
            VisionCapabilityError::InputLimit {
                max_fit: 2,
                oversized_single: false,
            }
        );

        let ok = check_native_primary_mount(
            &req,
            &vision_input(2, VisionAnalysisMode::Independent),
            &images[..2],
            &sizer,
        )
        .expect("2 images fit");
        assert_eq!(ok.len(), 1);
        assert_eq!(ok[0].count, 2);
    }

    #[test]
    fn native_mount_accepts_null_request_base_bytes_for_rolling_release() {
        let primary = route_with_limits(16 * 1024 * 1024, 10, 5 * 1024 * 1024, 20 * 1024 * 1024);
        let req = exec_request(primary, None, None);
        let sizer = FixedSizer {
            base_bytes: 0,
            part_overhead: 64,
        };
        let images = vec![VisionModelImage {
            image_ref: image_ref(512 * 1024, 1),
            source_content_id: None,
            label: None,
        }];
        let ok = check_native_primary_mount(
            &req,
            &vision_input(1, VisionAnalysisMode::Joint),
            &images,
            &sizer,
        )
        .expect("rolling release plan with NULL request_base_bytes must run");
        assert_eq!(ok.len(), 1);
    }

    #[tokio::test]
    async fn auxiliary_partitioning_uses_renditions_and_aux_base_bytes() {
        let aux = route_with_limits(4 * 1024 * 1024, 10, 5 * 1024 * 1024, 20 * 1024 * 1024);
        let sizer = FixedSizer {
            base_bytes: 512 * 1024,
            part_overhead: 128,
        };
        let mut rendition_map = BTreeMap::new();
        let mut source_images = Vec::new();
        for i in 0..3_u8 {
            let src = image_ref(5 * 1024 * 1024, i + 1);
            let rend = image_ref(1024 * 1024, 50 + i);
            rendition_map.insert(
                src.content_id,
                ModelImageRenditionEntry::Ready(ModelImageRendition {
                    content_ref: rend,
                    width: 1568,
                    height: 1176,
                }),
            );
            source_images.push(VisionModelImage {
                image_ref: src,
                source_content_id: None,
                label: Some(format!("img-{i}")),
            });
        }
        let store = StaticRenditions {
            entries: rendition_map,
        };
        let effective = resolve_renditions(Some(&store), TenantId::generate(), &source_images)
            .await
            .expect("resolve renditions");
        for (src, eff) in source_images.iter().zip(&effective) {
            assert_eq!(eff.source_content_id, Some(src.image_ref.content_id));
            assert_ne!(eff.image_ref.content_id, src.image_ref.content_id);
            assert_eq!(eff.image_ref.byte_length, 1024 * 1024);
        }

        let exec = exec_request(aux.clone(), None, None);
        let base_inv = VisionModelInvocation {
            capture_provider_failure: false,
            invocation_context: exec.model_invocation_context,
            model: aux.clone(),
            stream_budget: exec.stream_budget,
            images: Vec::new(),
            question: "Compare".to_owned(),
            detail: VisionDetail::Auto,
            analysis_mode: VisionAnalysisMode::Independent,
            task_context: Vec::new(),
        };

        let partitions = partition_auxiliary_images(
            &aux,
            &base_inv,
            &effective,
            &vision_input(3, VisionAnalysisMode::Independent),
            &sizer,
        )
        .await
        .expect("independent mode partitions across 2 batches");
        assert_eq!(partitions.len(), 2);
        assert_eq!(partitions[0].count, 2);
        assert_eq!(partitions[1].count, 1);

        let joint_err = partition_auxiliary_images(
            &aux,
            &base_inv,
            &effective,
            &vision_input(3, VisionAnalysisMode::Joint),
            &sizer,
        )
        .await
        .expect_err("joint mode cannot split across batches without opt-in");
        assert_eq!(
            joint_err,
            VisionCapabilityError::JointInputLimit {
                max_fit: 2,
                oversized_single: false,
            }
        );
    }

    #[tokio::test]
    async fn resolve_renditions_degrades_to_original_on_unavailable_and_corrupt() {
        struct ErrorRenditions(ModelImageRenditionError);

        impl ModelImageRenditions for ErrorRenditions {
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
            ) -> ApplicationFuture<
                'a,
                Result<Option<ModelImageRenditionEntry>, ModelImageRenditionError>,
            > {
                Box::pin(async { Ok(None) })
            }
        }

        let src = image_ref(512 * 1024, 9);
        let images = vec![VisionModelImage {
            image_ref: src.clone(),
            source_content_id: None,
            label: Some("photo".to_owned()),
        }];

        for err in [
            ModelImageRenditionError::Unavailable,
            ModelImageRenditionError::Corrupt,
        ] {
            let store = ErrorRenditions(err);
            let resolved = resolve_renditions(Some(&store), TenantId::generate(), &images)
                .await
                .expect("unavailable or corrupt derived rendition must degrade to original");
            assert_eq!(resolved.len(), 1);
            assert_eq!(resolved[0].image_ref, src);
            assert_eq!(resolved[0].source_content_id, None);
            assert_eq!(resolved[0].label.as_deref(), Some("photo"));
        }

        let source_corrupt = ErrorRenditions(ModelImageRenditionError::SourceCorrupt);
        assert_eq!(
            resolve_renditions(Some(&source_corrupt), TenantId::generate(), &images).await,
            Err(VisionCapabilityError::UnsupportedImageContent)
        );
    }

    #[test]
    fn native_mount_flags_oversized_single_image_even_after_earlier_images_fit() {
        let primary = route_with_limits(16 * 1024 * 1024, 10, 5 * 1024 * 1024, 20 * 1024 * 1024);
        let req = exec_request(primary, Some(10 * 1024 * 1024), Some(16 * 1024 * 1024));
        let sizer = FixedSizer {
            base_bytes: 0,
            part_overhead: 64,
        };
        let images = vec![
            VisionModelImage {
                image_ref: image_ref(512 * 1024, 1),
                source_content_id: None,
                label: None,
            },
            VisionModelImage {
                image_ref: image_ref(512 * 1024, 2),
                source_content_id: None,
                label: None,
            },
            VisionModelImage {
                image_ref: image_ref(5 * 1024 * 1024, 3),
                source_content_id: None,
                label: None,
            },
        ];
        let err = check_native_primary_mount(
            &req,
            &vision_input(3, VisionAnalysisMode::Independent),
            &images,
            &sizer,
        )
        .expect_err("3rd image exceeds max_bytes_per_image and mount budget");
        assert_eq!(
            err,
            VisionCapabilityError::InputLimit {
                max_fit: 2,
                oversized_single: true,
            }
        );
    }
}
