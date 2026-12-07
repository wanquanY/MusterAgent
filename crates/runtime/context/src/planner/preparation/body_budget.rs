//! Request-body limit probing and post-encode shrink / target enforcement.

use super::*;

pub(super) struct MediaTokenPreview<'a> {
    pub ids: &'a IterationIds,
    pub input: &'a ContextPlanInput,
    pub material: &'a ContextMaterial,
    pub active_route: &'a ModelRoute,
    pub credential_grant_ref: &'a CredentialGrantRef,
    pub instructions: &'a [ModelText],
    pub uncompressed_input: &'a [CanonicalMessage],
    pub message_tiers: &'a [incremental_material::EntryMediaTier],
    pub runtime_events: &'a [musteragent_runtime_model::CanonicalRuntimeEvent],
    pub tools: &'a [CanonicalToolDefinition],
    pub target_max_body_bytes: u64,
    pub has_aux_vision: bool,
    pub sizer: &'a dyn musteragent_runtime_model::EncodedRequestSizer,
}

pub(super) struct BodyLimitProbe {
    pub target_max_body_bytes: u64,
    pub preview_request_base_bytes: u64,
    pub rejected_encoded_body_bytes: Option<u64>,
}

pub(super) struct BodyLimitCheck<'a> {
    pub input: &'a ContextPlanInput,
    pub material: &'a ContextMaterial,
    pub request: &'a CanonicalModelRequest,
    pub request_bytes_len: u64,
    pub known_encoded_body_bytes: Option<u64>,
    pub target_max_body_bytes: u64,
    pub recover_capacity: bool,
    pub uncompressed_provider_input: Vec<CanonicalMessage>,
    pub previous_summary_text: Option<&'a str>,
    pub model_action_correction_turn: Option<CanonicalMessage>,
    pub original_runtime_events: Option<Vec<musteragent_runtime_model::CanonicalRuntimeEvent>>,
    pub pending_compaction_resolution: Option<&'a PendingCompactionResolution>,
    pub sizer: &'a dyn musteragent_runtime_model::EncodedRequestSizer,
}

impl DurableContextPlanner {
    /// Estimates message tokens plus any `MediaBudget` instruction reminder
    /// delta on the uncompressed request so oversized media that `MediaBudget`
    /// demotes to cards (e.g. a 20 MiB PDF or 30 current-turn images) does not
    /// trigger spurious compaction or `QuotaExceeded`, while keeping
    /// `input_tokens_before >= input_tokens_after` invariant when reminders
    /// are appended.
    pub(super) async fn estimate_uncompressed_input_tokens(
        &self,
        preview: MediaTokenPreview<'_>,
    ) -> Result<(u64, Option<u64>), ContextPlanError> {
        if !media_budget::has_binary_media(preview.uncompressed_input) {
            return Ok((estimate_messages(preview.uncompressed_input), None));
        }
        let base_instruction_tokens = estimate_instruction_tokens(preview.instructions);
        let mut request = CanonicalModelRequest {
            invocation: InvocationContext {
                invocation_id: preview.ids.invocation_id,
                run_context: preview.material.run_context,
                attempt_context: preview.input.attempt.clone(),
                parent_invocation_id: None,
                causation_id: last_causation_id(preview.material)?,
                correlation_id: preview.ids.correlation_id,
                timing: preview.input.invocation_timing.clone(),
            },
            route: preview.active_route.clone(),
            route_role: ModelInvocationRouteRole::Chat,
            credential_grant_ref: preview.credential_grant_ref.clone(),
            continuation_ref: None,
            instructions: preview.instructions.to_vec(),
            input: preview.uncompressed_input.to_vec(),
            runtime_events: preview.runtime_events.to_vec(),
            tools: preview.tools.to_vec(),
            response_schema: None,
            reasoning_policy: reasoning_policy(preview.material),
            cache_policy: CachePolicy::ExplicitEphemeralPrefix,
            stream_budget: preview
                .material
                .runtime_snapshot
                .execution_policy
                .model_stream,
            max_output_tokens: output_budget(preview.material, preview.active_route)?,
            temperature: temperature(preview.material),
            effective_max_body_bytes: Some(preview.target_max_body_bytes),
        };
        let outcome = media_budget::preview_for_token_estimate(
            &mut request,
            media_budget::MediaBudgetInput {
                run_id: preview.material.run_context.run_id,
                image_renditions: &preview.material.image_renditions,
                attachment_display_names: &preview.material.attachment_display_names,
                message_tiers: preview.message_tiers,
                effective_max_body_bytes: preview.target_max_body_bytes,
                sizer: preview.sizer,
                has_media_inspect: dialogue::media_inspect_available(preview.material),
                has_video_narrate: dialogue::video_narrate_available(preview.material),
                has_aux_vision: preview.has_aux_vision,
                need_final_body_bytes: false,
                inline_content_unavailable: preview.material.inline_content_unavailable,
            },
        )
        .await?;
        let extra_instruction_tokens = estimate_instruction_tokens(&request.instructions)
            .saturating_sub(base_instruction_tokens);
        Ok((
            estimate_messages(&request.input).saturating_add(extra_instruction_tokens),
            Some(outcome.request_base_bytes),
        ))
    }

    pub(super) fn media_budget_handles_body_limit(probe: BodyLimitProbe) -> bool {
        media_budget::stripped_base_satisfies_body_limit(
            probe.preview_request_base_bytes,
            probe.target_max_body_bytes,
            probe.rejected_encoded_body_bytes,
        )
    }

    /// Every capacity replan must be smaller than the rejected request; when
    /// nothing is left to shrink the Run ends. A request still above the
    /// learned target goes out: the provider decides, and a further rejection
    /// teaches a smaller target.
    pub(super) async fn verify_recovery_body_target(
        &self,
        check: BodyLimitCheck<'_>,
    ) -> Result<(), ContextPlanError> {
        if !check.recover_capacity
            && check
                .material
                .run_request_too_large_rejected_bytes
                .is_none()
        {
            return Ok(());
        }
        let current_encoded = match check.known_encoded_body_bytes {
            Some(bytes) => bytes,
            None => Self::encoded_request_body_bytes_with(check.sizer, check.request).await?,
        };
        if current_encoded > check.target_max_body_bytes {
            tracing::warn!(
                run_id = %check.material.run_context.run_id,
                invocation_id = %check.request.invocation.invocation_id,
                encoded_body_bytes = current_encoded,
                target_max_body_bytes = check.target_max_body_bytes,
                "Request stays above the learned body target after every shrink step",
            );
        }
        if !check.recover_capacity {
            return Ok(());
        }
        let did_not_shrink =
            if let Some(previous_encoded) = check.material.rejected_encoded_body_bytes {
                current_encoded >= previous_encoded
            } else if let Some(previous_canonical) = check.material.rejected_request_bytes {
                // Rolling-release compatibility: an older Worker recorded only
                // canonical bytes (`rejected_request_bytes`), so compare in
                // matching canonical units rather than mixing wire JSON bytes.
                check.request_bytes_len >= previous_canonical
            } else {
                let mut original = check.request.clone();
                original.input = check.uncompressed_provider_input;
                if check.input.continuation_ref.is_none() {
                    attach_history_summary(&mut original.input, check.previous_summary_text)?;
                }
                if let Some(turn) = check.model_action_correction_turn {
                    original.input.push(turn);
                }
                original.runtime_events = check
                    .original_runtime_events
                    .ok_or_else(ContextPlanError::invariant)?;
                original.continuation_ref = check.input.continuation_ref.clone();
                let previous_encoded =
                    Self::encoded_request_body_bytes_with(check.sizer, &original).await?;
                current_encoded >= previous_encoded
            };
        if !did_not_shrink {
            return Ok(());
        }
        tracing::error!(
            run_id = %check.material.run_context.run_id,
            invocation_id = %check.request.invocation.invocation_id,
            route_ref = check.request.route.route_ref.as_str(),
            encoded_body_bytes = current_encoded,
            target_max_body_bytes = check.target_max_body_bytes,
            instruction_count = check.request.instructions.len(),
            tool_count = check.request.tools.len(),
            "Capacity recovery cannot shrink the request any further",
        );
        let error = capacity::exceeded();
        if let Some(pending) = check.pending_compaction_resolution {
            self.plans
                .fail_compaction(ContextCompactionFailureCommit {
                    attempt: check.input.attempt.clone(),
                    invocation_id: pending.invocation_id,
                    error: compaction_error_info(&error)?,
                })
                .await?;
        }
        Err(error)
    }
}
