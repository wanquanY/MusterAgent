use super::*;
mod inline_load_failed;
mod modalities_and_limits;
use std::collections::BTreeSet;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

use musteragent_activity::ActivityKind;
use musteragent_content_ref::{ContentRef, MediaType, Sha256};
use musteragent_event_envelope::{ExecutionScope, RuntimeHome};
use musteragent_identity::{
    ActivityId, AttemptId, AttemptNumber, ContentId, ConversationId, ConversationSeq,
    CorrelationId, DottedKey, FencingToken, HomeEpoch, InvocationId, LeaseId, LedgerRecordId,
    ParticipantId, RunId, RuntimeSnapshotId, TenantId, ToolCallId, UtcTimestamp, VersionedKey,
    WorkspaceId,
};
use musteragent_model::{
    ApiFormat, ModelEntryId, ModelParameter, ModelProviderId, ModelRoute, PricingVersionRef,
    ProviderStatePolicy,
};
use musteragent_run::{AttemptContext, InvocationContext, RunContext, WorkerId};
use musteragent_runtime_content::{ModelImageRendition, ModelImageRenditionEntry};
use musteragent_runtime_contract::ErrorCode;
use musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming;
use musteragent_runtime_model::{
    CachePolicy, CanonicalRole, CanonicalToolCall, JsonValue, ModelInvocationRouteRole,
    ReasoningPolicy, base64_encoded_len,
};
use musteragent_runtime_snapshot::ModelStreamBudgetSnapshot;
use musteragent_tool::WireName;

struct ExactFakeSizer {
    envelope_bytes: u64,
    part_overhead: u64,
}

impl EncodedRequestSizer for ExactFakeSizer {
    fn encoded_body_bytes<'a>(
        &'a self,
        request: &'a CanonicalModelRequest,
    ) -> musteragent_runtime_contract::ApplicationFuture<'a, Result<u64, EncodedRequestSizeError>>
    {
        Box::pin(async move {
            let mut total = self.envelope_bytes;
            for instruction in &request.instructions {
                total = total.saturating_add(instruction.as_str().len() as u64);
            }
            for message in &request.input {
                for part in &message.content {
                    total = total.saturating_add(self.encoded_part_bytes(&request.route, part)?);
                }
            }
            Ok(total)
        })
    }

    fn encoded_part_bytes(
        &self,
        _route: &ModelRoute,
        part: &CanonicalContentPart,
    ) -> Result<u64, EncodedRequestSizeError> {
        match part {
            CanonicalContentPart::Text(text) => Ok(text.as_str().len() as u64),
            CanonicalContentPart::Image(reference)
            | CanonicalContentPart::File(reference)
            | CanonicalContentPart::Audio(reference)
            | CanonicalContentPart::Video(reference) => {
                Ok(base64_encoded_len(reference.byte_length).saturating_add(self.part_overhead))
            }
        }
    }

    fn new_plan_session(&self) -> Box<dyn EncodedRequestSizer> {
        Box::new(Self {
            envelope_bytes: self.envelope_bytes,
            part_overhead: self.part_overhead,
        })
    }
}

fn ref_of(media_type: &str, byte_length: u64, seed: u8) -> ContentRef {
    ContentRef {
        content_id: ContentId::generate(),
        media_type: MediaType::new(media_type).expect("media type"),
        byte_length,
        sha256: Sha256::digest([seed]),
    }
}

fn visual_route(max_images: i64, max_per_image: i64, max_total_images: i64) -> ModelRoute {
    let mut parameters = BTreeMap::new();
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
    ModelRoute {
        route_ref: VersionedKey::new("model.route.visual@1").expect("route ref"),
        resolved_model_key: "claude-sonnet".to_owned(),
        model_provider_id: ModelProviderId::from_uuid(uuid::Uuid::from_u128(
            0x1111_1111_1111_4111_8111_1111_1111_1111,
        ))
        .expect("provider"),
        model_entry_id: ModelEntryId::from_uuid(uuid::Uuid::from_u128(
            0x2222_2222_2222_4222_8222_2222_2222_2222,
        ))
        .expect("entry"),
        api_format: ApiFormat::AnthropicMessages,
        adapter_version: VersionedKey::new("anthropic.messages-adapter@1").expect("adapter"),
        protocol_version: VersionedKey::new("anthropic.messages@1").expect("protocol"),
        context_window: NonZeroU64::new(128_000).expect("ctx"),
        max_output_tokens: NonZeroU64::new(8_192).expect("out"),
        capabilities: BTreeSet::from([
            DottedKey::new("vision").expect("vision"),
            DottedKey::new("document_input").expect("doc"),
        ]),
        parameters,
        fallback_route_refs: Vec::new(),
        pricing_version_ref: PricingVersionRef::new("catalog:test@1").expect("pricing"),
        provider_state_policy: ProviderStatePolicy::Stateless,
    }
}

fn nonvisual_route() -> ModelRoute {
    let mut route = visual_route(10, 5 * 1024 * 1024, 20 * 1024 * 1024);
    route
        .capabilities
        .remove(&DottedKey::new("vision").expect("vision"));
    route.parameters.clear();
    route
}

fn test_run_context() -> RunContext {
    RunContext {
        tenant_id: TenantId::generate(),
        conversation_id: ConversationId::generate(),
        activity_id: ActivityId::generate(),
        activity_kind: ActivityKind::Chat,
        run_id: RunId::generate(),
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
    }
}

fn build_request(route: ModelRoute, input: Vec<CanonicalMessage>) -> CanonicalModelRequest {
    let run_context = test_run_context();
    CanonicalModelRequest {
        invocation: InvocationContext {
            invocation_id: InvocationId::generate(),
            run_context,
            attempt_context: AttemptContext {
                run_id: run_context.run_id,
                attempt_id: AttemptId::generate(),
                attempt_number: AttemptNumber::new(1).expect("attempt"),
                worker_id: WorkerId::new("media-budget-test").expect("worker"),
                lease_id: LeaseId::generate(),
                fencing_token: FencingToken::new(1).expect("fence"),
                lease_expires_at: UtcTimestamp::from_unix_millis(i64::MAX),
            },
            parent_invocation_id: None,
            causation_id: LedgerRecordId::generate(),
            correlation_id: CorrelationId::generate(),
            timing: InvocationExecutionTiming::LegacyFixed {
                deadline: UtcTimestamp::from_unix_millis(i64::MAX),
            },
        },
        route,
        route_role: ModelInvocationRouteRole::Chat,
        credential_grant_ref: musteragent_model::CredentialGrantRef::new("grant_media_budget_test")
            .expect("cred"),
        continuation_ref: None,
        instructions: vec![ModelText::new("You are a test agent.").expect("inst")],
        input,
        runtime_events: Vec::new(),
        tools: Vec::new(),
        response_schema: None,
        reasoning_policy: ReasoningPolicy::Disabled,
        cache_policy: CachePolicy::ExplicitEphemeralPrefix,
        stream_budget: ModelStreamBudgetSnapshot {
            max_event_bytes: NonZeroUsize::new(1_048_576).expect("event bytes"),
            max_events: NonZeroU32::new(1_000).expect("events"),
            max_total_bytes: NonZeroU64::new(16_777_216).expect("total bytes"),
            max_tool_calls: NonZeroU32::new(16).expect("tool calls"),
            max_tool_argument_bytes: NonZeroUsize::new(1_024).expect("argument bytes"),
            max_reasoning_replay_bytes: NonZeroUsize::new(1_024).expect("reasoning bytes"),
        },
        max_output_tokens: NonZeroU64::new(1024).expect("out"),
        temperature: None,
        effective_max_body_bytes: Some(16 * 1024 * 1024),
    }
}

fn user_message(parts: Vec<CanonicalContentPart>) -> CanonicalMessage {
    CanonicalMessage {
        role: CanonicalRole::User,
        content: parts,
        tool_calls: Vec::new(),
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    }
}

fn assistant_tool_call(call_id: &str) -> CanonicalMessage {
    CanonicalMessage {
        role: CanonicalRole::Assistant,
        content: Vec::new(),
        tool_calls: vec![CanonicalToolCall {
            call_id: ToolCallId::new(call_id).expect("call id"),
            name: WireName::new("vision_analyze").expect("wire name"),
            arguments: JsonValue::Object(BTreeMap::new()),
            provider_item_ref: None,
            provider_replay_ref: None,
        }],
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    }
}

fn tool_message(call_id: &str, parts: Vec<CanonicalContentPart>) -> CanonicalMessage {
    CanonicalMessage {
        role: CanonicalRole::Tool,
        content: parts,
        tool_calls: Vec::new(),
        tool_call_id: Some(ToolCallId::new(call_id).expect("call id")),
        tool_name: Some(WireName::new("vision_analyze").expect("wire name")),
        reasoning: None,
    }
}

#[tokio::test]
async fn history_nine_5mib_images_on_16mib_route_substitutes_renditions_and_demotes_oldest_blocks()
{
    let sizer = ExactFakeSizer {
        envelope_bytes: 1_024,
        part_overhead: 128,
    };
    let route = visual_route(20, 5 * 1024 * 1024, 16 * 1024 * 1024);
    let mut renditions = BTreeMap::new();
    let mut display_names = BTreeMap::new();
    let mut messages = Vec::new();
    let mut tiers = Vec::new();
    let mut source_ids = Vec::new();
    let mut rendition_ids = Vec::new();

    for i in 0..9_u8 {
        let source = ref_of("image/jpeg", 5 * 1024 * 1024, i + 1);
        let rendition_ref = ref_of("image/jpeg", 1_800 * 1024, 100 + i);
        source_ids.push(source.content_id);
        rendition_ids.push(rendition_ref.content_id);
        display_names.insert(source.content_id, format!("photo_{i}.jpg"));
        renditions.insert(
            source.content_id,
            ModelImageRenditionEntry::Ready(ModelImageRendition {
                content_ref: rendition_ref,
                width: 1568,
                height: 1176,
            }),
        );
        messages.push(user_message(vec![
            CanonicalContentPart::Text(
                ModelText::new(format!(
                    "Attachment 1 of 1: photo_{i}.jpg (image/jpeg, content_id {})",
                    source.content_id
                ))
                .expect("label"),
            ),
            CanonicalContentPart::Image(source),
        ]));
        tiers.push(EntryMediaTier::History);
    }
    messages.push(user_message(vec![CanonicalContentPart::Text(
        ModelText::new("Summarize all photos").expect("text"),
    )]));
    tiers.push(EntryMediaTier::CurrentUserTurn);

    let mut request = build_request(route, messages);
    let run_id = request.invocation.run_context.run_id;
    let outcome = apply(
        &mut request,
        MediaBudgetInput {
            run_id,
            image_renditions: &renditions,
            attachment_display_names: &display_names,
            message_tiers: &tiers,
            effective_max_body_bytes: 16 * 1024 * 1024,
            sizer: &sizer,
            has_media_inspect: false,
            has_video_narrate: false,
            has_aux_vision: true,
            need_final_body_bytes: false,
            inline_content_unavailable: false,
        },
    )
    .await
    .expect("apply media budget");

    let wire_bytes = sizer
        .encoded_body_bytes(&request)
        .await
        .expect("size request");
    assert!(wire_bytes <= 16 * 1024 * 1024);
    assert!(outcome.inline_count > 0 && outcome.inline_count < 9);
    assert!(outcome.dropped_history_blocks > 0);

    for i in 0..9 {
        let content = &request.input[i].content;
        let has_image = content
            .iter()
            .any(|part| matches!(part, CanonicalContentPart::Image(_)));
        if has_image {
            assert!(content.iter().any(|part| {
                matches!(part, CanonicalContentPart::Image(r) if r.content_id == rendition_ids[i])
            }));
        } else {
            assert_eq!(
                content.len(),
                1,
                "Attachment label should collapse into card"
            );
            let CanonicalContentPart::Text(card) = &content[0] else {
                panic!("expected card text");
            };
            assert!(card.as_str().contains(&source_ids[i].to_string()));
            assert!(!card.as_str().contains(&rendition_ids[i].to_string()));
            assert!(card.as_str().contains(&format!("name=photo_{i}.jpg")));
            assert!(card.as_str().contains("request_budget"));
            assert!(card.as_str().contains("vision_analyze"));
        }
    }
}

#[tokio::test]
async fn current_turn_30_images_inlines_first_max_and_demotes_rest_with_reminder() {
    let sizer = ExactFakeSizer {
        envelope_bytes: 512,
        part_overhead: 64,
    };
    let route = visual_route(10, 5 * 1024 * 1024, 20 * 1024 * 1024);
    let renditions = BTreeMap::new();
    let mut display_names = BTreeMap::new();
    let mut parts = vec![CanonicalContentPart::Text(
        ModelText::new("Inspect all 30").expect("text"),
    )];
    let mut ids = Vec::new();
    for i in 0..30_u8 {
        let img = ref_of("image/jpeg", 40 * 1024, i + 1);
        ids.push(img.content_id);
        display_names.insert(img.content_id, format!("img_{i}.jpg"));
        parts.push(CanonicalContentPart::Image(img));
    }
    let mut request = build_request(route, vec![user_message(parts)]);
    let run_id = request.invocation.run_context.run_id;
    let outcome = apply(
        &mut request,
        MediaBudgetInput {
            run_id,
            image_renditions: &renditions,
            attachment_display_names: &display_names,
            message_tiers: &[EntryMediaTier::CurrentUserTurn],
            effective_max_body_bytes: 16 * 1024 * 1024,
            sizer: &sizer,
            has_media_inspect: false,
            has_video_narrate: false,
            has_aux_vision: true,
            need_final_body_bytes: false,
            inline_content_unavailable: false,
        },
    )
    .await
    .expect("30 images must not fail with capacity error");

    assert_eq!(outcome.inline_count, 10);
    assert_eq!(
        outcome.demoted_by_reason.get(&DemotionReason::ImageCount),
        Some(&20)
    );
    let inlined_ids: Vec<ContentId> = request.input[0]
        .content
        .iter()
        .filter_map(|part| match part {
            CanonicalContentPart::Image(reference) => Some(reference.content_id),
            _ => None,
        })
        .collect();
    assert_eq!(inlined_ids, ids[..10]);

    let reminder = request.instructions.last().expect("reminder instruction");
    assert!(reminder.as_str().contains(
        "本轮有 20 张图片以附件形式提供，回答涉及其画面内容前先用 vision_analyze 查看。"
    ));
}

#[tokio::test]
async fn prefix_stability_limits_history_block_shifts_and_keeps_non_shift_prefixes_identical() {
    let sizer = ExactFakeSizer {
        envelope_bytes: 1_024,
        part_overhead: 128,
    };
    let max_body = 8 * 1024 * 1024;
    let route = visual_route(50, 5 * 1024 * 1024, max_body as i64);
    let profile = VisionInputProfile::from_route(&route).expect("profile");
    let block_bytes = blocks::history_block_bytes(max_body, Some(profile));
    let img_raw_bytes = 450 * 1024;
    let img_wire_bytes = base64_encoded_len(img_raw_bytes) + 128;

    let renditions = BTreeMap::new();
    let mut display_names = BTreeMap::new();
    let mut history_messages = Vec::new();
    for i in 0..12_u8 {
        let img = ref_of("image/jpeg", img_raw_bytes, i + 1);
        display_names.insert(img.content_id, format!("h_{i}.jpg"));
        history_messages.push(user_message(vec![
            CanonicalContentPart::Text(ModelText::new(format!("turn {i}")).expect("t")),
            CanonicalContentPart::Image(img),
        ]));
    }

    let mut prev_first_inline: Option<usize> = None;
    let mut prev_planned_messages: Option<Vec<CanonicalMessage>> = None;
    let mut shifts = 0_usize;

    for step in 0..8_u8 {
        let new_img = ref_of("image/jpeg", img_raw_bytes, 50 + step);
        display_names.insert(new_img.content_id, format!("new_{step}.jpg"));
        history_messages.push(user_message(vec![
            CanonicalContentPart::Text(ModelText::new(format!("new turn {step}")).expect("t")),
            CanonicalContentPart::Image(new_img),
        ]));

        let mut turn_messages = history_messages.clone();
        turn_messages.push(user_message(vec![CanonicalContentPart::Text(
            ModelText::new("next question").expect("q"),
        )]));
        let mut tiers = vec![EntryMediaTier::History; history_messages.len()];
        tiers.push(EntryMediaTier::CurrentUserTurn);

        let mut request = build_request(route.clone(), turn_messages);
        let run_id = request.invocation.run_context.run_id;
        apply(
            &mut request,
            MediaBudgetInput {
                run_id,
                image_renditions: &renditions,
                attachment_display_names: &display_names,
                message_tiers: &tiers,
                effective_max_body_bytes: max_body,
                sizer: &sizer,
                has_media_inspect: false,
                has_video_narrate: false,
                has_aux_vision: true,
                need_final_body_bytes: false,
                inline_content_unavailable: false,
            },
        )
        .await
        .expect("plan turn");

        let first_inline = request
            .input
            .iter()
            .position(|m| {
                m.content
                    .iter()
                    .any(|p| matches!(p, CanonicalContentPart::Image(_)))
            })
            .expect("some history images remain inline");

        if let Some(previous_boundary) = prev_first_inline {
            if first_inline != previous_boundary {
                shifts += 1;
            } else if let Some(prev_msgs) = &prev_planned_messages {
                let prefix_len = prev_msgs.len() - 1;
                assert_eq!(
                    &request.input[..prefix_len],
                    &prev_msgs[..prefix_len],
                    "non-shift turn must preserve exact prefix"
                );
            }
        }
        prev_first_inline = Some(first_inline);
        prev_planned_messages = Some(request.input);
    }

    let added_bytes = 7 * img_wire_bytes;
    let max_allowed_shifts = added_bytes.div_ceil(block_bytes) as usize;
    assert!(
        shifts <= max_allowed_shifts,
        "expected shifts ({shifts}) <= ceil(added_bytes / block_bytes) ({max_allowed_shifts})"
    );
}

#[tokio::test]
async fn twenty_mib_pdf_on_16mib_route_becomes_card_with_exceeds_route_limit_and_reminder() {
    let sizer = ExactFakeSizer {
        envelope_bytes: 1_024,
        part_overhead: 128,
    };
    let route = visual_route(10, 5 * 1024 * 1024, 16 * 1024 * 1024);
    let renditions = BTreeMap::new();
    let mut display_names = BTreeMap::new();
    let pdf = ref_of("application/pdf", 20 * 1024 * 1024, 7);
    display_names.insert(pdf.content_id, "annual-report.pdf".to_owned());

    let mut request = build_request(
        route,
        vec![user_message(vec![
            CanonicalContentPart::Text(ModelText::new("Summarize this PDF").expect("t")),
            CanonicalContentPart::File(pdf.clone()),
        ])],
    );
    let run_id = request.invocation.run_context.run_id;
    let outcome = apply(
        &mut request,
        MediaBudgetInput {
            run_id,
            image_renditions: &renditions,
            attachment_display_names: &display_names,
            message_tiers: &[EntryMediaTier::CurrentUserTurn],
            effective_max_body_bytes: 16 * 1024 * 1024,
            sizer: &sizer,
            has_media_inspect: false,
            has_video_narrate: false,
            has_aux_vision: true,
            need_final_body_bytes: false,
            inline_content_unavailable: false,
        },
    )
    .await
    .expect("oversized PDF must become a card, not fail the plan");

    assert_eq!(outcome.inline_count, 0);
    assert_eq!(
        outcome
            .demoted_by_reason
            .get(&DemotionReason::ExceedsRouteLimit),
        Some(&1)
    );
    let CanonicalContentPart::Text(card) = &request.input[0].content[1] else {
        panic!("expected card");
    };
    assert!(card.as_str().contains(&pdf.content_id.to_string()));
    assert!(card.as_str().contains("name=annual-report.pdf"));
    assert!(card.as_str().contains("application/pdf"));
    assert!(card.as_str().contains("exceeds_route_limit"));
    assert!(card.as_str().contains("file tools"));

    let reminder = request.instructions.last().expect("reminder instruction");
    assert!(
        reminder
            .as_str()
            .contains("本轮有 1 份文档以附件形式提供，回答涉及其内容前先用文件工具查看。")
    );
}

#[tokio::test]
async fn three_4mib_pdfs_plus_images_and_latest_tool_batch_follow_four_tier_priority() {
    let sizer = ExactFakeSizer {
        envelope_bytes: 1_024,
        part_overhead: 128,
    };
    let route = visual_route(10, 5 * 1024 * 1024, 16 * 1024 * 1024);
    let renditions = BTreeMap::new();
    let display_names = BTreeMap::new();

    let pdf1 = ref_of("application/pdf", 4 * 1024 * 1024, 1);
    let pdf2 = ref_of("application/pdf", 4 * 1024 * 1024, 2);
    let pdf3 = ref_of("application/pdf", 4 * 1024 * 1024, 3);
    let user_img = ref_of("image/jpeg", 500 * 1024, 4);
    let tool_img = ref_of("image/jpeg", 2 * 1024 * 1024, 5);

    let messages = vec![
        user_message(vec![
            CanonicalContentPart::File(pdf1.clone()),
            CanonicalContentPart::File(pdf2.clone()),
            CanonicalContentPart::File(pdf3.clone()),
            CanonicalContentPart::Image(user_img.clone()),
        ]),
        assistant_tool_call("call_1"),
        tool_message(
            "call_1",
            vec![CanonicalContentPart::Image(tool_img.clone())],
        ),
    ];
    let tiers = vec![
        EntryMediaTier::CurrentUserTurn,
        EntryMediaTier::CurrentRunTool {
            anchor_sequence: ConversationSeq::new(5).expect("seq"),
        },
        EntryMediaTier::CurrentRunTool {
            anchor_sequence: ConversationSeq::new(5).expect("seq"),
        },
    ];
    let mut request = build_request(route, messages);
    let run_id = request.invocation.run_context.run_id;
    apply(
        &mut request,
        MediaBudgetInput {
            run_id,
            image_renditions: &renditions,
            attachment_display_names: &display_names,
            message_tiers: &tiers,
            effective_max_body_bytes: 16 * 1024 * 1024,
            sizer: &sizer,
            has_media_inspect: false,
            has_video_narrate: false,
            has_aux_vision: true,
            need_final_body_bytes: false,
            inline_content_unavailable: false,
        },
    )
    .await
    .expect("plan priority mix");

    assert!(matches!(
        &request.input[2].content[0],
        CanonicalContentPart::Image(r) if r.content_id == tool_img.content_id
    ));
    assert!(matches!(
        &request.input[0].content[0],
        CanonicalContentPart::File(r) if r.content_id == pdf1.content_id
    ));
    assert!(matches!(
        &request.input[0].content[1],
        CanonicalContentPart::File(r) if r.content_id == pdf2.content_id
    ));
    assert!(matches!(
        &request.input[0].content[2],
        CanonicalContentPart::Text(t) if t.as_str().contains(&pdf3.content_id.to_string())
    ));
    assert!(matches!(
        &request.input[0].content[3],
        CanonicalContentPart::Image(r) if r.content_id == user_img.content_id
    ));
}
