use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use musteragent_activity::ActivityKind;
use musteragent_content_ref::{ContentRef, MediaType, SchemaRef, Sha256};
use musteragent_event_envelope::{ExecutionScope, RuntimeHome};
use musteragent_identity::{
    ActivityId, AttemptId, AttemptNumber, ContentId, ConversationId, CorrelationId, DottedKey,
    FencingToken, HomeEpoch, InvocationId, LeaseId, LedgerRecordId, ParticipantId, RunId,
    RuntimeSnapshotId, TenantId, ToolCallId, UtcTimestamp, VersionedKey,
};
use musteragent_model::{
    ApiFormat, CredentialGrantRef, ModelEntryId, ModelProviderId, ModelRoute, PricingVersionRef,
    ProviderStatePolicy,
};
use musteragent_run::{AttemptContext, InvocationContext, RunContext, WorkerId};
use musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming;
use musteragent_runtime_model::{
    CachePolicy, CanonicalContentPart, CanonicalMessage, CanonicalModelRequest, CanonicalRole,
    CanonicalToolCall, CanonicalToolDefinition, JsonValue, ModelInvocationRouteRole, ModelRouteRef,
    ModelText, ReasoningPolicy, ReasoningReplay,
};
use musteragent_runtime_snapshot::RunExecutionPolicySnapshot;
use musteragent_tool::{ToolKey, WireName};
use secrecy::SecretSlice;
use serde_json::json;

use crate::content::{ResolvedContent, ResolvedContents};
use crate::mapping::map_request;

use super::{
    collect_non_media_sizing_refs, encoded_binary_part_bytes, encoded_body_bytes_anthropic,
    encoded_body_bytes_bedrock_converse, encoded_body_bytes_bedrock_invoke,
    encoded_body_bytes_google_generate, encoded_body_bytes_google_interactions,
    encoded_body_bytes_openai_chat, encoded_body_bytes_openai_responses, encoded_image_part_bytes,
    estimate_encoded_request_bytes,
};

const IMAGE_FORMATS: [ApiFormat; 7] = [
    ApiFormat::OpenAiChatCompletions,
    ApiFormat::OpenAiResponses,
    ApiFormat::AnthropicMessages,
    ApiFormat::GoogleGenerateContent,
    ApiFormat::GoogleInteractions,
    ApiFormat::BedrockConverse,
    ApiFormat::BedrockInvokeModel,
];

fn store_inline(
    media_type: &str,
    bytes: Vec<u8>,
    all_contents: &mut ResolvedContents,
    non_media_only: Option<&mut ResolvedContents>,
) -> ContentRef {
    let media = MediaType::new(media_type).expect("media type");
    let reference = ContentRef {
        content_id: ContentId::generate(),
        media_type: media.clone(),
        byte_length: bytes.len() as u64,
        sha256: Sha256::digest(&bytes),
    };
    if let Some(non_media) = non_media_only {
        non_media
            .insert(
                &reference,
                ResolvedContent::Inline {
                    media_type: media.clone(),
                    bytes: SecretSlice::new(bytes.clone().into_boxed_slice()),
                },
            )
            .expect("insert non-media content");
    }
    all_contents
        .insert(
            &reference,
            ResolvedContent::Inline {
                media_type: media,
                bytes: SecretSlice::new(bytes.into_boxed_slice()),
            },
        )
        .expect("insert resolved content");
    reference
}

fn make_image(
    media_type: &str,
    byte_len: usize,
    seed: u8,
    contents: &mut ResolvedContents,
) -> ContentRef {
    let mut bytes = Vec::with_capacity(byte_len);
    for index in 0..byte_len {
        bytes.push(seed.wrapping_add((index % 251) as u8));
    }
    store_inline(media_type, bytes, contents, None)
}

fn build_request(
    format: ApiFormat,
    user_images: Vec<ContentRef>,
    tool_images: Vec<ContentRef>,
    text_repeat: usize,
) -> CanonicalModelRequest {
    let tenant_id = TenantId::generate();
    let conversation_id = ConversationId::generate();
    let activity_id = ActivityId::generate();
    let run_id = RunId::generate();
    let attempt_id = AttemptId::generate();
    let invocation_id = InvocationId::generate();
    let mut capabilities = BTreeSet::new();
    for cap in [
        "input.image",
        "input.document",
        "vision",
        "tools",
        "tool_calling",
        "tool_result_images",
        "tool_result_media",
        "reasoning_echo.allowed",
    ] {
        capabilities.insert(DottedKey::new(cap).expect("cap"));
    }
    let tool_call_id = ToolCallId::new("call_img_budget_01").expect("tool call id");
    let tool_name = WireName::new("inspect_artifact").expect("tool name");

    let mut user_parts = vec![CanonicalContentPart::Text(
        ModelText::new(format!(
            "Inspect these attachments: {}",
            "sample-prompt-segment ".repeat(text_repeat)
        ))
        .expect("user text"),
    )];
    for image in user_images {
        user_parts.push(CanonicalContentPart::Image(image));
    }

    let mut tool_parts = vec![CanonicalContentPart::Text(
        ModelText::new("{\"status\":\"ok\",\"findings\":[\"aligned\"]}").expect("tool text"),
    )];
    for image in tool_images {
        tool_parts.push(CanonicalContentPart::Image(image));
    }

    let mut args = BTreeMap::new();
    args.insert("target".to_owned(), JsonValue::String("page_1".to_owned()));
    args.insert("detail".to_owned(), JsonValue::String("high".to_owned()));

    let mut schema_props = BTreeMap::new();
    let mut target_schema = BTreeMap::new();
    target_schema.insert("type".to_owned(), JsonValue::String("string".to_owned()));
    schema_props.insert("target".to_owned(), JsonValue::Object(target_schema));
    let mut schema_obj = BTreeMap::new();
    schema_obj.insert("type".to_owned(), JsonValue::String("object".to_owned()));
    schema_obj.insert("properties".to_owned(), JsonValue::Object(schema_props));

    let tool = CanonicalToolDefinition {
        key: ToolKey::from_versioned_key(
            VersionedKey::new("inspect.artifact@1").expect("tool key"),
        ),
        name: tool_name.clone(),
        model_name: tool_name.clone(),
        description: ModelText::new("Inspect one attached image artifact.").expect("desc"),
        input_schema_ref: SchemaRef {
            schema_key: VersionedKey::new("schema.inspect-artifact@1").expect("schema"),
            schema_hash: Sha256::digest(b"inspect-artifact-schema"),
        },
        input_schema: JsonValue::Object(schema_obj),
        strict: false,
    };

    let mut input = vec![
        CanonicalMessage {
            role: CanonicalRole::User,
            content: user_parts,
            tool_calls: Vec::new(),
            tool_call_id: None,
            tool_name: None,
            reasoning: None,
        },
        CanonicalMessage {
            role: CanonicalRole::Assistant,
            content: vec![CanonicalContentPart::Text(
                ModelText::new("Let me inspect the attachment.").expect("assistant text"),
            )],
            tool_calls: vec![CanonicalToolCall {
                call_id: tool_call_id.clone(),
                name: tool_name.clone(),
                arguments: JsonValue::Object(args),
                provider_item_ref: None,
                provider_replay_ref: None,
            }],
            tool_call_id: None,
            tool_name: None,
            reasoning: None,
        },
        CanonicalMessage {
            role: CanonicalRole::Tool,
            content: tool_parts,
            tool_calls: Vec::new(),
            tool_call_id: Some(tool_call_id),
            tool_name: Some(tool_name),
            reasoning: None,
        },
        CanonicalMessage {
            role: CanonicalRole::User,
            content: vec![CanonicalContentPart::Text(
                ModelText::new("Summarize what you saw.").expect("followup text"),
            )],
            tool_calls: Vec::new(),
            tool_call_id: None,
            tool_name: None,
            reasoning: None,
        },
    ];
    if matches!(format, ApiFormat::GoogleInteractions) {
        input.pop();
    }

    CanonicalModelRequest {
        invocation: InvocationContext {
            invocation_id,
            run_context: RunContext {
                tenant_id,
                conversation_id,
                activity_id,
                activity_kind: ActivityKind::Chat,
                run_id,
                executor_participant_id: ParticipantId::generate(),
                requested_by_participant_id: ParticipantId::generate(),
                runtime_snapshot_id: RuntimeSnapshotId::generate(),
                control_home: RuntimeHome::Cloud,
                execution_home: RuntimeHome::Cloud,
                execution_scope: ExecutionScope::Tenant { tenant_id },
                home_epoch: HomeEpoch::new(1).expect("epoch"),
                parent_run_id: None,
                delegation_id: None,
            },
            attempt_context: AttemptContext {
                attempt_id,
                run_id,
                attempt_number: AttemptNumber::new(1).expect("attempt"),
                worker_id: WorkerId::new("sizing-worker").expect("worker"),
                lease_id: LeaseId::generate(),
                fencing_token: FencingToken::new(1).expect("fence"),
                lease_expires_at: UtcTimestamp::from_unix_millis(60_000),
            },
            parent_invocation_id: None,
            correlation_id: CorrelationId::generate(),
            causation_id: LedgerRecordId::generate(),
            timing: InvocationExecutionTiming::LegacyFixed {
                deadline: UtcTimestamp::from_unix_millis(120_000),
            },
        },
        route_role: ModelInvocationRouteRole::Chat,
        route: ModelRoute {
            route_ref: VersionedKey::new("registry.sizing@1").expect("route"),
            resolved_model_key: "sizing-vision-model".to_owned(),
            model_provider_id: "019fa6de-38fd-7000-8000-000000000501"
                .parse::<ModelProviderId>()
                .expect("provider"),
            model_entry_id: "019fa6de-38fd-7000-8000-000000000502"
                .parse::<ModelEntryId>()
                .expect("entry"),
            api_format: format,
            adapter_version: VersionedKey::new("adapter@1").expect("adapter"),
            protocol_version: VersionedKey::new("protocol@1").expect("protocol"),
            context_window: NonZeroU64::new(128_000).expect("context"),
            max_output_tokens: NonZeroU64::new(4_096).expect("output"),
            capabilities,
            parameters: BTreeMap::new(),
            fallback_route_refs: Vec::new(),
            pricing_version_ref: PricingVersionRef::new("catalog:sizing@1").expect("pricing"),
            provider_state_policy: ProviderStatePolicy::Stateless,
        },
        credential_grant_ref: CredentialGrantRef::new("grant_sizing").expect("grant"),
        instructions: vec![ModelText::new("You are a precise assistant.").expect("sys")],
        input,
        runtime_events: Vec::new(),
        tools: vec![tool],
        response_schema: None,
        continuation_ref: None,
        reasoning_policy: ReasoningPolicy::Disabled,
        cache_policy: CachePolicy::ProviderDefault,
        stream_budget: RunExecutionPolicySnapshot::production_defaults().model_stream,
        max_output_tokens: NonZeroU64::new(1_024).expect("output"),
        temperature: Some(0.2),
        effective_max_body_bytes: None,
    }
}

fn per_format_estimate(
    format: ApiFormat,
    request: &CanonicalModelRequest,
    non_media: &ResolvedContents,
) -> u64 {
    match format {
        ApiFormat::OpenAiChatCompletions => encoded_body_bytes_openai_chat(request, non_media),
        ApiFormat::OpenAiResponses => encoded_body_bytes_openai_responses(request, non_media),
        ApiFormat::AnthropicMessages => encoded_body_bytes_anthropic(request, non_media),
        ApiFormat::GoogleGenerateContent => encoded_body_bytes_google_generate(request, non_media),
        ApiFormat::GoogleInteractions => encoded_body_bytes_google_interactions(request, non_media),
        ApiFormat::BedrockConverse => encoded_body_bytes_bedrock_converse(request, non_media),
        ApiFormat::BedrockInvokeModel => encoded_body_bytes_bedrock_invoke(request, non_media),
        ApiFormat::TypeSafeSystemOne | ApiFormat::OpenRouterDecisions => unreachable!(),
    }
    .expect("per-format estimate")
}

fn replay_blob(format: ApiFormat, model_key: &str, items: serde_json::Value) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "schema": "musteragent.legacy.runtime.provider-reasoning-replay.v2",
        "source_api_format": format.as_str(),
        "source_model_key": model_key,
        "items": items,
    }))
    .expect("replay blob json")
}

#[test]
fn property_estimate_matches_serde_json_exactly_across_all_parts_and_formats() {
    let escaped_model_text =
        "Quotes: \"hello\" \\ backslash \\\\ newlines:\n\r\n\ttabs non-ASCII: 中文🔥é";
    let escaped_text = "Quotes: \"hello\" \\ backslash \\\\ newlines:\n\r\n controls:\u{0000}\u{0008}\u{000c}\u{001f} non-ASCII: 中文🔥é";
    let escaped_doc_bytes =
        "Document header \"quoted\" \\ path\\to\\file\nline2\tcontrol:\u{0007}\u{001b} 日本語🚀"
            .as_bytes()
            .to_vec();

    for format in IMAGE_FORMATS {
        let mut all_contents = ResolvedContents::default();
        let mut non_media_contents = ResolvedContents::default();

        let img_a = make_image("image/jpeg", 1_024, 11, &mut all_contents);
        let img_b = make_image("image/png", 2_049, 23, &mut all_contents);
        let img_c = make_image("image/webp", 3_074, 47, &mut all_contents);
        let tool_img = make_image("image/png", 513, 91, &mut all_contents);
        let pdf_doc = store_inline(
            "application/pdf",
            b"%PDF-1.4 binary \x00\xff payload for base64 sizing".to_vec(),
            &mut all_contents,
            None,
        );
        let plain_doc = store_inline(
            "text/plain",
            escaped_doc_bytes.clone(),
            &mut all_contents,
            matches!(
                format,
                ApiFormat::AnthropicMessages | ApiFormat::BedrockInvokeModel
            )
            .then_some(&mut non_media_contents),
        );

        let mut request = build_request(format, vec![img_a, img_b, img_c], vec![tool_img], 2);
        // Escaped text in instructions, user message, and tool call arguments.
        request.instructions[0] = ModelText::new(escaped_model_text).expect("escaped instructions");
        request.input[0].content.push(CanonicalContentPart::Text(
            ModelText::new(escaped_model_text).expect("text"),
        ));
        if request.route.accepts_native_document("application/pdf") {
            request.input[0]
                .content
                .push(CanonicalContentPart::File(pdf_doc.clone()));
        }
        if request.route.accepts_native_document("text/plain") {
            request.input[0]
                .content
                .push(CanonicalContentPart::File(plain_doc.clone()));
        }
        if let JsonValue::Object(map) = &mut request.input[1].tool_calls[0].arguments {
            map.insert(
                "escaped".to_owned(),
                JsonValue::String(escaped_text.to_owned()),
            );
        }

        // Attach format-specific reasoning / replay items and Google thought signature.
        match format {
            ApiFormat::OpenAiChatCompletions => {
                let reasoning_ref = store_inline(
                    "text/plain;charset=utf-8",
                    escaped_text.as_bytes().to_vec(),
                    &mut all_contents,
                    Some(&mut non_media_contents),
                );
                request.input[1].reasoning = Some(ReasoningReplay {
                    content_ref: reasoning_ref,
                    source_route_ref: ModelRouteRef::from_key(request.route.route_ref.clone()),
                    continuation_ref: None,
                });
            }
            ApiFormat::OpenAiResponses => {
                let blob = replay_blob(
                    format,
                    &request.route.resolved_model_key,
                    json!([{"type": "reasoning", "id": "rs_1", "summary": [{"type": "summary_text", "text": escaped_text}]}]),
                );
                let reasoning_ref = store_inline(
                    "text/vnd.musteragent.legacy.provider-reasoning-replay;charset=utf-8",
                    blob,
                    &mut all_contents,
                    Some(&mut non_media_contents),
                );
                request.input[1].reasoning = Some(ReasoningReplay {
                    content_ref: reasoning_ref,
                    source_route_ref: ModelRouteRef::from_key(request.route.route_ref.clone()),
                    continuation_ref: None,
                });
            }
            ApiFormat::AnthropicMessages | ApiFormat::BedrockInvokeModel => {
                let blob = replay_blob(
                    format,
                    &request.route.resolved_model_key,
                    json!([{"type": "thinking", "thinking": escaped_text, "signature": "sig_abc_123"}]),
                );
                let reasoning_ref = store_inline(
                    "text/vnd.musteragent.legacy.provider-reasoning-replay;charset=utf-8",
                    blob,
                    &mut all_contents,
                    Some(&mut non_media_contents),
                );
                request.input[1].reasoning = Some(ReasoningReplay {
                    content_ref: reasoning_ref,
                    source_route_ref: ModelRouteRef::from_key(request.route.route_ref.clone()),
                    continuation_ref: None,
                });
            }
            ApiFormat::BedrockConverse => {
                let blob = replay_blob(
                    format,
                    &request.route.resolved_model_key,
                    json!([{"reasoningContent": {"reasoningText": {"text": escaped_text, "signature": "sig_bedrock"}}}]),
                );
                let reasoning_ref = store_inline(
                    "text/vnd.musteragent.legacy.provider-reasoning-replay;charset=utf-8",
                    blob,
                    &mut all_contents,
                    Some(&mut non_media_contents),
                );
                request.input[1].reasoning = Some(ReasoningReplay {
                    content_ref: reasoning_ref,
                    source_route_ref: ModelRouteRef::from_key(request.route.route_ref.clone()),
                    continuation_ref: None,
                });
            }
            ApiFormat::GoogleGenerateContent => {
                // Test BOTH Google wire_chunks replay (on an assistant turn)
                // AND Google thoughtSignature (on a separate assistant tool call).
                let sig_blob = serde_json::to_vec(&json!({
                    "schema": "musteragent.legacy.runtime.provider-tool-replay.v2",
                    "kind": "google_thought_signature",
                    "source_route_ref": request.route.route_ref.as_str(),
                    "source_api_format": format.as_str(),
                    "source_model_key": request.route.resolved_model_key,
                    "signature": "opaque_sig_value_0123456789"
                }))
                .expect("sig blob");
                let sig_ref = store_inline(
                    "application/vnd.musteragent.legacy.provider-tool-replay+json",
                    sig_blob,
                    &mut all_contents,
                    Some(&mut non_media_contents),
                );
                request.input[1].tool_calls[0].provider_replay_ref = Some(sig_ref);

                // Add a second assistant turn carrying a Google wire_chunks replay blob.
                let wire_json = serde_json::to_string(&json!({
                    "type": "google_content",
                    "parts": [{"text": escaped_text, "thought": true}, {"text": "Answer after thought"}]
                }))
                .expect("wire json");
                let mid = wire_json.len() / 2;
                let split = wire_json.floor_char_boundary(mid);
                let replay_bytes = replay_blob(
                    format,
                    &request.route.resolved_model_key,
                    json!([{
                        "type": "google_native_chunks",
                        "wire_chunks": [&wire_json[..split], &wire_json[split..]]
                    }]),
                );
                let replay_ref = store_inline(
                    "text/vnd.musteragent.legacy.provider-reasoning-replay;charset=utf-8",
                    replay_bytes,
                    &mut all_contents,
                    Some(&mut non_media_contents),
                );
                request.input.push(CanonicalMessage {
                    role: CanonicalRole::Assistant,
                    content: vec![CanonicalContentPart::Text(
                        ModelText::new("Portable fallback text that replay replaces")
                            .expect("fallback text"),
                    )],
                    tool_calls: Vec::new(),
                    tool_call_id: None,
                    tool_name: None,
                    reasoning: Some(ReasoningReplay {
                        content_ref: replay_ref,
                        source_route_ref: ModelRouteRef::from_key(request.route.route_ref.clone()),
                        continuation_ref: None,
                    }),
                });
                request.input.push(CanonicalMessage {
                    role: CanonicalRole::User,
                    content: vec![CanonicalContentPart::Text(
                        ModelText::new("Continue.").expect("continue text"),
                    )],
                    tool_calls: Vec::new(),
                    tool_call_id: None,
                    tool_name: None,
                    reasoning: None,
                });
            }
            ApiFormat::GoogleInteractions => {
                let wire_json = serde_json::to_string(&json!({
                    "type": "thought",
                    "summary": [{"type": "text", "text": escaped_text}]
                }))
                .expect("wire json");
                let replay_bytes = replay_blob(
                    format,
                    &request.route.resolved_model_key,
                    json!([
                        {"type": "google_native_chunks", "wire_chunks": [wire_json]},
                        {"type": "model_output", "content": [{"type": "text", "text": escaped_text}]}
                    ]),
                );
                let replay_ref = store_inline(
                    "text/vnd.musteragent.legacy.provider-reasoning-replay;charset=utf-8",
                    replay_bytes,
                    &mut all_contents,
                    Some(&mut non_media_contents),
                );
                request.input.push(CanonicalMessage {
                    role: CanonicalRole::Assistant,
                    content: vec![CanonicalContentPart::Text(
                        ModelText::new("Portable fallback").expect("fallback text"),
                    )],
                    tool_calls: Vec::new(),
                    tool_call_id: None,
                    tool_name: None,
                    reasoning: Some(ReasoningReplay {
                        content_ref: replay_ref,
                        source_route_ref: ModelRouteRef::from_key(request.route.route_ref.clone()),
                        continuation_ref: None,
                    }),
                });
                request.input.push(CanonicalMessage {
                    role: CanonicalRole::User,
                    content: vec![CanonicalContentPart::Text(
                        ModelText::new("Continue.").expect("continue text"),
                    )],
                    tool_calls: Vec::new(),
                    tool_call_id: None,
                    tool_name: None,
                    reasoning: None,
                });
            }
            ApiFormat::TypeSafeSystemOne | ApiFormat::OpenRouterDecisions => unreachable!(),
        }

        // Also verify a mismatched-model replay blob emits 0 bytes (never overcounts).
        if format != ApiFormat::OpenAiChatCompletions {
            let mismatched_blob = replay_blob(
                format,
                "different-model-key",
                json!([{"type": "thinking", "thinking": "x".repeat(4096), "signature": "unused"}]),
            );
            let mismatched_ref = store_inline(
                "text/vnd.musteragent.legacy.provider-reasoning-replay;charset=utf-8",
                mismatched_blob,
                &mut all_contents,
                Some(&mut non_media_contents),
            );
            request.input.push(CanonicalMessage {
                role: CanonicalRole::Assistant,
                content: vec![CanonicalContentPart::Text(
                    ModelText::new("Cross-model turn").expect("cross-model text"),
                )],
                tool_calls: Vec::new(),
                tool_call_id: None,
                tool_name: None,
                reasoning: Some(ReasoningReplay {
                    content_ref: mismatched_ref,
                    source_route_ref: ModelRouteRef::from_key(request.route.route_ref.clone()),
                    continuation_ref: None,
                }),
            });
            request.input.push(CanonicalMessage {
                role: CanonicalRole::User,
                content: vec![CanonicalContentPart::Text(
                    ModelText::new("Final?").expect("final text"),
                )],
                tool_calls: Vec::new(),
                tool_call_id: None,
                tool_name: None,
                reasoning: None,
            });
        }

        let sizing_refs = collect_non_media_sizing_refs(&request);
        assert!(
            sizing_refs.iter().all(|r| {
                !r.media_type.as_str().starts_with("image/")
                    && r.media_type.as_str() != "application/pdf"
            }),
            "{format:?}: sizer must never request image or PDF bytes"
        );

        let mapped = map_request(&request, &all_contents).expect("map real request");
        let real_serde_bytes = serde_json::to_vec(&mapped.body)
            .expect("serde_json::to_vec real body")
            .len() as u64;

        let direct = per_format_estimate(format, &request, &non_media_contents);
        let dispatched =
            estimate_encoded_request_bytes(&request, &non_media_contents).expect("dispatched");
        assert_eq!(direct, dispatched, "{format:?} direct vs dispatched");
        assert_eq!(
            direct, real_serde_bytes,
            "{format:?} sizer must match serde_json::to_vec(&mapped.body).len() exactly"
        );
    }
}

#[test]
fn per_image_wrapper_delta_matches_adding_one_image_part() {
    let empty = ResolvedContents::default();
    for format in IMAGE_FORMATS {
        let mut contents_one = ResolvedContents::default();
        let img1 = make_image("image/jpeg", 10_000, 1, &mut contents_one);
        let req_one = build_request(format, vec![img1], Vec::new(), 1);
        let size_one = estimate_encoded_request_bytes(&req_one, &empty).expect("one image");

        let mut contents_two = ResolvedContents::default();
        let img1_b = make_image("image/jpeg", 10_000, 1, &mut contents_two);
        let img2 = make_image("image/png", 25_001, 2, &mut contents_two);
        let req_two = build_request(format, vec![img1_b, img2], Vec::new(), 1);
        let size_two = estimate_encoded_request_bytes(&req_two, &empty).expect("two images");

        let delta = size_two - size_one;
        let expected =
            encoded_image_part_bytes(format, "image/png", 25_001).expect("per-part image bytes");
        assert_eq!(delta, expected, "{format:?} per-image wrapper delta");
    }
}

#[test]
fn plain_text_reasoning_delta_is_sized_exactly_across_formats() {
    for format in [
        ApiFormat::OpenAiResponses,
        ApiFormat::AnthropicMessages,
        ApiFormat::GoogleGenerateContent,
        ApiFormat::GoogleInteractions,
        ApiFormat::BedrockConverse,
        ApiFormat::BedrockInvokeModel,
    ] {
        let mut request = build_request(format, Vec::new(), Vec::new(), 1);
        let mut contents = ResolvedContents::default();
        let plain_ref = store_inline(
            "text/vnd.musteragent.legacy.provider-reasoning-replay;charset=utf-8",
            b"private durable reasoning".to_vec(),
            &mut contents,
            None,
        );
        request.input[1].reasoning = Some(ReasoningReplay {
            content_ref: plain_ref,
            source_route_ref: ModelRouteRef::from_key(request.route.route_ref.clone()),
            continuation_ref: None,
        });
        let mapped = map_request(&request, &contents)
            .unwrap_or_else(|e| panic!("{format:?} map plain reasoning failed: {e}"));
        let real_bytes = serde_json::to_vec(&mapped.body)
            .expect("serialize mapped body")
            .len() as u64;
        let est = estimate_encoded_request_bytes(&request, &contents)
            .unwrap_or_else(|e| panic!("{format:?} size plain reasoning failed: {e}"));
        assert_eq!(est, real_bytes, "{format:?} plain reasoning exact match");
    }
}

#[test]
fn per_binary_part_delta_matches_adding_pdf_audio_and_video() {
    let empty = ResolvedContents::default();
    for format in IMAGE_FORMATS {
        let mut contents = ResolvedContents::default();
        let img = make_image("image/jpeg", 4_096, 7, &mut contents);
        let mut req_base = build_request(format, vec![img.clone()], Vec::new(), 1);
        for cap in ["input.audio", "input.video"] {
            req_base
                .route
                .capabilities
                .insert(DottedKey::new(cap).expect("cap"));
        }
        match format {
            ApiFormat::OpenAiChatCompletions => {
                req_base
                    .route
                    .capabilities
                    .insert(DottedKey::new("multimodal_wire.openai_chat_qwen").expect("cap"));
            }
            ApiFormat::OpenAiResponses => {
                req_base
                    .route
                    .capabilities
                    .insert(DottedKey::new("multimodal_wire.openai_responses_qwen").expect("cap"));
            }
            _ => {}
        }
        let base_size = estimate_encoded_request_bytes(&req_base, &empty).expect("base");

        // PDF document part delta matches encoded_binary_part_bytes across all 7 formats.
        if req_base.route.accepts_native_document("application/pdf") {
            let pdf = store_inline("application/pdf", vec![0x25; 12_345], &mut contents, None);
            let part = CanonicalContentPart::File(pdf);
            let mut req_pdf = req_base.clone();
            req_pdf.input[0].content.push(part.clone());
            let with_pdf = estimate_encoded_request_bytes(&req_pdf, &empty).expect("pdf");
            let expected = encoded_binary_part_bytes(&req_base.route, &part).expect("pdf part");
            assert_eq!(with_pdf - base_size, expected, "{format:?} PDF delta");
        }

        // Audio part delta matches where natively accepted.
        if req_base.route.accepts_native_audio() {
            let audio = store_inline("audio/mpeg", vec![0x49; 9_001], &mut contents, None);
            let part = CanonicalContentPart::Audio(audio);
            let mut req_audio = req_base.clone();
            req_audio.input[0].content.push(part.clone());
            let with_audio = estimate_encoded_request_bytes(&req_audio, &empty).expect("audio");
            let expected = encoded_binary_part_bytes(&req_base.route, &part).expect("audio part");
            assert_eq!(with_audio - base_size, expected, "{format:?} audio delta");
        }

        // Video part delta matches where natively accepted.
        if req_base.route.accepts_native_video() {
            let video = store_inline("video/mp4", vec![0x00; 15_002], &mut contents, None);
            let part = CanonicalContentPart::Video(video);
            let mut req_video = req_base.clone();
            req_video.input[0].content.push(part.clone());
            let with_video = estimate_encoded_request_bytes(&req_video, &empty).expect("video");
            let expected = encoded_binary_part_bytes(&req_base.route, &part).expect("video part");
            assert_eq!(with_video - base_size, expected, "{format:?} video delta");
        }
    }
}

#[tokio::test]
async fn plan_session_resolves_each_non_media_sizing_ref_at_most_once() {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use super::ProviderEncodedRequestSizer;
    use crate::content::{
        ContentBatchFuture, ContentFuture, ContentResolver, ContentResolverError,
    };
    use musteragent_identity::{ContentId, TenantId};
    use musteragent_runtime_model::EncodedRequestSizer;

    struct CountingResolver {
        items: BTreeMap<ContentId, (MediaType, Vec<u8>)>,
        batch_calls: AtomicUsize,
        resolved_ids: Mutex<Vec<ContentId>>,
    }

    impl CountingResolver {
        fn build(&self, id: ContentId) -> Option<ResolvedContent> {
            self.items
                .get(&id)
                .map(|(media_type, bytes)| ResolvedContent::Inline {
                    media_type: media_type.clone(),
                    bytes: SecretSlice::new(bytes.clone().into_boxed_slice()),
                })
        }
    }

    impl ContentResolver for CountingResolver {
        fn resolve<'a>(
            &'a self,
            _tenant_id: TenantId,
            content_ref: &'a ContentRef,
        ) -> ContentFuture<'a> {
            let item = self.build(content_ref.content_id);
            Box::pin(async move { item.ok_or(ContentResolverError::NotFound) })
        }

        fn resolve_batch<'a>(
            &'a self,
            _tenant_id: TenantId,
            content_refs: &'a [&'a ContentRef],
        ) -> ContentBatchFuture<'a> {
            self.batch_calls.fetch_add(1, Ordering::SeqCst);
            let mut recorded = self.resolved_ids.lock().expect("lock");
            let mut out = Vec::with_capacity(content_refs.len());
            for reference in content_refs {
                recorded.push(reference.content_id);
                let Some(item) = self.build(reference.content_id) else {
                    return Box::pin(async { Err(ContentResolverError::NotFound) });
                };
                out.push(item);
            }
            Box::pin(async move { Ok(out) })
        }
    }

    let mut request = build_request(ApiFormat::AnthropicMessages, Vec::new(), Vec::new(), 1);
    let mut items = BTreeMap::new();
    let mut replay_refs = Vec::new();
    for i in 0..4_usize {
        let bytes = replay_blob(
            ApiFormat::AnthropicMessages,
            &request.route.resolved_model_key,
            json!([{"type": "thinking", "thinking": format!("Step {i} analysis"), "signature": format!("sig_{i}")}]),
        );
        let reference = ContentRef {
            content_id: ContentId::generate(),
            media_type: MediaType::new(
                "text/vnd.musteragent.legacy.provider-reasoning-replay;charset=utf-8",
            )
            .expect("mime"),
            byte_length: bytes.len() as u64,
            sha256: Sha256::digest(&bytes),
        };
        items.insert(reference.content_id, (reference.media_type.clone(), bytes));
        replay_refs.push(reference.clone());
        request.input.push(CanonicalMessage {
            role: CanonicalRole::Assistant,
            content: vec![CanonicalContentPart::Text(
                ModelText::new(format!("Answer {i}")).expect("text"),
            )],
            tool_calls: Vec::new(),
            tool_call_id: None,
            tool_name: None,
            reasoning: Some(ReasoningReplay {
                content_ref: reference,
                source_route_ref: ModelRouteRef::from_key(request.route.route_ref.clone()),
                continuation_ref: None,
            }),
        });
        request.input.push(CanonicalMessage {
            role: CanonicalRole::User,
            content: vec![CanonicalContentPart::Text(
                ModelText::new(format!("Follow-up {i}")).expect("text"),
            )],
            tool_calls: Vec::new(),
            tool_call_id: None,
            tool_name: None,
            reasoning: None,
        });
    }

    let resolver = Arc::new(CountingResolver {
        items,
        batch_calls: AtomicUsize::new(0),
        resolved_ids: Mutex::new(Vec::new()),
    });
    let sizer = ProviderEncodedRequestSizer::new(resolver.clone());
    let session = sizer.new_plan_session();

    // Size 4 times (mirroring preview base, preview post-rewrite, final base, final post-rewrite).
    let first = session.encoded_body_bytes(&request).await.expect("size 1");
    for _ in 0..3 {
        let repeated = session.encoded_body_bytes(&request).await.expect("repeat");
        assert_eq!(repeated, first);
    }

    assert_eq!(
        resolver.batch_calls.load(Ordering::SeqCst),
        1,
        "plan session must batch-resolve non-media refs only once across repeated sizing calls"
    );
    let resolved_ids = resolver.resolved_ids.lock().expect("lock").clone();
    assert_eq!(resolved_ids.len(), replay_refs.len());
}

#[test]
fn unsupported_media_in_encoded_part_bytes_maps_to_unsupported_media_error() {
    use std::sync::Arc;

    use super::ProviderEncodedRequestSizer;
    use crate::content::{
        ContentBatchFuture, ContentFuture, ContentResolver, ContentResolverError,
    };
    use musteragent_identity::TenantId;
    use musteragent_runtime_model::{EncodedRequestSizeError, EncodedRequestSizer};

    struct EmptyResolver;
    impl ContentResolver for EmptyResolver {
        fn resolve<'a>(&'a self, _: TenantId, _: &'a ContentRef) -> ContentFuture<'a> {
            Box::pin(async { Err(ContentResolverError::NotFound) })
        }
        fn resolve_batch<'a>(
            &'a self,
            _: TenantId,
            _: &'a [&'a ContentRef],
        ) -> ContentBatchFuture<'a> {
            Box::pin(async { Err(ContentResolverError::NotFound) })
        }
    }

    let sizer = ProviderEncodedRequestSizer::new(Arc::new(EmptyResolver));
    let bedrock_route = build_request(ApiFormat::BedrockConverse, Vec::new(), Vec::new(), 1).route;
    let bmp = ContentRef {
        content_id: ContentId::generate(),
        media_type: MediaType::new("image/bmp").expect("bmp"),
        byte_length: 2048,
        sha256: Sha256::digest(b"bmp"),
    };
    assert_eq!(
        sizer.encoded_part_bytes(&bedrock_route, &CanonicalContentPart::Image(bmp)),
        Err(EncodedRequestSizeError::UnsupportedMedia),
        "Bedrock Converse must classify unsupported image formats as UnsupportedMedia"
    );

    let weird_doc = ContentRef {
        content_id: ContentId::generate(),
        media_type: MediaType::new("application/octet-stream").expect("bin"),
        byte_length: 2048,
        sha256: Sha256::digest(b"bin"),
    };
    assert_eq!(
        sizer.encoded_part_bytes(&bedrock_route, &CanonicalContentPart::File(weird_doc)),
        Err(EncodedRequestSizeError::UnsupportedMedia),
        "Bedrock Converse must classify unsupported document formats as UnsupportedMedia"
    );
}
