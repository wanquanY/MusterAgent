use super::*;

pub(super) async fn present_messages_with_media_budget(
    messages: &[&CanonicalMessage],
    route: &ModelRoute,
    has_aux_vision: bool,
) -> Result<Vec<CanonicalMessage>, ContextPlanError> {
    use std::num::{NonZeroU32, NonZeroUsize};

    use musteragent_activity::ActivityKind;
    use musteragent_event_envelope::{ExecutionScope, RuntimeHome};
    use musteragent_identity::{
        ActivityId, AttemptId, AttemptNumber, ConversationId, CorrelationId, FencingToken,
        HomeEpoch, LeaseId, ParticipantId, RuntimeSnapshotId, TenantId, UtcTimestamp, WorkspaceId,
    };
    use musteragent_run::{AttemptContext, InvocationContext, RunContext, WorkerId};
    use musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming;
    use musteragent_runtime_model::{
        CachePolicy, CanonicalModelRequest, ModelInvocationRouteRole, ReasoningPolicy,
    };
    use musteragent_runtime_snapshot::ModelStreamBudgetSnapshot;

    let run_id = RunId::generate();
    let run_context = RunContext {
        tenant_id: TenantId::generate(),
        conversation_id: ConversationId::generate(),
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
    let mut tiers =
        vec![super::super::incremental_material::EntryMediaTier::History; messages.len()];
    if let Some(last) = tiers.last_mut() {
        *last = super::super::incremental_material::EntryMediaTier::CurrentUserTurn;
    }
    let effective_max_body_bytes = musteragent_model::RequestBodyProfile::from_route(route)
        .map(|profile| profile.max_body_bytes)
        .unwrap_or(16 * 1024 * 1024);
    let mut request = CanonicalModelRequest {
        invocation: InvocationContext {
            invocation_id: InvocationId::generate(),
            run_context,
            attempt_context: AttemptContext {
                run_id,
                attempt_id: AttemptId::generate(),
                attempt_number: AttemptNumber::new(1).expect("attempt"),
                worker_id: WorkerId::new("context-test-worker").expect("worker"),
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
        route: route.clone(),
        route_role: ModelInvocationRouteRole::Chat,
        credential_grant_ref: musteragent_model::CredentialGrantRef::new("grant_context_test")
            .expect("cred"),
        continuation_ref: None,
        instructions: vec![ModelText::new("test").expect("inst")],
        input: messages.iter().map(|m| (*m).clone()).collect(),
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
        effective_max_body_bytes: Some(effective_max_body_bytes),
    };
    let renditions = BTreeMap::new();
    let display_names = BTreeMap::new();
    let sizer = musteragent_runtime_model::FixtureEncodedRequestSizer;
    super::super::media_budget::apply(
        &mut request,
        super::super::media_budget::MediaBudgetInput {
            run_id,
            image_renditions: &renditions,
            attachment_display_names: &display_names,
            message_tiers: &tiers,
            effective_max_body_bytes,
            sizer: &sizer,
            has_media_inspect: false,
            has_video_narrate: false,
            has_aux_vision,
            need_final_body_bytes: false,
            inline_content_unavailable: false,
        },
    )
    .await?;
    Ok(request.input)
}

#[tokio::test]
async fn visual_route_preserves_authorized_image_pixels() {
    let message = image_message();
    let mut route = model_route();
    route.capabilities = BTreeSet::from([DottedKey::new("vision").expect("vision")]);

    let presented = present_messages_with_media_budget(&[&message], &route, true)
        .await
        .expect("present visual message")
        .remove(0);
    assert_eq!(presented, message);
}

#[tokio::test]
async fn visual_route_keeps_image_pixels_but_routes_documents_through_the_reader() {
    let document = document_part(b"docx-fixture");
    let document_id = match &document {
        CanonicalContentPart::File(reference) => reference.content_id.to_string(),
        _ => panic!("fixture must contain a document"),
    };
    let image = image_part(b"image-pixels");
    let image_id = match &image {
        CanonicalContentPart::Image(reference) => reference.content_id,
        _ => panic!("fixture must contain an image"),
    };
    let message = CanonicalMessage {
        role: CanonicalRole::User,
        content: vec![
            CanonicalContentPart::Text(ModelText::new("compare these").expect("text")),
            image,
            document,
        ],
        tool_calls: Vec::new(),
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    };
    let mut route = model_route();
    route.capabilities = BTreeSet::from([DottedKey::new("vision").expect("vision")]);

    let presented = present_messages_with_media_budget(&[&message], &route, true)
        .await
        .expect("present mixed visual and document message")
        .remove(0);

    assert!(presented.content.iter().any(|part| {
        matches!(part, CanonicalContentPart::Image(reference) if reference.content_id == image_id)
    }));
    assert!(
        !presented
            .content
            .iter()
            .any(|part| matches!(part, CanonicalContentPart::File(_)))
    );
    let document_hint = presented
        .content
        .iter()
        .find_map(|part| match part {
            CanonicalContentPart::Text(text) if text.as_str().contains("file tools") => {
                Some(text.as_str())
            }
            CanonicalContentPart::Text(_)
            | CanonicalContentPart::Image(_)
            | CanonicalContentPart::Audio(_)
            | CanonicalContentPart::Video(_)
            | CanonicalContentPart::File(_) => None,
        })
        .expect("document reader hint");
    assert!(document_hint.contains(&document_id));
    assert!(presented.content.iter().all(|part| {
        !matches!(part, CanonicalContentPart::Text(text) if text.as_str().contains(&image_id.to_string()))
    }));
}

#[tokio::test]
async fn route_sends_documents_natively_only_when_its_protocol_carries_the_type() {
    let pdf = pdf_part(b"%PDF-fixture");
    let docx = document_part(b"docx-fixture");
    let (pdf_id, docx_id) = match (&pdf, &docx) {
        (CanonicalContentPart::File(a), CanonicalContentPart::File(b)) => {
            (a.content_id, b.content_id)
        }
        _ => panic!("fixtures must contain documents"),
    };
    let message = CanonicalMessage {
        role: CanonicalRole::User,
        content: vec![pdf.clone(), docx.clone()],
        tool_calls: Vec::new(),
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    };
    let mut route = model_route();
    route.capabilities =
        BTreeSet::from([DottedKey::new("document_input").expect("document input")]);

    // Anthropic carries PDF natively; the Word file is read by tools.
    route.api_format = ApiFormat::AnthropicMessages;
    let presented = present_messages_with_media_budget(&[&message], &route, true)
        .await
        .expect("present documents")
        .remove(0);
    assert!(presented.content.iter().any(|part| {
        matches!(part, CanonicalContentPart::File(reference) if reference.content_id == pdf_id)
    }));
    assert!(!presented.content.iter().any(|part| {
        matches!(part, CanonicalContentPart::File(reference) if reference.content_id == docx_id)
    }));
    assert!(presented.content.iter().any(|part| {
        matches!(part, CanonicalContentPart::Text(text) if text.as_str().contains(&docx_id.to_string()))
    }));

    // Bedrock Converse carries Word documents as well.
    route.api_format = ApiFormat::BedrockConverse;
    let presented = present_messages_with_media_budget(&[&message], &route, true)
        .await
        .expect("present documents")
        .remove(0);
    assert_eq!(presented, message);

    // OpenAI-compatible vendors reject the `file` / `input_file` part on both
    // OpenAI wires, so even a declared document is read through the file tools.
    for format in [ApiFormat::OpenAiChatCompletions, ApiFormat::OpenAiResponses] {
        route.api_format = format;
        let presented = present_messages_with_media_budget(&[&message], &route, true)
            .await
            .expect("present documents")
            .remove(0);
        assert!(
            !presented
                .content
                .iter()
                .any(|part| matches!(part, CanonicalContentPart::File(_)))
        );
        assert!(presented.content.iter().any(|part| {
            matches!(part, CanonicalContentPart::Text(text) if text.as_str().contains(&pdf_id.to_string()))
        }));
    }

    // Without a document contract nothing is sent as original bytes.
    route.api_format = ApiFormat::BedrockConverse;
    route.capabilities.clear();
    let presented = present_messages_with_media_budget(&[&message], &route, true)
        .await
        .expect("present documents")
        .remove(0);
    assert!(
        !presented
            .content
            .iter()
            .any(|part| matches!(part, CanonicalContentPart::File(_)))
    );
}

#[tokio::test]
async fn route_keeps_native_documents_within_the_request_budget_newest_first() {
    let older = CanonicalContentPart::File(ContentRef {
        content_id: ContentId::generate(),
        media_type: MediaType::new("application/pdf").expect("media type"),
        byte_length: 800 * 1024,
        sha256: Sha256::digest(b"older-pdf"),
    });
    let newer = CanonicalContentPart::File(ContentRef {
        content_id: ContentId::generate(),
        media_type: MediaType::new("application/pdf").expect("media type"),
        byte_length: 800 * 1024,
        sha256: Sha256::digest(b"newer-pdf"),
    });
    let message = |content| CanonicalMessage {
        role: CanonicalRole::User,
        content,
        tool_calls: Vec::new(),
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    };
    let first = message(vec![older]);
    let second = message(vec![newer]);
    let mut route = model_route();
    route.api_format = ApiFormat::AnthropicMessages;
    route.capabilities = BTreeSet::from([DottedKey::new("input.document").expect("document")]);
    route.parameters.insert(
        DottedKey::new("request.max_body_bytes").expect("param"),
        ModelParameter::Int(2 * 1024 * 1024),
    );

    let presented = present_messages_with_media_budget(&[&first, &second], &route, true)
        .await
        .expect("present");
    assert!(matches!(
        presented[0].content.as_slice(),
        [CanonicalContentPart::Text(_)]
    ));
    assert_eq!(presented[1], second);
}

#[tokio::test]
async fn route_turns_audio_and_video_it_cannot_carry_into_a_notice() {
    let audio = CanonicalContentPart::Audio(ContentRef {
        content_id: ContentId::generate(),
        media_type: MediaType::new("audio/mpeg").expect("media type"),
        byte_length: 5,
        sha256: Sha256::digest(b"audio"),
    });
    let message = CanonicalMessage {
        role: CanonicalRole::User,
        content: vec![audio.clone()],
        tool_calls: Vec::new(),
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    };
    let mut route = model_route();

    let presented = present_messages_with_media_budget(&[&message], &route, true)
        .await
        .expect("present audio")
        .remove(0);
    let [CanonicalContentPart::Text(notice)] = presented.content.as_slice() else {
        panic!("audio must become one notice");
    };
    assert!(notice.as_str().contains("Audio attachment:"));
    assert!(notice.as_str().contains("unsupported_media_type"));

    route.api_format = ApiFormat::GoogleGenerateContent;
    route.capabilities = BTreeSet::from([DottedKey::new("input.audio").expect("audio")]);
    assert_eq!(
        present_messages_with_media_budget(&[&message], &route, true)
            .await
            .expect("present audio")
            .remove(0),
        message
    );
}

#[tokio::test]
async fn visual_route_keeps_the_newest_capacity_bounded_images_and_exposes_omitted_refs() {
    let mut message = image_message();
    message.content.push(image_part(b"second-image"));
    message.content.push(image_part(b"third-image"));
    let omitted_id = match &message.content[2] {
        CanonicalContentPart::Image(reference) => reference.content_id.to_string(),
        _ => panic!("fixture must contain an image"),
    };
    let retained_ids = message.content[..2]
        .iter()
        .map(|part| match part {
            CanonicalContentPart::Image(reference) => reference.content_id,
            _ => panic!("fixture must contain an image"),
        })
        .collect::<Vec<_>>();
    let mut route = model_route();
    route.capabilities = BTreeSet::from([DottedKey::new("vision").expect("vision")]);
    for (name, value) in [
        ("vision.max_images_per_request", 2),
        ("vision.max_bytes_per_image", 1_024),
        ("vision.max_total_image_bytes", 2_048),
    ] {
        route.parameters.insert(
            DottedKey::new(name).expect("parameter"),
            ModelParameter::Int(value),
        );
    }

    let presented = present_messages_with_media_budget(&[&message], &route, true)
        .await
        .expect("present capacity-bounded visual message")
        .remove(0);
    assert_eq!(presented.content.len(), 3);
    let CanonicalContentPart::Text(hint) = &presented.content[2] else {
        panic!("omitted images must be identified in their original position");
    };
    assert!(hint.as_str().contains(&omitted_id));
    assert!(hint.as_str().contains("image_count"));
    assert!(hint.as_str().contains("vision_analyze"));
    for retained_id in &retained_ids {
        assert!(!hint.as_str().contains(&retained_id.to_string()));
    }
    assert_eq!(
        presented.content[..2]
            .iter()
            .map(|part| match part {
                CanonicalContentPart::Image(reference) => reference.content_id,
                _ => panic!("retained parts must be images"),
            })
            .collect::<Vec<_>>(),
        retained_ids
    );
}

#[tokio::test]
async fn visual_route_marks_an_oversized_image_as_tool_required_without_sending_pixels() {
    let message = image_message();
    let image_id = match &message.content[0] {
        CanonicalContentPart::Image(reference) => reference.content_id.to_string(),
        _ => panic!("fixture must contain an image"),
    };
    let mut route = model_route();
    route.capabilities = BTreeSet::from([DottedKey::new("vision").expect("vision")]);
    for (name, value) in [
        ("vision.max_images_per_request", 1),
        ("vision.max_bytes_per_image", 1),
        ("vision.max_total_image_bytes", 1),
    ] {
        route.parameters.insert(
            DottedKey::new(name).expect("parameter"),
            ModelParameter::Int(value),
        );
    }

    let presented = present_messages_with_media_budget(&[&message], &route, true)
        .await
        .expect("present oversized image for visual route")
        .remove(0);

    assert_eq!(presented.content.len(), 1);
    let CanonicalContentPart::Text(hint) = &presented.content[0] else {
        panic!("oversized image must be replaced by a card");
    };
    assert!(hint.as_str().contains("exceeds_route_limit"));
    assert!(hint.as_str().contains(&image_id));
    assert!(hint.as_str().contains("vision_analyze"));
}

#[tokio::test]
async fn nonvisual_route_replaces_image_pixels_with_authorized_tool_reference() {
    let message = image_message();
    let content_id = match &message.content[0] {
        CanonicalContentPart::Image(reference) => reference.content_id.to_string(),
        _ => panic!("fixture must contain an image"),
    };

    let presented = present_messages_with_media_budget(&[&message], &model_route(), true)
        .await
        .expect("present text-only message with aux.vision")
        .remove(0);
    assert_eq!(presented.content.len(), 1);
    let CanonicalContentPart::Text(reference) = &presented.content[0] else {
        panic!("nonvisual route must never receive image pixels");
    };
    assert!(reference.as_str().contains(&content_id));
    assert!(reference.as_str().contains("vision_analyze"));
    assert!(reference.as_str().contains("no_vision_route"));
}

#[tokio::test]
async fn nonvisual_route_replaces_document_files_with_authorized_reader_reference() {
    let document = document_part(b"docx-fixture");
    let content_id = match &document {
        CanonicalContentPart::File(reference) => reference.content_id.to_string(),
        _ => panic!("fixture must contain a document"),
    };
    let message = CanonicalMessage {
        role: CanonicalRole::User,
        content: vec![
            CanonicalContentPart::Text(ModelText::new("summarize this").expect("text")),
            document,
        ],
        tool_calls: Vec::new(),
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    };

    let presented = present_messages_with_media_budget(&[&message], &model_route(), true)
        .await
        .expect("present document attachment for a text-only route")
        .remove(0);
    assert_eq!(presented.content.len(), 2);
    let CanonicalContentPart::Text(user_text) = &presented.content[0] else {
        panic!("user text must be preserved");
    };
    assert_eq!(user_text.as_str(), "summarize this");
    let CanonicalContentPart::Text(hint) = &presented.content[1] else {
        panic!("nonvisual route must never receive an opaque document file");
    };
    assert!(hint.as_str().contains(&content_id));
    assert!(hint.as_str().contains("file tools"));
}

fn image_message() -> CanonicalMessage {
    let bytes = b"image-pixels";
    CanonicalMessage {
        role: CanonicalRole::User,
        content: vec![image_part(bytes)],
        tool_calls: Vec::new(),
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    }
}

fn image_part(bytes: &[u8]) -> CanonicalContentPart {
    CanonicalContentPart::Image(ContentRef {
        content_id: ContentId::generate(),
        media_type: MediaType::new("image/png").expect("media type"),
        byte_length: u64::try_from(bytes.len()).expect("byte length"),
        sha256: Sha256::digest(bytes),
    })
}

fn pdf_part(bytes: &[u8]) -> CanonicalContentPart {
    CanonicalContentPart::File(ContentRef {
        content_id: ContentId::generate(),
        media_type: MediaType::new("application/pdf").expect("media type"),
        byte_length: u64::try_from(bytes.len()).expect("byte length"),
        sha256: Sha256::digest(bytes),
    })
}

fn document_part(bytes: &[u8]) -> CanonicalContentPart {
    CanonicalContentPart::File(ContentRef {
        content_id: ContentId::generate(),
        media_type: MediaType::new(
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        )
        .expect("media type"),
        byte_length: u64::try_from(bytes.len()).expect("byte length"),
        sha256: Sha256::digest(bytes),
    })
}
