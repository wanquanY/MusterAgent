use super::*;
use musteragent_execution_context::{DialogueContextCut, DialogueCursor};
use musteragent_runtime_contract::{AttachmentRef, DisplayText};
use musteragent_runtime_model::{CanonicalRuntimeEvent, DialogueInputObservation};

fn event() -> CanonicalRuntimeEvent {
    let id = "11111111-1111-4111-8111-111111111111";
    let image = ContentRef {
        content_id: ContentId::generate(),
        media_type: MediaType::new("image/png").unwrap(),
        byte_length: 3,
        sha256: Sha256::digest(b"png"),
    };
    CanonicalRuntimeEvent::AgentDialogueHistory {
        frozen_cut: DialogueContextCut {
            tenant_id: id.parse().unwrap(),
            owner_id: id.parse().unwrap(),
            agent_id: id.parse().unwrap(),
            dialogue_id: id.parse().unwrap(),
            through: DialogueCursor { epoch: 1, seq: 1 },
            entry_count: 1,
            source_chain_sha256: Sha256::digest(b"chain"),
        },
        from_seq: 1,
        through_seq: 1,
        source_page_ref: image.clone(),
        materialized_context: ModelText::new("source history").unwrap(),
        input_attachments: vec![DialogueInputObservation {
            entry_id: id.parse().unwrap(),
            cursor: DialogueCursor { epoch: 1, seq: 1 },
            ordinal: 0,
            attachment: AttachmentRef {
                content_ref: image.clone(),
                display_name: DisplayText::new("photo.png").unwrap(),
            },
            parts: vec![CanonicalContentPart::Image(image)],
        }],
    }
}

#[test]
fn route_acceptance_rejects_nonvisual_image_but_allows_visual_images() {
    let event = event();
    let input = CanonicalMessage {
        role: CanonicalRole::User,
        content: event.dialogue_inputs()[0].parts.clone(),
        tool_calls: vec![],
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    };
    let mut route = model_route();
    route
        .capabilities
        .insert(DottedKey::new("vision").expect("vision"));
    let validate = super::super::dialogue::validate_route_acceptance;
    assert!(validate(&route, std::slice::from_ref(&input)).is_ok());
    route.capabilities.clear();
    assert!(validate(&route, &[input]).is_err());
    assert!(event.model_input_text().is_err());
}

#[test]
fn dialogue_input_text_observation_checks_actual_content_hash_not_only_length() {
    let mut event = event();
    let CanonicalRuntimeEvent::AgentDialogueHistory {
        input_attachments, ..
    } = &mut event
    else {
        unreachable!()
    };
    let input = &mut input_attachments[0];
    input.attachment.content_ref.media_type = MediaType::new("text/plain").unwrap();
    input.attachment.content_ref.sha256 = Sha256::digest(b"yes");
    input.parts = vec![CanonicalContentPart::Text(
        ModelText::new("[Attached text begins]\nyes\n[Attached text ends]").unwrap(),
    )];
    assert!(event.validate_dialogue_inputs().is_ok());
    let CanonicalRuntimeEvent::AgentDialogueHistory {
        input_attachments, ..
    } = &mut event
    else {
        unreachable!()
    };
    input_attachments[0].parts = vec![CanonicalContentPart::Text(
        ModelText::new("[Attached text begins]\nnot\n[Attached text ends]").unwrap(),
    )];
    assert!(event.validate_dialogue_inputs().is_err());
}

#[tokio::test]
async fn dialogue_input_zero_body_requires_real_attachments_and_verified_zero_bytes() {
    use musteragent_runtime_content::{ContentBatch, ContentStore, ContentStoreError, PutContent};
    use musteragent_runtime_contract::ApplicationFuture;
    struct Empty;
    impl ContentStore for Empty {
        fn put(
            &self,
            _: PutContent,
        ) -> ApplicationFuture<'_, Result<ContentRef, ContentStoreError>> {
            Box::pin(async { panic!("read only") })
        }
        fn read<'a>(
            &'a self,
            _: musteragent_identity::TenantId,
            _: &'a ContentRef,
        ) -> ApplicationFuture<'a, Result<Vec<u8>, ContentStoreError>> {
            Box::pin(async { Ok(vec![]) })
        }
    }
    let empty = ContentRef {
        content_id: ContentId::generate(),
        media_type: MediaType::new("text/plain").unwrap(),
        byte_length: 0,
        sha256: Sha256::digest([]),
    };
    let tenant = "11111111-1111-4111-8111-111111111111".parse().unwrap();
    let batch = ContentBatch::load(&Empty, tenant, std::slice::from_ref(&empty))
        .await
        .unwrap();
    assert!(
        crate::materialize_input_body_from_batch(&batch, &empty, true)
            .unwrap()
            .is_empty()
    );
    assert!(crate::materialize_input_body_from_batch(&batch, &empty, false).is_err());
    let mut forged = empty;
    forged.sha256 = Sha256::digest(b"forged");
    assert!(crate::materialize_input_body_from_batch(&batch, &forged, true).is_err());
}

#[test]
fn dialogue_office_metadata_is_readable_without_provider_document_transport() {
    let mut event = event();
    let CanonicalRuntimeEvent::AgentDialogueHistory {
        input_attachments, ..
    } = &mut event
    else {
        unreachable!()
    };
    let input = &mut input_attachments[0];
    input.attachment.content_ref.media_type =
        MediaType::new("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
            .unwrap();
    input.attachment.display_name = DisplayText::new("sales.xlsx").unwrap();
    input.parts.clear();
    assert!(event.validate_dialogue_inputs().is_ok());
    assert!(
        event.model_input_text().is_err(),
        "old observation cannot be used as provider input"
    );
}

#[test]
fn dialogue_media_cannot_be_silently_dropped_as_document_metadata() {
    for mime in ["image/png", "audio/mpeg", "video/mp4", "text/plain"] {
        let mut event = event();
        let CanonicalRuntimeEvent::AgentDialogueHistory {
            input_attachments, ..
        } = &mut event
        else {
            unreachable!()
        };
        input_attachments[0].attachment.content_ref.media_type = MediaType::new(mime).unwrap();
        input_attachments[0].parts.clear();
        assert!(event.validate_dialogue_inputs().is_err(), "{mime}");
    }
}

#[tokio::test]
async fn current_document_projection_preserves_source_identity_without_native_upload() {
    let file = ContentRef {
        content_id: ContentId::generate(),
        media_type: MediaType::new(
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        )
        .expect("media type"),
        byte_length: 4096,
        sha256: Sha256::digest(b"opaque document"),
    };
    let original = CanonicalMessage {
        role: CanonicalRole::User,
        content: vec![
            CanonicalContentPart::Text(ModelText::new("Convert this document").expect("text")),
            CanonicalContentPart::File(file.clone()),
        ],
        tool_calls: vec![],
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    };
    let projected = super::present_messages_with_media_budget(&[&original], &model_route(), true)
        .await
        .expect("media budget projection")
        .remove(0);
    assert!(
        projected
            .content
            .iter()
            .all(|part| matches!(part, CanonicalContentPart::Text(_)))
    );
    assert!(projected.content.iter().any(|part| matches!(part, CanonicalContentPart::Text(text) if text.as_str().contains(&file.content_id.to_string()))));
    assert!(
        super::super::dialogue::validate_route_acceptance(&model_route(), &[projected]).is_ok()
    );
    assert!(
        matches!(&original.content[1], CanonicalContentPart::File(reference) if reference == &file)
    );
    let image = CanonicalMessage {
        content: event().dialogue_inputs()[0].parts.clone(),
        ..original
    };
    assert!(super::super::dialogue::validate_route_acceptance(&model_route(), &[image]).is_err());
}
