use super::*;

#[tokio::test]
async fn nonvisual_primary_without_aux_vision_turns_current_and_history_images_into_cards() {
    let sizer = ExactFakeSizer {
        envelope_bytes: 512,
        part_overhead: 64,
    };
    let renditions = BTreeMap::new();
    let display_names = BTreeMap::new();
    let img = ref_of("image/jpeg", 20_000, 9);

    let mut current_req = build_request(
        nonvisual_route(),
        vec![user_message(vec![CanonicalContentPart::Image(img.clone())])],
    );
    let instructions_before = current_req.instructions.clone();
    let run_id = current_req.invocation.run_context.run_id;
    apply(
        &mut current_req,
        MediaBudgetInput {
            run_id,
            image_renditions: &renditions,
            attachment_display_names: &display_names,
            message_tiers: &[EntryMediaTier::CurrentUserTurn],
            effective_max_body_bytes: 16 * 1024 * 1024,
            sizer: &sizer,
            has_media_inspect: false,
            has_video_narrate: false,
            has_aux_vision: false,
            need_final_body_bytes: false,
            inline_content_unavailable: false,
        },
    )
    .await
    .expect("a current-turn image on a route that cannot see becomes a card");
    // The card in place of the image is the whole signal: no reminder instruction.
    assert_eq!(current_req.input.len(), 1);
    assert_eq!(current_req.instructions, instructions_before);
    let [CanonicalContentPart::Text(card)] = current_req.input[0].content.as_slice() else {
        panic!("expected only the card");
    };
    assert!(card.as_str().contains("no_vision_route"));
    assert!(
        card.as_str()
            .contains("No image viewer is available in this run.")
    );
    assert!(!card.as_str().contains("vision_analyze"));

    let mut history_req = build_request(
        nonvisual_route(),
        vec![
            user_message(vec![CanonicalContentPart::Image(img.clone())]),
            user_message(vec![CanonicalContentPart::Text(
                ModelText::new("follow up").expect("t"),
            )]),
        ],
    );
    let run_id = history_req.invocation.run_context.run_id;
    apply(
        &mut history_req,
        MediaBudgetInput {
            run_id,
            image_renditions: &renditions,
            attachment_display_names: &display_names,
            message_tiers: &[EntryMediaTier::History, EntryMediaTier::CurrentUserTurn],
            effective_max_body_bytes: 16 * 1024 * 1024,
            sizer: &sizer,
            has_media_inspect: false,
            has_video_narrate: false,
            has_aux_vision: false,
            need_final_body_bytes: false,
            inline_content_unavailable: false,
        },
    )
    .await
    .expect("history image on non-visual route succeeds as card");
    let CanonicalContentPart::Text(card) = &history_req.input[0].content[0] else {
        panic!("expected card");
    };
    assert!(card.as_str().contains("no_vision_route"));
    assert!(!card.as_str().contains("vision_analyze"));
}

#[tokio::test]
async fn unsupported_image_is_excluded_from_current_turn_reminder_count() {
    let sizer = ExactFakeSizer {
        envelope_bytes: 512,
        part_overhead: 64,
    };
    let route = visual_route(1, 5 * 1024 * 1024, 16 * 1024 * 1024);
    let mut renditions = BTreeMap::new();
    let display_names = BTreeMap::new();
    let img_ok = ref_of("image/jpeg", 20_000, 1);
    let img_over = ref_of("image/jpeg", 20_000, 2);
    let img_bad = ref_of("image/heic", 20_000, 3);
    renditions.insert(img_bad.content_id, ModelImageRenditionEntry::Unsupported);

    let mut request = build_request(
        route,
        vec![user_message(vec![
            CanonicalContentPart::Image(img_ok),
            CanonicalContentPart::Image(img_over),
            CanonicalContentPart::Image(img_bad),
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
    .expect("plan with unsupported image");

    assert_eq!(outcome.inline_count, 1);
    assert_eq!(
        outcome
            .demoted_by_reason
            .get(&DemotionReason::UnsupportedImage),
        Some(&1)
    );
    let CanonicalContentPart::Text(bad_card) = &request.input[0].content[2] else {
        panic!("expected bad card");
    };
    assert!(bad_card.as_str().contains("unsupported_image"));
    assert!(!bad_card.as_str().contains("vision_analyze"));

    let reminder = request.instructions.last().expect("reminder instruction");
    assert!(reminder.as_str().contains("本轮有 1 张图片以附件形式提供"));
}

#[tokio::test]
async fn demoted_interleaved_tool_visuals_preserve_visual_labels_and_content_ids() {
    let sizer = ExactFakeSizer {
        envelope_bytes: 512,
        part_overhead: 64,
    };
    let route = visual_route(2, 5 * 1024 * 1024, 16 * 1024 * 1024);
    let renditions = BTreeMap::new();
    let display_names = BTreeMap::new();
    let old1 = ref_of("image/png", 10_000, 1);
    let old2 = ref_of("image/png", 10_000, 2);
    let fresh1 = ref_of("image/png", 10_000, 3);
    let fresh2 = ref_of("image/png", 10_000, 4);

    let older_label1 = format!(
        "[Visual 1/2 | doc=\"report.pdf\" | visual_id=\"v_pdf_p1\" | loc=\"pdf p.1/4\" | caption=\"Chart 1\" | content_id=\"{}\"]",
        old1.content_id
    );
    let older_label2 = format!(
        "[Visual 2/2 | doc=\"report.pdf\" | visual_id=\"v_pdf_p2\" | loc=\"pdf p.2/4\" | caption=\"Chart 2\" | content_id=\"{}\"]",
        old2.content_id
    );
    let messages = vec![
        assistant_tool_call("call_old"),
        tool_message(
            "call_old",
            vec![
                CanonicalContentPart::Text(ModelText::new(older_label1.clone()).expect("l1")),
                CanonicalContentPart::Image(old1.clone()),
                CanonicalContentPart::Text(ModelText::new(older_label2.clone()).expect("l2")),
                CanonicalContentPart::Image(old2.clone()),
            ],
        ),
        assistant_tool_call("call_fresh"),
        tool_message(
            "call_fresh",
            vec![
                CanonicalContentPart::Image(fresh1.clone()),
                CanonicalContentPart::Image(fresh2.clone()),
            ],
        ),
    ];
    let tiers = vec![
        EntryMediaTier::CurrentRunTool {
            anchor_sequence: ConversationSeq::new(2).expect("s"),
        },
        EntryMediaTier::CurrentRunTool {
            anchor_sequence: ConversationSeq::new(2).expect("s"),
        },
        EntryMediaTier::CurrentRunTool {
            anchor_sequence: ConversationSeq::new(4).expect("s"),
        },
        EntryMediaTier::CurrentRunTool {
            anchor_sequence: ConversationSeq::new(4).expect("s"),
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
    .expect("plan interleaved visuals");

    assert!(matches!(
        &request.input[3].content[0],
        CanonicalContentPart::Image(r) if r.content_id == fresh1.content_id
    ));
    assert!(matches!(
        &request.input[3].content[1],
        CanonicalContentPart::Image(r) if r.content_id == fresh2.content_id
    ));
    assert_eq!(request.input[1].content.len(), 4);
    assert!(
        matches!(&request.input[1].content[0], CanonicalContentPart::Text(t) if t.as_str() == older_label1)
    );
    assert!(
        matches!(&request.input[1].content[1], CanonicalContentPart::Text(t) if t.as_str().contains("name=report.pdf") && t.as_str().contains(&old1.content_id.to_string()))
    );
    assert!(
        matches!(&request.input[1].content[2], CanonicalContentPart::Text(t) if t.as_str() == older_label2)
    );
    assert!(
        matches!(&request.input[1].content[3], CanonicalContentPart::Text(t) if t.as_str().contains("name=report.pdf") && t.as_str().contains(&old2.content_id.to_string()))
    );
}

#[tokio::test]
async fn text_only_plan_sizes_request_once_and_returns_exact_base_and_final_bytes() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingSizer {
        calls: AtomicUsize,
        inner: ExactFakeSizer,
    }

    impl EncodedRequestSizer for CountingSizer {
        fn encoded_body_bytes<'a>(
            &'a self,
            request: &'a CanonicalModelRequest,
        ) -> musteragent_runtime_contract::ApplicationFuture<'a, Result<u64, EncodedRequestSizeError>>
        {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.inner.encoded_body_bytes(request)
        }

        fn encoded_part_bytes(
            &self,
            route: &ModelRoute,
            part: &CanonicalContentPart,
        ) -> Result<u64, EncodedRequestSizeError> {
            self.inner.encoded_part_bytes(route, part)
        }

        fn new_plan_session(&self) -> Box<dyn EncodedRequestSizer> {
            Box::new(ExactFakeSizer {
                envelope_bytes: self.inner.envelope_bytes,
                part_overhead: self.inner.part_overhead,
            })
        }
    }

    let run_id = RunId::generate();
    let mut request = build_request(
        visual_route(10, 5 * 1024 * 1024, 16 * 1024 * 1024),
        vec![
            user_message(vec![CanonicalContentPart::Text(
                ModelText::new("Plain text history").expect("text"),
            )]),
            user_message(vec![CanonicalContentPart::Text(
                ModelText::new("Plain text question").expect("text"),
            )]),
        ],
    );
    let sizer = CountingSizer {
        calls: AtomicUsize::new(0),
        inner: ExactFakeSizer {
            envelope_bytes: 512,
            part_overhead: 128,
        },
    };
    let renditions = BTreeMap::new();
    let display_names = BTreeMap::new();
    let tiers = vec![EntryMediaTier::History, EntryMediaTier::CurrentUserTurn];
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
            has_aux_vision: false,
            need_final_body_bytes: true,
            inline_content_unavailable: false,
        },
    )
    .await
    .expect("text-only plan");
    assert_eq!(sizer.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        outcome.final_encoded_body_bytes,
        Some(outcome.request_base_bytes)
    );
    assert_eq!(outcome.inline_count, 0);
}

#[tokio::test]
async fn reason_vocabulary_distinguishes_media_inspect_unsupported_type_and_remaining_space() {
    let run_id = RunId::generate();
    let audio = ref_of("audio/mpeg", 4_096, 1);
    let video = ref_of("video/mp4", 4_096, 2);
    let unsupported_doc = ref_of("application/vnd.ms-excel", 4_096, 3);
    // Current-turn image: single wire size (~2.67 MiB) is well below body_cap (9.5 MiB)
    // and max_bytes_per_image (5 MiB), but envelope base (8 MiB) leaves only 1.5 MiB.
    let squeezed_img = ref_of("image/jpeg", 2 * 1024 * 1024, 4);
    // Single oversized image: wire size (~8 MiB) exceeds max_bytes_per_image (5 MiB).
    let huge_img = ref_of("image/jpeg", 6 * 1024 * 1024, 5);

    let mut request = build_request(
        visual_route(10, 5 * 1024 * 1024, 16 * 1024 * 1024),
        vec![user_message(vec![
            CanonicalContentPart::Text(ModelText::new("Check attachments").expect("text")),
            CanonicalContentPart::Audio(audio.clone()),
            CanonicalContentPart::Video(video.clone()),
            CanonicalContentPart::File(unsupported_doc.clone()),
            CanonicalContentPart::Image(squeezed_img.clone()),
            CanonicalContentPart::Image(huge_img.clone()),
        ])],
    );
    let sizer = ExactFakeSizer {
        envelope_bytes: 8 * 1024 * 1024,
        part_overhead: 128,
    };
    let renditions = BTreeMap::new();
    let display_names = BTreeMap::from([(unsupported_doc.content_id, "budget.xls".to_owned())]);
    let tiers = vec![EntryMediaTier::CurrentUserTurn];

    let outcome = apply(
        &mut request,
        MediaBudgetInput {
            run_id,
            image_renditions: &renditions,
            attachment_display_names: &display_names,
            message_tiers: &tiers,
            effective_max_body_bytes: 10 * 1024 * 1024,
            sizer: &sizer,
            has_media_inspect: true,
            has_video_narrate: false,
            has_aux_vision: true,
            need_final_body_bytes: false,
            inline_content_unavailable: false,
        },
    )
    .await
    .expect("plan succeeds with distinct demotion reasons");

    assert_eq!(
        outcome
            .demoted_by_reason
            .get(&DemotionReason::DeferredToMediaInspect),
        Some(&2)
    );
    assert_eq!(
        outcome
            .demoted_by_reason
            .get(&DemotionReason::UnsupportedMediaType),
        Some(&1)
    );
    assert_eq!(
        outcome
            .demoted_by_reason
            .get(&DemotionReason::RequestBudget),
        Some(&1)
    );
    assert_eq!(
        outcome
            .demoted_by_reason
            .get(&DemotionReason::ExceedsRouteLimit),
        Some(&1)
    );

    let texts: Vec<&str> = request.input[0]
        .content
        .iter()
        .filter_map(|part| match part {
            CanonicalContentPart::Text(t) => Some(t.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        texts
            .iter()
            .any(|t| t.contains(&audio.content_id.to_string())
                && t.contains("deferred_to_media_inspect"))
    );
    assert!(
        texts
            .iter()
            .any(|t| t.contains(&video.content_id.to_string())
                && t.contains("deferred_to_media_inspect"))
    );
    let doc_card = texts
        .iter()
        .find(|t| t.contains(&unsupported_doc.content_id.to_string()))
        .expect("document card");
    assert!(doc_card.contains("unsupported_media_type"));
    assert!(doc_card.contains(&format!("content_id={}", unsupported_doc.content_id)));
    assert!(
        doc_card.contains("List conversation files to obtain its file_ref"),
        "document card must include file_ref guidance: {doc_card}"
    );
    assert!(
        texts
            .iter()
            .any(|t| t.contains(&squeezed_img.content_id.to_string())
                && t.contains("request_budget"))
    );
    assert!(
        texts
            .iter()
            .any(|t| t.contains(&huge_img.content_id.to_string())
                && t.contains("exceeds_route_limit"))
    );
}

#[tokio::test]
async fn unsupported_media_sizing_error_becomes_card_while_invariant_error_fails_plan() {
    struct SelectiveErrorSizer {
        mode: EncodedRequestSizeError,
    }

    impl EncodedRequestSizer for SelectiveErrorSizer {
        fn encoded_body_bytes<'a>(
            &'a self,
            _request: &'a CanonicalModelRequest,
        ) -> musteragent_runtime_contract::ApplicationFuture<'a, Result<u64, EncodedRequestSizeError>>
        {
            Box::pin(async { Ok(1_024) })
        }

        fn encoded_part_bytes(
            &self,
            _route: &ModelRoute,
            part: &CanonicalContentPart,
        ) -> Result<u64, EncodedRequestSizeError> {
            if matches!(part, CanonicalContentPart::Image(r) if r.media_type.as_str() == "image/bmp")
            {
                return Err(self.mode);
            }
            Ok(512)
        }

        fn new_plan_session(&self) -> Box<dyn EncodedRequestSizer> {
            Box::new(Self { mode: self.mode })
        }
    }

    let bmp = ref_of("image/bmp", 2_048, 7);
    let make_req = || {
        build_request(
            visual_route(10, 5 * 1024 * 1024, 16 * 1024 * 1024),
            vec![user_message(vec![
                CanonicalContentPart::Text(ModelText::new("Old upload").expect("text")),
                CanonicalContentPart::Image(bmp.clone()),
            ])],
        )
    };
    let renditions = BTreeMap::new();
    let display_names = BTreeMap::new();
    let tiers = vec![EntryMediaTier::History];

    // UnsupportedMedia -> unsupported_image card, plan succeeds.
    let mut req_ok = make_req();
    let outcome = apply(
        &mut req_ok,
        MediaBudgetInput {
            run_id: RunId::generate(),
            image_renditions: &renditions,
            attachment_display_names: &display_names,
            message_tiers: &tiers,
            effective_max_body_bytes: 16 * 1024 * 1024,
            sizer: &SelectiveErrorSizer {
                mode: EncodedRequestSizeError::UnsupportedMedia,
            },
            has_media_inspect: false,
            has_video_narrate: false,
            has_aux_vision: false,
            need_final_body_bytes: false,
            inline_content_unavailable: false,
        },
    )
    .await
    .expect("unsupported image format becomes card instead of failing plan");
    assert_eq!(outcome.inline_count, 0);
    assert_eq!(
        outcome
            .demoted_by_reason
            .get(&DemotionReason::UnsupportedImage),
        Some(&1)
    );

    // InvalidRequest -> real invariant error still fails the plan.
    let mut req_err = make_req();
    let err = apply(
        &mut req_err,
        MediaBudgetInput {
            run_id: RunId::generate(),
            image_renditions: &renditions,
            attachment_display_names: &display_names,
            message_tiers: &tiers,
            effective_max_body_bytes: 16 * 1024 * 1024,
            sizer: &SelectiveErrorSizer {
                mode: EncodedRequestSizeError::InvalidRequest,
            },
            has_media_inspect: false,
            has_video_narrate: false,
            has_aux_vision: false,
            need_final_body_bytes: false,
            inline_content_unavailable: false,
        },
    )
    .await
    .expect_err("real invariant sizing failure must fail plan");
    assert_eq!(err.code, ErrorCode::InternalInvariantViolated);
}

#[test]
fn stripped_base_probe_uses_shared_95_percent_threshold() {
    let target = 1_000_000;
    let cap = media_body_budget_cap(target);
    assert_eq!(cap, 950_000);
    assert!(stripped_base_satisfies_body_limit(
        cap,
        target,
        Some(1_200_000)
    ));
    assert!(
        !stripped_base_satisfies_body_limit(cap + 1, target, Some(1_200_000)),
        "base between 95% and 100% must not claim media demotion alone satisfies MediaBudget"
    );
}
