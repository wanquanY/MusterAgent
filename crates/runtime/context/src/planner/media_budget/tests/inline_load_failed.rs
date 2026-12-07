//! An attachment that could not be loaded for the last request: the replan
//! sends every attachment as a reference card.
use super::*;

#[tokio::test]
async fn every_attachment_becomes_a_card_after_an_inline_load_failure() {
    let sizer = ExactFakeSizer {
        envelope_bytes: 1_024,
        part_overhead: 128,
    };
    let route = visual_route(20, 5 * 1024 * 1024, 16 * 1024 * 1024);
    let image = ref_of("image/jpeg", 64 * 1024, 7);
    let mut display_names = BTreeMap::new();
    display_names.insert(image.content_id, "receipt.jpg".to_owned());
    let messages = vec![user_message(vec![
        CanonicalContentPart::Text(ModelText::new("What does this say?").expect("text")),
        CanonicalContentPart::Image(image.clone()),
    ])];
    let tiers = vec![EntryMediaTier::CurrentUserTurn];
    let mut request = build_request(route, messages);
    let instructions_before = request.instructions.clone();
    let run_id = request.invocation.run_context.run_id;
    let outcome = apply(
        &mut request,
        MediaBudgetInput {
            run_id,
            image_renditions: &BTreeMap::new(),
            attachment_display_names: &display_names,
            message_tiers: &tiers,
            effective_max_body_bytes: 16 * 1024 * 1024,
            sizer: &sizer,
            has_media_inspect: false,
            has_video_narrate: false,
            has_aux_vision: true,
            need_final_body_bytes: false,
            inline_content_unavailable: true,
        },
    )
    .await
    .expect("apply media budget");

    assert_eq!(outcome.inline_count, 0);
    assert_eq!(
        outcome
            .demoted_by_reason
            .get(&DemotionReason::InlineLoadFailed),
        Some(&1)
    );
    assert!(!has_binary_media(&request.input), "nothing is sent inline");
    let card = request.input[0]
        .content
        .iter()
        .find_map(|part| match part {
            CanonicalContentPart::Text(text) if text.as_str().starts_with("[Image attachment") => {
                Some(text.as_str().to_owned())
            }
            _ => None,
        })
        .expect("reference card");
    assert!(card.contains(&image.content_id.to_string()));
    assert!(card.contains("Not shown inline: inline_load_failed."));
    assert!(card.contains("could not be loaded"));
    assert_eq!(
        request.instructions, instructions_before,
        "no reminder sends the agent to open what could not load"
    );
    assert_eq!(request.input.len(), 1);
}
