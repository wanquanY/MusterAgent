//! Candidate discovery, tier resolution, and per-part wire sizing for `MediaBudget`.

use musteragent_content_ref::ContentRef;
use musteragent_identity::ConversationSeq;
use musteragent_model::{ModelRoute, VisionInputProfile};
use musteragent_runtime_content::{ResolvedModelImage, resolve_model_image_entry};
use musteragent_runtime_model::{
    CanonicalContentPart, CanonicalModelRequest, EncodedRequestSizeError, EncodedRequestSizer,
};

use crate::ContextPlanError;
use crate::planner::incremental_material::EntryMediaTier;

use super::card::{
    DemotionReason, MediaKind, MediaReader, match_preceding_attachment_label,
    match_preceding_visual_doc_name,
};
use super::{Candidate, CandidateDisposition, MediaBudgetInput, MessageMediaTier, map_sizer_error};

pub(super) fn resolve_message_tiers(raw: &[EntryMediaTier]) -> Vec<MessageMediaTier> {
    let latest_tool_anchor: Option<ConversationSeq> = raw
        .iter()
        .filter_map(|tier| match *tier {
            EntryMediaTier::CurrentRunTool { anchor_sequence } => Some(anchor_sequence),
            EntryMediaTier::CurrentUserTurn | EntryMediaTier::History => None,
        })
        .max();
    raw.iter()
        .map(|tier| match *tier {
            EntryMediaTier::CurrentUserTurn => MessageMediaTier::CurrentUserTurn,
            EntryMediaTier::CurrentRunTool { anchor_sequence } => {
                if latest_tool_anchor == Some(anchor_sequence) {
                    MessageMediaTier::LatestToolBatch
                } else {
                    MessageMediaTier::OlderRunTool
                }
            }
            EntryMediaTier::History => MessageMediaTier::History,
        })
        .collect()
}

struct CandidateBuildContext<'a> {
    route: &'a ModelRoute,
    input: &'a MediaBudgetInput<'a>,
    vision_profile: Option<VisionInputProfile>,
    body_cap: u64,
}

struct CandidateLocation {
    message_index: usize,
    part_index: usize,
    tier: MessageMediaTier,
    display_name: String,
    preceding_attachment_label_index: Option<usize>,
}

enum PartSize {
    Bytes(u64),
    UnsupportedMedia,
}

pub(super) fn collect_candidates(
    request: &CanonicalModelRequest,
    resolved_tiers: &[MessageMediaTier],
    input: &MediaBudgetInput<'_>,
    vision_profile: Option<VisionInputProfile>,
    body_cap: u64,
) -> Result<Vec<Candidate>, ContextPlanError> {
    let ctx = CandidateBuildContext {
        route: &request.route,
        input,
        vision_profile,
        body_cap,
    };
    let mut candidates = Vec::new();
    for (message_index, (message, &tier)) in request.input.iter().zip(resolved_tiers).enumerate() {
        for (part_index, part) in message.content.iter().enumerate() {
            let (kind, source_ref) = match part {
                CanonicalContentPart::Image(reference) => (MediaKind::Image, reference),
                CanonicalContentPart::File(reference) => (MediaKind::Document, reference),
                CanonicalContentPart::Audio(reference) => (MediaKind::Audio, reference),
                CanonicalContentPart::Video(reference) => (MediaKind::Video, reference),
                CanonicalContentPart::Text(_) => continue,
            };

            let preceding_label_name = match_preceding_attachment_label(
                &message.content,
                part_index,
                source_ref.content_id,
            );
            let preceding_attachment_label_index =
                preceding_label_name.as_ref().map(|_| part_index - 1);
            let display_name = preceding_label_name
                .or_else(|| {
                    input
                        .attachment_display_names
                        .get(&source_ref.content_id)
                        .cloned()
                })
                .or_else(|| {
                    match_preceding_visual_doc_name(
                        &message.content,
                        part_index,
                        source_ref.content_id,
                    )
                })
                .unwrap_or_else(|| kind.fallback_name().to_owned());

            let loc = CandidateLocation {
                message_index,
                part_index,
                tier,
                display_name,
                preceding_attachment_label_index,
            };
            let candidate = match kind {
                MediaKind::Image => build_image_candidate(&ctx, loc, source_ref)?,
                MediaKind::Document => build_document_candidate(&ctx, loc, source_ref)?,
                MediaKind::Audio => build_audio_candidate(&ctx, loc, source_ref)?,
                MediaKind::Video => build_video_candidate(&ctx, loc, source_ref)?,
            };
            candidates.push(candidate);
        }
    }
    Ok(candidates)
}

fn pre_demoted_candidate(
    loc: CandidateLocation,
    kind: MediaKind,
    source_ref: &ContentRef,
    effective_ref: ContentRef,
    dimensions: Option<(u32, u32)>,
    reader: MediaReader,
    reason: DemotionReason,
) -> Candidate {
    Candidate {
        message_index: loc.message_index,
        part_index: loc.part_index,
        tier: loc.tier,
        kind,
        source_ref: source_ref.clone(),
        effective_ref,
        dimensions,
        display_name: loc.display_name,
        preceding_attachment_label_index: loc.preceding_attachment_label_index,
        wire_bytes: 0,
        reader,
        disposition: CandidateDisposition::Demoted(reason),
    }
}

fn build_image_candidate(
    ctx: &CandidateBuildContext<'_>,
    loc: CandidateLocation,
    source_ref: &ContentRef,
) -> Result<Candidate, ContextPlanError> {
    let (effective_ref, dimensions) = match resolve_model_image_entry(
        source_ref,
        ctx.input.image_renditions.get(&source_ref.content_id),
    ) {
        ResolvedModelImage::Unsupported => {
            return Ok(pre_demoted_candidate(
                loc,
                MediaKind::Image,
                source_ref,
                source_ref.clone(),
                None,
                MediaReader::None,
                DemotionReason::UnsupportedImage,
            ));
        }
        ResolvedModelImage::Rendition(rendition) => (
            rendition.content_ref,
            Some((rendition.width, rendition.height)),
        ),
        ResolvedModelImage::Original { content_ref, .. } => (content_ref, None),
    };

    let Some(profile) = ctx.vision_profile else {
        let reader = if ctx.input.has_aux_vision {
            MediaReader::VisionAnalyze
        } else {
            MediaReader::None
        };
        return Ok(pre_demoted_candidate(
            loc,
            MediaKind::Image,
            source_ref,
            effective_ref,
            dimensions,
            reader,
            DemotionReason::NoVisionRoute,
        ));
    };

    let effective_part = CanonicalContentPart::Image(effective_ref.clone());
    let wire_bytes = match size_part(ctx.input.sizer, ctx.route, &effective_part)? {
        PartSize::Bytes(bytes) => bytes,
        PartSize::UnsupportedMedia => {
            return Ok(pre_demoted_candidate(
                loc,
                MediaKind::Image,
                source_ref,
                effective_ref,
                dimensions,
                MediaReader::None,
                DemotionReason::UnsupportedImage,
            ));
        }
    };
    let exceeds_single_limit = wire_bytes > profile.max_bytes_per_image
        || wire_bytes > profile.max_total_image_bytes
        || wire_bytes > ctx.body_cap;

    Ok(Candidate {
        message_index: loc.message_index,
        part_index: loc.part_index,
        tier: loc.tier,
        kind: MediaKind::Image,
        source_ref: source_ref.clone(),
        effective_ref,
        dimensions,
        display_name: loc.display_name,
        preceding_attachment_label_index: loc.preceding_attachment_label_index,
        wire_bytes,
        reader: MediaReader::VisionAnalyze,
        disposition: if exceeds_single_limit {
            CandidateDisposition::Demoted(DemotionReason::ExceedsRouteLimit)
        } else {
            CandidateDisposition::Pending
        },
    })
}

fn build_document_candidate(
    ctx: &CandidateBuildContext<'_>,
    loc: CandidateLocation,
    source_ref: &ContentRef,
) -> Result<Candidate, ContextPlanError> {
    if !ctx
        .route
        .accepts_native_document(source_ref.media_type.as_str())
    {
        return Ok(pre_demoted_candidate(
            loc,
            MediaKind::Document,
            source_ref,
            source_ref.clone(),
            None,
            MediaReader::FileTools,
            DemotionReason::UnsupportedMediaType,
        ));
    }
    let part = CanonicalContentPart::File(source_ref.clone());
    let wire_bytes = match size_part(ctx.input.sizer, ctx.route, &part)? {
        PartSize::Bytes(bytes) => bytes,
        PartSize::UnsupportedMedia => {
            return Ok(pre_demoted_candidate(
                loc,
                MediaKind::Document,
                source_ref,
                source_ref.clone(),
                None,
                MediaReader::FileTools,
                DemotionReason::UnsupportedMediaType,
            ));
        }
    };
    let exceeds_single_limit = wire_bytes > ctx.body_cap;
    Ok(Candidate {
        message_index: loc.message_index,
        part_index: loc.part_index,
        tier: loc.tier,
        kind: MediaKind::Document,
        source_ref: source_ref.clone(),
        effective_ref: source_ref.clone(),
        dimensions: None,
        display_name: loc.display_name,
        preceding_attachment_label_index: loc.preceding_attachment_label_index,
        wire_bytes,
        reader: MediaReader::FileTools,
        disposition: if exceeds_single_limit {
            CandidateDisposition::Demoted(DemotionReason::ExceedsRouteLimit)
        } else {
            CandidateDisposition::Pending
        },
    })
}

fn build_audio_candidate(
    ctx: &CandidateBuildContext<'_>,
    loc: CandidateLocation,
    source_ref: &ContentRef,
) -> Result<Candidate, ContextPlanError> {
    if ctx.input.has_media_inspect {
        return Ok(pre_demoted_candidate(
            loc,
            MediaKind::Audio,
            source_ref,
            source_ref.clone(),
            None,
            MediaReader::MediaInspect {
                video_narrate: false,
            },
            DemotionReason::DeferredToMediaInspect,
        ));
    }
    if !ctx.route.accepts_native_audio() {
        return Ok(pre_demoted_candidate(
            loc,
            MediaKind::Audio,
            source_ref,
            source_ref.clone(),
            None,
            MediaReader::None,
            DemotionReason::UnsupportedMediaType,
        ));
    }
    let part = CanonicalContentPart::Audio(source_ref.clone());
    let wire_bytes = match size_part(ctx.input.sizer, ctx.route, &part)? {
        PartSize::Bytes(bytes) => bytes,
        PartSize::UnsupportedMedia => {
            return Ok(pre_demoted_candidate(
                loc,
                MediaKind::Audio,
                source_ref,
                source_ref.clone(),
                None,
                MediaReader::None,
                DemotionReason::UnsupportedMediaType,
            ));
        }
    };
    let exceeds_single_limit = wire_bytes > ctx.body_cap;
    Ok(Candidate {
        message_index: loc.message_index,
        part_index: loc.part_index,
        tier: loc.tier,
        kind: MediaKind::Audio,
        source_ref: source_ref.clone(),
        effective_ref: source_ref.clone(),
        dimensions: None,
        display_name: loc.display_name,
        preceding_attachment_label_index: loc.preceding_attachment_label_index,
        wire_bytes,
        reader: MediaReader::None,
        disposition: if exceeds_single_limit {
            CandidateDisposition::Demoted(DemotionReason::ExceedsRouteLimit)
        } else {
            CandidateDisposition::Pending
        },
    })
}

fn build_video_candidate(
    ctx: &CandidateBuildContext<'_>,
    loc: CandidateLocation,
    source_ref: &ContentRef,
) -> Result<Candidate, ContextPlanError> {
    let mp4_narrate = ctx.input.has_video_narrate && source_ref.media_type.as_str() == "video/mp4";
    if ctx.input.has_media_inspect {
        return Ok(pre_demoted_candidate(
            loc,
            MediaKind::Video,
            source_ref,
            source_ref.clone(),
            None,
            MediaReader::MediaInspect {
                video_narrate: mp4_narrate,
            },
            DemotionReason::DeferredToMediaInspect,
        ));
    }
    let reader = if mp4_narrate {
        MediaReader::VideoNarrate
    } else {
        MediaReader::None
    };
    if !ctx.route.accepts_native_video() {
        return Ok(pre_demoted_candidate(
            loc,
            MediaKind::Video,
            source_ref,
            source_ref.clone(),
            None,
            reader,
            DemotionReason::UnsupportedMediaType,
        ));
    }
    let part = CanonicalContentPart::Video(source_ref.clone());
    let wire_bytes = match size_part(ctx.input.sizer, ctx.route, &part)? {
        PartSize::Bytes(bytes) => bytes,
        PartSize::UnsupportedMedia => {
            return Ok(pre_demoted_candidate(
                loc,
                MediaKind::Video,
                source_ref,
                source_ref.clone(),
                None,
                reader,
                DemotionReason::UnsupportedMediaType,
            ));
        }
    };
    let exceeds_single_limit = wire_bytes > ctx.body_cap;
    Ok(Candidate {
        message_index: loc.message_index,
        part_index: loc.part_index,
        tier: loc.tier,
        kind: MediaKind::Video,
        source_ref: source_ref.clone(),
        effective_ref: source_ref.clone(),
        dimensions: None,
        display_name: loc.display_name,
        preceding_attachment_label_index: loc.preceding_attachment_label_index,
        wire_bytes,
        reader,
        disposition: if exceeds_single_limit {
            CandidateDisposition::Demoted(DemotionReason::ExceedsRouteLimit)
        } else {
            CandidateDisposition::Pending
        },
    })
}

fn size_part(
    sizer: &dyn EncodedRequestSizer,
    route: &ModelRoute,
    part: &CanonicalContentPart,
) -> Result<PartSize, ContextPlanError> {
    match sizer.encoded_part_bytes(route, part) {
        Ok(bytes) => Ok(PartSize::Bytes(bytes)),
        Err(EncodedRequestSizeError::UnsupportedMedia) => Ok(PartSize::UnsupportedMedia),
        Err(other) => Err(map_sizer_error(other)),
    }
}
