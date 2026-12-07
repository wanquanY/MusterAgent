//! Single deterministic card renderer and current-turn reminder builders for
//! demoted binary media parts.
//!
//! Every demoted binary part (`Image`, `File`, `Audio`, `Video`) goes through
//! [`render_card`] so the text is deterministic (preserving prompt caches),
//! always cites the original `content_id` (never a rendition id), and names the
//! exact reader available in this Run.

use musteragent_content_ref::ContentRef;
use musteragent_identity::ContentId;
use musteragent_runtime_model::{CanonicalContentPart, ModelText};

use crate::ContextPlanError;

#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub(in crate::planner) enum DemotionReason {
    RequestBudget,
    ImageCount,
    ExceedsRouteLimit,
    NoVisionRoute,
    UnsupportedImage,
    UnsupportedMediaType,
    DeferredToMediaInspect,
    InlineLoadFailed,
}

impl DemotionReason {
    #[must_use]
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::RequestBudget => "request_budget",
            Self::ImageCount => "image_count",
            Self::ExceedsRouteLimit => "exceeds_route_limit",
            Self::NoVisionRoute => "no_vision_route",
            Self::UnsupportedImage => "unsupported_image",
            Self::UnsupportedMediaType => "unsupported_media_type",
            Self::DeferredToMediaInspect => "deferred_to_media_inspect",
            Self::InlineLoadFailed => "inline_load_failed",
        }
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub(super) enum MediaKind {
    Image,
    Document,
    Audio,
    Video,
}

impl MediaKind {
    #[must_use]
    pub(super) const fn header_label(self) -> &'static str {
        match self {
            Self::Image => "Image",
            Self::Document => "Document",
            Self::Audio => "Audio",
            Self::Video => "Video",
        }
    }

    #[must_use]
    pub(super) const fn fallback_name(self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::Document => "document",
            Self::Audio => "audio",
            Self::Video => "video",
        }
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub(super) enum MediaReader {
    VisionAnalyze,
    FileTools,
    VideoNarrate,
    MediaInspect { video_narrate: bool },
    None,
}

pub(super) struct CardSpec<'a> {
    pub(super) kind: MediaKind,
    pub(super) source_ref: &'a ContentRef,
    pub(super) display_name: &'a str,
    pub(super) dimensions: Option<(u32, u32)>,
    pub(super) reason: DemotionReason,
    pub(super) reader: MediaReader,
}

/// Renders one deterministic text card for a binary part that is not sent
/// inline. Always uses the original `source_ref.content_id`, never a rendition.
pub(super) fn render_card(spec: &CardSpec<'_>) -> Result<ModelText, ContextPlanError> {
    let name = sanitize_display_name(spec.display_name, spec.kind.fallback_name());
    let size = format_byte_size(spec.source_ref.byte_length);
    let dimensions = match spec.dimensions {
        Some((width, height)) if width > 0 && height > 0 => format!(", {width}x{height} px"),
        _ => String::new(),
    };
    let reader_sentence = match (spec.reader, spec.reason) {
        (_, DemotionReason::InlineLoadFailed) => {
            "Its stored content could not be loaded for the last request. If the answer depends on it, try to open it with your tools and tell the user what really happened."
        }
        (MediaReader::VisionAnalyze, _) => "Call vision_analyze with this content_id to see it.",
        (MediaReader::FileTools, _) => {
            "List conversation files to obtain its file_ref, then inspect or read it with the file tools before making claims about its contents."
        }
        (MediaReader::VideoNarrate, _) => {
            "Use video_narrate with this content_id if timed voice-over synthesis is needed."
        }
        (
            MediaReader::MediaInspect {
                video_narrate: true,
            },
            _,
        ) => {
            "Call media_inspect with this content_id before making claims about its visual or audio content. Use video_narrate with this content_id if timed voice-over synthesis is needed."
        }
        (
            MediaReader::MediaInspect {
                video_narrate: false,
            },
            _,
        ) => {
            "Call media_inspect with this content_id before making claims about its visual or audio content."
        }
        (MediaReader::None, DemotionReason::UnsupportedImage) => {
            "The image cannot be decoded on this runtime."
        }
        (MediaReader::None, DemotionReason::NoVisionRoute) => {
            "No image viewer is available in this run."
        }
        (MediaReader::None, _) => "The active model route cannot process this attachment natively.",
    };
    let card = format!(
        "[{} attachment: content_id={}, name={}, {}{}, {}.\nNot shown inline: {}. {}]",
        spec.kind.header_label(),
        spec.source_ref.content_id,
        name,
        spec.source_ref.media_type.as_str(),
        dimensions,
        size,
        spec.reason.as_str(),
        reader_sentence,
    );
    ModelText::new(card).map_err(|_| ContextPlanError::invariant())
}

/// Builds the deterministic current-turn reminder when current-turn images or
/// documents are demoted to cards. `demoted_images` excludes `unsupported_image`
/// and any image without a `vision_analyze` reader.
#[must_use]
pub(super) fn build_current_turn_reminder(
    demoted_images: usize,
    demoted_documents: usize,
) -> Option<String> {
    let mut lines = Vec::new();
    if demoted_images > 0 {
        lines.push(format!(
            "本轮有 {demoted_images} 张图片以附件形式提供，回答涉及其画面内容前先用 vision_analyze 查看。"
        ));
    }
    if demoted_documents > 0 {
        lines.push(format!(
            "本轮有 {demoted_documents} 份文档以附件形式提供，回答涉及其内容前先用文件工具查看。"
        ));
    }
    (!lines.is_empty()).then(|| lines.join("\n"))
}

/// Detects a preceding `Attachment i of n: <name> (<mime>, content_id <id>)`
/// text part produced by `dialogue_material.rs` for this exact `content_id`.
///
/// Returns `Some(name)` when the immediately preceding part is that attachment
/// label so the caller can both reuse `<name>` and collapse the duplicate label
/// when the binary part is demoted to a card. Never matches `[Visual ...]`
/// labels, which are always preserved.
#[must_use]
pub(super) fn match_preceding_attachment_label(
    content: &[CanonicalContentPart],
    part_index: usize,
    content_id: ContentId,
) -> Option<String> {
    let prev_index = part_index.checked_sub(1)?;
    let CanonicalContentPart::Text(text) = content.get(prev_index)? else {
        return None;
    };
    let raw = text.as_str();
    if !raw.starts_with("Attachment ") {
        return None;
    }
    let expected_suffix = format!(", content_id {content_id})");
    if !raw.ends_with(&expected_suffix) {
        return None;
    }
    let (_, after_colon) = raw.split_once(": ")?;
    let (name, _) = after_colon.rsplit_once(" (")?;
    let trimmed = name.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

/// Extracts `doc="<name>"` from a preceding `[Visual ... | content_id="<id>"]`
/// label for display purposes only; the `[Visual ...]` text part itself is
/// never removed.
#[must_use]
pub(super) fn match_preceding_visual_doc_name(
    content: &[CanonicalContentPart],
    part_index: usize,
    content_id: ContentId,
) -> Option<String> {
    let prev_index = part_index.checked_sub(1)?;
    let CanonicalContentPart::Text(text) = content.get(prev_index)? else {
        return None;
    };
    let raw = text.as_str();
    if !raw.starts_with("[Visual ") {
        return None;
    }
    let id_token = format!("content_id=\"{content_id}\"");
    if !raw.contains(&id_token) {
        return None;
    }
    let (_, tail) = raw.split_once("doc=\"")?;
    let (doc, _) = tail.split_once('"')?;
    let trimmed = doc.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn sanitize_display_name(raw: &str, fallback: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|ch| match ch {
            '\r' | '\n' | '\t' => ' ',
            '[' | ']' => '_',
            other => other,
        })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return fallback.to_owned();
    }
    let truncated: String = trimmed.chars().take(160).collect();
    truncated
}

fn format_byte_size(bytes: u64) -> String {
    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * 1024;
    if bytes >= MIB {
        let tenths = bytes.saturating_mul(10) / MIB;
        format!("{}.{} MiB", tenths / 10, tenths % 10)
    } else if bytes >= KIB {
        let tenths = bytes.saturating_mul(10) / KIB;
        format!("{}.{} KiB", tenths / 10, tenths % 10)
    } else {
        format!("{bytes} B")
    }
}
