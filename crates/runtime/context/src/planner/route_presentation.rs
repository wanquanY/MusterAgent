//! Present authorized `files.read` attachments onto the active route's native
//! input capabilities. Context-request media presentation and wire-byte sizing
//! are owned solely by [`super::media_budget`].
use super::*;

/// Projects authorized media parts returned by `files.read` onto the active
/// route's native input capabilities.
///
/// Parts the route can receive natively remain typed so the caller can read and
/// hash-verify their bytes before mounting them. Unsupported parts become
/// route-presentation notices without reading their source bytes or instructing
/// the model to call a tool that is not available in this run.
pub fn present_file_read_parts_for_route(
    parts: &[CanonicalContentPart],
    route: &ModelRoute,
    vision_tool_available: bool,
) -> Result<Vec<CanonicalContentPart>, ContextPlanError> {
    let unsupported_image_ids = if route.accepts_native_image() {
        Vec::new()
    } else {
        parts
            .iter()
            .filter_map(|part| match part {
                CanonicalContentPart::Image(reference) => Some(reference.content_id.to_string()),
                CanonicalContentPart::Text(_)
                | CanonicalContentPart::Audio(_)
                | CanonicalContentPart::Video(_)
                | CanonicalContentPart::File(_) => None,
            })
            .collect::<Vec<_>>()
    };
    let image_notice = if unsupported_image_ids.is_empty() {
        None
    } else {
        Some(nonvisual_image_notice(
            &unsupported_image_ids,
            vision_tool_available,
        )?)
    };
    let mut emitted_image_notice = false;
    let mut presented = Vec::with_capacity(parts.len());
    for part in parts {
        match part {
            CanonicalContentPart::Image(_) if !route.accepts_native_image() => {
                if !emitted_image_notice {
                    presented.push(CanonicalContentPart::Text(
                        image_notice
                            .clone()
                            .ok_or_else(ContextPlanError::invariant)?,
                    ));
                    emitted_image_notice = true;
                }
            }
            CanonicalContentPart::Audio(reference) if !route.accepts_native_audio() => {
                presented.push(CanonicalContentPart::Text(unsupported_media_notice(
                    "audio", reference,
                )?));
            }
            CanonicalContentPart::Video(reference) if !route.accepts_native_video() => {
                presented.push(CanonicalContentPart::Text(unsupported_media_notice(
                    "video", reference,
                )?));
            }
            CanonicalContentPart::File(reference)
                if !route.accepts_native_document(reference.media_type.as_str()) =>
            {
                presented.push(CanonicalContentPart::Text(
                    unsupported_file_read_document_notice(reference)?,
                ));
            }
            _ => presented.push(part.clone()),
        }
    }
    Ok(presented)
}

fn nonvisual_image_notice(
    image_ids: &[String],
    vision_tool_available: bool,
) -> Result<ModelText, ContextPlanError> {
    let text = if vision_tool_available {
        format!(
            "[Authorized image access: vision_tool_required content_ids=[{}]. No matching image pixels are included because the active model route cannot inspect them natively. Before making visual claims, call the already exposed vision_analyze Tool once with images=[{{content_id: ...}}, ...]; do not call once per image. Use analysis_mode=joint for cross-image comparison and independent otherwise.]",
            image_ids.join(",")
        )
    } else {
        format!(
            "[Authorized image access: content_ids=[{}]. No matching image pixels are included because the active model route cannot inspect images natively and no visual analysis tool is available in this run. Do not guess what the image contains; adjust your approach or tell the user this run cannot inspect images directly.]",
            image_ids.join(",")
        )
    };
    ModelText::new(text).map_err(|_| ContextPlanError::invariant())
}

fn unsupported_media_notice(
    kind: &str,
    reference: &musteragent_content_ref::ContentRef,
) -> Result<ModelText, ContextPlanError> {
    ModelText::new(format!(
        "[Authorized {kind} attachment content_id={} ({}, {} bytes). The active model route cannot hear or watch {kind} natively, so none of its content is included. Do not guess what it contains; tell the user this model cannot process {kind} and that a model with native {kind} input can.]",
        reference.content_id,
        reference.media_type.as_str(),
        reference.byte_length,
    ))
    .map_err(|_| ContextPlanError::invariant())
}

fn unsupported_file_read_document_notice(
    reference: &musteragent_content_ref::ContentRef,
) -> Result<ModelText, ContextPlanError> {
    ModelText::new(format!(
        "[Authorized document content_id={} ({}, {} bytes). The active model route cannot receive this document as original bytes, so none of its raw content is included. Do not guess what it contains; use another available document or parser tool if exposed, or tell the user this model cannot read this document directly.]",
        reference.content_id,
        reference.media_type.as_str(),
        reference.byte_length,
    ))
    .map_err(|_| ContextPlanError::invariant())
}
