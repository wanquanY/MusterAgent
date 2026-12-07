//! Exact same-source wire-encoded body size computation per `ApiFormat`.
//!
//! Each sizer runs the exact protocol mapper and [`NativeWireBody::serialize`]:
//! - Binary media and PDFs (images, audio, video, binary documents) are never
//!   read: the mapper emits a zero-length base64 placeholder and adds
//!   [`base64_encoded_len`] from `ContentRef::byte_length`. Because RFC 4648
//!   base64 characters (`[A-Za-z0-9+/=]`) require zero JSON escaping, this
//!   matches the real serialized bytes bit-for-bit.
//! - Non-media text and replay references whose JSON escaping or replay
//!   unwrapping changes the emitted bytes (Anthropic `text/plain` documents,
//!   OpenAI Chat `reasoning_content`, provider reasoning replay blobs, and
//!   Google thought signatures) are resolved from `non_media` and serialized
//!   through the exact same mapper path.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::sync::Arc;

use musteragent_content_ref::ContentRef;
use musteragent_identity::ContentId;
use musteragent_model::{ApiFormat, ModelRoute};
use musteragent_runtime_contract::ApplicationFuture;
use musteragent_runtime_model::{
    CanonicalContentPart, CanonicalModelRequest, CanonicalRole, EncodedRequestSizeError,
    EncodedRequestSizer, base64_encoded_len,
};
use serde_json::{Value, json};

use crate::content::{ContentResolver, ContentResolverError, ResolvedContent, ResolvedContents};
use crate::wire_body::NativeWireBody;

use super::{
    MappingError, anthropic, anthropic_image_part, anthropic_part, bedrock_converse,
    bedrock_converse_image_part, bedrock_image_format, bedrock_part, google,
    google_generate_image_part, google_interactions_image_part, google_part, interactions_part,
    media_format, openai_chat, openai_chat_image_part, openai_file_payload, openai_responses,
    openai_responses_audio, openai_responses_image_part, preflight_for_mapping,
    reasoning_echo_mode,
};

pub(super) enum MappingContents<'a> {
    Resolved(&'a ResolvedContents),
    Sizing {
        non_media: &'a ResolvedContents,
        extra_bytes: Cell<u64>,
    },
}

impl<'a> MappingContents<'a> {
    pub(super) fn sizing(non_media: &'a ResolvedContents) -> Self {
        Self::Sizing {
            non_media,
            extra_bytes: Cell::new(0),
        }
    }

    /// Reads binary media/PDF content in full mapping mode; returns `Ok(None)`
    /// in sizing mode so callers emit `""` and account for `base64_encoded_len`
    /// without reading media bytes.
    pub(super) fn get(
        &self,
        reference: &ContentRef,
    ) -> Result<Option<&'a ResolvedContent>, ContentResolverError> {
        match self {
            Self::Resolved(contents) => contents.get(reference).map(Some),
            Self::Sizing { .. } => Ok(None),
        }
    }

    /// Reads non-media text/replay content whose exact JSON escaping or replay
    /// unwrapping determines the wire byte length. Fails closed if absent.
    pub(super) fn get_exact(
        &self,
        reference: &ContentRef,
    ) -> Result<&'a ResolvedContent, ContentResolverError> {
        match self {
            Self::Resolved(contents) => contents.get(reference),
            Self::Sizing { non_media, .. } => non_media.get(reference),
        }
    }

    pub(super) fn add_base64_len(&self, raw_bytes: u64) {
        if let Self::Sizing { extra_bytes, .. } = self {
            extra_bytes.set(
                extra_bytes
                    .get()
                    .saturating_add(base64_encoded_len(raw_bytes)),
            );
        }
    }

    pub(super) fn extra_bytes(&self) -> u64 {
        match self {
            Self::Resolved(_) => 0,
            Self::Sizing { extra_bytes, .. } => extra_bytes.get(),
        }
    }
}

/// Collects the deduplicated set of non-media `ContentRef`s (Anthropic
/// `text/plain` documents, OpenAI Chat `reasoning_content`, provider reasoning
/// replay blobs, and Google thought signatures) needed for exact sizing.
///
/// Never includes images, audio, video, or binary documents (such as PDFs).
pub fn collect_non_media_sizing_refs(request: &CanonicalModelRequest) -> Vec<ContentRef> {
    let mut seen = BTreeSet::<ContentId>::new();
    let mut refs = Vec::new();
    let mut push_unique = |reference: &ContentRef| {
        if seen.insert(reference.content_id) {
            refs.push(reference.clone());
        }
    };
    let format = request.route.api_format;
    let route_ref = request.route.route_ref.as_str();
    let echo_reasoning = format == ApiFormat::OpenAiChatCompletions
        && reasoning_echo_mode(request).ok().flatten().is_some();

    for message in &request.input {
        if matches!(
            format,
            ApiFormat::AnthropicMessages | ApiFormat::BedrockInvokeModel
        ) {
            for part in &message.content {
                if let CanonicalContentPart::File(reference) = part
                    && reference.media_type.as_str() == "text/plain"
                {
                    push_unique(reference);
                }
            }
        }
        if message.role == CanonicalRole::Assistant {
            if let Some(reasoning) = message
                .reasoning
                .as_ref()
                .filter(|reasoning| reasoning.source_route_ref.as_str() == route_ref)
                && (echo_reasoning || format != ApiFormat::OpenAiChatCompletions)
            {
                push_unique(&reasoning.content_ref);
            }
            if format == ApiFormat::GoogleGenerateContent {
                for call in &message.tool_calls {
                    if let Some(reference) = &call.provider_replay_ref {
                        push_unique(reference);
                    }
                }
            }
        }
    }
    refs
}

fn serialize_and_measure(
    body: &Value,
    contents: &MappingContents<'_>,
) -> Result<u64, MappingError> {
    let wire = NativeWireBody::serialize(body).map_err(|_| MappingError::JsonEncoding)?;
    let base = u64::try_from(wire.as_bytes().len()).map_err(|_| MappingError::JsonEncoding)?;
    Ok(base.saturating_add(contents.extra_bytes()))
}

fn require_format(
    request: &CanonicalModelRequest,
    expected: ApiFormat,
) -> Result<(), MappingError> {
    if request.route.api_format != expected {
        return Err(MappingError::InvalidCanonicalRequest);
    }
    preflight_for_mapping(request)
}

/// Exact wire-encoded body size for `ApiFormat::OpenAiChatCompletions` without
/// reading binary media bytes.
pub fn encoded_body_bytes_openai_chat(
    request: &CanonicalModelRequest,
    non_media: &ResolvedContents,
) -> Result<u64, MappingError> {
    require_format(request, ApiFormat::OpenAiChatCompletions)?;
    let contents = MappingContents::sizing(non_media);
    let body = openai_chat(request, &contents)?;
    serialize_and_measure(&body, &contents)
}

/// Exact wire-encoded body size for `ApiFormat::OpenAiResponses` without
/// reading binary media bytes.
pub fn encoded_body_bytes_openai_responses(
    request: &CanonicalModelRequest,
    non_media: &ResolvedContents,
) -> Result<u64, MappingError> {
    require_format(request, ApiFormat::OpenAiResponses)?;
    let contents = MappingContents::sizing(non_media);
    let body = openai_responses(request, &contents)?;
    serialize_and_measure(&body, &contents)
}

/// Exact wire-encoded body size for `ApiFormat::AnthropicMessages` without
/// reading binary media bytes.
pub fn encoded_body_bytes_anthropic(
    request: &CanonicalModelRequest,
    non_media: &ResolvedContents,
) -> Result<u64, MappingError> {
    require_format(request, ApiFormat::AnthropicMessages)?;
    let contents = MappingContents::sizing(non_media);
    let body = anthropic(request, &contents, false)?;
    serialize_and_measure(&body, &contents)
}

/// Exact wire-encoded body size for `ApiFormat::GoogleGenerateContent` without
/// reading binary media bytes.
pub fn encoded_body_bytes_google_generate(
    request: &CanonicalModelRequest,
    non_media: &ResolvedContents,
) -> Result<u64, MappingError> {
    require_format(request, ApiFormat::GoogleGenerateContent)?;
    let contents = MappingContents::sizing(non_media);
    let body = google::google_generate(request, &contents)?;
    serialize_and_measure(&body, &contents)
}

/// Exact wire-encoded body size for `ApiFormat::GoogleInteractions` without
/// reading binary media bytes.
pub fn encoded_body_bytes_google_interactions(
    request: &CanonicalModelRequest,
    non_media: &ResolvedContents,
) -> Result<u64, MappingError> {
    require_format(request, ApiFormat::GoogleInteractions)?;
    let contents = MappingContents::sizing(non_media);
    let body = google::google_interactions(request, &contents)?;
    serialize_and_measure(&body, &contents)
}

/// Exact wire-encoded body size for `ApiFormat::BedrockConverse` without
/// reading binary media bytes.
pub fn encoded_body_bytes_bedrock_converse(
    request: &CanonicalModelRequest,
    non_media: &ResolvedContents,
) -> Result<u64, MappingError> {
    require_format(request, ApiFormat::BedrockConverse)?;
    let contents = MappingContents::sizing(non_media);
    let body = bedrock_converse(request, &contents)?;
    serialize_and_measure(&body, &contents)
}

/// Exact wire-encoded body size for `ApiFormat::BedrockInvokeModel` without
/// reading binary media bytes.
pub fn encoded_body_bytes_bedrock_invoke(
    request: &CanonicalModelRequest,
    non_media: &ResolvedContents,
) -> Result<u64, MappingError> {
    require_format(request, ApiFormat::BedrockInvokeModel)?;
    let contents = MappingContents::sizing(non_media);
    let body = anthropic(request, &contents, true)?;
    serialize_and_measure(&body, &contents)
}

/// Dispatches to the exact per-`ApiFormat` wire-encoded body size calculator.
pub fn estimate_encoded_request_bytes(
    request: &CanonicalModelRequest,
    non_media: &ResolvedContents,
) -> Result<u64, MappingError> {
    match request.route.api_format {
        ApiFormat::TypeSafeSystemOne | ApiFormat::OpenRouterDecisions => {
            Err(MappingError::InvalidCanonicalRequest)
        }
        ApiFormat::OpenAiChatCompletions => encoded_body_bytes_openai_chat(request, non_media),
        ApiFormat::OpenAiResponses => encoded_body_bytes_openai_responses(request, non_media),
        ApiFormat::AnthropicMessages => encoded_body_bytes_anthropic(request, non_media),
        ApiFormat::GoogleGenerateContent => encoded_body_bytes_google_generate(request, non_media),
        ApiFormat::GoogleInteractions => encoded_body_bytes_google_interactions(request, non_media),
        ApiFormat::BedrockConverse => encoded_body_bytes_bedrock_converse(request, non_media),
        ApiFormat::BedrockInvokeModel => encoded_body_bytes_bedrock_invoke(request, non_media),
    }
}

/// Exact wire JSON wrapper bytes for one inline image part (excluding base64
/// payload, including 1 byte for the JSON array element comma separator),
/// derived directly from the single mapper wrapper constructor.
pub fn encoded_image_part_overhead(
    format: ApiFormat,
    media_type: &str,
) -> Result<u64, MappingError> {
    let part = match format {
        ApiFormat::TypeSafeSystemOne | ApiFormat::OpenRouterDecisions => {
            return Err(MappingError::UnsupportedInputModality);
        }
        ApiFormat::OpenAiChatCompletions => {
            openai_chat_image_part(format!("data:{media_type};base64,"))
        }
        ApiFormat::OpenAiResponses => {
            openai_responses_image_part(format!("data:{media_type};base64,"))
        }
        ApiFormat::AnthropicMessages | ApiFormat::BedrockInvokeModel => {
            anthropic_image_part(media_type.to_owned(), String::new())
        }
        ApiFormat::GoogleGenerateContent => google_generate_image_part(media_type, String::new()),
        ApiFormat::GoogleInteractions => google_interactions_image_part(media_type, String::new()),
        ApiFormat::BedrockConverse => {
            bedrock_converse_image_part(bedrock_image_format(media_type)?, String::new())
        }
    };
    let serialized = NativeWireBody::serialize(&part).map_err(|_| MappingError::JsonEncoding)?;
    let wrapper =
        u64::try_from(serialized.as_bytes().len()).map_err(|_| MappingError::JsonEncoding)?;
    Ok(wrapper.saturating_add(1))
}

/// Exact wire-encoded bytes for one inline image of `raw_bytes` in `format`.
pub fn encoded_image_part_bytes(
    format: ApiFormat,
    media_type: &str,
    raw_bytes: u64,
) -> Result<u64, MappingError> {
    Ok(encoded_image_part_overhead(format, media_type)?
        .saturating_add(base64_encoded_len(raw_bytes)))
}

fn route_has_capability(route: &ModelRoute, capability: &str) -> bool {
    route
        .capabilities
        .iter()
        .any(|item| item.as_str() == capability)
}

/// Exact wire-encoded byte contribution of one inline binary content part
/// (`Image`, `File`, `Audio`, or `Video`) for `route`, derived directly from
/// the protocol mapper's part constructor (including base64 expansion and 1
/// byte for the JSON array element comma separator).
///
/// For `AnthropicMessages` / `BedrockInvokeModel` `text/plain` documents, whose
/// JSON escaping depends on UTF-8 content, returns a conservative upper bound
/// (`base64_encoded_len(byte_length)` + wrapper); callers confirm exact wire
/// size via [`EncodedRequestSizer::encoded_body_bytes`].
pub fn encoded_binary_part_bytes(
    route: &ModelRoute,
    part: &CanonicalContentPart,
) -> Result<u64, MappingError> {
    if let CanonicalContentPart::Image(reference) = part {
        return encoded_image_part_bytes(
            route.api_format,
            reference.media_type.as_str(),
            reference.byte_length,
        );
    }
    if let CanonicalContentPart::Text(text) = part {
        let serialized = NativeWireBody::serialize(&json!({ "text": text.as_str() }))
            .map_err(|_| MappingError::JsonEncoding)?;
        return Ok((serialized.as_bytes().len() as u64).saturating_add(1));
    }
    let empty = ResolvedContents::default();
    let contents = MappingContents::sizing(&empty);
    let value = match (route.api_format, part) {
        (ApiFormat::TypeSafeSystemOne | ApiFormat::OpenRouterDecisions, _) => {
            return Err(MappingError::UnsupportedInputModality);
        }
        (ApiFormat::OpenAiChatCompletions, CanonicalContentPart::File(reference)) => json!({
            "type": "file",
            "file": openai_file_payload(reference, &contents)?,
        }),
        (ApiFormat::OpenAiChatCompletions, CanonicalContentPart::Audio(reference)) => {
            if !route_has_capability(route, "multimodal_wire.openai_chat_qwen")
                && !route_has_capability(route, "multimodal_wire.openai_chat_volcano")
            {
                return Err(MappingError::UnsupportedInputModality);
            }
            contents.add_base64_len(reference.byte_length);
            json!({
                "type": "input_audio",
                "input_audio": {
                    "data": format!("data:{};base64,", reference.media_type.as_str()),
                    "format": media_format(reference.media_type.as_str())?,
                }
            })
        }
        (ApiFormat::OpenAiChatCompletions, CanonicalContentPart::Video(reference)) => {
            if !route_has_capability(route, "multimodal_wire.openai_chat_qwen")
                && !route_has_capability(route, "multimodal_wire.openai_chat_volcano")
            {
                return Err(MappingError::UnsupportedInputModality);
            }
            contents.add_base64_len(reference.byte_length);
            json!({
                "type": "video_url",
                "video_url": {"url": format!("data:{};base64,", reference.media_type.as_str())},
            })
        }
        (ApiFormat::OpenAiResponses, CanonicalContentPart::File(reference)) => {
            let mut payload = openai_file_payload(reference, &contents)?;
            payload["type"] = Value::String("input_file".into());
            payload
        }
        (ApiFormat::OpenAiResponses, CanonicalContentPart::Audio(reference)) => {
            if !route_has_capability(route, "multimodal_wire.openai_responses_qwen") {
                return Err(MappingError::UnsupportedInputModality);
            }
            openai_responses_audio(reference, &contents)?
        }
        (ApiFormat::OpenAiResponses, CanonicalContentPart::Video(reference)) => {
            if !route_has_capability(route, "multimodal_wire.openai_responses_qwen") {
                return Err(MappingError::UnsupportedInputModality);
            }
            contents.add_base64_len(reference.byte_length);
            json!({
                "type": "input_video",
                "video_url": format!("data:{};base64,", reference.media_type.as_str()),
            })
        }
        (
            ApiFormat::AnthropicMessages | ApiFormat::BedrockInvokeModel,
            CanonicalContentPart::File(reference),
        ) if reference.media_type.as_str() == "text/plain" => {
            // Plain-text documents are JSON-escaped on Anthropic; bound with
            // `base64_encoded_len` (which exceeds typical UTF-8 escaping) and
            // confirm exact body bytes after selection.
            contents.add_base64_len(reference.byte_length);
            json!({"type": "document", "source": {
                "type": "text",
                "media_type": "text/plain",
                "data": "",
            }})
        }
        (ApiFormat::AnthropicMessages | ApiFormat::BedrockInvokeModel, part) => {
            anthropic_part(part, &contents)?
        }
        (ApiFormat::GoogleGenerateContent, part) => google_part(part, &contents)?,
        (ApiFormat::GoogleInteractions, part) => interactions_part(part, &contents)?,
        (ApiFormat::BedrockConverse, part) => bedrock_part(part, &contents)?,
        (_, CanonicalContentPart::Image(_) | CanonicalContentPart::Text(_)) => unreachable!(),
    };
    let serialized = NativeWireBody::serialize(&value).map_err(|_| MappingError::JsonEncoding)?;
    let wrapper =
        u64::try_from(serialized.as_bytes().len()).map_err(|_| MappingError::JsonEncoding)?;
    Ok(wrapper
        .saturating_add(contents.extra_bytes())
        .saturating_add(1))
}

/// Runtime port adapter exposing exact wire-encoded sizing to the context
/// planner without creating a `runtime -> integration` crate edge.
pub struct ProviderEncodedRequestSizer {
    content: Arc<dyn ContentResolver>,
}

impl ProviderEncodedRequestSizer {
    #[must_use]
    pub fn new(content: Arc<dyn ContentResolver>) -> Self {
        Self { content }
    }
}

#[derive(Default)]
struct PlanResolvedCache {
    tenant_id: Option<musteragent_identity::TenantId>,
    resolved: ResolvedContents,
}

/// Plan-scoped [`EncodedRequestSizer`] session that resolves each non-media
/// sizing ref at most once per plan and reuses the cached content across
/// repeated base, preview, post-rewrite, and recovery measurements.
struct PlanScopedProviderEncodedRequestSizer {
    content: Arc<dyn ContentResolver>,
    cache: std::sync::Mutex<PlanResolvedCache>,
}

impl PlanScopedProviderEncodedRequestSizer {
    fn new(content: Arc<dyn ContentResolver>) -> Self {
        Self {
            content,
            cache: std::sync::Mutex::new(PlanResolvedCache::default()),
        }
    }
}

fn map_part_sizing_error(error: MappingError) -> EncodedRequestSizeError {
    match error {
        MappingError::UnsupportedMedia | MappingError::UnsupportedInputModality => {
            EncodedRequestSizeError::UnsupportedMedia
        }
        _ => EncodedRequestSizeError::InvalidRequest,
    }
}

impl EncodedRequestSizer for PlanScopedProviderEncodedRequestSizer {
    fn encoded_part_bytes(
        &self,
        route: &ModelRoute,
        part: &CanonicalContentPart,
    ) -> Result<u64, EncodedRequestSizeError> {
        encoded_binary_part_bytes(route, part).map_err(map_part_sizing_error)
    }

    fn new_plan_session(&self) -> Box<dyn EncodedRequestSizer> {
        Box::new(Self::new(self.content.clone()))
    }

    fn encoded_body_bytes<'a>(
        &'a self,
        request: &'a CanonicalModelRequest,
    ) -> ApplicationFuture<'a, Result<u64, EncodedRequestSizeError>> {
        Box::pin(async move {
            let tenant_id = request.invocation.run_context.tenant_id;
            let refs = collect_non_media_sizing_refs(request);
            let missing = {
                let mut guard = self
                    .cache
                    .lock()
                    .map_err(|_| EncodedRequestSizeError::InvalidRequest)?;
                if let Some(existing_tenant) = guard.tenant_id {
                    if existing_tenant != tenant_id {
                        return Err(EncodedRequestSizeError::InvalidRequest);
                    }
                } else {
                    guard.tenant_id = Some(tenant_id);
                }
                refs.into_iter()
                    .filter(|reference| !guard.resolved.contains(reference))
                    .collect::<Vec<_>>()
            };
            let fetched = if missing.is_empty() {
                Vec::new()
            } else {
                let ref_slices: Vec<&ContentRef> = missing.iter().collect();
                let resolved = self
                    .content
                    .resolve_batch(tenant_id, &ref_slices)
                    .await
                    .map_err(|error| {
                        tracing::warn!(
                            invocation_id = %request.invocation.invocation_id,
                            error = ?error,
                            "PlanScopedProviderEncodedRequestSizer failed to resolve non-media content"
                        );
                        match error {
                            ContentResolverError::Unavailable => {
                                EncodedRequestSizeError::ContentUnavailable
                            }
                            _ => EncodedRequestSizeError::InvalidRequest,
                        }
                    })?;
                if resolved.len() != missing.len() {
                    return Err(EncodedRequestSizeError::InvalidRequest);
                }
                missing.into_iter().zip(resolved).collect::<Vec<_>>()
            };
            let mut guard = self
                .cache
                .lock()
                .map_err(|_| EncodedRequestSizeError::InvalidRequest)?;
            for (reference, content) in fetched {
                if !guard.resolved.contains(&reference) {
                    guard
                        .resolved
                        .insert(&reference, content)
                        .map_err(|error| {
                            tracing::warn!(
                                invocation_id = %request.invocation.invocation_id,
                                error = ?error,
                                "PlanScopedProviderEncodedRequestSizer rejected resolved content"
                            );
                            EncodedRequestSizeError::InvalidRequest
                        })?;
                }
            }
            estimate_encoded_request_bytes(request, &guard.resolved).map_err(|error| {
                tracing::warn!(
                    invocation_id = %request.invocation.invocation_id,
                    api_format = request.route.api_format.as_str(),
                    error = ?error,
                    "PlanScopedProviderEncodedRequestSizer failed to size canonical request"
                );
                EncodedRequestSizeError::InvalidRequest
            })
        })
    }
}

impl EncodedRequestSizer for ProviderEncodedRequestSizer {
    fn encoded_part_bytes(
        &self,
        route: &ModelRoute,
        part: &CanonicalContentPart,
    ) -> Result<u64, EncodedRequestSizeError> {
        encoded_binary_part_bytes(route, part).map_err(map_part_sizing_error)
    }

    fn new_plan_session(&self) -> Box<dyn EncodedRequestSizer> {
        Box::new(PlanScopedProviderEncodedRequestSizer::new(
            self.content.clone(),
        ))
    }

    fn encoded_body_bytes<'a>(
        &'a self,
        request: &'a CanonicalModelRequest,
    ) -> ApplicationFuture<'a, Result<u64, EncodedRequestSizeError>> {
        Box::pin(async move {
            let refs = collect_non_media_sizing_refs(request);
            let mut non_media = ResolvedContents::default();
            if !refs.is_empty() {
                let ref_slices: Vec<&ContentRef> = refs.iter().collect();
                let resolved = self
                    .content
                    .resolve_batch(request.invocation.run_context.tenant_id, &ref_slices)
                    .await
                    .map_err(|error| {
                        tracing::warn!(
                            invocation_id = %request.invocation.invocation_id,
                            error = ?error,
                            "ProviderEncodedRequestSizer failed to resolve non-media content"
                        );
                        match error {
                            ContentResolverError::Unavailable => {
                                EncodedRequestSizeError::ContentUnavailable
                            }
                            _ => EncodedRequestSizeError::InvalidRequest,
                        }
                    })?;
                if resolved.len() != refs.len() {
                    return Err(EncodedRequestSizeError::InvalidRequest);
                }
                for (reference, content) in refs.iter().zip(resolved) {
                    non_media.insert(reference, content).map_err(|error| {
                        tracing::warn!(
                            invocation_id = %request.invocation.invocation_id,
                            error = ?error,
                            "ProviderEncodedRequestSizer rejected resolved content"
                        );
                        EncodedRequestSizeError::InvalidRequest
                    })?;
                }
            }
            estimate_encoded_request_bytes(request, &non_media).map_err(|error| {
                tracing::warn!(
                    invocation_id = %request.invocation.invocation_id,
                    api_format = request.route.api_format.as_str(),
                    error = ?error,
                    "ProviderEncodedRequestSizer failed to size canonical request"
                );
                EncodedRequestSizeError::InvalidRequest
            })
        })
    }
}

#[cfg(test)]
#[path = "sizing_tests.rs"]
mod tests;
