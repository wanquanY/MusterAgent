//! Signed route capability mapping onto Anthropic `anthropic-beta` headers.
//!
//! Beta headers are strictly opt-in via signed route capabilities, never sent
//! by default. New beta tokens merge with any existing comma-separated values
//! without replacing them.

use musteragent_model::{ApiFormat, ModelRoute};
use musteragent_runtime_model::ProviderError;
use reqwest::header::{HeaderMap, HeaderValue};

use super::protocol_error;

/// Signed route capability enabling Anthropic `input_transformations` reporting.
pub const REASONING_BINDING_REPORT_CAPABILITY: &str = "reasoning.binding_report";

/// Anthropic beta token that enables `input_transformations` on responses.
pub const ANTHROPIC_THINKING_BINDING_CONTROLS_BETA: &str = "thinking-binding-controls-2026-08-01";

const ANTHROPIC_BETA_HEADER: &str = "anthropic-beta";

/// Applies capability-gated `anthropic-beta` tokens to `headers`.
///
/// Only `ApiFormat::AnthropicMessages` carries Anthropic beta tokens via the
/// HTTP `anthropic-beta` header. On every other format (including
/// `BedrockInvokeModel`, where Anthropic betas belong in the JSON body and
/// support for `thinking-binding-controls-2026-08-01` is unverified), the
/// capability is a no-op with a structured warning so misconfigured routes
/// remain visible without failing the request. Without the capability,
/// `headers` is left completely untouched.
pub fn apply_anthropic_beta_capabilities(
    headers: &mut HeaderMap,
    route: &ModelRoute,
) -> Result<(), ProviderError> {
    let has_binding_report = route
        .capabilities
        .iter()
        .any(|capability| capability.as_str() == REASONING_BINDING_REPORT_CAPABILITY);
    if !has_binding_report {
        return Ok(());
    }
    if route.api_format == ApiFormat::AnthropicMessages {
        append_anthropic_beta_header(headers, ANTHROPIC_THINKING_BINDING_CONTROLS_BETA)?;
    } else {
        tracing::warn!(
            stage = "request_headers",
            capability = REASONING_BINDING_REPORT_CAPABILITY,
            api_format = route.api_format.as_str(),
            "Ignoring reasoning.binding_report capability on route format without an Anthropic beta header channel"
        );
    }
    Ok(())
}

/// Appends `beta` to the `anthropic-beta` header, preserving any existing
/// comma-separated tokens in order and deduplicating exact matches.
pub fn append_anthropic_beta_header(
    headers: &mut HeaderMap,
    beta: &str,
) -> Result<(), ProviderError> {
    let mut tokens: Vec<String> = Vec::new();
    for existing in headers.get_all(ANTHROPIC_BETA_HEADER) {
        let Ok(raw) = existing.to_str() else {
            return Err(protocol_error());
        };
        for token in raw.split(',').map(str::trim).filter(|t| !t.is_empty()) {
            if !tokens.iter().any(|seen| seen == token) {
                tokens.push(token.to_owned());
            }
        }
    }
    if !tokens.iter().any(|seen| seen == beta) {
        tokens.push(beta.to_owned());
    }
    let merged = tokens.join(",");
    let value = HeaderValue::from_str(&merged).map_err(|_| protocol_error())?;
    headers.insert(ANTHROPIC_BETA_HEADER, value);
    Ok(())
}
