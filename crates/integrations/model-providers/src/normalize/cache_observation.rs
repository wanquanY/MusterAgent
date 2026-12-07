//! Observation-only per-format and per-dialect cache usage decoders.
//!
//! Strictly separate from billing [`musteragent_runtime_model::ModelUsage`]
//! decoders in `normalize/support.rs`. Missing or untrusted counters are always
//! `None`, never `0`, and malformed optional fields never fail normalization.

use std::collections::BTreeSet;

use musteragent_identity::DottedKey;
use musteragent_model::ApiFormat;
use musteragent_runtime_model::{CacheObservation, UsageDecoderKey};
use serde_json::{Map, Value};

/// Signed route capability prefix for explicit usage-decoder selection.
const USAGE_DECODER_CAPABILITY_PREFIX: &str = "usage_decoder.";

/// Resolved usage-decoder configuration before observing wire payloads.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub(super) struct UsageDecoderSelection {
    pub(super) key: UsageDecoderKey,
    /// `true` when the dialect was explicitly pinned by a signed capability
    /// (preventing wire-field fallback inference on `OpenAiChatCompletions`).
    pub(super) explicit_dialect: bool,
}

impl UsageDecoderSelection {
    /// Resolves the decoder for `format` and signed `capabilities`.
    ///
    /// Precedence:
    /// 1. Explicit `usage_decoder.<dialect>` capability (authoritative; required
    ///    for Ark Messages write suppression and Ark Batch).
    /// 2. Existing signed dialect capabilities (`multimodal_wire.openai_chat_qwen`,
    ///    `reasoning_style.kimi`).
    /// 3. Exact `ApiFormat` default (on `OpenAiChatCompletions`, disjoint wire
    ///    fields may still infer DeepSeek/Qwen/Kimi with `inferred = true`).
    pub(super) fn resolve(format: ApiFormat, capabilities: &BTreeSet<DottedKey>) -> Self {
        if let Some(key) = capabilities
            .iter()
            .filter_map(|cap| cap.as_str().strip_prefix(USAGE_DECODER_CAPABILITY_PREFIX))
            .find_map(parse_usage_decoder_capability)
        {
            return Self {
                key,
                explicit_dialect: true,
            };
        }

        if format == ApiFormat::OpenAiChatCompletions {
            if capabilities
                .iter()
                .any(|cap| cap.as_str() == "multimodal_wire.openai_chat_qwen")
            {
                return Self {
                    key: UsageDecoderKey::QwenChat,
                    explicit_dialect: true,
                };
            }
            if capabilities
                .iter()
                .any(|cap| cap.as_str() == "reasoning_style.kimi")
            {
                return Self {
                    key: UsageDecoderKey::KimiChat,
                    explicit_dialect: true,
                };
            }
        }

        Self {
            key: default_decoder_for_format(format),
            explicit_dialect: false,
        }
    }

    pub(super) const fn default_for_format(format: ApiFormat) -> Self {
        Self {
            key: default_decoder_for_format(format),
            explicit_dialect: false,
        }
    }
}

const fn default_decoder_for_format(format: ApiFormat) -> UsageDecoderKey {
    match format {
        ApiFormat::AnthropicMessages => UsageDecoderKey::AnthropicMessages,
        ApiFormat::BedrockInvokeModel => UsageDecoderKey::BedrockInvokeModel,
        ApiFormat::BedrockConverse => UsageDecoderKey::BedrockConverse,
        ApiFormat::OpenAiResponses => UsageDecoderKey::OpenAiResponses,
        ApiFormat::OpenAiChatCompletions
        | ApiFormat::TypeSafeSystemOne
        | ApiFormat::OpenRouterDecisions => UsageDecoderKey::OpenAiChat,
        ApiFormat::GoogleGenerateContent => UsageDecoderKey::GoogleGenerateContent,
        ApiFormat::GoogleInteractions => UsageDecoderKey::GoogleInteractions,
    }
}

fn parse_usage_decoder_capability(suffix: &str) -> Option<UsageDecoderKey> {
    match suffix {
        "anthropic_messages" => Some(UsageDecoderKey::AnthropicMessages),
        "bedrock_invoke_model" => Some(UsageDecoderKey::BedrockInvokeModel),
        "bedrock_converse" => Some(UsageDecoderKey::BedrockConverse),
        "openai_responses" => Some(UsageDecoderKey::OpenAiResponses),
        "openai_chat" => Some(UsageDecoderKey::OpenAiChat),
        "google_generate_content" => Some(UsageDecoderKey::GoogleGenerateContent),
        "google_interactions" => Some(UsageDecoderKey::GoogleInteractions),
        "deepseek_chat" => Some(UsageDecoderKey::DeepSeekChat),
        "qwen_chat" => Some(UsageDecoderKey::QwenChat),
        "kimi_chat" => Some(UsageDecoderKey::KimiChat),
        "glm_chat" => Some(UsageDecoderKey::GlmChat),
        "minimax_chat" => Some(UsageDecoderKey::MiniMaxChat),
        "ark_messages" => Some(UsageDecoderKey::ArkMessages),
        "ark_batch" => Some(UsageDecoderKey::ArkBatch),
        _ => None,
    }
}

/// Accumulates Anthropic `message_start` + `message_delta` usage frames without
/// losing earlier input counters when `message_delta` omits them.
#[derive(Debug, Default, Copy, Clone, Eq, PartialEq)]
pub(super) struct AnthropicCacheAccumulator {
    uncached_input: Option<u64>,
    cache_read: Option<u64>,
    cache_write: Option<u64>,
    observed: bool,
}

impl AnthropicCacheAccumulator {
    pub(super) fn observe(
        &mut self,
        value: &Value,
        selection: UsageDecoderSelection,
    ) -> Option<CacheObservation> {
        let usage = value.as_object()?;
        let is_ark_messages = selection.key == UsageDecoderKey::ArkMessages;
        if let Some(input) = opt_u64(usage, "input_tokens") {
            self.uncached_input = Some(input);
            self.observed = true;
        }
        if let Some(read) = opt_u64(usage, "cache_read_input_tokens") {
            self.cache_read = Some(read);
            self.observed = true;
        }
        if !is_ark_messages && let Some(write) = opt_u64(usage, "cache_creation_input_tokens") {
            self.cache_write = Some(write);
            self.observed = true;
        }
        if !self.observed {
            return None;
        }
        let cache_write = if is_ark_messages {
            None
        } else {
            self.cache_write
        };
        let input_total = self
            .uncached_input
            .unwrap_or(0)
            .saturating_add(self.cache_read.unwrap_or(0))
            .saturating_add(cache_write.unwrap_or(0));
        Some(CacheObservation {
            input_total,
            cache_read: self.cache_read,
            cache_write,
            reported_by: selection.key,
            inferred: false,
        })
    }
}

/// Decodes `OpenAiChatCompletions` and OpenAI-compatible dialects.
pub(super) fn decode_openai_chat(
    value: &Value,
    selection: UsageDecoderSelection,
) -> Option<CacheObservation> {
    let usage = value.as_object()?;
    let input_total = opt_u64(usage, "prompt_tokens")?;

    let (key, inferred) = if selection.explicit_dialect {
        (selection.key, false)
    } else if opt_u64(usage, "prompt_cache_hit_tokens").is_some() {
        (UsageDecoderKey::DeepSeekChat, true)
    } else if opt_u64(usage, "cache_creation_input_tokens").is_some()
        || nested_u64(
            usage,
            "prompt_tokens_details",
            "cache_creation_input_tokens",
        )
        .is_some()
    {
        (UsageDecoderKey::QwenChat, true)
    } else if opt_u64(usage, "cache_write_tokens").is_some()
        || nested_u64(usage, "prompt_tokens_details", "cache_write_tokens").is_some()
    {
        (UsageDecoderKey::KimiChat, true)
    } else {
        (selection.key, false)
    };

    let details_cached = nested_u64(usage, "prompt_tokens_details", "cached_tokens");
    let (cache_read, cache_write) = match key {
        UsageDecoderKey::DeepSeekChat => (
            opt_u64(usage, "prompt_cache_hit_tokens").or(details_cached),
            None,
        ),
        UsageDecoderKey::QwenChat => {
            let write = opt_u64(usage, "cache_creation_input_tokens")
                .or_else(|| opt_u64(usage, "cache_write_tokens"))
                .or_else(|| {
                    nested_u64(
                        usage,
                        "prompt_tokens_details",
                        "cache_creation_input_tokens",
                    )
                })
                .or_else(|| nested_u64(usage, "prompt_tokens_details", "cache_write_tokens"));
            (details_cached, write)
        }
        UsageDecoderKey::KimiChat => {
            let write = opt_u64(usage, "cache_write_tokens")
                .or_else(|| nested_u64(usage, "prompt_tokens_details", "cache_write_tokens"));
            (details_cached, write)
        }
        UsageDecoderKey::ArkBatch => (None, None),
        UsageDecoderKey::OpenAiChat
        | UsageDecoderKey::GlmChat
        | UsageDecoderKey::MiniMaxChat
        | UsageDecoderKey::AnthropicMessages
        | UsageDecoderKey::BedrockInvokeModel
        | UsageDecoderKey::BedrockConverse
        | UsageDecoderKey::OpenAiResponses
        | UsageDecoderKey::GoogleGenerateContent
        | UsageDecoderKey::GoogleInteractions
        | UsageDecoderKey::ArkMessages => (details_cached, None),
    };

    Some(CacheObservation {
        input_total,
        cache_read,
        cache_write,
        reported_by: key,
        inferred,
    })
}

/// Decodes `OpenAiResponses` usage (`input_tokens` already includes cached tokens).
pub(super) fn decode_openai_responses(
    value: &Value,
    selection: UsageDecoderSelection,
) -> Option<CacheObservation> {
    let usage = value.as_object()?;
    let input_total = opt_u64(usage, "input_tokens")?;
    if selection.key == UsageDecoderKey::ArkBatch {
        return Some(CacheObservation {
            input_total,
            cache_read: None,
            cache_write: None,
            reported_by: UsageDecoderKey::ArkBatch,
            inferred: false,
        });
    }
    let cache_read = nested_u64(usage, "input_tokens_details", "cached_tokens");
    let cache_write = opt_u64(usage, "cache_write_tokens")
        .or_else(|| nested_u64(usage, "input_tokens_details", "cache_write_tokens"));
    Some(CacheObservation {
        input_total,
        cache_read,
        cache_write,
        reported_by: selection.key,
        inferred: false,
    })
}

/// Decodes `BedrockConverse` usage:
/// `input_total = inputTokens + cacheReadInputTokens + cacheWriteInputTokens`.
pub(super) fn decode_bedrock_converse(
    value: &Value,
    selection: UsageDecoderSelection,
) -> Option<CacheObservation> {
    let usage = value.as_object()?;
    let uncached = opt_u64_any(usage, &["inputTokens", "input_tokens"]);
    let cache_read = opt_u64_any(usage, &["cacheReadInputTokens", "cache_read_input_tokens"]);
    let cache_write = opt_u64_any(
        usage,
        &["cacheWriteInputTokens", "cache_write_input_tokens"],
    );
    if uncached.is_none() && cache_read.is_none() && cache_write.is_none() {
        return None;
    }
    let input_total = uncached
        .unwrap_or(0)
        .saturating_add(cache_read.unwrap_or(0))
        .saturating_add(cache_write.unwrap_or(0));
    Some(CacheObservation {
        input_total,
        cache_read,
        cache_write,
        reported_by: selection.key,
        inferred: false,
    })
}

/// Decodes `GoogleGenerateContent` `usageMetadata`.
pub(super) fn decode_google_generate(
    value: &Value,
    selection: UsageDecoderSelection,
) -> Option<CacheObservation> {
    let usage = value.as_object()?;
    let input_total = opt_u64(usage, "promptTokenCount")?;
    let cache_read = opt_u64(usage, "cachedContentTokenCount");
    Some(CacheObservation {
        input_total,
        cache_read,
        cache_write: None,
        reported_by: selection.key,
        inferred: false,
    })
}

/// Decodes `GoogleInteractions` usage.
pub(super) fn decode_google_interactions(
    value: &Value,
    selection: UsageDecoderSelection,
) -> Option<CacheObservation> {
    let usage = value.as_object()?;
    let input_total = opt_u64_any(
        usage,
        &[
            "total_input_tokens",
            "input_tokens",
            "prompt_tokens",
            "prompt_token_count",
        ],
    )?;
    let cache_read = opt_u64_any(
        usage,
        &[
            "total_cached_tokens",
            "cached_tokens",
            "cached_input_tokens",
            "cached_content_token_count",
        ],
    );
    Some(CacheObservation {
        input_total,
        cache_read,
        cache_write: None,
        reported_by: selection.key,
        inferred: false,
    })
}

/// Sums two multi-hop [`CacheObservation`]s while preserving `None` semantics
/// (`None + None == None`, `Some(a) + None == Some(a)`).
pub(super) fn sum_cache_observations(
    left: Option<CacheObservation>,
    right: CacheObservation,
) -> CacheObservation {
    match left {
        None => right,
        Some(left) => CacheObservation {
            input_total: left.input_total.saturating_add(right.input_total),
            cache_read: sum_opt_u64(left.cache_read, right.cache_read),
            cache_write: sum_opt_u64(left.cache_write, right.cache_write),
            reported_by: right.reported_by,
            inferred: left.inferred || right.inferred,
        },
    }
}

fn sum_opt_u64(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(a), Some(b)) => Some(a.saturating_add(b)),
        (Some(a), None) | (None, Some(a)) => Some(a),
        (None, None) => None,
    }
}

fn opt_u64(object: &Map<String, Value>, field: &str) -> Option<u64> {
    object.get(field).and_then(Value::as_u64)
}

fn opt_u64_any(object: &Map<String, Value>, fields: &[&str]) -> Option<u64> {
    fields
        .iter()
        .find_map(|field| object.get(*field).and_then(Value::as_u64))
}

fn nested_u64(object: &Map<String, Value>, parent: &str, field: &str) -> Option<u64> {
    object
        .get(parent)
        .and_then(Value::as_object)
        .and_then(|details| opt_u64(details, field))
}
