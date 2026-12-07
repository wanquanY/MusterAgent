//! Unit and wire fixture tests for CA-M0'-obs-1: observation-only per-dialect
//! cache decoders and `ModelUsage` billing invariance.

use std::collections::BTreeSet;

use musteragent_identity::{DottedKey, VersionedKey};
use musteragent_model::ApiFormat;
use musteragent_model_providers::ProviderNormalizer;
use musteragent_runtime_model::{
    CacheObservation, ModelRouteRef, ModelStreamEvent, ModelUsage, UsageDecoderKey,
};
use serde_json::json;

fn cap(name: &str) -> DottedKey {
    DottedKey::new(name).expect("valid capability key")
}

fn caps(names: &[&str]) -> BTreeSet<DottedKey> {
    names.iter().map(|name| cap(name)).collect()
}

fn route_ref() -> ModelRouteRef {
    ModelRouteRef::from_key(VersionedKey::new("registry.chat.obs-test@1").expect("route ref"))
}

fn normalizer(format: ApiFormat, capabilities: &[&str]) -> ProviderNormalizer {
    ProviderNormalizer::new(format, route_ref(), "fixture-model", "fixture-invocation")
        .expect("normalizer")
        .with_route_capabilities(&caps(capabilities))
}

fn collect_usage(events: &[ModelStreamEvent]) -> Vec<ModelUsage> {
    events
        .iter()
        .filter_map(|event| match event {
            ModelStreamEvent::Usage(usage) => Some(*usage),
            _ => None,
        })
        .collect()
}

#[test]
fn anthropic_streaming_merges_usage_and_distinguishes_zero_from_absent() {
    let mut n = normalizer(ApiFormat::AnthropicMessages, &[]);
    let mut events = n
        .observe(
            Some("message_start"),
            json!({
                "type": "message_start",
                "message": {
                    "id": "msg_01",
                    "model": "claude-sonnet-5-5",
                    "usage": {
                        "input_tokens": 120,
                        "cache_read_input_tokens": 4000,
                        "cache_creation_input_tokens": 800,
                        "output_tokens": 1
                    }
                }
            }),
        )
        .expect("message_start");
    // message_delta omits input counters; earlier input_total/cache_read/cache_write must survive.
    events.extend(
        n.observe(
            Some("message_delta"),
            json!({
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn"},
                "usage": {"output_tokens": 42}
            }),
        )
        .expect("message_delta"),
    );
    events.extend(
        n.observe(Some("message_stop"), json!({"type": "message_stop"}))
            .expect("message_stop"),
    );
    assert_eq!(
        n.cache_observation(),
        Some(CacheObservation {
            input_total: 4920,
            cache_read: Some(4000),
            cache_write: Some(800),
            reported_by: UsageDecoderKey::AnthropicMessages,
            inferred: false,
        })
    );
    let billing = collect_usage(&events).last().copied().expect("usage");
    assert_eq!(billing.input_tokens_uncached, 120);
    assert_eq!(billing.provider_cache_read_tokens, 4000);
    assert_eq!(billing.provider_cache_write_tokens, 800);

    // Explicit 0 vs absent fields.
    let mut zero = normalizer(ApiFormat::AnthropicMessages, &[]);
    zero.observe(
        Some("message_start"),
        json!({
            "type": "message_start",
            "message": {
                "id": "msg_zero",
                "model": "claude-sonnet-5-5",
                "usage": {
                    "input_tokens": 300,
                    "cache_read_input_tokens": 0,
                    "cache_creation_input_tokens": 0,
                    "output_tokens": 1
                }
            }
        }),
    )
    .expect("zero");
    assert_eq!(
        zero.cache_observation(),
        Some(CacheObservation {
            input_total: 300,
            cache_read: Some(0),
            cache_write: Some(0),
            reported_by: UsageDecoderKey::AnthropicMessages,
            inferred: false,
        })
    );

    let mut absent = normalizer(ApiFormat::AnthropicMessages, &[]);
    absent
        .observe(
            Some("message_start"),
            json!({
                "type": "message_start",
                "message": {
                    "id": "msg_absent",
                    "model": "claude-sonnet-5-5",
                    "usage": {"input_tokens": 300, "output_tokens": 1}
                }
            }),
        )
        .expect("absent");
    assert_eq!(
        absent.cache_observation(),
        Some(CacheObservation {
            input_total: 300,
            cache_read: None,
            cache_write: None,
            reported_by: UsageDecoderKey::AnthropicMessages,
            inferred: false,
        })
    );
}

#[test]
fn ark_messages_suppresses_cache_write_only_with_signed_capability() {
    let payload = json!({
        "type": "message_start",
        "message": {
            "id": "msg_ark",
            "model": "doubao-seed-2.0",
            "usage": {
                "input_tokens": 250,
                "cache_read_input_tokens": 1500,
                "cache_creation_input_tokens": 0,
                "output_tokens": 1
            }
        }
    });

    let mut ark = normalizer(
        ApiFormat::AnthropicMessages,
        &["usage_decoder.ark_messages"],
    );
    ark.observe(Some("message_start"), payload.clone())
        .expect("ark");
    assert_eq!(
        ark.cache_observation(),
        Some(CacheObservation {
            input_total: 1750,
            cache_read: Some(1500),
            cache_write: None,
            reported_by: UsageDecoderKey::ArkMessages,
            inferred: false,
        })
    );

    // Without the signed capability, AnthropicMessages keeps Some(0) (no host/zero sniffing).
    let mut plain = normalizer(ApiFormat::AnthropicMessages, &[]);
    plain
        .observe(Some("message_start"), payload)
        .expect("plain");
    assert_eq!(
        plain.cache_observation(),
        Some(CacheObservation {
            input_total: 1750,
            cache_read: Some(1500),
            cache_write: Some(0),
            reported_by: UsageDecoderKey::AnthropicMessages,
            inferred: false,
        })
    );
}

#[test]
fn bedrock_invoke_and_converse_decoders_follow_design_without_changing_billing() {
    let mut invoke = normalizer(ApiFormat::BedrockInvokeModel, &[]);
    invoke
        .observe(
            Some("message_start"),
            json!({
                "type": "message_start",
                "message": {
                    "id": "msg_br_invoke",
                    "model": "anthropic.claude-sonnet-5",
                    "usage": {
                        "input_tokens": 50,
                        "cache_read_input_tokens": 1000,
                        "cache_creation_input_tokens": 200,
                        "output_tokens": 1
                    }
                }
            }),
        )
        .expect("bedrock invoke");
    assert_eq!(
        invoke.cache_observation(),
        Some(CacheObservation {
            input_total: 1250,
            cache_read: Some(1000),
            cache_write: Some(200),
            reported_by: UsageDecoderKey::BedrockInvokeModel,
            inferred: false,
        })
    );

    // Bedrock Converse: CacheObservation uses additive input_total per §3.7 while
    // ModelUsage preserves existing bedrock_usage semantics unchanged.
    let mut converse = normalizer(ApiFormat::BedrockConverse, &[]);
    converse
        .observe(Some("messageStart"), json!({"role": "assistant"}))
        .expect("start");
    let events = converse
        .observe(
            Some("metadata"),
            json!({
                "usage": {
                    "inputTokens": 400,
                    "outputTokens": 30,
                    "cacheReadInputTokens": 300,
                    "cacheWriteInputTokens": 200,
                    "totalTokens": 930
                }
            }),
        )
        .expect("metadata");
    assert_eq!(
        converse.cache_observation(),
        Some(CacheObservation {
            input_total: 900,
            cache_read: Some(300),
            cache_write: Some(200),
            reported_by: UsageDecoderKey::BedrockConverse,
            inferred: false,
        })
    );
    let billing = collect_usage(&events)[0];
    assert_eq!(billing.input_tokens_uncached, 100);
    assert_eq!(billing.provider_cache_read_tokens, 300);
    assert_eq!(billing.provider_cache_write_tokens, 200);

    // Absent cache fields on Bedrock Converse remain None.
    let mut converse_plain = normalizer(ApiFormat::BedrockConverse, &[]);
    converse_plain
        .observe(Some("messageStart"), json!({"role": "assistant"}))
        .expect("start");
    converse_plain
        .observe(
            Some("metadata"),
            json!({"usage": {"inputTokens": 400, "outputTokens": 30}}),
        )
        .expect("metadata");
    assert_eq!(
        converse_plain.cache_observation(),
        Some(CacheObservation {
            input_total: 400,
            cache_read: None,
            cache_write: None,
            reported_by: UsageDecoderKey::BedrockConverse,
            inferred: false,
        })
    );
}

#[test]
fn openai_responses_handles_pre_and_post_gpt56_cache_write_and_absent_details() {
    // GPT-5.5: no cache_write_tokens -> None.
    let mut pre56 = normalizer(ApiFormat::OpenAiResponses, &[]);
    pre56
        .observe(
            Some("response.completed"),
            json!({
                "type": "response.completed",
                "response": {
                    "id": "resp_55",
                    "model": "gpt-5.5",
                    "usage": {
                        "input_tokens": 5000,
                        "output_tokens": 80,
                        "input_tokens_details": {"cached_tokens": 3500},
                        "total_tokens": 5080
                    }
                }
            }),
        )
        .expect("pre56");
    assert_eq!(
        pre56.cache_observation(),
        Some(CacheObservation {
            input_total: 5000,
            cache_read: Some(3500),
            cache_write: None,
            reported_by: UsageDecoderKey::OpenAiResponses,
            inferred: false,
        })
    );

    // GPT-5.6+: cache_write_tokens present -> Some(w).
    let mut post56 = normalizer(ApiFormat::OpenAiResponses, &[]);
    post56
        .observe(
            Some("response.completed"),
            json!({
                "type": "response.completed",
                "response": {
                    "id": "resp_56",
                    "model": "gpt-5.6-sol",
                    "usage": {
                        "input_tokens": 5000,
                        "output_tokens": 80,
                        "input_tokens_details": {"cached_tokens": 3500},
                        "cache_write_tokens": 1200,
                        "total_tokens": 5080
                    }
                }
            }),
        )
        .expect("post56");
    assert_eq!(
        post56.cache_observation(),
        Some(CacheObservation {
            input_total: 5000,
            cache_read: Some(3500),
            cache_write: Some(1200),
            reported_by: UsageDecoderKey::OpenAiResponses,
            inferred: false,
        })
    );

    // Absent input_tokens_details -> cache_read: None.
    let mut absent = normalizer(ApiFormat::OpenAiResponses, &[]);
    absent
        .observe(
            Some("response.completed"),
            json!({
                "type": "response.completed",
                "response": {
                    "id": "resp_plain",
                    "model": "gpt-5.5",
                    "usage": {"input_tokens": 400, "output_tokens": 20, "total_tokens": 420}
                }
            }),
        )
        .expect("absent");
    assert_eq!(
        absent.cache_observation(),
        Some(CacheObservation {
            input_total: 400,
            cache_read: None,
            cache_write: None,
            reported_by: UsageDecoderKey::OpenAiResponses,
            inferred: false,
        })
    );
}

#[test]
fn deepseek_populates_cache_observation_while_leaving_model_usage_billing_unchanged() {
    let deepseek_frame = json!({
        "id": "chatcmpl_ds_1",
        "model": "deepseek-v4.1-flash",
        "choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": "stop"}],
        "usage": {
            "prompt_tokens": 10000,
            "completion_tokens": 120,
            "total_tokens": 10120,
            "prompt_cache_hit_tokens": 8400,
            "prompt_cache_miss_tokens": 1600
        }
    });

    // Without signed capability: inferred from disjoint prompt_cache_hit_tokens.
    let mut inferred = normalizer(ApiFormat::OpenAiChatCompletions, &[]);
    let events = inferred
        .observe(None, deepseek_frame.clone())
        .expect("inferred deepseek");
    let billing = collect_usage(&events)[0];
    assert_eq!(
        billing.provider_cache_read_tokens, 0,
        "ModelUsage billing must remain unchanged in obs-1"
    );
    assert_eq!(billing.input_tokens_uncached, 10000);
    assert_eq!(
        inferred.cache_observation(),
        Some(CacheObservation {
            input_total: 10000,
            cache_read: Some(8400),
            cache_write: None,
            reported_by: UsageDecoderKey::DeepSeekChat,
            inferred: true,
        })
    );

    // With signed capability: inferred == false.
    let mut explicit = normalizer(
        ApiFormat::OpenAiChatCompletions,
        &["usage_decoder.deepseek_chat"],
    );
    let events = explicit
        .observe(None, deepseek_frame)
        .expect("explicit deepseek");
    assert_eq!(collect_usage(&events)[0].provider_cache_read_tokens, 0);
    assert_eq!(
        explicit.cache_observation(),
        Some(CacheObservation {
            input_total: 10000,
            cache_read: Some(8400),
            cache_write: None,
            reported_by: UsageDecoderKey::DeepSeekChat,
            inferred: false,
        })
    );

    // Fallback to prompt_tokens_details.cached_tokens when prompt_cache_hit_tokens is absent.
    let mut fallback = normalizer(
        ApiFormat::OpenAiChatCompletions,
        &["usage_decoder.deepseek_chat"],
    );
    fallback
        .observe(
            None,
            json!({
                "id": "chatcmpl_ds_2",
                "model": "deepseek-v4.1-flash",
                "choices": [],
                "usage": {
                    "prompt_tokens": 4000,
                    "completion_tokens": 10,
                    "prompt_tokens_details": {"cached_tokens": 3200}
                }
            }),
        )
        .expect("fallback");
    assert_eq!(
        fallback.cache_observation(),
        Some(CacheObservation {
            input_total: 4000,
            cache_read: Some(3200),
            cache_write: None,
            reported_by: UsageDecoderKey::DeepSeekChat,
            inferred: false,
        })
    );
}

#[test]
fn qwen_kimi_openai_chat_glm_minimax_and_ark_batch_decoders() {
    // Qwen: BOTH cache_creation_input_tokens and cache_write_tokens present -> take ONE, never sum.
    let qwen_both = json!({
        "id": "chatcmpl_qwen_1",
        "model": "qwen3.8-max",
        "choices": [],
        "usage": {
            "prompt_tokens": 3000,
            "completion_tokens": 50,
            "prompt_tokens_details": {"cached_tokens": 1000},
            "cache_creation_input_tokens": 1200,
            "cache_write_tokens": 1200
        }
    });
    let mut qwen_explicit = normalizer(
        ApiFormat::OpenAiChatCompletions,
        &["usage_decoder.qwen_chat"],
    );
    qwen_explicit
        .observe(None, qwen_both.clone())
        .expect("qwen explicit");
    assert_eq!(
        qwen_explicit.cache_observation(),
        Some(CacheObservation {
            input_total: 3000,
            cache_read: Some(1000),
            cache_write: Some(1200),
            reported_by: UsageDecoderKey::QwenChat,
            inferred: false,
        })
    );

    // Qwen inferred from cache_creation_input_tokens when capability is absent.
    let mut qwen_inferred = normalizer(ApiFormat::OpenAiChatCompletions, &[]);
    qwen_inferred
        .observe(None, qwen_both)
        .expect("qwen inferred");
    assert_eq!(
        qwen_inferred.cache_observation(),
        Some(CacheObservation {
            input_total: 3000,
            cache_read: Some(1000),
            cache_write: Some(1200),
            reported_by: UsageDecoderKey::QwenChat,
            inferred: true,
        })
    );

    // Qwen with only cache_write_tokens (via existing multimodal_wire capability).
    let mut qwen_write_only = normalizer(
        ApiFormat::OpenAiChatCompletions,
        &["multimodal_wire.openai_chat_qwen"],
    );
    qwen_write_only
        .observe(
            None,
            json!({
                "id": "chatcmpl_qwen_2",
                "model": "qwen3.8-max",
                "choices": [],
                "usage": {
                    "prompt_tokens": 2000,
                    "completion_tokens": 20,
                    "prompt_tokens_details": {"cached_tokens": 500},
                    "cache_write_tokens": 700
                }
            }),
        )
        .expect("qwen write only");
    assert_eq!(
        qwen_write_only.cache_observation(),
        Some(CacheObservation {
            input_total: 2000,
            cache_read: Some(500),
            cache_write: Some(700),
            reported_by: UsageDecoderKey::QwenChat,
            inferred: false,
        })
    );

    // Kimi: cache_write_tokens + cached_tokens (explicit via reasoning_style.kimi and inferred).
    let kimi_frame = json!({
        "id": "chatcmpl_kimi_1",
        "model": "kimi-k3",
        "choices": [],
        "usage": {
            "prompt_tokens": 6000,
            "completion_tokens": 40,
            "prompt_tokens_details": {"cached_tokens": 4500},
            "cache_write_tokens": 900
        }
    });
    let mut kimi_cap = normalizer(ApiFormat::OpenAiChatCompletions, &["reasoning_style.kimi"]);
    kimi_cap
        .observe(None, kimi_frame.clone())
        .expect("kimi cap");
    assert_eq!(
        kimi_cap.cache_observation(),
        Some(CacheObservation {
            input_total: 6000,
            cache_read: Some(4500),
            cache_write: Some(900),
            reported_by: UsageDecoderKey::KimiChat,
            inferred: false,
        })
    );
    let mut kimi_inferred = normalizer(ApiFormat::OpenAiChatCompletions, &[]);
    kimi_inferred
        .observe(None, kimi_frame)
        .expect("kimi inferred");
    assert_eq!(
        kimi_inferred.cache_observation(),
        Some(CacheObservation {
            input_total: 6000,
            cache_read: Some(4500),
            cache_write: Some(900),
            reported_by: UsageDecoderKey::KimiChat,
            inferred: true,
        })
    );

    // Standard OpenAI Chat, GLM, MiniMax, and Ark Batch.
    let standard_frame = json!({
        "id": "chatcmpl_std",
        "model": "gpt-5.5",
        "choices": [],
        "usage": {
            "prompt_tokens": 1500,
            "completion_tokens": 30,
            "prompt_tokens_details": {"cached_tokens": 1024}
        }
    });
    for (cap_list, expected_key, expected_read) in [
        (&[][..], UsageDecoderKey::OpenAiChat, Some(1024)),
        (
            &["usage_decoder.glm_chat"][..],
            UsageDecoderKey::GlmChat,
            Some(1024),
        ),
        (
            &["usage_decoder.minimax_chat"][..],
            UsageDecoderKey::MiniMaxChat,
            Some(1024),
        ),
        (
            &["usage_decoder.ark_batch"][..],
            UsageDecoderKey::ArkBatch,
            None,
        ),
    ] {
        let mut n = normalizer(ApiFormat::OpenAiChatCompletions, cap_list);
        n.observe(None, standard_frame.clone()).expect("observe");
        assert_eq!(
            n.cache_observation(),
            Some(CacheObservation {
                input_total: 1500,
                cache_read: expected_read,
                cache_write: None,
                reported_by: expected_key,
                inferred: false,
            })
        );
    }

    // OpenAI Chat with absent prompt_tokens_details -> cache_read: None.
    let mut no_details = normalizer(ApiFormat::OpenAiChatCompletions, &[]);
    no_details
        .observe(
            None,
            json!({
                "id": "chatcmpl_plain",
                "model": "gpt-5.5",
                "choices": [],
                "usage": {"prompt_tokens": 800, "completion_tokens": 12}
            }),
        )
        .expect("no details");
    assert_eq!(
        no_details.cache_observation(),
        Some(CacheObservation {
            input_total: 800,
            cache_read: None,
            cache_write: None,
            reported_by: UsageDecoderKey::OpenAiChat,
            inferred: false,
        })
    );
}

#[test]
fn google_generate_and_interactions_sum_hops_and_preserve_none() {
    // GenerateContent multi-hop with cachedContentTokenCount.
    let mut generate = normalizer(ApiFormat::GoogleGenerateContent, &[]);
    generate
        .observe(
            None,
            json!({
                "responseId": "g_hop_1",
                "modelVersion": "gemini-4-pro",
                "candidates": [{
                    "content": {"role": "model", "parts": [{"text": "part 1"}]},
                    "finishReason": "CONTINUATION",
                    "continuationToken": "tok_1"
                }],
                "usageMetadata": {
                    "promptTokenCount": 5000,
                    "cachedContentTokenCount": 4200,
                    "candidatesTokenCount": 100
                }
            }),
        )
        .expect("hop 1");
    // Next hop settles after finishReason=STOP.
    generate
        .observe(
            None,
            json!({
                "responseId": "g_hop_2",
                "modelVersion": "gemini-4-pro",
                "candidates": [{
                    "content": {"role": "model", "parts": [{"text": " part 2"}]},
                    "finishReason": "STOP"
                }],
                "usageMetadata": {
                    "promptTokenCount": 5100,
                    "cachedContentTokenCount": 4900,
                    "candidatesTokenCount": 50
                }
            }),
        )
        .expect("hop 2");
    assert_eq!(
        generate.cache_observation(),
        Some(CacheObservation {
            input_total: 10100,
            cache_read: Some(9100),
            cache_write: None,
            reported_by: UsageDecoderKey::GoogleGenerateContent,
            inferred: false,
        })
    );

    // GenerateContent without cachedContentTokenCount stays None.
    let mut gen_none = normalizer(ApiFormat::GoogleGenerateContent, &[]);
    gen_none
        .observe(
            None,
            json!({
                "responseId": "g_none",
                "modelVersion": "gemini-4-pro",
                "candidates": [{
                    "content": {"role": "model", "parts": [{"text": "hi"}]},
                    "finishReason": "STOP"
                }],
                "usageMetadata": {"promptTokenCount": 900, "candidatesTokenCount": 10}
            }),
        )
        .expect("gen none");
    assert_eq!(
        gen_none.cache_observation(),
        Some(CacheObservation {
            input_total: 900,
            cache_read: None,
            cache_write: None,
            reported_by: UsageDecoderKey::GoogleGenerateContent,
            inferred: false,
        })
    );

    // Google Interactions with total_cached_tokens.
    let mut inter = normalizer(ApiFormat::GoogleInteractions, &[]);
    inter
        .observe(
            Some("interaction.created"),
            json!({"event_type": "interaction.created", "interaction": {"id": "int_1", "model": "gemini-4-pro"}}),
        )
        .expect("created");
    inter
        .observe(
            Some("interaction.completed"),
            json!({
                "event_type": "interaction.completed",
                "interaction": {"id": "int_1", "status": "completed"},
                "metadata": {
                    "total_usage": {
                        "total_input_tokens": 8000,
                        "total_cached_tokens": 6500,
                        "total_output_tokens": 200
                    }
                }
            }),
        )
        .expect("completed");
    assert_eq!(
        inter.cache_observation(),
        Some(CacheObservation {
            input_total: 8000,
            cache_read: Some(6500),
            cache_write: None,
            reported_by: UsageDecoderKey::GoogleInteractions,
            inferred: false,
        })
    );
}
