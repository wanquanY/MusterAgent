//! Unit and wire tests for CA-M0'-obs-1 reasoning-drop records, the
//! capability-gated `anthropic-beta` header, and end-to-end
//! `ModelCallObservationHandle` population through `DirectModelProvider`.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex as StdMutex};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use futures_util::StreamExt as _;
use musteragent_content_ref::Sha256;
use musteragent_identity::{DottedKey, VersionedKey};
use musteragent_model::ApiFormat;
use musteragent_model_providers::{
    ANTHROPIC_THINKING_BINDING_CONTROLS_BETA, ProviderNormalizer,
    REASONING_BINDING_REPORT_CAPABILITY, apply_anthropic_beta_capabilities, map_request,
};
use musteragent_runtime_contract::execution_liveness::{
    ActivityExecutionTiming, ExecutionBinding, ExecutionScope, InvocationExecutionTiming,
    LivenessPolicyRef,
};
use musteragent_runtime_model::{
    CacheObservation, ModelCallObservation, ModelProvider as _, ModelRouteRef, ReasoningDropKind,
    ReasoningDropReason, ReasoningDropSource, UsageDecoderKey,
};
use serde_json::json;
use tokio::sync::Mutex;
use tracing::instrument::WithSubscriber as _;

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

#[test]
fn anthropic_streaming_input_transformations_covers_all_reasons_unknowns_empty_and_fallback() {
    // Streaming message_start with all three known reasons, both known types,
    // plus an unknown reason and an unknown type.
    let mut n = normalizer(ApiFormat::AnthropicMessages, &[]);
    let mut headers = HeaderMap::new();
    headers.insert(
        "anthropic-thinking-prefix-mismatch",
        HeaderValue::from_static("opaque-unparsed-value"),
    );
    n.observe_response_headers(&headers);
    n.observe(
        Some("message_start"),
        json!({
            "type": "message_start",
            "message": {
                "id": "msg_tf_1",
                "model": "claude-sonnet-5-5",
                "usage": {"input_tokens": 500, "output_tokens": 1},
                "input_transformations": [
                    {"type": "thinking_dropped", "path": "messages.3.content.0", "reason": "prefix_binding_mismatch"},
                    {"type": "thinking_dropped", "path": "messages.5.content.0", "reason": "model_binding_mismatch"},
                    {"type": "thinking_dropped", "path": "messages.7.content.0", "reason": "organization_binding_mismatch"},
                    {"type": "thinking_dropped", "path": "messages.9.content.0", "reason": "organization_binding_mismatch"},
                    {"type": "thinking_mismatch_allowed", "path": "messages.11.content.0", "reason": "prefix_binding_mismatch"},
                    {"type": "thinking_dropped", "path": "messages.13.content.0", "reason": "future_unseen_reason"},
                    {"type": "future_unseen_type", "path": "messages.15.content.0", "reason": "model_binding_mismatch"}
                ]
            }
        }),
    )
    .expect("message_start must not fail on unknown type/reason");

    let obs = n.reasoning_dropped().expect("reasoning_dropped");
    assert_eq!(
        obs.source,
        Some(ReasoningDropSource::AnthropicInputTransformations)
    );
    assert!(obs.prefix_mismatch_header_present);
    assert_eq!(
        obs.count(
            ReasoningDropKind::ThinkingDropped,
            ReasoningDropReason::PrefixBindingMismatch
        ),
        1
    );
    assert_eq!(
        obs.count(
            ReasoningDropKind::ThinkingDropped,
            ReasoningDropReason::ModelBindingMismatch
        ),
        1
    );
    assert_eq!(
        obs.count(
            ReasoningDropKind::ThinkingDropped,
            ReasoningDropReason::OrganizationBindingMismatch
        ),
        2
    );
    assert_eq!(
        obs.count(
            ReasoningDropKind::ThinkingMismatchAllowed,
            ReasoningDropReason::PrefixBindingMismatch
        ),
        1
    );
    assert_eq!(
        obs.count(
            ReasoningDropKind::ThinkingDropped,
            ReasoningDropReason::Other
        ),
        1
    );
    assert_eq!(
        obs.count(
            ReasoningDropKind::Other,
            ReasoningDropReason::ModelBindingMismatch
        ),
        1
    );
    assert_eq!(obs.dropped_count(), 5);
    assert_eq!(obs.total_entries(), 7);

    // Server-side fallback sends authoritative input_transformations on message_delta.
    n.observe(
        Some("message_delta"),
        json!({
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn"},
            "usage": {"output_tokens": 12},
            "input_transformations": [
                {"type": "thinking_dropped", "path": "messages.7.content.0", "reason": "model_binding_mismatch"}
            ]
        }),
    )
    .expect("message_delta fallback");
    let updated = n.reasoning_dropped().expect("updated");
    assert!(updated.prefix_mismatch_header_present);
    assert_eq!(updated.total_entries(), 1);
    assert_eq!(
        updated.count(
            ReasoningDropKind::ThinkingDropped,
            ReasoningDropReason::ModelBindingMismatch
        ),
        1
    );

    // Empty array `[]` means nothing was dropped.
    let mut empty = normalizer(ApiFormat::AnthropicMessages, &[]);
    empty
        .observe(
            Some("message_start"),
            json!({
                "type": "message_start",
                "message": {
                    "id": "msg_tf_empty",
                    "model": "claude-sonnet-5-5",
                    "usage": {"input_tokens": 100, "output_tokens": 1},
                    "input_transformations": []
                }
            }),
        )
        .expect("empty transforms");
    let empty_obs = empty.reasoning_dropped().expect("empty obs");
    assert_eq!(
        empty_obs.source,
        Some(ReasoningDropSource::AnthropicInputTransformations)
    );
    assert_eq!(empty_obs.total_entries(), 0);
    assert_eq!(empty_obs.dropped_count(), 0);
    assert!(!empty_obs.prefix_mismatch_header_present);
}

#[test]
fn anthropic_non_streaming_input_transformations_and_usage() {
    let mut n = normalizer(ApiFormat::AnthropicMessages, &[]);
    n.observe_anthropic_message_response(&json!({
        "id": "msg_non_stream",
        "type": "message",
        "model": "claude-sonnet-5-5",
        "usage": {
            "input_tokens": 100,
            "cache_read_input_tokens": 2500,
            "cache_creation_input_tokens": 400,
            "output_tokens": 55
        },
        "input_transformations": [
            {"type": "thinking_dropped", "path": "messages.7.content.0", "reason": "organization_binding_mismatch"},
            {"type": "thinking_mismatch_allowed", "path": "messages.9.content.0", "reason": "prefix_binding_mismatch"}
        ]
    }));

    assert_eq!(
        n.cache_observation(),
        Some(CacheObservation {
            input_total: 3000,
            cache_read: Some(2500),
            cache_write: Some(400),
            reported_by: UsageDecoderKey::AnthropicMessages,
            inferred: false,
        })
    );
    let obs = n.reasoning_dropped().expect("non-streaming obs");
    assert_eq!(
        obs.source,
        Some(ReasoningDropSource::AnthropicInputTransformations)
    );
    assert_eq!(
        obs.count(
            ReasoningDropKind::ThinkingDropped,
            ReasoningDropReason::OrganizationBindingMismatch
        ),
        1
    );
    assert_eq!(
        obs.count(
            ReasoningDropKind::ThinkingMismatchAllowed,
            ReasoningDropReason::PrefixBindingMismatch
        ),
        1
    );
    assert_eq!(obs.dropped_count(), 1);
    assert_eq!(obs.total_entries(), 2);
}

#[test]
fn anthropic_unpublished_header_alone_records_presence_boolean_without_parsing() {
    let mut n = normalizer(ApiFormat::AnthropicMessages, &[]);
    let mut headers = HeaderMap::new();
    headers.insert(
        "anthropic-thinking-prefix-mismatch",
        HeaderValue::from_static("not-a-number-or-json"),
    );
    n.observe_response_headers(&headers);
    let obs = n.reasoning_dropped().expect("header-only obs");
    assert!(obs.prefix_mismatch_header_present);
    assert_eq!(obs.source, None);
    assert_eq!(obs.total_entries(), 0);
    assert_eq!(obs.dropped_count(), 0);
}

#[test]
fn openai_responses_input_transformations_defensive_parsing() {
    let mut n = normalizer(ApiFormat::OpenAiResponses, &[]);
    n.observe(
        Some("response.completed"),
        json!({
            "type": "response.completed",
            "response": {
                "id": "resp_tf_1",
                "model": "gpt-5.6-sol",
                "usage": {"input_tokens": 1200, "output_tokens": 30},
                "input_transformations": [
                    {"type": "reasoning_dropped", "reason": "prefix_binding_mismatch"},
                    {"type": "item_omitted", "item_type": "reasoning", "reason": "model_binding_mismatch"},
                    {"type": "image_resized"},
                    {"type": "mysterious_new_transform"}
                ]
            }
        }),
    )
    .expect("openai transforms");
    let obs = n.reasoning_dropped().expect("openai drop obs");
    assert_eq!(
        obs.source,
        Some(ReasoningDropSource::OpenAiInputTransformations)
    );
    assert_eq!(
        obs.count(
            ReasoningDropKind::ThinkingDropped,
            ReasoningDropReason::PrefixBindingMismatch
        ),
        1
    );
    assert_eq!(
        obs.count(
            ReasoningDropKind::ThinkingDropped,
            ReasoningDropReason::ModelBindingMismatch
        ),
        1
    );
    assert_eq!(
        obs.count(ReasoningDropKind::Other, ReasoningDropReason::Other),
        1
    );
    assert_eq!(obs.dropped_count(), 2);
    assert_eq!(obs.total_entries(), 3);

    // Empty `[]`.
    let mut empty = normalizer(ApiFormat::OpenAiResponses, &[]);
    empty
        .observe(
            Some("response.completed"),
            json!({
                "type": "response.completed",
                "response": {
                    "id": "resp_tf_empty",
                    "model": "gpt-5.6-sol",
                    "usage": {"input_tokens": 1200, "output_tokens": 30},
                    "input_transformations": []
                }
            }),
        )
        .expect("empty openai");
    assert_eq!(empty.reasoning_dropped().expect("obs").total_entries(), 0);
}

#[test]
fn anthropic_beta_header_capability_merges_without_replacing_and_is_noop_without_capability() {
    let mut base_route = support::request(ApiFormat::AnthropicMessages).route;
    let mut without = HeaderMap::new();
    without.insert("anthropic-version", HeaderValue::from_static("2023-06-01"));
    let snapshot_before = without.clone();
    apply_anthropic_beta_capabilities(&mut without, &base_route).expect("no cap");
    assert_eq!(without, snapshot_before);
    assert!(!without.contains_key("anthropic-beta"));

    // With reasoning.binding_report on AnthropicMessages: appended once.
    base_route
        .capabilities
        .insert(cap(REASONING_BINDING_REPORT_CAPABILITY));
    let mut with_cap = HeaderMap::new();
    apply_anthropic_beta_capabilities(&mut with_cap, &base_route).expect("with cap");
    assert_eq!(
        with_cap.get("anthropic-beta").and_then(|v| v.to_str().ok()),
        Some(ANTHROPIC_THINKING_BINDING_CONTROLS_BETA)
    );

    // Merges with existing beta header tokens without replacing or duplicating.
    let mut merged = HeaderMap::new();
    merged.insert(
        "anthropic-beta",
        HeaderValue::from_static("interleaved-thinking-2025-05-14, prompt-caching-2024-07-31"),
    );
    apply_anthropic_beta_capabilities(&mut merged, &base_route).expect("merge");
    apply_anthropic_beta_capabilities(&mut merged, &base_route).expect("idempotent merge");
    assert_eq!(
        merged.get("anthropic-beta").and_then(|v| v.to_str().ok()),
        Some(
            "interleaved-thinking-2025-05-14,prompt-caching-2024-07-31,thinking-binding-controls-2026-08-01"
        )
    );

    // BedrockInvokeModel does NOT use the HTTP anthropic-beta header:
    // capability must be a no-op on headers and emit one structured warn.
    let mut bedrock_route = support::request(ApiFormat::BedrockInvokeModel).route;
    let mut bedrock_without = HeaderMap::new();
    bedrock_without.insert("content-type", HeaderValue::from_static("application/json"));
    let ((), warns_without_cap) = capture_warn_events(|| {
        apply_anthropic_beta_capabilities(&mut bedrock_without, &bedrock_route)
            .expect("bedrock without cap");
    });
    assert!(warns_without_cap.is_empty());
    assert!(!bedrock_without.contains_key("anthropic-beta"));

    bedrock_route
        .capabilities
        .insert(cap(REASONING_BINDING_REPORT_CAPABILITY));
    let mut bedrock_headers = HeaderMap::new();
    bedrock_headers.insert("content-type", HeaderValue::from_static("application/json"));
    let bedrock_before = bedrock_headers.clone();
    let ((), bedrock_warns) = capture_warn_events(|| {
        apply_anthropic_beta_capabilities(&mut bedrock_headers, &bedrock_route).expect("bedrock");
    });
    assert_eq!(bedrock_headers, bedrock_before);
    assert!(!bedrock_headers.contains_key("anthropic-beta"));
    assert_eq!(bedrock_warns.len(), 1);
    assert_eq!(
        bedrock_warns[0].get("stage").map(String::as_str),
        Some("request_headers")
    );
    assert_eq!(
        bedrock_warns[0].get("capability").map(String::as_str),
        Some(REASONING_BINDING_REPORT_CAPABILITY)
    );
    assert_eq!(
        bedrock_warns[0].get("api_format").map(String::as_str),
        Some(ApiFormat::BedrockInvokeModel.as_str())
    );

    // Non-Anthropic formats are also a no-op with the same structured warn.
    let mut openai_route = support::request(ApiFormat::OpenAiChatCompletions).route;
    openai_route
        .capabilities
        .insert(cap(REASONING_BINDING_REPORT_CAPABILITY));
    let mut openai_headers = HeaderMap::new();
    let ((), openai_warns) = capture_warn_events(|| {
        apply_anthropic_beta_capabilities(&mut openai_headers, &openai_route).expect("openai");
    });
    assert!(!openai_headers.contains_key("anthropic-beta"));
    assert_eq!(openai_warns.len(), 1);
    assert_eq!(
        openai_warns[0].get("stage").map(String::as_str),
        Some("request_headers")
    );
    assert_eq!(
        openai_warns[0].get("capability").map(String::as_str),
        Some(REASONING_BINDING_REPORT_CAPABILITY)
    );
    assert_eq!(
        openai_warns[0].get("api_format").map(String::as_str),
        Some(ApiFormat::OpenAiChatCompletions.as_str())
    );
}

#[tokio::test]
async fn direct_provider_bedrock_invoke_model_with_binding_report_is_byte_identical_and_warns() {
    let (without, warns_without) = run_mock_bedrock_call(false).await;
    let (with_cap, warns_with) = run_mock_bedrock_call(true).await;

    // Request body bytes must be byte-identical to today.
    assert_eq!(without.body, with_cap.body);
    let body_text = String::from_utf8(with_cap.body.clone()).expect("utf8 body");
    assert!(!body_text.contains("thinking-binding-controls"));
    assert!(!body_text.contains("block_binding"));
    assert!(!body_text.contains("prefix_mismatch_behavior"));

    // Headers must be byte-identical on all deterministic headers and never
    // include `anthropic-beta` (SigV4 timestamp/signature headers vary per call).
    assert!(!without.headers.contains_key("anthropic-beta"));
    assert!(!with_cap.headers.contains_key("anthropic-beta"));
    let header_names = |headers: &HeaderMap| -> BTreeSet<String> {
        headers
            .keys()
            .map(|name| name.as_str().to_owned())
            .collect()
    };
    assert_eq!(
        header_names(&without.headers),
        header_names(&with_cap.headers)
    );
    for header in ["accept", "content-type", "x-amz-security-token"] {
        assert_eq!(
            without.headers.get(header),
            with_cap.headers.get(header),
            "Bedrock header {header} must stay byte-identical"
        );
    }

    // Without capability: no warning. With capability: exactly one structured warn.
    assert!(warns_without.is_empty());
    let binding_warns: Vec<_> = warns_with
        .into_iter()
        .filter(|fields| {
            fields.get("capability").map(String::as_str)
                == Some(REASONING_BINDING_REPORT_CAPABILITY)
        })
        .collect();
    assert_eq!(binding_warns.len(), 1);
    assert_eq!(
        binding_warns[0].get("stage").map(String::as_str),
        Some("request_headers")
    );
    assert_eq!(
        binding_warns[0].get("api_format").map(String::as_str),
        Some(ApiFormat::BedrockInvokeModel.as_str())
    );
}

#[tokio::test]
async fn direct_provider_sends_beta_header_only_with_capability_and_populates_observation_handle() {
    let captured_without = run_mock_anthropic_call(false).await;
    let captured_with = run_mock_anthropic_call(true).await;

    // Request body bytes must be byte-identical with and without the capability,
    // and must never contain thinking.block_binding or prefix_mismatch_behavior.
    assert_eq!(captured_without.body, captured_with.body);
    let body_text = String::from_utf8(captured_with.body.clone()).expect("utf8 body");
    assert!(!body_text.contains("block_binding"));
    assert!(!body_text.contains("prefix_mismatch_behavior"));

    // Headers identical except for the opt-in anthropic-beta header.
    assert!(!captured_without.headers.contains_key("anthropic-beta"));
    assert_eq!(
        captured_with
            .headers
            .get("anthropic-beta")
            .and_then(|v| v.to_str().ok()),
        Some(ANTHROPIC_THINKING_BINDING_CONTROLS_BETA)
    );
    let mut normalized_with_headers = captured_with.headers.clone();
    normalized_with_headers.remove("anthropic-beta");
    for header in ["accept", "content-type", "anthropic-version", "x-api-key"] {
        assert_eq!(
            captured_without.headers.get(header),
            normalized_with_headers.get(header),
            "header {header} must match"
        );
    }

    // Observation handle populated once with both CacheObservation and ReasoningDropObservation.
    let obs = captured_with.observation;
    assert_eq!(
        obs.cache_observation,
        Some(CacheObservation {
            input_total: 2250,
            cache_read: Some(1800),
            cache_write: Some(300),
            reported_by: UsageDecoderKey::AnthropicMessages,
            inferred: false,
        })
    );
    let drop = obs.reasoning_dropped.expect("reasoning dropped");
    assert!(drop.prefix_mismatch_header_present);
    assert_eq!(
        drop.source,
        Some(ReasoningDropSource::AnthropicInputTransformations)
    );
    assert_eq!(
        drop.count(
            ReasoningDropKind::ThinkingDropped,
            ReasoningDropReason::OrganizationBindingMismatch
        ),
        1
    );
}

struct CapturedCall {
    headers: HeaderMap,
    body: Vec<u8>,
    observation: ModelCallObservation,
}

struct CapturedHttpRequest {
    headers: HeaderMap,
    body: Vec<u8>,
}

#[derive(Clone, Default)]
struct MockState {
    captured: Arc<Mutex<Option<CapturedHttpRequest>>>,
}

async fn mock_anthropic_handler(
    State(state): State<MockState>,
    headers: HeaderMap,
    body: bytes::Bytes,
) -> impl IntoResponse {
    *state.captured.lock().await = Some(CapturedHttpRequest {
        headers,
        body: body.to_vec(),
    });
    let sse = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_e2e\",\"model\":\"claude-sonnet-5-5\",\"usage\":{\"input_tokens\":150,\"cache_read_input_tokens\":1800,\"cache_creation_input_tokens\":300,\"output_tokens\":1},\"input_transformations\":[{\"type\":\"thinking_dropped\",\"path\":\"messages.7.content.0\",\"reason\":\"organization_binding_mismatch\"}]}}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\n",
        "event: content_block_stop\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":5}}\n\n",
        "event: message_stop\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(
        "content-type",
        HeaderValue::from_static("text/event-stream"),
    );
    resp_headers.insert(
        "anthropic-thinking-prefix-mismatch",
        HeaderValue::from_static("1"),
    );
    (StatusCode::OK, resp_headers, sse)
}

async fn run_mock_anthropic_call(with_capability: bool) -> CapturedCall {
    let state = MockState::default();
    let app = Router::new()
        .route("/v1/messages", post(mock_anthropic_handler))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("serve");
    });

    let endpoint_url = format!("http://{addr}/v1/messages");
    let provider = support::provider(&endpoint_url, ApiFormat::AnthropicMessages);
    let mut request = support::request(ApiFormat::AnthropicMessages);
    request.invocation.timing = InvocationExecutionTiming::ActivityV1(ActivityExecutionTiming {
        policy: LivenessPolicyRef {
            key: VersionedKey::new("musteragent.model-liveness@1").expect("key"),
            digest: Sha256::digest(b"obs-test-policy"),
        },
        business_deadline: None,
    });
    if with_capability {
        request
            .route
            .capabilities
            .insert(cap(REASONING_BINDING_REPORT_CAPABILITY));
    }

    // Double-check mapping never injects block_binding or prefix_mismatch_behavior.
    let mapped = map_request(&request, &Default::default()).expect("mapped");
    let mapped_str = mapped.body.to_string();
    assert!(!mapped_str.contains("block_binding"));
    assert!(!mapped_str.contains("prefix_mismatch_behavior"));

    let binding = ExecutionBinding {
        tenant_id: request.invocation.run_context.tenant_id,
        run_id: request.invocation.run_context.run_id,
        scope: ExecutionScope::Invocation(request.invocation.invocation_id),
        owner_attempt_id: request.invocation.attempt_context.attempt_id,
        owner_fence: request.invocation.attempt_context.fencing_token,
        producer_generation: NonZeroU64::MIN,
        operation_identity: Sha256::digest(b"obs-test-operation"),
    };
    let mut execution = provider.execution(request, binding).expect("execution");
    let handle = execution.observation_handle().expect("observation handle");
    execution.preflight().await.expect("preflight");
    let mut stream = execution.into_stream();
    while let Some(event) = stream.next().await {
        event.expect("stream event");
    }

    let _ = shutdown_tx.send(());
    server.await.expect("server join");

    let captured = state.captured.lock().await.take().expect("captured");
    CapturedCall {
        headers: captured.headers,
        body: captured.body,
        observation: handle.snapshot(),
    }
}

async fn mock_bedrock_handler(
    State(state): State<MockState>,
    headers: HeaderMap,
    body: bytes::Bytes,
) -> impl IntoResponse {
    *state.captured.lock().await = Some(CapturedHttpRequest {
        headers,
        body: body.to_vec(),
    });
    let frames = [
        support::SourceFrame {
            event: "message_start",
            data: r#"{"type":"message_start","message":{"id":"msg_br","model":"claude-sonnet-5-5","usage":{"input_tokens":40,"output_tokens":1}}}"#,
        },
        support::SourceFrame {
            event: "content_block_start",
            data: r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
        },
        support::SourceFrame {
            event: "content_block_delta",
            data: r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}}"#,
        },
        support::SourceFrame {
            event: "content_block_stop",
            data: r#"{"type":"content_block_stop","index":0}"#,
        },
        support::SourceFrame {
            event: "message_delta",
            data: r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}"#,
        },
        support::SourceFrame {
            event: "message_stop",
            data: r#"{"type":"message_stop"}"#,
        },
    ];
    let payload: Vec<u8> = support::wire_chunks(ApiFormat::BedrockInvokeModel, &frames)
        .into_iter()
        .flatten()
        .collect();
    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(
        "content-type",
        HeaderValue::from_static(support::content_type(ApiFormat::BedrockInvokeModel)),
    );
    (StatusCode::OK, resp_headers, payload)
}

async fn run_mock_bedrock_call(
    with_capability: bool,
) -> (CapturedCall, Vec<BTreeMap<String, String>>) {
    let state = MockState::default();
    let app = Router::new()
        .route("/model/invoke-stream", post(mock_bedrock_handler))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("serve");
    });

    let endpoint_url = format!("http://{addr}/model/invoke-stream");
    let provider = support::provider(&endpoint_url, ApiFormat::BedrockInvokeModel);
    let mut request = support::request(ApiFormat::BedrockInvokeModel);
    request.invocation.timing = InvocationExecutionTiming::ActivityV1(ActivityExecutionTiming {
        policy: LivenessPolicyRef {
            key: VersionedKey::new("musteragent.model-liveness@1").expect("key"),
            digest: Sha256::digest(b"obs-bedrock-policy"),
        },
        business_deadline: None,
    });
    if with_capability {
        request
            .route
            .capabilities
            .insert(cap(REASONING_BINDING_REPORT_CAPABILITY));
    }

    let binding = ExecutionBinding {
        tenant_id: request.invocation.run_context.tenant_id,
        run_id: request.invocation.run_context.run_id,
        scope: ExecutionScope::Invocation(request.invocation.invocation_id),
        owner_attempt_id: request.invocation.attempt_context.attempt_id,
        owner_fence: request.invocation.attempt_context.fencing_token,
        producer_generation: NonZeroU64::MIN,
        operation_identity: Sha256::digest(b"obs-bedrock-operation"),
    };
    let recorder = WarnRecorder::default();
    let dispatch = tracing::Dispatch::new(recorder.clone());

    let handle = async {
        let mut execution = provider.execution(request, binding).expect("execution");
        let handle = execution.observation_handle().expect("observation handle");
        execution.preflight().await.expect("preflight");
        let mut stream = execution.into_stream();
        while let Some(event) = stream.next().await {
            event.expect("stream event");
        }
        handle
    }
    .with_subscriber(dispatch)
    .await;

    let _ = shutdown_tx.send(());
    server.await.expect("server join");

    let captured = state.captured.lock().await.take().expect("captured");
    (
        CapturedCall {
            headers: captured.headers,
            body: captured.body,
            observation: handle.snapshot(),
        },
        recorder.events(),
    )
}

#[derive(Clone, Default)]
struct WarnRecorder {
    events: Arc<StdMutex<Vec<BTreeMap<String, String>>>>,
}

impl WarnRecorder {
    fn events(&self) -> Vec<BTreeMap<String, String>> {
        self.events.lock().expect("warn recorder lock").clone()
    }
}

#[derive(Default)]
struct FieldCollector(BTreeMap<String, String>);

impl tracing::field::Visit for FieldCollector {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl tracing::Subscriber for WarnRecorder {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.level() <= &tracing::Level::WARN
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() == tracing::Level::WARN {
            let mut collector = FieldCollector::default();
            event.record(&mut collector);
            self.events
                .lock()
                .expect("warn recorder lock")
                .push(collector.0);
        }
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

fn capture_warn_events<T>(run: impl FnOnce() -> T) -> (T, Vec<BTreeMap<String, String>>) {
    let recorder = WarnRecorder::default();
    let dispatch = tracing::Dispatch::new(recorder.clone());
    let output = tracing::dispatcher::with_default(&dispatch, run);
    (output, recorder.events())
}
