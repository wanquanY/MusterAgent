//! Wire-byte prefix-extension regression tests (design §5, CA-M0'-obs-2).
//!
//! Verifies across three consecutive calls in one Run:
//! 1. Clean runs extend the exact serialized wire bytes byte-for-byte across
//!    `AnthropicMessages`, `OpenAiChatCompletions`, `GoogleGenerateContent`,
//!    `OpenAiResponses`, and `BedrockConverse` (with sliding `cache_control` /
//!    `cachePoint` markers stripped only from history hashes).
//! 2. Today's H1 fixture (a durable delegation completion report placed in
//!    `runtime_events` tail) breaks prefix extension and is classified as
//!    `CacheMissReason::HistoryRewritten`.

mod support;

use std::collections::BTreeMap;

use musteragent_content_ref::{SchemaRef, Sha256};
use musteragent_context::request_segments::{CacheMissReason, RequestSegmentHashes};
use musteragent_identity::{
    ActivityId, DelegationDeliveryId, DelegationId, DottedKey, InvocationId, RunId, ToolCallId,
    VersionedKey,
};
use musteragent_model::ApiFormat;
use musteragent_model_providers::{NativeWireBody, ResolvedContents, map_request};
use musteragent_runtime_model::{
    CachePolicy, CanonicalContentPart, CanonicalMessage, CanonicalModelRequest, CanonicalRole,
    CanonicalRuntimeEvent, CanonicalToolCall, CanonicalToolDefinition, JsonValue, ModelText,
};
use musteragent_tool::{ToolKey, WireName};
use serde_json::Value;

fn text_message(role: CanonicalRole, text: &str) -> CanonicalMessage {
    CanonicalMessage {
        role,
        content: vec![CanonicalContentPart::Text(
            ModelText::new(text).expect("text"),
        )],
        tool_calls: Vec::new(),
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    }
}

fn assistant_tool_call(call_id: &str, tool_name: &str, query: &str) -> CanonicalMessage {
    CanonicalMessage {
        role: CanonicalRole::Assistant,
        content: Vec::new(),
        tool_calls: vec![CanonicalToolCall {
            call_id: ToolCallId::new(call_id).expect("call_id"),
            name: WireName::new(tool_name).expect("tool_name"),
            arguments: JsonValue::Object(BTreeMap::from([(
                "query".into(),
                JsonValue::String(query.into()),
            )])),
            provider_item_ref: None,
            provider_replay_ref: None,
        }],
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    }
}

fn tool_result(call_id: &str, tool_name: &str, body: &str) -> CanonicalMessage {
    CanonicalMessage {
        role: CanonicalRole::Tool,
        content: vec![CanonicalContentPart::Text(
            ModelText::new(body).expect("body"),
        )],
        tool_calls: Vec::new(),
        tool_call_id: Some(ToolCallId::new(call_id).expect("call_id")),
        tool_name: Some(WireName::new(tool_name).expect("tool_name")),
        reasoning: None,
    }
}

fn lookup_tool() -> CanonicalToolDefinition {
    let schema = JsonValue::Object(BTreeMap::from([
        ("type".into(), JsonValue::String("object".into())),
        (
            "properties".into(),
            JsonValue::Object(BTreeMap::from([(
                "query".into(),
                JsonValue::Object(BTreeMap::from([(
                    "type".into(),
                    JsonValue::String("string".into()),
                )])),
            )])),
        ),
        (
            "required".into(),
            JsonValue::Array(vec![JsonValue::String("query".into())]),
        ),
        ("additionalProperties".into(), JsonValue::Bool(false)),
    ]));
    CanonicalToolDefinition {
        key: ToolKey::from_versioned_key(
            VersionedKey::new("tool.workspace_lookup@1").expect("tool key"),
        ),
        model_name: WireName::new("workspace_lookup").expect("wire name"),
        name: WireName::new("workspace_lookup").expect("wire name"),
        description: ModelText::new("Look up a fact by query.").expect("description"),
        input_schema_ref: SchemaRef {
            schema_key: VersionedKey::new("schema.tool.workspace_lookup@1").expect("schema key"),
            schema_hash: Sha256::digest(b"workspace_lookup"),
        },
        input_schema: schema,
        strict: false,
    }
}

fn base_run_request(format: ApiFormat) -> CanonicalModelRequest {
    let mut req = support::request(format);
    req.tools = vec![lookup_tool()];
    if format == ApiFormat::AnthropicMessages {
        req.cache_policy = CachePolicy::ExplicitEphemeralPrefix;
    } else if format == ApiFormat::BedrockConverse {
        req.route
            .capabilities
            .insert(DottedKey::new("prompt_cache.cache_point").expect("cap"));
        req.cache_policy = CachePolicy::ExplicitEphemeralPrefix;
    }
    req
}

fn next_call(
    base: &CanonicalModelRequest,
    input: Vec<CanonicalMessage>,
    runtime_events: Vec<CanonicalRuntimeEvent>,
) -> CanonicalModelRequest {
    let mut req = base.clone();
    req.invocation.invocation_id = InvocationId::generate();
    req.input = input;
    req.runtime_events = runtime_events;
    req
}

fn serialize_and_segment(
    request: &CanonicalModelRequest,
) -> (Value, NativeWireBody, RequestSegmentHashes) {
    let mapped = map_request(request, &ResolvedContents::default()).expect("map_request");
    let wire = NativeWireBody::serialize_for_format(request.route.api_format, &mapped.body, 0)
        .expect("serialize_for_format");
    // Prove sent bytes never diverge from native serde_json serialization.
    assert_eq!(
        wire.as_bytes(),
        serde_json::to_vec(&mapped.body).expect("serde_json"),
        "sent bytes must be byte-identical to serde_json::to_vec for {:?}",
        request.route.api_format
    );
    let wire_segments = wire
        .wire_segments()
        .cloned()
        .expect("wire segments present");
    let segments = RequestSegmentHashes::of(request).with_wire(wire_segments);
    (mapped.body, wire, segments)
}

fn strip_sliding_markers(format: ApiFormat, item: &Value) -> Value {
    let mut cleaned = item.clone();
    if let Some(blocks) = cleaned.get_mut("content").and_then(Value::as_array_mut) {
        match format {
            ApiFormat::AnthropicMessages | ApiFormat::BedrockInvokeModel => {
                for block in blocks.iter_mut() {
                    if let Some(obj) = block.as_object_mut() {
                        obj.remove("cache_control");
                    }
                }
            }
            ApiFormat::BedrockConverse => {
                blocks.retain(|block| {
                    !block
                        .as_object()
                        .is_some_and(|obj| obj.len() == 1 && obj.contains_key("cachePoint"))
                });
            }
            _ => {}
        }
    }
    cleaned
}

fn wire_history_items_bytes(format: ApiFormat, body: &Value) -> Vec<Vec<u8>> {
    let (key, skip_first_system) = match format {
        ApiFormat::AnthropicMessages
        | ApiFormat::BedrockInvokeModel
        | ApiFormat::BedrockConverse => ("messages", false),
        ApiFormat::OpenAiChatCompletions => ("messages", true),
        ApiFormat::GoogleGenerateContent => ("contents", false),
        ApiFormat::OpenAiResponses => ("input", false),
        other => panic!("unsupported format in prefix_extension test: {other:?}"),
    };
    let items = body[key].as_array().expect("wire history array");
    items
        .iter()
        .enumerate()
        .filter(|(idx, item)| {
            !(skip_first_system
                && *idx == 0
                && item.get("role").and_then(Value::as_str) == Some("system"))
        })
        .map(|(_, item)| {
            let normalized = strip_sliding_markers(format, item);
            serde_json::to_vec(&normalized).expect("normalized item bytes")
        })
        .collect()
}

fn assert_wire_history_extends_bytes(format: ApiFormat, prev_body: &Value, next_body: &Value) {
    let prev = wire_history_items_bytes(format, prev_body);
    let next = wire_history_items_bytes(format, next_body);
    assert!(
        next.len() >= prev.len(),
        "{format:?}: next wire history ({}) shorter than previous ({})",
        next.len(),
        prev.len()
    );
    for (idx, (p, n)) in prev.iter().zip(next.iter()).enumerate() {
        assert_eq!(
            p, n,
            "{format:?}: wire history item {idx} changed bytes between calls"
        );
    }
}

#[test]
fn clean_three_call_run_extends_prefix_byte_for_byte() {
    for format in [
        ApiFormat::AnthropicMessages,
        ApiFormat::OpenAiChatCompletions,
        ApiFormat::GoogleGenerateContent,
        ApiFormat::OpenAiResponses,
        ApiFormat::BedrockConverse,
    ] {
        let base = base_run_request(format);

        // Call 1: initial user prompt.
        let call1 = next_call(
            &base,
            vec![text_message(CanonicalRole::User, "Start task")],
            vec![],
        );
        let (body1, _wire1, seg1) = serialize_and_segment(&call1);
        assert_eq!(seg1.miss_reason(None), CacheMissReason::FirstCall);

        // Call 2: tool exchange appended.
        let call2 = next_call(
            &base,
            vec![
                text_message(CanonicalRole::User, "Start task"),
                assistant_tool_call("call_1", "workspace_lookup", "status"),
                tool_result("call_1", "workspace_lookup", "status=green"),
            ],
            vec![],
        );
        let (body2, _wire2, seg2) = serialize_and_segment(&call2);
        assert_wire_history_extends_bytes(format, &body1, &body2);
        assert_eq!(
            seg2.miss_reason(Some(&seg1)),
            CacheMissReason::PrefixStable,
            "{format:?}: call 2 must extend call 1"
        );

        // Call 3: assistant reply and follow-up user turn appended.
        let call3 = next_call(
            &base,
            vec![
                text_message(CanonicalRole::User, "Start task"),
                assistant_tool_call("call_1", "workspace_lookup", "status"),
                tool_result("call_1", "workspace_lookup", "status=green"),
                text_message(CanonicalRole::Assistant, "Status is green."),
                text_message(CanonicalRole::User, "Proceed to step 2."),
            ],
            vec![],
        );
        let (body3, _wire3, seg3) = serialize_and_segment(&call3);
        assert_wire_history_extends_bytes(format, &body2, &body3);
        assert_eq!(
            seg3.miss_reason(Some(&seg2)),
            CacheMissReason::PrefixStable,
            "{format:?}: call 3 must extend call 2"
        );
    }
}

// Flips to asserting extension when H1 is fixed.
#[test]
fn h1_durable_event_in_tail_breaks_prefix_today() {
    for format in [
        ApiFormat::AnthropicMessages,
        ApiFormat::OpenAiChatCompletions,
        ApiFormat::GoogleGenerateContent,
    ] {
        let base = base_run_request(format);

        let call1 = next_call(
            &base,
            vec![text_message(CanonicalRole::User, "Start task")],
            vec![],
        );
        let (_body1, _wire1, seg1) = serialize_and_segment(&call1);
        assert_eq!(seg1.miss_reason(None), CacheMissReason::FirstCall);

        let durable_report = CanonicalRuntimeEvent::DelegationCompletion {
            delivery_id: DelegationDeliveryId::generate(),
            delegation_id: DelegationId::generate(),
            child_activity_id: ActivityId::generate(),
            child_run_id: RunId::generate(),
            report: ModelText::new("Child task finished with summary.").expect("report"),
        };
        let call2 = next_call(
            &base,
            vec![
                text_message(CanonicalRole::User, "Start task"),
                assistant_tool_call("call_1", "workspace_lookup", "status"),
                tool_result("call_1", "workspace_lookup", "status=green"),
            ],
            vec![durable_report],
        );
        let (body2, wire2, seg2) = serialize_and_segment(&call2);
        assert_eq!(
            seg2.miss_reason(Some(&seg1)),
            CacheMissReason::PrefixStable,
            "{format:?}: call 2 appends tool exchange and tail event"
        );

        let call3 = next_call(
            &base,
            vec![
                text_message(CanonicalRole::User, "Start task"),
                assistant_tool_call("call_1", "workspace_lookup", "status"),
                tool_result("call_1", "workspace_lookup", "status=green"),
                text_message(CanonicalRole::Assistant, "Acknowledged child summary."),
                text_message(CanonicalRole::User, "Now summarize next steps."),
            ],
            vec![],
        );
        let (body3, wire3, seg3) = serialize_and_segment(&call3);
        let prev_items = wire_history_items_bytes(format, &body2);
        let next_items = wire_history_items_bytes(format, &body3);
        assert_ne!(
            prev_items,
            next_items[..prev_items.len()],
            "{format:?}: H1 tail report in call 2 breaks byte prefix in call 3"
        );
        assert!(
            !wire3
                .wire_segments()
                .expect("wire3")
                .extends(wire2.wire_segments().expect("wire2")),
            "{format:?}: wire history chain must fail extension on H1"
        );
        assert_eq!(
            seg3.miss_reason(Some(&seg2)),
            CacheMissReason::HistoryRewritten,
            "{format:?}: H1 must classify as HistoryRewritten"
        );
    }
}
