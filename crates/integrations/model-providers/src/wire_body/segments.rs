//! Single-pass wire-byte segment hashing during `NativeWireBody` serialization.
//!
//! Hashes tools, system, and the running history item chain directly from the
//! exact bytes written to the outbound JSON buffer, skipping only sliding
//! history `cache_control` (Anthropic) and `cachePoint` (Bedrock Converse)
//! markers without re-serializing or copying the body.

use musteragent_content_ref::Sha256;
use musteragent_model::ApiFormat;
use musteragent_runtime_model::WireSegmentHashes;
use serde_json::{Map, Value};
use sha2::Digest as _;

use super::WireBodyWriter;

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub(super) enum HistoryMarkerStrip {
    None,
    AnthropicCacheControl,
    BedrockCachePoint,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub(super) struct WireSegmentLayout {
    pub(super) tools_key: &'static str,
    pub(super) system_key: Option<&'static str>,
    pub(super) history_key: &'static str,
    pub(super) leading_system_in_history: bool,
    pub(super) history_strip: HistoryMarkerStrip,
}

impl WireSegmentLayout {
    pub(super) const fn for_format(format: ApiFormat) -> Option<Self> {
        match format {
            ApiFormat::AnthropicMessages | ApiFormat::BedrockInvokeModel => Some(Self {
                tools_key: "tools",
                system_key: Some("system"),
                history_key: "messages",
                leading_system_in_history: false,
                history_strip: HistoryMarkerStrip::AnthropicCacheControl,
            }),
            ApiFormat::OpenAiChatCompletions => Some(Self {
                tools_key: "tools",
                system_key: None,
                history_key: "messages",
                leading_system_in_history: true,
                history_strip: HistoryMarkerStrip::None,
            }),
            ApiFormat::GoogleGenerateContent => Some(Self {
                tools_key: "tools",
                system_key: Some("systemInstruction"),
                history_key: "contents",
                leading_system_in_history: false,
                history_strip: HistoryMarkerStrip::None,
            }),
            ApiFormat::OpenAiResponses => Some(Self {
                tools_key: "tools",
                system_key: Some("instructions"),
                history_key: "input",
                leading_system_in_history: false,
                history_strip: HistoryMarkerStrip::None,
            }),
            ApiFormat::BedrockConverse => Some(Self {
                tools_key: "toolConfig",
                system_key: Some("system"),
                history_key: "messages",
                leading_system_in_history: false,
                history_strip: HistoryMarkerStrip::BedrockCachePoint,
            }),
            ApiFormat::TypeSafeSystemOne
            | ApiFormat::OpenRouterDecisions
            | ApiFormat::GoogleInteractions => None,
        }
    }
}

pub(super) struct WireSegmentAccumulator {
    layout: WireSegmentLayout,
    tools: Sha256,
    system: Sha256,
    history: Vec<Sha256>,
}

impl WireSegmentAccumulator {
    pub(super) fn new(layout: WireSegmentLayout) -> Self {
        let empty = Sha256::digest(b"");
        Self {
            layout,
            tools: empty,
            system: empty,
            history: Vec::new(),
        }
    }

    pub(super) fn finish(self) -> WireSegmentHashes {
        WireSegmentHashes {
            tools: self.tools,
            system: self.system,
            history: self.history,
        }
    }

    pub(super) fn serialize_field(
        &mut self,
        writer: &mut WireBodyWriter,
        key: &str,
        value: &Value,
    ) -> Result<(), serde_json::Error> {
        if key == self.layout.history_key
            && let Value::Array(items) = value
        {
            self.serialize_history_array(writer, items)?;
            return Ok(());
        }

        let is_tools = key == self.layout.tools_key;
        let is_system = self.layout.system_key == Some(key);
        let start = writer.bytes.len();
        writer.serialize_top_level_value(value)?;
        if is_tools {
            self.tools = sha256_slice(&writer.bytes[start..]);
        } else if is_system {
            self.system = sha256_slice(&writer.bytes[start..]);
        }
        Ok(())
    }

    fn serialize_history_array(
        &mut self,
        writer: &mut WireBodyWriter,
        items: &[Value],
    ) -> Result<(), serde_json::Error> {
        self.history.reserve(items.len());
        writer.literal(b"[");
        for (index, item) in items.iter().enumerate() {
            if index != 0 {
                writer.literal(b",");
            }
            if index == 0 && self.layout.leading_system_in_history && is_system_role(item) {
                let start = writer.bytes.len();
                writer.value(item)?;
                self.system = sha256_slice(&writer.bytes[start..]);
                continue;
            }
            let item_digest =
                serialize_and_hash_history_item(writer, item, self.layout.history_strip)?;
            let chained = chain_hash(self.history.last(), &item_digest);
            self.history.push(chained);
        }
        writer.literal(b"]");
        Ok(())
    }
}

fn serialize_and_hash_history_item(
    writer: &mut WireBodyWriter,
    item: &Value,
    strip: HistoryMarkerStrip,
) -> Result<Sha256, serde_json::Error> {
    if !needs_history_strip(item, strip) {
        let start = writer.bytes.len();
        writer.value(item)?;
        return Ok(sha256_slice(&writer.bytes[start..]));
    }

    let Some(fields) = item.as_object() else {
        let start = writer.bytes.len();
        writer.value(item)?;
        return Ok(sha256_slice(&writer.bytes[start..]));
    };

    let item_start = writer.bytes.len();
    let mut hasher = sha2::Sha256::new();
    writer.bytes.push(b'{');
    hasher.update(b"{");
    for (field_index, (key, value)) in fields.iter().enumerate() {
        if field_index != 0 {
            writer.bytes.push(b',');
            hasher.update(b",");
        }
        let key_start = writer.bytes.len();
        serde_json::to_writer(&mut writer.bytes, key)?;
        writer.bytes.push(b':');
        hasher.update(&writer.bytes[key_start..]);

        if key == "content"
            && let Value::Array(blocks) = value
        {
            serialize_and_hash_content_blocks(writer, &mut hasher, blocks, strip)?;
        } else {
            let value_start = writer.bytes.len();
            serde_json::to_writer(&mut writer.bytes, value)?;
            hasher.update(&writer.bytes[value_start..]);
        }
    }
    writer.bytes.push(b'}');
    hasher.update(b"}");
    writer.record(item_start);
    Ok(Sha256::from_bytes(hasher.finalize()).expect("sha256 output length"))
}

fn serialize_and_hash_content_blocks(
    writer: &mut WireBodyWriter,
    hasher: &mut sha2::Sha256,
    blocks: &[Value],
    strip: HistoryMarkerStrip,
) -> Result<(), serde_json::Error> {
    writer.bytes.push(b'[');
    hasher.update(b"[");
    let mut hashed_blocks = 0_usize;
    for (block_index, block) in blocks.iter().enumerate() {
        if block_index != 0 {
            writer.bytes.push(b',');
        }
        match strip {
            HistoryMarkerStrip::BedrockCachePoint if is_bedrock_cache_point(block) => {
                serde_json::to_writer(&mut writer.bytes, block)?;
            }
            HistoryMarkerStrip::AnthropicCacheControl
                if block
                    .as_object()
                    .is_some_and(|object| object.contains_key("cache_control")) =>
            {
                if hashed_blocks != 0 {
                    hasher.update(b",");
                }
                hashed_blocks += 1;
                let object = block.as_object().expect("checked object");
                serialize_object_stripping_key(writer, hasher, object, "cache_control")?;
            }
            _ => {
                if hashed_blocks != 0 {
                    hasher.update(b",");
                }
                hashed_blocks += 1;
                let start = writer.bytes.len();
                serde_json::to_writer(&mut writer.bytes, block)?;
                hasher.update(&writer.bytes[start..]);
            }
        }
    }
    writer.bytes.push(b']');
    hasher.update(b"]");
    Ok(())
}

fn serialize_object_stripping_key(
    writer: &mut WireBodyWriter,
    hasher: &mut sha2::Sha256,
    object: &Map<String, Value>,
    stripped_key: &str,
) -> Result<(), serde_json::Error> {
    writer.bytes.push(b'{');
    hasher.update(b"{");
    let mut hashed_fields = 0_usize;
    for (index, (key, value)) in object.iter().enumerate() {
        if index != 0 {
            writer.bytes.push(b',');
        }
        let field_start = writer.bytes.len();
        serde_json::to_writer(&mut writer.bytes, key)?;
        writer.bytes.push(b':');
        serde_json::to_writer(&mut writer.bytes, value)?;
        if key != stripped_key {
            if hashed_fields != 0 {
                hasher.update(b",");
            }
            hashed_fields += 1;
            hasher.update(&writer.bytes[field_start..]);
        }
    }
    writer.bytes.push(b'}');
    hasher.update(b"}");
    Ok(())
}

fn needs_history_strip(item: &Value, strip: HistoryMarkerStrip) -> bool {
    match strip {
        HistoryMarkerStrip::None => false,
        HistoryMarkerStrip::AnthropicCacheControl => item
            .get("content")
            .and_then(Value::as_array)
            .is_some_and(|blocks| {
                blocks.iter().any(|block| {
                    block
                        .as_object()
                        .is_some_and(|object| object.contains_key("cache_control"))
                })
            }),
        HistoryMarkerStrip::BedrockCachePoint => item
            .get("content")
            .and_then(Value::as_array)
            .is_some_and(|blocks| blocks.iter().any(is_bedrock_cache_point)),
    }
}

fn is_bedrock_cache_point(block: &Value) -> bool {
    block
        .as_object()
        .is_some_and(|object| object.len() == 1 && object.contains_key("cachePoint"))
}

fn is_system_role(item: &Value) -> bool {
    item.get("role").and_then(Value::as_str) == Some("system")
}

fn sha256_slice(bytes: &[u8]) -> Sha256 {
    Sha256::digest(bytes)
}

fn chain_hash(previous: Option<&Sha256>, item: &Sha256) -> Sha256 {
    let mut hasher = sha2::Sha256::new();
    if let Some(previous) = previous {
        hasher.update(previous.into_bytes());
    }
    hasher.update(item.into_bytes());
    Sha256::from_bytes(hasher.finalize()).expect("sha256 output length")
}
