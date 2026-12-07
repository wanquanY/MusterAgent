use musteragent_model::{ApiFormat, ModelParameter};
use musteragent_runtime_model::CanonicalModelRequest;
use serde_json::{Value, json};

use crate::mapping::MappingError;

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
enum ApprovedRouteParameter {
    Temperature,
    TopP,
    FrequencyPenalty,
    PresencePenalty,
    Seed,
    TopK,
    ParallelToolCalls,
    ToolChoice,
}

impl ApprovedRouteParameter {
    fn for_format(format: ApiFormat, key: &str) -> Option<Self> {
        match format {
            ApiFormat::TypeSafeSystemOne | ApiFormat::OpenRouterDecisions => None,
            ApiFormat::OpenAiResponses | ApiFormat::OpenAiChatCompletions => match key {
                "temperature" => Some(Self::Temperature),
                "top_p" => Some(Self::TopP),
                "frequency_penalty" => Some(Self::FrequencyPenalty),
                "presence_penalty" => Some(Self::PresencePenalty),
                "seed" => Some(Self::Seed),
                "parallel_tool_calls" => Some(Self::ParallelToolCalls),
                "tool_choice" => Some(Self::ToolChoice),
                _ => None,
            },
            ApiFormat::AnthropicMessages
            | ApiFormat::GoogleGenerateContent
            | ApiFormat::GoogleInteractions
            | ApiFormat::BedrockInvokeModel => match key {
                "temperature" => Some(Self::Temperature),
                "top_p" => Some(Self::TopP),
                "top_k" => Some(Self::TopK),
                _ => None,
            },
            ApiFormat::BedrockConverse => match key {
                "temperature" => Some(Self::Temperature),
                "top_p" => Some(Self::TopP),
                _ => None,
            },
        }
    }

    const fn is_compression_tuning(self) -> bool {
        matches!(
            self,
            Self::Temperature
                | Self::TopP
                | Self::FrequencyPenalty
                | Self::PresencePenalty
                | Self::Seed
                | Self::TopK
        )
    }

    fn accepts(self, value: &ModelParameter) -> bool {
        match self {
            Self::Temperature | Self::TopP | Self::FrequencyPenalty | Self::PresencePenalty => {
                matches!(value, ModelParameter::Int(_) | ModelParameter::Double(_))
            }
            Self::Seed => matches!(value, ModelParameter::Int(_)),
            Self::TopK => matches!(value, ModelParameter::Int(value) if *value > 0),
            Self::ParallelToolCalls => matches!(value, ModelParameter::Bool(_)),
            Self::ToolChoice => matches!(
                value,
                ModelParameter::String(value)
                    if matches!(value.as_str(), "auto" | "none" | "required")
            ),
        }
    }

    const fn nested_wire_key(self, format: ApiFormat) -> Option<&'static str> {
        match (format, self) {
            (ApiFormat::GoogleGenerateContent | ApiFormat::BedrockConverse, Self::Temperature) => {
                Some("temperature")
            }
            (ApiFormat::GoogleGenerateContent | ApiFormat::BedrockConverse, Self::TopP) => {
                Some("topP")
            }
            (ApiFormat::GoogleGenerateContent, Self::TopK) => Some("topK"),
            (ApiFormat::GoogleInteractions, Self::Temperature) => Some("temperature"),
            (ApiFormat::GoogleInteractions, Self::TopP) => Some("top_p"),
            (ApiFormat::GoogleInteractions, Self::TopK) => Some("top_k"),
            _ => None,
        }
    }
}

include!(concat!(
    env!("OUT_DIR"),
    "/runtime_owned_route_parameters.rs"
));

/// Parsed value of one Runtime-owned signed route parameter.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub(crate) enum ParsedRuntimeOwnedParameter<'a> {
    ReasoningBudgetTokens(u64),
    ReasoningEffort(&'a str),
    RequestMaxBodyBytes(u64),
    VisionMaxBytesPerImage(u64),
    VisionMaxImagesPerRequest(usize),
    VisionMaxTotalImageBytes(u64),
}

/// Exhaustive typed parser for every key in
/// `contracts/runtime-owned-route-parameters.json`.
///
/// Adding a key to `runtime-owned-route-parameters.json` without a parser arm
/// here fails compilation. Adding a parser arm for a key missing from
/// `runtime-owned-route-parameters.json` also fails compilation because
/// `RuntimeOwnedRouteParameter` is generated strictly from that JSON contract.
pub(crate) fn parse_runtime_owned_parameter<'a>(
    parameter: RuntimeOwnedRouteParameter,
    route: &musteragent_model::ModelRoute,
    value: &'a ModelParameter,
) -> Result<ParsedRuntimeOwnedParameter<'a>, MappingError> {
    match parameter {
        RuntimeOwnedRouteParameter::ReasoningBudgetTokens => match value {
            ModelParameter::Int(tokens) if *tokens > 0 => Ok(
                ParsedRuntimeOwnedParameter::ReasoningBudgetTokens(*tokens as u64),
            ),
            _ => Err(MappingError::InvalidRouteConfiguration),
        },
        RuntimeOwnedRouteParameter::ReasoningEffort => match value {
            ModelParameter::String(effort) => {
                let trimmed = effort.trim();
                if trimmed.is_empty() {
                    Err(MappingError::InvalidRouteConfiguration)
                } else {
                    Ok(ParsedRuntimeOwnedParameter::ReasoningEffort(trimmed))
                }
            }
            _ => Err(MappingError::InvalidRouteConfiguration),
        },
        RuntimeOwnedRouteParameter::RequestMaxBodyBytes => {
            let profile = musteragent_model::RequestBodyProfile::from_route(route)
                .map_err(|_| MappingError::InvalidRouteConfiguration)?;
            Ok(ParsedRuntimeOwnedParameter::RequestMaxBodyBytes(
                profile.max_body_bytes,
            ))
        }
        RuntimeOwnedRouteParameter::VisionMaxBytesPerImage => {
            let profile = musteragent_model::VisionInputProfile::from_route(route)
                .map_err(|_| MappingError::InvalidRouteConfiguration)?;
            Ok(ParsedRuntimeOwnedParameter::VisionMaxBytesPerImage(
                profile.max_bytes_per_image,
            ))
        }
        RuntimeOwnedRouteParameter::VisionMaxImagesPerRequest => {
            let profile = musteragent_model::VisionInputProfile::from_route(route)
                .map_err(|_| MappingError::InvalidRouteConfiguration)?;
            Ok(ParsedRuntimeOwnedParameter::VisionMaxImagesPerRequest(
                profile.max_images_per_request,
            ))
        }
        RuntimeOwnedRouteParameter::VisionMaxTotalImageBytes => {
            let profile = musteragent_model::VisionInputProfile::from_route(route)
                .map_err(|_| MappingError::InvalidRouteConfiguration)?;
            Ok(ParsedRuntimeOwnedParameter::VisionMaxTotalImageBytes(
                profile.max_total_image_bytes,
            ))
        }
    }
}

fn is_runtime_owned_parameter(key: &str) -> bool {
    RuntimeOwnedRouteParameter::from_key(key).is_some()
}

pub(super) fn preflight_signed_route_parameters(
    request: &CanonicalModelRequest,
) -> Result<(), MappingError> {
    for (key, value) in &request.route.parameters {
        if let Some(runtime_owned) = RuntimeOwnedRouteParameter::from_key(key.as_str()) {
            let _ = parse_runtime_owned_parameter(runtime_owned, &request.route, value)?;
            continue;
        }
        let parameter = ApprovedRouteParameter::for_format(request.route.api_format, key.as_str())
            .ok_or(MappingError::InvalidRouteConfiguration)?;
        if !parameter.accepts(value) {
            return Err(MappingError::InvalidRouteConfiguration);
        }
    }
    Ok(())
}

pub(super) fn is_approved_compression_tuning(
    format: ApiFormat,
    key: &str,
    value: &ModelParameter,
) -> bool {
    ApprovedRouteParameter::for_format(format, key)
        .is_some_and(|parameter| parameter.is_compression_tuning() && parameter.accepts(value))
}

pub(super) fn apply_flat_signed_route_parameters(
    body: &mut Value,
    request: &CanonicalModelRequest,
) -> Result<(), MappingError> {
    if !matches!(
        request.route.api_format,
        ApiFormat::OpenAiResponses
            | ApiFormat::OpenAiChatCompletions
            | ApiFormat::AnthropicMessages
            | ApiFormat::BedrockInvokeModel
    ) {
        return Err(MappingError::InvalidCanonicalRequest);
    }
    let object = body.as_object_mut().ok_or(MappingError::JsonEncoding)?;
    if let Some(temperature) = request.temperature {
        object.insert("temperature".to_owned(), json!(temperature));
    }
    for (key, value) in &request.route.parameters {
        if is_runtime_owned_parameter(key.as_str()) {
            continue;
        }
        let parameter = ApprovedRouteParameter::for_format(request.route.api_format, key.as_str())
            .ok_or(MappingError::InvalidRouteConfiguration)?;
        if !parameter.accepts(value) {
            return Err(MappingError::InvalidRouteConfiguration);
        }
        object
            .entry(key.as_str().to_owned())
            .or_insert_with(|| parameter_value(value));
    }
    Ok(())
}

pub(super) fn apply_nested_signed_route_parameters(
    target: &mut Value,
    request: &CanonicalModelRequest,
) -> Result<(), MappingError> {
    let object = target.as_object_mut().ok_or(MappingError::JsonEncoding)?;
    for (key, value) in &request.route.parameters {
        if is_runtime_owned_parameter(key.as_str()) {
            continue;
        }
        let parameter = ApprovedRouteParameter::for_format(request.route.api_format, key.as_str())
            .ok_or(MappingError::InvalidRouteConfiguration)?;
        if !parameter.accepts(value) {
            return Err(MappingError::InvalidRouteConfiguration);
        }
        let wire_key = parameter
            .nested_wire_key(request.route.api_format)
            .ok_or(MappingError::InvalidRouteConfiguration)?;
        object
            .entry(wire_key.to_owned())
            .or_insert_with(|| parameter_value(value));
    }
    Ok(())
}

fn parameter_value(parameter: &ModelParameter) -> Value {
    match parameter {
        ModelParameter::Bool(value) => json!(value),
        ModelParameter::Int(value) => json!(value),
        ModelParameter::Double(value) => json!(value),
        ModelParameter::String(value) => json!(value),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::num::NonZeroU64;

    use musteragent_activity::ActivityKind;
    use musteragent_event_envelope::{ExecutionScope, RuntimeHome};
    use musteragent_identity::{
        ActivityId, AttemptId, AttemptNumber, ConversationId, CorrelationId, DottedKey,
        FencingToken, HomeEpoch, InvocationId, LeaseId, LedgerRecordId, ParticipantId, RunId,
        RuntimeSnapshotId, TenantId, UtcTimestamp, VersionedKey,
    };
    use musteragent_model::{
        ApiFormat, CredentialGrantRef, MAX_REQUEST_BODY_BYTES_PARAMETER, ModelEntryId,
        ModelParameter, ModelProviderId, ModelRoute, PricingVersionRef, ProviderStatePolicy,
    };
    use musteragent_run::{AttemptContext, InvocationContext, RunContext, WorkerId};
    use musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming;
    use musteragent_runtime_model::{
        CachePolicy, CanonicalContentPart, CanonicalMessage, CanonicalModelRequest, CanonicalRole,
        ModelInvocationRouteRole, ModelText, ReasoningPolicy,
    };
    use musteragent_runtime_snapshot::RunExecutionPolicySnapshot;
    use serde_json::{Value, json};

    use super::{
        ParsedRuntimeOwnedParameter, RUNTIME_OWNED_ROUTE_PARAMETERS, RuntimeOwnedRouteParameter,
        apply_flat_signed_route_parameters, apply_nested_signed_route_parameters,
        is_runtime_owned_parameter, parse_runtime_owned_parameter,
        preflight_signed_route_parameters,
    };
    use crate::MappingError;

    fn request_with_max_body(api_format: ApiFormat) -> CanonicalModelRequest {
        let tenant_id = TenantId::generate();
        let run_id = RunId::generate();
        let now = UtcTimestamp::from_unix_millis(1_700_000_000_000);
        let mut parameters = BTreeMap::new();
        parameters.insert(
            DottedKey::new(MAX_REQUEST_BODY_BYTES_PARAMETER).expect("key"),
            ModelParameter::Int(20 * 1024 * 1024),
        );
        parameters.insert(
            DottedKey::new("temperature").expect("key"),
            ModelParameter::Double(0.25),
        );
        CanonicalModelRequest {
            invocation: InvocationContext {
                invocation_id: InvocationId::generate(),
                run_context: RunContext {
                    tenant_id,
                    conversation_id: ConversationId::generate(),
                    activity_id: ActivityId::generate(),
                    activity_kind: ActivityKind::Chat,
                    run_id,
                    executor_participant_id: ParticipantId::generate(),
                    requested_by_participant_id: ParticipantId::generate(),
                    parent_run_id: None,
                    delegation_id: None,
                    execution_scope: ExecutionScope::Tenant { tenant_id },
                    control_home: RuntimeHome::Cloud,
                    execution_home: RuntimeHome::Cloud,
                    home_epoch: HomeEpoch::new(1).expect("home epoch"),
                    runtime_snapshot_id: RuntimeSnapshotId::generate(),
                },
                attempt_context: AttemptContext {
                    run_id,
                    attempt_id: AttemptId::generate(),
                    attempt_number: AttemptNumber::new(1).expect("attempt"),
                    worker_id: WorkerId::new("worker-1").expect("worker"),
                    lease_id: LeaseId::generate(),
                    fencing_token: FencingToken::new(1).expect("token"),
                    lease_expires_at: UtcTimestamp::from_unix_millis(1_700_000_060_000),
                },
                parent_invocation_id: None,
                causation_id: LedgerRecordId::generate(),
                correlation_id: CorrelationId::generate(),
                timing: InvocationExecutionTiming::LegacyFixed { deadline: now },
            },
            route_role: ModelInvocationRouteRole::Chat,
            route: ModelRoute {
                route_ref: VersionedKey::new("registry.chat@1").expect("route"),
                resolved_model_key: "test-model".to_owned(),
                model_provider_id: "019fa6de-38fd-7000-8000-000000000511"
                    .parse::<ModelProviderId>()
                    .expect("provider"),
                model_entry_id: "019fa6de-38fd-7000-8000-000000000512"
                    .parse::<ModelEntryId>()
                    .expect("entry"),
                api_format,
                adapter_version: VersionedKey::new("adapter@1").expect("adapter"),
                protocol_version: VersionedKey::new("protocol@1").expect("protocol"),
                context_window: NonZeroU64::new(32_768).expect("context"),
                max_output_tokens: NonZeroU64::new(4_096).expect("output"),
                capabilities: BTreeSet::new(),
                parameters,
                fallback_route_refs: Vec::new(),
                pricing_version_ref: PricingVersionRef::new("catalog:test@1").expect("pricing"),
                provider_state_policy: ProviderStatePolicy::Stateless,
            },
            credential_grant_ref: CredentialGrantRef::new("grant_test").expect("grant"),
            instructions: vec![ModelText::new("system").expect("text")],
            input: vec![CanonicalMessage {
                role: CanonicalRole::User,
                content: vec![CanonicalContentPart::Text(
                    ModelText::new("hello").expect("text"),
                )],
                tool_calls: Vec::new(),
                tool_call_id: None,
                tool_name: None,
                reasoning: None,
            }],
            runtime_events: Vec::new(),
            tools: Vec::new(),
            response_schema: None,
            continuation_ref: None,
            reasoning_policy: ReasoningPolicy::Disabled,
            cache_policy: CachePolicy::Disabled,
            stream_budget: RunExecutionPolicySnapshot::production_defaults().model_stream,
            max_output_tokens: NonZeroU64::new(1_024).expect("output"),
            temperature: None,
            effective_max_body_bytes: None,
        }
    }

    #[test]
    fn runtime_vision_limits_are_not_projected_to_provider_requests() {
        assert!(is_runtime_owned_parameter("request.max_body_bytes"));
        assert!(is_runtime_owned_parameter("vision.max_images_per_request"));
        assert!(is_runtime_owned_parameter("vision.max_bytes_per_image"));
        assert!(is_runtime_owned_parameter("vision.max_total_image_bytes"));
        assert!(!is_runtime_owned_parameter("temperature"));
    }

    #[test]
    fn request_max_body_bytes_is_accepted_by_preflight_and_stripped_from_wire_bodies() {
        for format in [
            ApiFormat::OpenAiResponses,
            ApiFormat::OpenAiChatCompletions,
            ApiFormat::AnthropicMessages,
            ApiFormat::BedrockInvokeModel,
        ] {
            let request = request_with_max_body(format);
            preflight_signed_route_parameters(&request).expect("preflight accepts");
            let mut body = json!({});
            apply_flat_signed_route_parameters(&mut body, &request).expect("flat apply");
            assert!(body.get(MAX_REQUEST_BODY_BYTES_PARAMETER).is_none());
            assert_eq!(body.get("temperature"), Some(&json!(0.25)));
        }
        for format in [
            ApiFormat::GoogleGenerateContent,
            ApiFormat::GoogleInteractions,
            ApiFormat::BedrockConverse,
        ] {
            let request = request_with_max_body(format);
            preflight_signed_route_parameters(&request).expect("preflight accepts");
            let mut config = json!({});
            apply_nested_signed_route_parameters(&mut config, &request).expect("nested apply");
            assert!(config.get(MAX_REQUEST_BODY_BYTES_PARAMETER).is_none());
            assert_eq!(config.get("temperature"), Some(&json!(0.25)));
        }
    }

    #[test]
    fn compiled_runtime_owned_parameters_match_contract_sorted_and_unique() {
        let contract: Value = serde_json::from_str(include_str!(
            "../../../../contracts/runtime-owned-route-parameters.json"
        ))
        .expect("contract json");
        assert_eq!(
            contract["schema_version"],
            "musteragent.runtime-owned-route-parameters.v1"
        );
        let expected: Vec<&str> = contract["parameters"]
            .as_array()
            .expect("parameters array")
            .iter()
            .map(|entry| entry.as_str().expect("parameter string"))
            .collect();
        assert_eq!(RUNTIME_OWNED_ROUTE_PARAMETERS, expected.as_slice());
        assert!(
            RUNTIME_OWNED_ROUTE_PARAMETERS
                .windows(2)
                .all(|pair| pair[0] < pair[1]),
            "compiled Runtime-owned route parameters must stay strictly sorted and unique"
        );
        for key in RUNTIME_OWNED_ROUTE_PARAMETERS {
            assert!(is_runtime_owned_parameter(key));
        }
    }

    #[test]
    fn unknown_runtime_like_route_parameters_fail_preflight_closed() {
        for unknown in [
            "request.unknown_limit",
            "vision.unknown_limit",
            "runtime.extra",
        ] {
            assert!(!is_runtime_owned_parameter(unknown));
            let mut request = request_with_max_body(ApiFormat::OpenAiResponses);
            request.route.parameters.insert(
                DottedKey::new(unknown).expect("unknown key"),
                ModelParameter::Int(1),
            );
            assert!(matches!(
                preflight_signed_route_parameters(&request),
                Err(MappingError::InvalidRouteConfiguration)
            ));
        }
    }

    fn verify_runtime_owned_contract_bijection(
        json_keys: &[&str],
        parser_keys: &[&str],
    ) -> Result<(), String> {
        let json_set: BTreeSet<&str> = json_keys.iter().copied().collect();
        let parser_set: BTreeSet<&str> = parser_keys.iter().copied().collect();
        let missing_parsers: Vec<&str> = json_set.difference(&parser_set).copied().collect();
        if !missing_parsers.is_empty() {
            return Err(format!(
                "JSON contract key(s) {:?} have no typed parser: add exhaustive arm(s) in \
                 crates/integrations/model-providers/src/route_parameters.rs::parse_runtime_owned_parameter",
                missing_parsers
            ));
        }
        let missing_from_json: Vec<&str> = parser_set.difference(&json_set).copied().collect();
        if !missing_from_json.is_empty() {
            return Err(format!(
                "Typed parser key(s) {:?} are absent from \
                 contracts/runtime-owned-route-parameters.json: \
                 add them in sorted order to the JSON contract or remove the unused parser",
                missing_from_json
            ));
        }
        Ok(())
    }

    #[test]
    fn runtime_owned_contract_enum_is_exhaustive_and_parses_every_key() {
        let parser_keys: Vec<&str> = RuntimeOwnedRouteParameter::ALL
            .iter()
            .map(|parameter| parameter.as_str())
            .collect();
        verify_runtime_owned_contract_bijection(RUNTIME_OWNED_ROUTE_PARAMETERS, &parser_keys)
            .expect("JSON contract and typed RuntimeOwnedRouteParameter enum must match exactly");

        let extra_json_err = verify_runtime_owned_contract_bijection(
            &["reasoning_effort", "request.unparsed_key"],
            &["reasoning_effort"],
        )
        .expect_err("extra json key must fail bijection");
        assert!(extra_json_err.contains("parse_runtime_owned_parameter"));

        let extra_parser_err = verify_runtime_owned_contract_bijection(
            &["reasoning_effort"],
            &["reasoning_effort", "request.orphan_parser"],
        )
        .expect_err("extra parser key must fail bijection");
        assert!(extra_parser_err.contains("runtime-owned-route-parameters.json"));

        // Exercise every generated variant with valid and out-of-range/malformed values.
        let mut request = request_with_max_body(ApiFormat::OpenAiResponses);
        request
            .route
            .capabilities
            .insert(DottedKey::new("input.image").expect("cap"));
        request.route.parameters.insert(
            DottedKey::new("reasoning_budget_tokens").expect("key"),
            ModelParameter::Int(2048),
        );
        request.route.parameters.insert(
            DottedKey::new("reasoning_effort").expect("key"),
            ModelParameter::String("high".to_owned()),
        );
        request.route.parameters.insert(
            DottedKey::new("vision.max_images_per_request").expect("key"),
            ModelParameter::Int(10),
        );
        request.route.parameters.insert(
            DottedKey::new("vision.max_bytes_per_image").expect("key"),
            ModelParameter::Int(5 * 1024 * 1024),
        );
        request.route.parameters.insert(
            DottedKey::new("vision.max_total_image_bytes").expect("key"),
            ModelParameter::Int(20 * 1024 * 1024),
        );
        preflight_signed_route_parameters(&request).expect("valid runtime-owned parameters");
        for parameter in RuntimeOwnedRouteParameter::ALL {
            let key = DottedKey::new(parameter.as_str()).expect("key");
            let value = request.route.parameters.get(&key).expect("present");
            let parsed = parse_runtime_owned_parameter(*parameter, &request.route, value)
                .expect("typed parse");
            match (parameter, parsed) {
                (
                    RuntimeOwnedRouteParameter::ReasoningBudgetTokens,
                    ParsedRuntimeOwnedParameter::ReasoningBudgetTokens(2048),
                )
                | (
                    RuntimeOwnedRouteParameter::ReasoningEffort,
                    ParsedRuntimeOwnedParameter::ReasoningEffort("high"),
                )
                | (
                    RuntimeOwnedRouteParameter::RequestMaxBodyBytes,
                    ParsedRuntimeOwnedParameter::RequestMaxBodyBytes(20_971_520),
                )
                | (
                    RuntimeOwnedRouteParameter::VisionMaxBytesPerImage,
                    ParsedRuntimeOwnedParameter::VisionMaxBytesPerImage(5_242_880),
                )
                | (
                    RuntimeOwnedRouteParameter::VisionMaxImagesPerRequest,
                    ParsedRuntimeOwnedParameter::VisionMaxImagesPerRequest(10),
                )
                | (
                    RuntimeOwnedRouteParameter::VisionMaxTotalImageBytes,
                    ParsedRuntimeOwnedParameter::VisionMaxTotalImageBytes(20_971_520),
                ) => {}
                other => panic!("unexpected parsed value: {other:?}"),
            }
        }

        // Invalid values for Runtime-owned keys must fail preflight instead of being silently stripped.
        for (bad_key, bad_val) in [
            ("reasoning_budget_tokens", ModelParameter::Int(0)),
            ("reasoning_effort", ModelParameter::String("   ".to_owned())),
            ("request.max_body_bytes", ModelParameter::Int(512)),
            ("vision.max_images_per_request", ModelParameter::Int(999)),
        ] {
            let mut bad = request.clone();
            bad.route
                .parameters
                .insert(DottedKey::new(bad_key).expect("key"), bad_val);
            assert!(
                matches!(
                    preflight_signed_route_parameters(&bad),
                    Err(MappingError::InvalidRouteConfiguration)
                ),
                "malformed Runtime-owned key {bad_key} must fail preflight"
            );
        }
    }
}
