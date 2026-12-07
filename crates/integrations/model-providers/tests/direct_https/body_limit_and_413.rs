use super::*;
use musteragent_model::{MAX_REQUEST_BODY_BYTES_PARAMETER, MIN_MAX_REQUEST_BODY_BYTES};

#[tokio::test]
async fn pre_send_body_budget_assertion_fails_typed_without_sending() {
    let server = MockProviderSse::start(ProviderSseScenario::successful(vec![
        ProviderSseFrame::new(
            "response.completed",
            r#"{"type":"response.completed","response":{"id":"resp_never_sent","usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}"#,
        ),
    ]))
    .await
    .expect("mock Provider");
    let provider = provider_for(server.endpoint(), Duration::from_secs(1));
    let mut req = request(fixture_model_provider_id(), fixture_model_entry_id());
    req.route.parameters.insert(
        DottedKey::new(MAX_REQUEST_BODY_BYTES_PARAMETER).expect("key"),
        ModelParameter::Int(MIN_MAX_REQUEST_BODY_BYTES as i64),
    );
    // Exceed the 1 MiB signed route body limit using two 600 KiB text parts
    // (each individual ModelText part stays under its 1 MiB contract cap).
    let chunk = "x".repeat(600 * 1024);
    req.input = vec![CanonicalMessage {
        role: CanonicalRole::User,
        content: vec![
            CanonicalContentPart::Text(model_text(&chunk)),
            CanonicalContentPart::Text(model_text(&chunk)),
        ],
        tool_calls: Vec::new(),
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    }];

    let events = provider.stream(req).collect::<Vec<_>>().await;
    assert_eq!(events.len(), 1, "expected one typed error: {events:?}");
    let Err(error) = &events[0] else {
        panic!("expected RequestBudgetViolation error, got {events:?}");
    };
    assert_eq!(error.safe_code, ProviderErrorCode::RequestBudgetViolation);
    assert_eq!(error.kind, ProviderErrorKind::InvalidRequest);
    assert!(!error.retryable);
    assert!(
        error
            .encoded_body_bytes
            .is_some_and(|bytes| bytes > MIN_MAX_REQUEST_BODY_BYTES),
        "expected encoded_body_bytes > 1 MiB, got {:?}",
        error.encoded_body_bytes
    );
    assert!(
        server.captured_requests().await.is_empty(),
        "pre-send budget violation must not transmit any HTTP request"
    );
    server.shutdown().await.expect("mock Provider shutdown");
}

#[tokio::test]
async fn pre_send_guard_enforces_plan_effective_max_body_bytes_below_route_limit() {
    let server = MockProviderSse::start(ProviderSseScenario::successful(vec![
        ProviderSseFrame::new(
            "response.completed",
            r#"{"type":"response.completed","response":{"id":"resp_never_sent","usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}"#,
        ),
    ]))
    .await
    .expect("mock Provider");
    let provider = provider_for(server.endpoint(), Duration::from_secs(1));
    let mut req = request(fixture_model_provider_id(), fixture_model_entry_id());
    // Signed route limit is generous (20 MiB), but the plan's effective limit
    // learned from a prior 413 in the Run is stricter (2 KiB).
    req.route.parameters.insert(
        DottedKey::new(MAX_REQUEST_BODY_BYTES_PARAMETER).expect("key"),
        ModelParameter::Int((20 * 1024 * 1024) as i64),
    );
    req.effective_max_body_bytes = Some(2 * 1024);
    req.input = vec![CanonicalMessage {
        role: CanonicalRole::User,
        content: vec![CanonicalContentPart::Text(model_text(
            &"z".repeat(4 * 1024),
        ))],
        tool_calls: Vec::new(),
        tool_call_id: None,
        tool_name: None,
        reasoning: None,
    }];

    let events = provider.stream(req).collect::<Vec<_>>().await;
    assert_eq!(events.len(), 1, "expected one typed error: {events:?}");
    let Err(error) = &events[0] else {
        panic!("expected RequestBudgetViolation error, got {events:?}");
    };
    assert_eq!(error.safe_code, ProviderErrorCode::RequestBudgetViolation);
    assert_eq!(error.kind, ProviderErrorKind::InvalidRequest);
    assert!(!error.retryable);
    assert!(
        error
            .encoded_body_bytes
            .is_some_and(|bytes| bytes > 2 * 1024 && bytes < 20 * 1024 * 1024),
        "expected encoded_body_bytes between 2 KiB and 20 MiB, got {:?}",
        error.encoded_body_bytes
    );
    assert!(
        server.captured_requests().await.is_empty(),
        "adapter must check the plan's effective limit and send 0 HTTP requests"
    );
    server.shutdown().await.expect("mock Provider shutdown");
}

#[tokio::test]
async fn http_413_and_anthropic_request_too_large_classify_across_every_api_format() {
    let formats = [
        ApiFormat::OpenAiResponses,
        ApiFormat::OpenAiChatCompletions,
        ApiFormat::AnthropicMessages,
        ApiFormat::GoogleGenerateContent,
        ApiFormat::GoogleInteractions,
        ApiFormat::BedrockConverse,
        ApiFormat::BedrockInvokeModel,
    ];
    for api_format in formats {
        let server = MockProviderSse::start(ProviderSseScenario::failure(
            413,
            r#"{"error":{"type":"request_too_large","message":"Payload Too Large"}}"#,
        ))
        .await
        .expect("mock 413 Provider");
        let provider = support::provider(server.endpoint(), api_format);
        let mut req = request(support::model_provider_id(), support::model_entry_id());
        req.route.api_format = api_format;
        req.reasoning_policy = ReasoningPolicy::Disabled;
        let events = provider.stream(req).collect::<Vec<_>>().await;
        let captured = server.captured_requests().await;
        assert_eq!(
            captured.len(),
            1,
            "format {api_format:?} should send one request"
        );
        let sent_len = captured[0].len() as u64;
        assert!(
            matches!(
                events.as_slice(),
                [Err(error)]
                    if error.safe_code == ProviderErrorCode::RequestTooLarge
                        && !error.retryable
                        && error.encoded_body_bytes == Some(sent_len)
            ),
            "format {api_format:?}: expected RequestTooLarge with encoded_body_bytes={sent_len}, got {events:?}"
        );
        server.shutdown().await.expect("shutdown 413 server");
    }

    // Anthropic request_too_large error type even on HTTP 400.
    let server = MockProviderSse::start(ProviderSseScenario::failure(
        400,
        r#"{"type":"error","error":{"type":"request_too_large","message":"Request exceeds the maximum size"}}"#,
    ))
    .await
    .expect("mock Anthropic request_too_large server");
    let provider = support::provider(server.endpoint(), ApiFormat::AnthropicMessages);
    let mut req = request(support::model_provider_id(), support::model_entry_id());
    req.route.api_format = ApiFormat::AnthropicMessages;
    req.reasoning_policy = ReasoningPolicy::Disabled;
    let events = provider.stream(req).collect::<Vec<_>>().await;
    let captured = server.captured_requests().await;
    assert_eq!(captured.len(), 1);
    let sent_len = captured[0].len() as u64;
    assert!(
        matches!(
            events.as_slice(),
            [Err(error)]
                if error.safe_code == ProviderErrorCode::RequestTooLarge
                    && !error.retryable
                    && error.encoded_body_bytes == Some(sent_len)
        ),
        "Anthropic request_too_large: got {events:?}"
    );
    server.shutdown().await.expect("shutdown Anthropic server");
}
