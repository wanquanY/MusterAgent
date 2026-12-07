//! Shared native transport/normalization; policy supervision stays at Home.
use super::*;
mod keepalive;

impl DirectModelProvider {
    pub(super) fn stream_prepared(
        &self,
        request: CanonicalModelRequest,
        prepared: PreparedDirectRequest,
        control: Option<Arc<execution::ModelControl>>,
        observation: Option<musteragent_runtime_model::ModelCallObservationHandle>,
    ) -> ModelEventStream<'_> {
        Box::pin(stream! {
            let stream_budget = request.stream_budget;
            let PreparedDirectRequest { provider_revision, client, endpoint, mut outbound, mut encoded_body_bytes, credential_lease, timing, wire_credit, mut recovery_headers, .. } = prepared;
            if let Some(lease) = credential_lease
                && let Err(error) = lease.refresh(self, &mut outbound, &mut recovery_headers).await {
                yield Err(error);
                return;
            }
            let mut shared = match self.acquire_dependency(&request, &endpoint, provider_revision.as_deref()).await {
                Ok(permit) => permit,
                Err(error) => { yield Err(error); return; }
            };
            // `total_timeout` is retained as the endpoint registry's stable
            // wire field, but it bounds only connection plus response-header
            // startup. An active response stream has no wall-clock ceiling.
            if let Some(control) = &control
                && let Err(error) = control.will_dispatch() {
                yield Err(error);
                return;
            }
            let mut google_continuation = match google_continuation::ContinuationRequest::prepare(&outbound, request.route.api_format, endpoint.origin.is_gateway()) {
                Ok(value) => value,
                Err(error) => { yield Err(error); return; }
            };
            timing.sending();
            let response_start_deadline = Instant::now() + endpoint.total_timeout;
            let mut response = match timeout_at(response_start_deadline, outbound.send(client.clone())).await {
                Ok(Ok(value)) => value,
                Ok(Err(mut error)) => {
                    if endpoint.origin.is_gateway() && error.safe_code == ProviderErrorCode::TransportFailed {
                        error.safe_code = ProviderErrorCode::GatewayUnavailable;
                    }
                    dependency_recovery::observe(shared.take(), Some(&error)).await;
                    yield Err(error);
                    return;
                }
                Err(_) => {
                    tracing::warn!(provider.failure = "response_start_timeout", "Model response did not start");
                    let mut error = timeout_error();
                    if endpoint.origin.is_gateway() { error.safe_code = ProviderErrorCode::GatewayUnavailable; }
                    dependency_recovery::observe(shared.take(), Some(&error)).await;
                    yield Err(error);
                    return;
                }
            };
            drop(wire_credit);
            timing.headers();
            let (resolved, recovered) = match self.resolve_existing_response(&request, &endpoint, &recovery_headers, response).await {
                Ok(response) => response,
                Err(error) => {
                    if error.safe_code == ProviderErrorCode::ExistingInvocationFailed
                        && let Some(control) = &control
                        && let Err(error) = control.terminal_observed() {
                        yield Err(error);
                        return;
                    }
                    // Accepted/pending is not remote-stop proof. A missing or
                    // failed lookup must never open provider retry/fallback.
                    dependency_recovery::observe(shared.take(), Some(&error)).await;
                    yield Err(error);
                    return;
                }
            };
            response = resolved;
            if !response.status().is_success() {
                if let Some(control) = &control
                    && let Err(error) = control.terminal_observed() {
                    yield Err(error);
                    return;
                }
                let mut error = http_status_error(
                    request.route.api_format,
                    endpoint.origin.is_gateway(),
                    response,
                    stream_budget
                        .max_event_bytes
                        .get()
                        .min(MAX_PROVIDER_ERROR_BODY_BYTES),
                ).await;
                annotate_capacity_error(&request, &mut error, encoded_body_bytes);
                dependency_recovery::observe_upstream(shared.take(), &mut error).await;
                yield Err(error);
                return;
            }
            // A success status is startup admission only. Shared health is
            // published once from the terminal generation outcome below; an
            // interrupted or cancelled stream publishes no health claim.
            let invocation_ref = format!(
                "invocation-{}",
                request.invocation.invocation_id
            );
            let publish_disclosed_reasoning =
                request.reasoning_policy == ReasoningPolicy::Summary
                    && request
                        .route
                        .capabilities
                        .iter()
                        .any(|capability| capability.as_str() == "reasoning_summary");
            let normalizer_result = ProviderNormalizer::new(
                request.route.api_format,
                ModelRouteRef::from_key(request.route.route_ref.clone()),
                request.route.resolved_model_key.clone(),
                invocation_ref,
            )
            .and_then(|normalizer| normalizer.with_stream_budget(stream_budget))
            .and_then(|normalizer| normalizer.with_tool_definitions(&request.tools))
            .map(|normalizer| {
                normalizer
                    .with_route_capabilities(&request.route.capabilities)
                    .with_gateway(endpoint.origin.is_gateway())
                    .with_disclosed_reasoning_output(publish_disclosed_reasoning)
            });
            let mut state = ModelStreamState::default();
            let recovery_profile =
                DirectProviderRecoveryProfile::for_api_format(request.route.api_format);
            let mut normalizer_slot: Option<ProviderNormalizer> = None;
            // Every exit from this block is the single terminal outcome of the
            // physical generation; the shared dependency observation is
            // published once from `outcome` after the block.
            let outcome: Result<(), ProviderError> = 'generation: {
            let normalizer = match normalizer_result {
                Ok(mut value) => {
                    value.observe_response_headers(response.headers());
                    normalizer_slot.insert(value)
                }
                Err(_) => break 'generation Err(protocol_error()),
            };
            if recovery_profile.wire_protocol == DirectProviderWireProtocol::AwsEventStream {
                let mut raw = response.bytes_stream();
                let mut buffer = BytesMut::new();
                let mut decoder = MessageFrameDecoder::new();
                let mut total_wire_bytes = 0_u64;
                let mut provider_event_count = 0_u32;
                loop {
                    let next = match timeout_at(
                        Instant::now() + endpoint.read_timeout,
                        raw.next(),
                    ).await {
                        Ok(value) => value,
                        Err(_) => {
                            tracing::warn!(provider.failure = "stream_read_idle_timeout", "Model transport became inactive");
                            break 'generation Err(timeout_error());
                        }
                    };
                    match next {
                        Some(Ok(chunk)) => {
                            timing.transport_bytes(!chunk.is_empty());
                            let Ok(chunk_bytes) = u64::try_from(chunk.len()) else {
                                break 'generation Err(protocol_error());
                            };
                            total_wire_bytes = match total_wire_bytes.checked_add(chunk_bytes) {
                                Some(value) if value <= stream_budget.max_total_bytes.get() => value,
                                _ => {
                                    break 'generation Err(protocol_error());
                                }
                            };
                            if buffer.len().saturating_add(chunk.len())
                                > stream_budget.max_event_bytes.get()
                            {
                                break 'generation Err(protocol_error());
                            }
                            buffer.extend_from_slice(&chunk);
                            loop {
                                match decoder.decode_frame(&mut buffer) {
                                    Ok(DecodedFrame::Complete(message)) => {
                                        provider_event_count =
                                            match provider_event_count.checked_add(1) {
                                                Some(value)
                                                    if value <= stream_budget.max_events.get() =>
                                                {
                                                    value
                                                }
                                                _ => {
                                                    break 'generation Err(protocol_error());
                                                }
                                            };
                                        let (event_name, value) = match decode_aws_message(
                                            &message,
                                            request.route.api_format,
                                            stream_budget.max_event_bytes.get(),
                                        ) {
                                            Ok(value) => value,
                                            Err(()) => {
                                                break 'generation Err(retryable_protocol_error());
                                            }
                                        };
                                        timing.provider_event();
                                        let event_subtype = provider_event_subtype(&value);
                                        let events = match normalizer.observe(
                                            Some(&event_name),
                                            value,
                                        ) {
                                            Ok(value) => value,
                                            Err(error) => {
                                                tracing::warn!(
                                                    provider.failure = "response_normalization",
                                                    api_format = ?request.route.api_format,
                                                    event_name,
                                                    event_subtype = event_subtype.as_deref().unwrap_or(""),
                                                    provider.protocol_error = error.telemetry_kind().as_str(),
                                                    "Model Provider response normalization failed"
                                                );
                                                break 'generation Err(finish_error(error));
                                            }
                                        };
                                        for mut event in events {
                                            if let ModelStreamEvent::ResponseError(error) = &mut event
                                            {
                                                annotate_capacity_error(&request, error, encoded_body_bytes);
                                                existing_response::classify_terminal_error(error, recovered);
                                                dependency_recovery::observe_upstream(shared.take(), error).await;
                                            }
                                            if let Err(error) = state.accept(&event) {
                                                tracing::warn!(
                                                    provider.failure = "canonical_stream_validation",
                                                    api_format = ?request.route.api_format,
                                                    event_name,
                                                    provider.protocol_error = canonical_error_kind(error).as_str(),
                                                    "Model Provider canonical stream validation failed"
                                                );
                                                break 'generation Err(retryable_protocol_error());
                                            }
                                            if matches!(event, ModelStreamEvent::ResponseCompleted { .. } | ModelStreamEvent::ResponseError(_))
                        && let Some(control) = &control
                        && let Err(error) = control.terminal_observed() {
                        break 'generation Err(error);
                    }
                    timing.canonical(&event);
                                            yield Ok(event);
                                        }
                                    }
                                    Ok(DecodedFrame::Incomplete) => break,
                                    Err(_) => {
                                        // A corrupt frame on the wire: retry the attempt.
                                        break 'generation Err(retryable_protocol_error());
                                    }
                                }
                            }
                        }
                        Some(Err(_)) => {
                            break 'generation Err(provider_error(
                                ProviderErrorKind::Transport,
                                ProviderErrorCode::TransportFailed,
                                true,
                                None,
                            ));
                        }
                        None => break,
                    }
                }
                if !buffer.is_empty() {
                    // EOF inside a syntactically incomplete AWS frame is a
                    // transport interruption. A fully received malformed
                    // frame is still rejected above as a protocol violation.
                    break 'generation Err(transport_interruption());
                }
            } else {
                let mut provider_event_count = 0_u32;
                let mut total_wire_bytes = 0_u64;
                loop {
                let raw = response.bytes_stream();
                let transport_timing = &timing;
                let budgeted = stream! {
                    futures_util::pin_mut!(raw);
                    loop {
                        // Measure transport activity before SSE decoding: a
                        // comment heartbeat or a partial frame is still a read.
                        // Canonical progress has its own Agent Loop deadline.
                        let next = match timeout_at(Instant::now() + endpoint.read_timeout, raw.next()).await {
                            Ok(Some(next)) => next,
                            Ok(None) => break,
                            Err(_) => {
                                tracing::warn!(provider.failure = "stream_read_idle_timeout", "Model transport became inactive");
                                yield Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "model transport inactive"));
                                return;
                            }
                        };
                        match next {
                            Ok(chunk) => {
                                transport_timing.transport_bytes(!chunk.is_empty());
                                let Ok(chunk_bytes) = u64::try_from(chunk.len()) else {
                                    yield Err(std::io::Error::other("provider chunk size overflow"));
                                    return;
                                };
                                total_wire_bytes = match total_wire_bytes.checked_add(chunk_bytes) {
                                    Some(value) if value <= stream_budget.max_total_bytes.get() => value,
                                    _ => {
                                        yield Err(std::io::Error::other(
                                            "provider stream cumulative byte budget exceeded",
                                        ));
                                        return;
                                    }
                                };
                                yield Ok(chunk);
                            }
                            Err(error) => {
                                http_clients::transport_error(&error);
                                yield Err(std::io::Error::other(error));
                                return;
                            }
                        }
                    }
                };
                let mut events = Box::pin(budgeted).eventsource();
                loop {
                    let next = events.next().await;
                    let Some(frame) = next else {
                        break;
                    };
                    let frame = match frame {
                        Ok(value) => value,
                        Err(EventStreamError::Transport(error)) => {
                            break 'generation Err(if error.kind() == std::io::ErrorKind::TimedOut {
                                timeout_error()
                            } else {
                                transport_interruption()
                            });
                        }
                        Err(EventStreamError::Utf8(_) | EventStreamError::Parser(_)) => {
                            break 'generation Err(protocol_error());
                        }
                    };
                    provider_event_count = match provider_event_count.checked_add(1) {
                        Some(value) if value <= stream_budget.max_events.get() => value,
                        _ => {
                            break 'generation Err(protocol_error());
                        }
                    };
                    if frame.data.len() > stream_budget.max_event_bytes.get() {
                        break 'generation Err(protocol_error());
                    }
                    let mut keepalive_with_data = false;
                    match keepalive::classify(&frame.event, &frame.data) {
                        Ok(true) => continue,
                        Ok(false) => {},
                        Err(()) => {
                            keepalive_with_data = true;
                            // Report protocol shape only; never log response
                            // contents, timestamps, credentials or tool args.
                            let keys = serde_json::from_str::<Value>(&frame.data).ok()
                                .and_then(|v| v.as_object().map(|m| m.keys().filter(|k| k.len() <= 32
                                    && k.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b)))
                                    .take(12).cloned().collect::<Vec<_>>()));
                            // A "keepalive" carrying data is processed as an
                            // ordinary frame: content is never silently dropped.
                            tracing::info!(provider.keepalive="extra_fields", metadata_keys=?keys,
                                "Named keepalive carried payload fields; processed as data");
                        }
                    }
                    timing.provider_event();
                    if frame.data.trim() == "[DONE]" {
                        let terminal = match normalizer.finish() {
                            Ok(value) => value,
                            Err(error) => {
                                tracing::warn!(
                                    provider.failure = "response_finish",
                                    api_format = ?request.route.api_format,
                                    provider.protocol_error = error.telemetry_kind().as_str(),
                                    "Model Provider response normalization failed"
                                );
                                break 'generation Err(finish_error(error));
                            }
                        };
                        for mut event in terminal {
                            if let ModelStreamEvent::ResponseError(error) = &mut event {
                                annotate_capacity_error(&request, error, encoded_body_bytes);
                                existing_response::classify_terminal_error(error, recovered);
                                dependency_recovery::observe_upstream(shared.take(), error).await;
                            }
                            if let Err(error) = state.accept(&event) {
                                tracing::warn!(
                                    provider.failure = "canonical_stream_validation",
                                    api_format = ?request.route.api_format,
                                    provider.protocol_error = canonical_error_kind(error).as_str(),
                                    "Model Provider canonical stream validation failed"
                                );
                                break 'generation Err(retryable_protocol_error());
                            }
                            if matches!(event, ModelStreamEvent::ResponseCompleted { .. } | ModelStreamEvent::ResponseError(_))
                        && let Some(control) = &control
                        && let Err(error) = control.terminal_observed() {
                        break 'generation Err(error);
                    }
                    timing.canonical(&event);
                            yield Ok(event);
                        }
                        break;
                    }
                    let value: Value = match serde_json::from_str(&frame.data) {
                        Ok(value) => value,
                        Err(_) => {
                            // `data: ping` and similar non-JSON keepalives.
                            tracing::info!(provider.frame = "non_json_ignored", bytes = frame.data.len(),
                                "Ignored a non-JSON stream frame");
                            continue;
                        }
                    };
                    let event_name = frame.event.as_str();
                    let event_subtype = provider_event_subtype(&value);
                    let dispatch_name = (!keepalive_with_data).then_some(event_name);
                    let normalized = match normalizer.observe(dispatch_name, value) {
                        Ok(value) => value,
                        Err(error) => {
                            tracing::warn!(
                                provider.failure = "response_normalization",
                                api_format = ?request.route.api_format,
                                event_name,
                                event_subtype = event_subtype.as_deref().unwrap_or(""),
                                provider.protocol_error = error.telemetry_kind().as_str(),
                                "Model Provider response normalization failed"
                            );
                            break 'generation Err(finish_error(error));
                        }
                    };
                    for mut event in normalized {
                        if let ModelStreamEvent::ResponseError(error) = &mut event {
                            annotate_capacity_error(&request, error, encoded_body_bytes);
                            existing_response::classify_terminal_error(error, recovered);
                            dependency_recovery::observe_upstream(shared.take(), error).await;
                        }
                        if let Err(error) = state.accept(&event) {
                            tracing::warn!(
                                provider.failure = "canonical_stream_validation",
                                api_format = ?request.route.api_format,
                                event_name,
                                provider.protocol_error = canonical_error_kind(error).as_str(),
                                "Model Provider canonical stream validation failed"
                            );
                            break 'generation Err(retryable_protocol_error());
                        }
                        if matches!(event, ModelStreamEvent::ResponseCompleted { .. } | ModelStreamEvent::ResponseError(_))
                        && let Some(control) = &control
                        && let Err(error) = control.terminal_observed() {
                        break 'generation Err(error);
                    }
                    timing.canonical(&event);
                        yield Ok(event);
                    }
                }
                drop(events);
                let Some(proof) = normalizer.take_google_continuation() else { break; };
                let Some(continuation) = google_continuation.as_mut() else {
                    break 'generation Err(protocol_error());
                };
                let (next, next_encoded_body_bytes) = match continuation.next(request.route.api_format, proof) {
                    Ok(next) => next,
                    Err(error) => break 'generation Err(error),
                };
                encoded_body_bytes = next_encoded_body_bytes;
                // This is a new, provider-proven hop of the same generation,
                // never a retry of an uncertain request. Supervision and the
                // cumulative byte/event budgets span the complete generation.
                response = match timeout_at(Instant::now() + endpoint.total_timeout, client.execute(next)).await {
                    Ok(Ok(response)) => response,
                    Ok(Err(error)) => break 'generation Err(http_clients::transport_error(&error)),
                    Err(_) => break 'generation Err(timeout_error()),
                };
                if !response.status().is_success() {
                    let mut error = http_status_error(request.route.api_format, false, response, stream_budget.max_event_bytes.get().min(MAX_PROVIDER_ERROR_BODY_BYTES)).await;
                    annotate_capacity_error(&request, &mut error, encoded_body_bytes);
                    break 'generation Err(error);
                }
                }
            }
            if !state.is_terminal() {
                let terminal = match normalizer.finish() {
                    Ok(value) => value,
                    Err(error) => {
                        tracing::warn!(
                            provider.failure = "response_finish",
                            api_format = ?request.route.api_format,
                            provider.protocol_error = error.telemetry_kind().as_str(),
                            "Model Provider response normalization failed"
                        );
                        break 'generation Err(finish_error(error));
                    }
                };
                for mut event in terminal {
                    if let ModelStreamEvent::ResponseError(error) = &mut event {
                        annotate_capacity_error(&request, error, encoded_body_bytes);
                        existing_response::classify_terminal_error(error, recovered);
                        dependency_recovery::observe_upstream(shared.take(), error).await;
                    }
                    if let Err(error) = state.accept(&event) {
                        tracing::warn!(
                            provider.failure = "canonical_stream_validation",
                            api_format = ?request.route.api_format,
                            provider.protocol_error = canonical_error_kind(error).as_str(),
                            "Model Provider canonical stream validation failed"
                        );
                        break 'generation Err(retryable_protocol_error());
                    }
                    if matches!(event, ModelStreamEvent::ResponseCompleted { .. } | ModelStreamEvent::ResponseError(_))
                        && let Some(control) = &control
                        && let Err(error) = control.terminal_observed() {
                        break 'generation Err(error);
                    }
                    timing.canonical(&event);
                    yield Ok(event);
                }
            }
            Ok(())
            };
            if let (Some(handle), Some(normalizer)) = (observation.as_ref(), normalizer_slot.as_ref()) {
                if let Some(cache) = normalizer.cache_observation() {
                    let _ = handle.record_cache_observation(cache);
                }
                if let Some(dropped) = normalizer.reasoning_dropped() {
                    let _ = handle.record_reasoning_dropped(dropped.clone());
                }
            }
            match outcome {
                Ok(()) => {
                    // A terminal canonical ResponseError already published its
                    // own outcome above; `take` makes this completion write
                    // the health observation at most once.
                    dependency_recovery::observe(shared.take(), None).await;
                }
                Err(mut error) => {
                    if recovered {
                        // Replaying an accepted result is lookup, not a fresh
                        // inference. An interrupted/malformed replay must not
                        // enter ordinary dependency retries with a new key.
                        error = crate::existing_invocation::failure(ProviderErrorCode::ExistingInvocationLookupFailed);
                    }
                    // An interrupted connection to our own gateway carries no
                    // observation about its upstream provider. Typed terminal
                    // frames already published their upstream evidence above.
                    if endpoint.origin.is_gateway() && matches!(error.safe_code,
                        ProviderErrorCode::TransportFailed | ProviderErrorCode::DeadlineExceeded) {
                        error.safe_code = ProviderErrorCode::GatewayUnavailable;
                    }
                    dependency_recovery::observe(shared.take(), Some(&error)).await;
                    yield Err(error);
                }
            }
        })
    }
}

fn annotate_capacity_error(
    request: &CanonicalModelRequest,
    error: &mut ProviderError,
    encoded_body_bytes: u64,
) {
    match error.safe_code {
        ProviderErrorCode::RequestTooLarge => {
            error.encoded_body_bytes = Some(encoded_body_bytes);
            tracing::warn!(
                invocation_id = %request.invocation.invocation_id,
                provider.request_too_large = true,
                model.request.body_bytes = encoded_body_bytes,
                model.route.model_key = %request.route.resolved_model_key,
                "Model Provider rejected request body as too large"
            );
        }
        ProviderErrorCode::ContextWindowExceeded => {
            error.encoded_body_bytes = Some(encoded_body_bytes);
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::future::Future;
    use std::num::NonZeroU64;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use axum::Router;
    use axum::http::{HeaderMap, HeaderValue, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::post;
    use futures_util::StreamExt as _;
    use musteragent_activity::ActivityKind;
    use musteragent_event_envelope::{ExecutionScope, RuntimeHome};
    use musteragent_identity::{
        ActivityId, AttemptId, AttemptNumber, ConversationId, CorrelationId, FencingToken,
        HomeEpoch, InvocationId, LeaseId, LedgerRecordId, ParticipantId, RunId, RuntimeSnapshotId,
        TenantId, UtcTimestamp, VersionedKey,
    };
    use musteragent_model::{
        ApiFormat, CredentialGrantRef, ModelEntryId, ModelProviderId, ModelRoute,
        PricingVersionRef, ProviderStatePolicy,
    };
    use musteragent_run::{AttemptContext, InvocationContext, RunContext, WorkerId};
    use musteragent_runtime_model::dependency_recovery::{
        DependencyAdmission, DependencyFuture, DependencyObservation, DependencyPermit,
        DependencyRecoveryState, ModelDependencyKey, ModelDependencyRecoveryStore,
    };
    use musteragent_runtime_model::{
        CachePolicy, CanonicalContentPart, CanonicalMessage, CanonicalModelRequest, CanonicalRole,
        ModelCallObservation, ModelCallObservationHandle, ModelInvocationRouteRole, ModelText,
        ProviderErrorCode, ReasoningPolicy,
    };
    use secrecy::SecretString;
    use url::Url;

    use crate::{
        ContentResolver, ContentResolverError, CredentialMaterial, CredentialResolver,
        CredentialResolverError, DirectModelProvider, ProviderAdapterConfig, ProviderEndpoint,
        ProviderEndpointOrigin, ResolvedContent, StaticEndpointRegistry,
    };

    struct TestCredentials;
    impl CredentialResolver for TestCredentials {
        fn resolve<'a>(
            &'a self,
            _grant_ref: &'a CredentialGrantRef,
            _route: &'a ModelRoute,
            _route_role: ModelInvocationRouteRole,
            _invocation_id: InvocationId,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<CredentialMaterial, CredentialResolverError>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(async {
                Ok(CredentialMaterial::ApiKey(SecretString::from(
                    "unit-test-secret",
                )))
            })
        }
    }

    struct EmptyContent;
    impl ContentResolver for EmptyContent {
        fn resolve<'a>(
            &'a self,
            _tenant_id: TenantId,
            _content_ref: &'a musteragent_content_ref::ContentRef,
        ) -> Pin<Box<dyn Future<Output = Result<ResolvedContent, ContentResolverError>> + Send + 'a>>
        {
            Box::pin(async { Err(ContentResolverError::NotFound) })
        }
    }

    struct CountingRecoveryStore {
        endpoint_state: Mutex<DependencyRecoveryState>,
        credential_state: Mutex<DependencyRecoveryState>,
        observations: Mutex<Vec<DependencyObservation>>,
    }

    impl CountingRecoveryStore {
        fn with_pending_endpoint_probe() -> Self {
            let mut endpoint_state = DependencyRecoveryState::default();
            let t0 = UtcTimestamp::from_unix_millis(1_000);
            let permit = match endpoint_state
                .acquire(InvocationId::generate(), t0, Duration::from_secs(5))
                .expect("seed acquire")
            {
                DependencyAdmission::Ready(permit) => permit,
                other => panic!("expected proceed permit, got {other:?}"),
            };
            endpoint_state
                .observe(
                    permit,
                    DependencyObservation::Unavailable {
                        retry_after_ms: Some(1_000),
                    },
                    t0,
                )
                .expect("seed outage");
            Self {
                endpoint_state: Mutex::new(endpoint_state),
                credential_state: Mutex::new(DependencyRecoveryState::default()),
                observations: Mutex::new(Vec::new()),
            }
        }

        fn scope(&self, key: &ModelDependencyKey) -> &Mutex<DependencyRecoveryState> {
            if key.model_entry_id.is_some() {
                &self.endpoint_state
            } else {
                &self.credential_state
            }
        }
    }

    impl ModelDependencyRecoveryStore for CountingRecoveryStore {
        fn acquire<'a>(
            &'a self,
            key: &'a ModelDependencyKey,
            invocation_id: InvocationId,
            lifetime: Duration,
        ) -> DependencyFuture<'a, DependencyAdmission> {
            Box::pin(async move {
                // Past the seeded 1s cooldown so the endpoint scope issues a probe permit.
                let now = UtcTimestamp::from_unix_millis(10_000);
                self.scope(key)
                    .lock()
                    .expect("state lock")
                    .acquire(invocation_id, now, lifetime)
            })
        }

        fn observe<'a>(
            &'a self,
            key: &'a ModelDependencyKey,
            permit: DependencyPermit,
            observation: DependencyObservation,
        ) -> DependencyFuture<'a, ()> {
            Box::pin(async move {
                self.observations
                    .lock()
                    .expect("observations lock")
                    .push(observation);
                let now = UtcTimestamp::from_unix_millis(10_001);
                self.scope(key)
                    .lock()
                    .expect("state lock")
                    .observe(permit, observation, now)?;
                Ok(())
            })
        }
    }

    async fn ok_sse_handler() -> impl IntoResponse {
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-type",
            HeaderValue::from_static("text/event-stream"),
        );
        (StatusCode::OK, headers, "")
    }

    #[tokio::test]
    async fn normalizer_construction_failure_emits_one_error_and_one_dependency_observation() {
        let app = Router::new().route("/v1/messages", post(ok_sse_handler));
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

        let provider_id: ModelProviderId = "019fa6de-38fd-7000-8000-000000000901"
            .parse()
            .expect("provider id");
        let entry_id: ModelEntryId = "019fa6de-38fd-7000-8000-000000000902"
            .parse()
            .expect("entry id");
        let endpoint = ProviderEndpoint {
            model_provider_id: provider_id,
            model_entry_id: entry_id,
            api_format: ApiFormat::AnthropicMessages,
            invocation_url: Url::parse(&format!("http://{addr}/v1/messages")).expect("url"),
            connect_timeout: Duration::from_secs(2),
            read_timeout: Duration::from_secs(2),
            total_timeout: Duration::from_secs(4),
            anthropic_version: Some("2023-06-01".to_owned()),
            aws_region: None,
            origin: ProviderEndpointOrigin::Direct,
        };
        let store = Arc::new(CountingRecoveryStore::with_pending_endpoint_probe());
        let provider = DirectModelProvider::new(
            Arc::new(StaticEndpointRegistry::new([endpoint], true).expect("registry")),
            Arc::new(TestCredentials),
            Arc::new(EmptyContent),
            ProviderAdapterConfig::default(),
        )
        .expect("provider")
        .with_dependency_recovery(store.clone());

        let tenant_id = TenantId::generate();
        let run_id = RunId::generate();
        let request = CanonicalModelRequest {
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
                    home_epoch: HomeEpoch::new(1).expect("epoch"),
                    runtime_snapshot_id: RuntimeSnapshotId::generate(),
                },
                attempt_context: AttemptContext {
                    attempt_id: AttemptId::generate(),
                    run_id,
                    attempt_number: AttemptNumber::new(1).expect("attempt"),
                    worker_id: WorkerId::new("streaming-unit-worker").expect("worker"),
                    lease_id: LeaseId::generate(),
                    fencing_token: FencingToken::new(1).expect("fence"),
                    lease_expires_at: UtcTimestamp::from_unix_millis(60_000),
                },
                parent_invocation_id: None,
                causation_id: LedgerRecordId::generate(),
                correlation_id: CorrelationId::generate(),
                timing: musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming::LegacyFixed {
                    deadline: UtcTimestamp::from_unix_millis(60_000),
                },
            },
            route: ModelRoute {
                route_ref: VersionedKey::new("model.route.streaming-test@1").expect("route ref"),
                resolved_model_key: "claude-sonnet-5-5".to_owned(),
                model_provider_id: provider_id,
                model_entry_id: entry_id,
                api_format: ApiFormat::AnthropicMessages,
                adapter_version: VersionedKey::new("adapter@1").expect("adapter"),
                protocol_version: VersionedKey::new("protocol@1").expect("protocol"),
                context_window: NonZeroU64::new(32_768).expect("ctx"),
                max_output_tokens: NonZeroU64::new(4_096).expect("out"),
                capabilities: BTreeSet::new(),
                parameters: BTreeMap::new(),
                fallback_route_refs: Vec::new(),
                pricing_version_ref: PricingVersionRef::new("catalog:pricing.test@1")
                    .expect("pricing"),
                provider_state_policy: ProviderStatePolicy::Stateless,
            },
            route_role: ModelInvocationRouteRole::Chat,
            credential_grant_ref: CredentialGrantRef::new("grant_streaming_test").expect("grant"),
            continuation_ref: None,
            runtime_events: Vec::new(),
            instructions: vec![ModelText::new("Be helpful.").expect("sys")],
            input: vec![CanonicalMessage {
                role: CanonicalRole::User,
                content: vec![CanonicalContentPart::Text(
                    ModelText::new("Hello").expect("user"),
                )],
                tool_calls: Vec::new(),
                tool_call_id: None,
                tool_name: None,
                reasoning: None,
            }],
            tools: Vec::new(),
            response_schema: None,
            reasoning_policy: ReasoningPolicy::Disabled,
            cache_policy: CachePolicy::Disabled,
            stream_budget:
                musteragent_runtime_snapshot::RunExecutionPolicySnapshot::production_defaults()
                    .model_stream,
            max_output_tokens: NonZeroU64::new(256).expect("out"),
            temperature: None,
            effective_max_body_bytes: None,
        };

        let prepared = provider.prepare_request(&request).await.expect("prepare");

        // Force `ProviderNormalizer::new` to fail after HTTP 200 inside `'generation`.
        let mut failing_request = request;
        failing_request.route.resolved_model_key.clear();

        let handle = ModelCallObservationHandle::new();
        let events = tokio::time::timeout(
            Duration::from_secs(4),
            provider
                .stream_prepared(failing_request, prepared, None, Some(handle.clone()))
                .collect::<Vec<_>>(),
        )
        .await
        .expect("stream must terminate promptly");

        let _ = shutdown_tx.send(());
        server.await.expect("server join");

        assert_eq!(events.len(), 1);
        assert!(matches!(
            &events[0],
            Err(error) if error.safe_code == ProviderErrorCode::ProtocolViolation
        ));
        assert_eq!(
            *store.observations.lock().expect("observations"),
            vec![DependencyObservation::Abandoned]
        );
        assert_eq!(handle.snapshot(), ModelCallObservation::default());
    }
}
