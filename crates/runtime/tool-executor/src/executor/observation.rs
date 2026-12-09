use super::*;
use musteragent_execution_liveness::StopReason;

#[derive(Clone, Copy)]
pub(super) enum ObservationFailure {
    Query(ErrorCode),
    Execution(StopReason),
    StoppedOutcomeUnknown(StopReason),
}
impl ObservationFailure {
    fn is_execution_window_expiration(self) -> bool {
        matches!(
            self,
            Self::Execution(
                StopReason::StartupExpired
                    | StopReason::IdleExpired
                    | StopReason::BusinessDeadlineExpired
                    | StopReason::PostExitDrainExpired
            ) | Self::StoppedOutcomeUnknown(
                StopReason::StartupExpired
                    | StopReason::IdleExpired
                    | StopReason::BusinessDeadlineExpired
                    | StopReason::PostExitDrainExpired
            )
        )
    }
    fn code(self) -> ErrorCode {
        match self {
            Self::Query(code) => code,
            Self::StoppedOutcomeUnknown(reason) => Self::Execution(reason).code(),
            Self::Execution(
                StopReason::RequestTimedOut
                | StopReason::StartupExpired
                | StopReason::IdleExpired
                | StopReason::BusinessDeadlineExpired
                | StopReason::PostExitDrainExpired,
            ) => ErrorCode::DependencyTimeout,
            Self::Execution(_) => ErrorCode::DependencyUnavailable,
        }
    }
    /// What the supervisor observed, with the window that expired and its
    /// length (execution-liveness §12.6). `windows` is the call's sealed
    /// liveness policy; without it the window length is not stated.
    pub(super) fn message(
        self,
        windows: Option<
            musteragent_runtime_contract::execution_liveness::ExecutionLivenessWindows,
        >,
    ) -> String {
        let stop = match self {
            Self::StoppedOutcomeUnknown(_) => {
                "It was stopped; whether it changed anything before stopping is unknown."
            }
            _ => "Whether it is still running or changed anything is unknown.",
        };
        let reason = match self {
            Self::Query(ErrorCode::DependencyTimeout) => {
                return "Checking the tool's result timed out, so its external result could not be confirmed.".to_owned();
            }
            Self::Query(code) => {
                return format!(
                    "Checking the tool's result failed ({}), so its external result could not be confirmed.",
                    code.as_str()
                );
            }
            Self::Execution(reason) | Self::StoppedOutcomeUnknown(reason) => reason,
        };
        format!("{} {stop}", stop_summary(reason, windows))
    }
}

/// What a supervision stop observed, with the expired window and its length
/// from the call's sealed policy (execution-liveness §12.6).
pub(super) fn stop_summary(
    reason: StopReason,
    windows: Option<musteragent_runtime_contract::execution_liveness::ExecutionLivenessWindows>,
) -> String {
    let within = |pick: fn(
        &musteragent_runtime_contract::execution_liveness::ExecutionLivenessWindows,
    ) -> std::time::Duration| {
        windows.map_or(String::new(), |windows| {
            format!(" within {} s", pick(&windows).as_secs().max(1))
        })
    };
    let silence = windows.map_or(String::new(), |windows| {
        format!(" for {} s", windows.idle.as_secs().max(1))
    });
    match reason {
        StopReason::StartupExpired => format!(
            "The tool did not confirm it had started{} (startup window).",
            within(|w| w.startup)
        ),
        StopReason::IdleExpired => format!(
            "The tool stopped showing activity: no output or progress{silence} (idle window)."
        ),
        StopReason::BusinessDeadlineExpired => {
            "The tool reached the deadline set for this task.".to_owned()
        }
        StopReason::PostExitDrainExpired => format!(
            "The tool finished, but handing over its result did not complete{} (result delivery window).",
            within(|w| w.post_exit_drain)
        ),
        StopReason::RequestTimedOut => format!(
            "A request the tool made did not get a response{}.",
            within(|w| w.observation_request)
        ),
        _ => "The tool stopped being observed before its result was confirmed.".to_owned(),
    }
}

fn failed_feedback(error: &musteragent_runtime_contract::ErrorInfo) -> serde_json::Value {
    let mut feedback = serde_json::json!({
        "ok": false,
        "outcome": "failed",
        "error": {
            "code": error.code.as_str(),
            "message": error.safe_message.as_str(),
            "retryable": error.retryable,
        }
    });
    if !error.retryable {
        feedback["error"]["next_step"] = serde_json::Value::String(
            "Do not repeat this identical call. Use the message to change the arguments, \
             or change the environment first (for example create what is missing), then continue."
                .to_owned(),
        );
    }
    feedback
}

// The supervisor's persisted window expiration is the stop cause. A native
// failure observed during cleanup remains evidence, but cannot rename that
// cause. RequestTimedOut/ExecutionFailed originate at the adapter and retain
// its more specific error. Receipt-query failures are a separate observation.
fn unknown_error_feedback(
    reason: &SafeDisplayText,
    observed: Option<&musteragent_runtime_contract::ErrorInfo>,
    failure: Option<ObservationFailure>,
    windows: Option<musteragent_runtime_contract::execution_liveness::ExecutionLivenessWindows>,
) -> serde_json::Value {
    let (code, message) =
        if let Some(failure) = failure.filter(|failure| failure.is_execution_window_expiration()) {
            (failure.code().as_str(), failure.message(windows))
        } else if let Some(error) = observed {
            (error.code.as_str(), error.safe_message.as_str().to_owned())
        } else {
            (
                failure.map_or("tool_outcome_unknown", |failure| failure.code().as_str()),
                reason.as_str().to_owned(),
            )
        };
    serde_json::json!({ "code": code, "message": message, "retryable": false })
}

// Cancellation records this invocation's terminal cause. It is not a current
// observation of effects committed independently before or during the wait.
fn cancelled_feedback(reason: CancelReason) -> serde_json::Value {
    let mut guidance = String::from(
        "This operation was cancelled. Cancellation does not prove that earlier completed actions were rolled back or that the environment remained unchanged while the operation was pending. Before describing the current state, inspect it through its original owner rather than treating earlier observations as current. Use the cancellation reason and the original request scope to decide whether any follow-up is appropriate.",
    );
    if reason == CancelReason::UserRequested {
        guidance.push_str(
            " The user cancelled this action. Do not repeat it or request the same approval again unless a new user request authorizes it.",
        );
    }
    serde_json::json!({
        "ok": false,
        "cancelled": format!("{reason:?}"),
        "guidance": guidance,
    })
}

impl DurableToolExecutor {
    pub(super) async fn reconciliation_feedback(
        &self,
        call: &PlannedToolCall,
        material: &ToolExecutionMaterial,
        durable: &DurableToolInvocation,
    ) -> Result<ToolExecutionOutcome, LoopPortError> {
        let outcome = durable
            .recorded_outcome
            .as_ref()
            .filter(|outcome| matches!(outcome, ToolTerminalOutcome::Indeterminate { .. }))
            .ok_or_else(|| port(ErrorCode::InternalInvariantViolated, false))?;
        self.message_for_outcome(call, material, durable, outcome)
            .await
    }

    pub(super) async fn materialize_outcome(
        &self,
        call: &PlannedToolCall,
        material: &ToolExecutionMaterial,
        durable: &DurableToolInvocation,
        outcome: &ToolTerminalOutcome,
    ) -> Result<ToolExecutionOutcome, PhysicalToolError> {
        self.message_for_outcome(call, material, durable, outcome)
            .await
            .map_err(PhysicalToolError::from)
    }

    pub(super) async fn message_for_outcome(
        &self,
        call: &PlannedToolCall,
        material: &ToolExecutionMaterial,
        durable: &DurableToolInvocation,
        outcome: &ToolTerminalOutcome,
    ) -> Result<ToolExecutionOutcome, LoopPortError> {
        self.message_for_outcome_with_query_error(call, material, durable, outcome, None)
            .await
    }

    pub(super) async fn message_for_outcome_with_query_error(
        &self,
        call: &PlannedToolCall,
        material: &ToolExecutionMaterial,
        durable: &DurableToolInvocation,
        outcome: &ToolTerminalOutcome,
        query_error: Option<ErrorCode>,
    ) -> Result<ToolExecutionOutcome, LoopPortError> {
        self.message_for_outcome_with_failure(
            call,
            material,
            durable,
            outcome,
            query_error.map(ObservationFailure::Query),
        )
        .await
    }

    pub(super) async fn message_for_outcome_with_failure(
        &self,
        call: &PlannedToolCall,
        material: &ToolExecutionMaterial,
        durable: &DurableToolInvocation,
        outcome: &ToolTerminalOutcome,
        failure: Option<ObservationFailure>,
    ) -> Result<ToolExecutionOutcome, LoopPortError> {
        let result = self
            .message_for_outcome_with_failure_inner(call, material, durable, outcome, failure)
            .await;
        if let Err(error) = &result {
            record_materialization_error(error.code);
        }
        result
    }

    async fn message_for_outcome_with_failure_inner(
        &self,
        call: &PlannedToolCall,
        material: &ToolExecutionMaterial,
        durable: &DurableToolInvocation,
        outcome: &ToolTerminalOutcome,
        failure: Option<ObservationFailure>,
    ) -> Result<ToolExecutionOutcome, LoopPortError> {
        if durable.recorded_outcome.as_ref() != Some(outcome) {
            return Err(port(ErrorCode::InternalInvariantViolated, false));
        }
        let windows = material
            .tool
            .manifest
            .execution_policy
            .liveness()
            .map(|policy| policy.windows());
        let authorized = match outcome {
            ToolTerminalOutcome::SucceededWithAuthorizedContent {
                authorized_content, ..
            } => authorized_content.as_slice(),
            _ => &[],
        };
        let content = match outcome {
            ToolTerminalOutcome::Succeeded(result)
            | ToolTerminalOutcome::SucceededWithAuthorizedContent { result, .. } => {
                if result.result_schema != material.tool.manifest.output_schema {
                    return Err(port(ErrorCode::ContentIntegrityFailed, false));
                }
                let bytes = self
                    .content
                    .read(material.run_context.tenant_id, &result.result_ref)
                    .await
                    .map_err(port_from_content_read)?;
                if bytes.len() <= MAX_INLINE_TOOL_RESULT_BYTES {
                    let inline = String::from_utf8(bytes)
                        .ok()
                        .map(escape_unsupported_model_controls)
                        .filter(|text| text.len() <= MAX_INLINE_TOOL_RESULT_BYTES);
                    if let Some(text) = inline {
                        self.success_content(material, authorized, text).await?
                    } else {
                        text_content(content_reference_json(result.result_ref.clone()))?
                    }
                } else {
                    text_content(content_reference_json(result.result_ref.clone()))?
                }
            }
            ToolTerminalOutcome::Failed { error, diagnostic_result, .. } => {
                self.failure_feedback(
                    material,
                    failed_feedback(error),
                    diagnostic_result.as_ref(),
                ).await?
            }
            ToolTerminalOutcome::Cancelled(reason) =>
                text_content(cancelled_feedback(*reason).to_string())?,
            ToolTerminalOutcome::Indeterminate { reason, observed_error, diagnostic_result, .. } => self.failure_feedback(
                material,
                serde_json::json!({
                    "ok": false,
                    "error": unknown_error_feedback(reason, observed_error.as_ref(), failure, windows),
                    "observed_error": observed_error.as_ref().map(|error| serde_json::json!({
                        "code": error.code.as_str(),
                        "message": error.safe_message.as_str(),
                        "retryable": false,
                    })),
                    "outcome": "unknown",
                    "tool_invocation_id": durable.invocation.invocation_id.to_string(),
                    "may_have_been_applied": durable.invocation.effect != musteragent_policy::Effect::Read,
                    "uncertainty_reason": reason.as_str(),
                    "observation_failure": failure.map(|failure| failure.message(windows)),
                    "stop_confirmed": matches!(failure, Some(ObservationFailure::StoppedOutcomeUnknown(_))),
                    "guidance": "The external result could not be confirmed. Inspect the operation or its target before repeating an action that could have side effects; choose the next step using this observation."
                }),
                diagnostic_result.as_ref(),
            ).await?,
        };
        let message = CanonicalMessage {
            role: CanonicalRole::Tool,
            content,
            tool_calls: Vec::new(),
            tool_call_id: Some(call.call_id.clone()),
            tool_name: Some(call.name.clone()),
            reasoning: None,
        };
        message
            .validate()
            .map_err(|_| port(ErrorCode::InternalInvariantViolated, false))?;
        let terminal = match outcome {
            ToolTerminalOutcome::Succeeded(_)
            | ToolTerminalOutcome::SucceededWithAuthorizedContent { .. } => {
                DurableToolCompletion::Succeeded
            }
            ToolTerminalOutcome::Failed { error, .. } => {
                DurableToolCompletion::Failed { code: error.code }
            }
            ToolTerminalOutcome::Cancelled(_) => DurableToolCompletion::Cancelled,
            ToolTerminalOutcome::Indeterminate { .. } => DurableToolCompletion::Indeterminate,
        };
        Ok(ToolExecutionOutcome::Completed {
            message: Box::new(message),
            terminal,
        })
    }

    pub(super) async fn success_content(
        &self,
        material: &ToolExecutionMaterial,
        authorized: &[ContentRef],
        text: String,
    ) -> Result<Vec<CanonicalContentPart>, LoopPortError> {
        if matches!(
            material.tool.manifest.key.as_str(),
            "files.read@5" | "files.read@6"
        ) {
            return self.file_input_content(material, authorized, text).await;
        }
        // The durable completion grants image access. A growing platform list
        // of native tool names cannot decide which plugins may return images.
        let authorized_images = material.tool.manifest.wire_name.as_str() != "vision_analyze";
        let images = if authorized_images {
            result_images::from_tool_result(&text, authorized)?
        } else {
            let output: VisionToolOutput = serde_json::from_str(&text)
                .map_err(|_| port(ErrorCode::ContentIntegrityFailed, false))?;
            if output.mode != "native_primary" {
                return text_content(text);
            }
            output
                .image_refs
                .into_iter()
                .map(VisionToolContentRef::decode)
                .collect::<Result<Vec<_>, _>>()?
        };
        if images.is_empty() {
            return text_content(text);
        }
        let active_model =
            active_pinned_model(&material.model, material.active_model_route_ordinal)
                .ok_or_else(|| port(ErrorCode::RuntimeSnapshotInvalid, false))?;
        if !pinned_model_supports_vision(&active_model) {
            // Text-only routes keep the explicitly authorized image references
            // available to the normal vision-analysis capability.
            if authorized_images {
                return text_content(text);
            }
            return Err(port(ErrorCode::ContentIntegrityFailed, false));
        }
        let mut content = text_content(text)?;
        for image_ref in images {
            if !image_ref
                .media_type
                .as_str()
                .split(';')
                .next()
                .unwrap_or_default()
                .to_ascii_lowercase()
                .starts_with("image/")
            {
                return Err(port(ErrorCode::ContentIntegrityFailed, false));
            }
            let bytes = self
                .content
                .read(material.run_context.tenant_id, &image_ref)
                .await
                .map_err(|_| port(ErrorCode::ContentIntegrityFailed, false))?;
            verify_content(&image_ref, &bytes)
                .map_err(|_| port(ErrorCode::ContentIntegrityFailed, false))?;
            content.push(CanonicalContentPart::Image(image_ref));
        }
        Ok(content)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_feedback_preserves_all_original_causes_and_observation_limits() {
        for (reason, expected) in [
            (CancelReason::UserRequested, "UserRequested"),
            (CancelReason::ConversationArchived, "ConversationArchived"),
            (CancelReason::ParentCancelled, "ParentCancelled"),
            (CancelReason::PolicyRevoked, "PolicyRevoked"),
            (CancelReason::SystemShutdown, "SystemShutdown"),
            (
                CancelReason::CoordinationInterrupted,
                "CoordinationInterrupted",
            ),
        ] {
            let feedback = cancelled_feedback(reason);
            assert_eq!(feedback["ok"], false);
            assert_eq!(feedback["cancelled"], expected);
            let guidance = feedback["guidance"].as_str().unwrap();
            assert!(guidance.contains("Cancellation does not prove"));
            assert!(guidance.contains("earlier completed actions were rolled back"));
            assert!(guidance.contains("environment remained unchanged"));
            assert!(guidance.contains("inspect it through its original owner"));
            assert!(feedback.get("ready").is_none());
            assert!(feedback.get("retryable").is_none());
        }
    }

    #[test]
    fn only_explicit_user_cancellation_carries_the_user_request_boundary() {
        let user = cancelled_feedback(CancelReason::UserRequested);
        let guidance = user["guidance"].as_str().unwrap();
        assert!(guidance.contains("The user cancelled this action."));
        assert!(guidance.contains("unless a new user request authorizes it"));
        for reason in [
            CancelReason::ConversationArchived,
            CancelReason::ParentCancelled,
            CancelReason::PolicyRevoked,
            CancelReason::SystemShutdown,
            CancelReason::CoordinationInterrupted,
        ] {
            let feedback = cancelled_feedback(reason);
            let guidance = feedback["guidance"].as_str().unwrap();
            assert!(!guidance.contains("The user cancelled"));
            assert!(!guidance.contains("a new user request"));
            assert!(guidance.contains("Use the cancellation reason"));
        }
    }

    #[test]
    fn stop_cause_and_native_failure_remain_distinct_for_feedback_and_replay() {
        let reason = SafeDisplayText::new("result not confirmed").unwrap();
        let native = musteragent_runtime_contract::ErrorInfo {
            code: ErrorCode::CapabilityUnavailable,
            category: ErrorCode::CapabilityUnavailable.category(),
            retryable: false,
            safe_message: SafeDisplayText::new("native HTTP 404 during cleanup").unwrap(),
            dependency_ref: None,
            diagnostic_ref: None,
        };
        for stop in [
            StopReason::StartupExpired,
            StopReason::IdleExpired,
            StopReason::BusinessDeadlineExpired,
            StopReason::PostExitDrainExpired,
        ] {
            for failure in [
                ObservationFailure::Execution(stop),
                ObservationFailure::StoppedOutcomeUnknown(stop),
            ] {
                let feedback = unknown_error_feedback(&reason, Some(&native), Some(failure), None);
                assert_eq!(feedback["code"], "dependency_timeout");
                assert_eq!(feedback["retryable"], false);
                assert_ne!(feedback["message"], native.safe_message.as_str());
            }
        }
        for failure in [
            ObservationFailure::Execution(StopReason::ExecutionFailed),
            ObservationFailure::Query(ErrorCode::DependencyTimeout),
        ] {
            let feedback = unknown_error_feedback(&reason, Some(&native), Some(failure), None);
            assert_eq!(feedback["code"], "capability_unavailable");
            assert_eq!(feedback["message"], native.safe_message.as_str());
        }
        assert_eq!(native.code, ErrorCode::CapabilityUnavailable);
        assert_eq!(
            native.safe_message.as_str(),
            "native HTTP 404 during cleanup"
        );
    }

    #[test]
    fn unavailable_result_storage_is_recoverable_without_fabricating_tool_failure() {
        use super::super::support::port_from_content_read;
        use musteragent_runtime_content::ContentStoreError;
        let error = port_from_content_read(ContentStoreError::Unavailable);
        assert_eq!(error.code, ErrorCode::ContentUnavailable);
        assert!(error.retryable);
        for cause in [
            ContentStoreError::NotFound,
            ContentStoreError::HashMismatch,
            ContentStoreError::LengthMismatch,
        ] {
            let error = port_from_content_read(cause);
            assert_eq!(error.code, ErrorCode::ContentIntegrityFailed);
            assert!(!error.retryable);
        }
    }

    #[test]
    fn a_supervision_stop_names_the_window_and_its_length() {
        let windows =
            musteragent_runtime_contract::execution_liveness::ExecutionLivenessWindows::for_idle_window(
                std::time::Duration::from_secs(60),
            );
        let idle = ObservationFailure::StoppedOutcomeUnknown(StopReason::IdleExpired)
            .message(Some(windows));
        assert_eq!(
            idle,
            "The tool stopped showing activity: no output or progress for 60 s (idle window). It was stopped; whether it changed anything before stopping is unknown."
        );
        let startup =
            ObservationFailure::Execution(StopReason::StartupExpired).message(Some(windows));
        assert!(
            startup.starts_with(
                "The tool did not confirm it had started within 60 s (startup window)."
            )
        );
        assert!(startup.ends_with("Whether it is still running or changed anything is unknown."));
        // Without the sealed policy the cause is still stated, only the length is not.
        assert!(
            stop_summary(StopReason::IdleExpired, None)
                .ends_with("no output or progress (idle window).")
        );
    }
}
