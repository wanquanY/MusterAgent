use musteragent_content_ref::{ContentRef, Sha256};
use musteragent_identity::{
    AttemptId, CapabilityProviderId, InteractionId, InvocationId, ToolCallId,
};
use musteragent_policy::Effect;
use musteragent_runtime_contract::{
    CancelReason, ErrorCode, ErrorInfo, OpaqueExternalRef, RetryDisposition, SafeDisplayText,
    ToolDurableOutcomeTelemetry, ToolEndedBy, ToolUnknownCause,
};

use crate::ToolKey;

/// Tool Invocation facts with explicit external-side-effect recovery semantics.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ToolEvent {
    /// Executor choice committed before a sandbox Job can be dispatched.
    SandboxRouted {
        invocation_id: InvocationId,
        route: musteragent_sandbox::SandboxRouteRecord,
    },
    InvocationRequested {
        invocation_id: InvocationId,
        tool_call_id: ToolCallId,
        tool_key: ToolKey,
        effect: Effect,
        request_ref: ContentRef,
        timing: musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming,
    },
    InvocationWaitingInteraction {
        invocation_id: InvocationId,
        interaction_id: InteractionId,
    },
    InvocationStarted {
        invocation_id: InvocationId,
        execution_attempt_id: AttemptId,
        capability_provider_id: CapabilityProviderId,
        /// Physical execution budget committed at start. `None` is retained
        /// only for decoding historical records written before this fact was
        /// added to the persistence protocol.
        execution_timing:
            Option<musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming>,
    },
    InvocationSucceeded {
        invocation_id: InvocationId,
        result_ref: ContentRef,
        result_hash: Sha256,
        provider_request_ref: Option<OpaqueExternalRef>,
        /// Immutable content explicitly introduced by this successful Tool.
        /// These references become available to later Tool calls in the same
        /// Run; result JSON alone never expands content authority.
        authorized_content: Vec<ContentRef>,
    },
    InvocationFailed {
        invocation_id: InvocationId,
        error: ErrorInfo,
        retry_disposition: RetryDisposition,
        /// Optional immutable structured receipt for a failed execution.
        /// Its schema remains pinned by the Tool invocation/result row.
        diagnostic_result_ref: Option<ContentRef>,
        diagnostic_result_hash: Option<Sha256>,
    },
    InvocationIndeterminate {
        invocation_id: InvocationId,
        reason: SafeDisplayText,
        reconciliation_ref: OpaqueExternalRef,
        observed_error: Option<ErrorInfo>,
        diagnostic_result_ref: Option<ContentRef>,
        diagnostic_result_hash: Option<Sha256>,
    },
    InvocationCancelled {
        invocation_id: InvocationId,
        reason: CancelReason,
    },
}

#[derive(Debug, Clone, Eq, PartialEq)]
enum ToolTerminalPayload {
    Succeeded {
        invocation_id: InvocationId,
        result_ref: ContentRef,
        result_hash: Sha256,
        provider_request_ref: Option<OpaqueExternalRef>,
        authorized_content: Vec<ContentRef>,
    },
    Failed {
        invocation_id: InvocationId,
        error: ErrorInfo,
        retry_disposition: RetryDisposition,
        diagnostic_result_ref: Option<ContentRef>,
        diagnostic_result_hash: Option<Sha256>,
    },
    Indeterminate {
        invocation_id: InvocationId,
        reason: SafeDisplayText,
        reconciliation_ref: OpaqueExternalRef,
        observed_error: Option<ErrorInfo>,
        diagnostic_result_ref: Option<ContentRef>,
        diagnostic_result_hash: Option<Sha256>,
    },
    Cancelled {
        invocation_id: InvocationId,
        reason: CancelReason,
    },
}

/// Sealed durable Tool terminal fact pairing the Ledger `ToolEvent` payload
/// with closed telemetry attribution (`ended_by` and `unknown_cause`).
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ToolTerminalFact {
    payload: ToolTerminalPayload,
    ended_by: ToolEndedBy,
    unknown_cause: Option<ToolUnknownCause>,
}

impl ToolTerminalFact {
    #[must_use]
    pub fn succeeded(
        invocation_id: InvocationId,
        result_ref: ContentRef,
        result_hash: Sha256,
        provider_request_ref: Option<OpaqueExternalRef>,
        authorized_content: Vec<ContentRef>,
        ended_by: ToolEndedBy,
    ) -> Self {
        Self {
            payload: ToolTerminalPayload::Succeeded {
                invocation_id,
                result_ref,
                result_hash,
                provider_request_ref,
                authorized_content,
            },
            ended_by,
            unknown_cause: None,
        }
    }

    #[must_use]
    pub fn failed(
        invocation_id: InvocationId,
        error: ErrorInfo,
        retry_disposition: RetryDisposition,
        diagnostic_result_ref: Option<ContentRef>,
        diagnostic_result_hash: Option<Sha256>,
        ended_by: ToolEndedBy,
    ) -> Self {
        Self {
            payload: ToolTerminalPayload::Failed {
                invocation_id,
                error,
                retry_disposition,
                diagnostic_result_ref,
                diagnostic_result_hash,
            },
            ended_by,
            unknown_cause: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn indeterminate(
        invocation_id: InvocationId,
        reason: SafeDisplayText,
        reconciliation_ref: OpaqueExternalRef,
        observed_error: Option<ErrorInfo>,
        diagnostic_result_ref: Option<ContentRef>,
        diagnostic_result_hash: Option<Sha256>,
        ended_by: ToolEndedBy,
        unknown_cause: ToolUnknownCause,
    ) -> Self {
        Self {
            payload: ToolTerminalPayload::Indeterminate {
                invocation_id,
                reason,
                reconciliation_ref,
                observed_error,
                diagnostic_result_ref,
                diagnostic_result_hash,
            },
            ended_by,
            unknown_cause: Some(unknown_cause),
        }
    }

    #[must_use]
    pub fn cancelled(
        invocation_id: InvocationId,
        reason: CancelReason,
        ended_by: ToolEndedBy,
    ) -> Self {
        Self {
            payload: ToolTerminalPayload::Cancelled {
                invocation_id,
                reason,
            },
            ended_by,
            unknown_cause: None,
        }
    }

    #[must_use]
    pub const fn invocation_id(&self) -> InvocationId {
        match &self.payload {
            ToolTerminalPayload::Succeeded { invocation_id, .. }
            | ToolTerminalPayload::Failed { invocation_id, .. }
            | ToolTerminalPayload::Indeterminate { invocation_id, .. }
            | ToolTerminalPayload::Cancelled { invocation_id, .. } => *invocation_id,
        }
    }

    #[must_use]
    pub const fn ended_by(&self) -> ToolEndedBy {
        self.ended_by
    }

    #[must_use]
    pub const fn unknown_cause(&self) -> Option<ToolUnknownCause> {
        self.unknown_cause
    }

    #[must_use]
    pub const fn durable_telemetry(&self) -> ToolDurableOutcomeTelemetry {
        match &self.payload {
            ToolTerminalPayload::Succeeded { .. } => ToolDurableOutcomeTelemetry::Succeeded,
            ToolTerminalPayload::Failed { error, .. } => {
                ToolDurableOutcomeTelemetry::Failed(error.code)
            }
            ToolTerminalPayload::Indeterminate { observed_error, .. } => {
                ToolDurableOutcomeTelemetry::Indeterminate(match observed_error {
                    Some(error) => Some(error.code),
                    None => None,
                })
            }
            ToolTerminalPayload::Cancelled { .. } => ToolDurableOutcomeTelemetry::Cancelled,
        }
    }

    #[must_use]
    pub const fn outcome_str(&self) -> &'static str {
        self.durable_telemetry().outcome_str()
    }

    #[must_use]
    pub const fn error_code(&self) -> Option<ErrorCode> {
        self.durable_telemetry().error_code()
    }

    #[must_use]
    pub const fn is_indeterminate(&self) -> bool {
        matches!(self.payload, ToolTerminalPayload::Indeterminate { .. })
    }

    #[must_use]
    pub fn into_tool_event(self) -> ToolEvent {
        match self.payload {
            ToolTerminalPayload::Succeeded {
                invocation_id,
                result_ref,
                result_hash,
                provider_request_ref,
                authorized_content,
            } => ToolEvent::InvocationSucceeded {
                invocation_id,
                result_ref,
                result_hash,
                provider_request_ref,
                authorized_content,
            },
            ToolTerminalPayload::Failed {
                invocation_id,
                error,
                retry_disposition,
                diagnostic_result_ref,
                diagnostic_result_hash,
            } => ToolEvent::InvocationFailed {
                invocation_id,
                error,
                retry_disposition,
                diagnostic_result_ref,
                diagnostic_result_hash,
            },
            ToolTerminalPayload::Indeterminate {
                invocation_id,
                reason,
                reconciliation_ref,
                observed_error,
                diagnostic_result_ref,
                diagnostic_result_hash,
            } => ToolEvent::InvocationIndeterminate {
                invocation_id,
                reason,
                reconciliation_ref,
                observed_error,
                diagnostic_result_ref,
                diagnostic_result_hash,
            },
            ToolTerminalPayload::Cancelled {
                invocation_id,
                reason,
            } => ToolEvent::InvocationCancelled {
                invocation_id,
                reason,
            },
        }
    }
}
