//! Closed telemetry vocabularies and durable-state outcome classification for
//! Tool invocation terminals.

use crate::ErrorCode;

/// Closed set of writers/causes that ended a durable Tool invocation.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub enum ToolEndedBy {
    ToolOwner,
    BatchFinish,
    AtomicEffect,
    RunFinish,
    Stop,
    Cancel,
    Takeover,
    LivenessTimeout,
    DomainCommit,
}

impl ToolEndedBy {
    pub const ALL: [Self; 9] = [
        Self::ToolOwner,
        Self::BatchFinish,
        Self::AtomicEffect,
        Self::RunFinish,
        Self::Stop,
        Self::Cancel,
        Self::Takeover,
        Self::LivenessTimeout,
        Self::DomainCommit,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ToolOwner => "tool_owner",
            Self::BatchFinish => "batch_finish",
            Self::AtomicEffect => "atomic_effect",
            Self::RunFinish => "run_finish",
            Self::Stop => "stop",
            Self::Cancel => "cancel",
            Self::Takeover => "takeover",
            Self::LivenessTimeout => "liveness_timeout",
            Self::DomainCommit => "domain_commit",
        }
    }

    #[must_use]
    pub fn from_safe_key(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|item| item.as_str() == value)
    }
}

/// Closed cause classification for `ToolEvent::InvocationIndeterminate`.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub enum ToolUnknownCause {
    TakeoverAfterStart,
    StopUnconfirmed,
    StopNonIdempotent,
    ProviderUnknown,
    RunFinish,
}

impl ToolUnknownCause {
    pub const ALL: [Self; 5] = [
        Self::TakeoverAfterStart,
        Self::StopUnconfirmed,
        Self::StopNonIdempotent,
        Self::ProviderUnknown,
        Self::RunFinish,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TakeoverAfterStart => "takeover_after_start",
            Self::StopUnconfirmed => "stop_unconfirmed",
            Self::StopNonIdempotent => "stop_non_idempotent",
            Self::ProviderUnknown => "provider_unknown",
            Self::RunFinish => "run_finish",
        }
    }

    #[must_use]
    pub fn from_safe_key(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|item| item.as_str() == value)
    }
}

/// Closed metadata accompanying a Tool terminal transition.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub struct ToolTerminalMeta {
    pub ended_by: ToolEndedBy,
    pub unknown_cause: Option<ToolUnknownCause>,
}

impl ToolTerminalMeta {
    #[must_use]
    pub const fn new(ended_by: ToolEndedBy) -> Self {
        Self {
            ended_by,
            unknown_cause: None,
        }
    }

    #[must_use]
    pub const fn indeterminate(ended_by: ToolEndedBy, cause: ToolUnknownCause) -> Self {
        Self {
            ended_by,
            unknown_cause: Some(cause),
        }
    }
}

/// Closed telemetry classification derived from a Tool's durable terminal or
/// suspended state.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub enum ToolDurableOutcomeTelemetry {
    Succeeded,
    Failed(ErrorCode),
    Cancelled,
    Indeterminate(Option<ErrorCode>),
    Waiting,
}

impl ToolDurableOutcomeTelemetry {
    #[must_use]
    pub const fn outcome_str(self) -> &'static str {
        match self {
            Self::Succeeded => "success",
            Self::Failed(_) => "error",
            Self::Cancelled => "cancelled",
            Self::Indeterminate(_) => "external_outcome_unknown",
            Self::Waiting => "waiting",
        }
    }

    #[must_use]
    pub const fn error_code(self) -> Option<ErrorCode> {
        match self {
            Self::Failed(code) => Some(code),
            Self::Indeterminate(code) => code,
            Self::Succeeded | Self::Cancelled | Self::Waiting => None,
        }
    }
}

/// Shared attribution for an active Tool terminated during `finish_run`.
#[must_use]
pub const fn run_finish_active_tool_attribution(
    is_stop: bool,
) -> (ToolEndedBy, ToolUnknownCause) {
    let ended_by = if is_stop {
        ToolEndedBy::Stop
    } else {
        ToolEndedBy::RunFinish
    };
    (ended_by, ToolUnknownCause::RunFinish)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_tool_telemetry_vocabularies_roundtrip() {
        for ended_by in ToolEndedBy::ALL {
            assert_eq!(ToolEndedBy::from_safe_key(ended_by.as_str()), Some(ended_by));
        }
        assert_eq!(ToolEndedBy::from_safe_key("unknown"), None);

        for cause in ToolUnknownCause::ALL {
            assert_eq!(
                ToolUnknownCause::from_safe_key(cause.as_str()),
                Some(cause)
            );
        }
        assert_eq!(ToolUnknownCause::from_safe_key("other"), None);

        assert_eq!(
            run_finish_active_tool_attribution(false),
            (ToolEndedBy::RunFinish, ToolUnknownCause::RunFinish)
        );
        assert_eq!(
            run_finish_active_tool_attribution(true),
            (ToolEndedBy::Stop, ToolUnknownCause::RunFinish)
        );

        assert_eq!(ToolDurableOutcomeTelemetry::Succeeded.outcome_str(), "success");
        assert_eq!(ToolDurableOutcomeTelemetry::Succeeded.error_code(), None);
        assert_eq!(
            ToolDurableOutcomeTelemetry::Failed(ErrorCode::PolicyDenied).outcome_str(),
            "error"
        );
        assert_eq!(
            ToolDurableOutcomeTelemetry::Failed(ErrorCode::PolicyDenied).error_code(),
            Some(ErrorCode::PolicyDenied)
        );
        assert_eq!(
            ToolDurableOutcomeTelemetry::Indeterminate(Some(ErrorCode::DependencyTimeout))
                .outcome_str(),
            "external_outcome_unknown"
        );
        assert_eq!(
            ToolDurableOutcomeTelemetry::Indeterminate(Some(ErrorCode::DependencyTimeout))
                .error_code(),
            Some(ErrorCode::DependencyTimeout)
        );
        assert_eq!(ToolDurableOutcomeTelemetry::Cancelled.outcome_str(), "cancelled");
        assert_eq!(ToolDurableOutcomeTelemetry::Waiting.outcome_str(), "waiting");
    }
}
