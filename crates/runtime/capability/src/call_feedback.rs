//! What a remote call or transfer actually experienced, told to the Agent
//! (execution-liveness §12.6).
//!
//! A failed Tool returns the real cause, so the Agent can decide whether to
//! retry, change approach or tell the user: what was being done, what happened
//! (no response, stalled after some progress, refused, owner error, corrupt
//! data, stopped), how far it got and whether trying again can help. A timeout
//! is reported as the silence it was, never relabelled as an outage of some
//! other system, and an owner's own explanation is passed on, bounded.

use std::time::Duration;

use musteragent_runtime_contract::ErrorCode;

/// Longest owner-provided explanation passed on to the Agent.
const MAX_OWNER_MESSAGE_CHARS: usize = 300;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallOutcome {
    /// The call could not be established within its admission window.
    NoResponse { waited: Duration },
    /// Data stopped arriving: `idle` without a chunk after `received` bytes,
    /// after `reopens` attempts to resume.
    Stalled {
        idle: Duration,
        received: u64,
        total: Option<u64>,
        reopens: u32,
    },
    /// The owner refused the request (permission, missing source, bad input).
    Refused { status: String, message: String },
    /// The owner accepted the request and then failed while doing it.
    OwnerFailed { status: String, message: String },
    /// Bytes arrived but contradicted their declared size or hash.
    Corrupt { received: u64, total: Option<u64> },
    /// The calling Tool is stopping.
    Cancelled,
}

/// One call's real outcome, rendered for the Agent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallFeedback {
    /// What was being done, as a lower-case phrase: "reading the warehouse
    /// catalog archive".
    pub action: std::borrow::Cow<'static, str>,
    pub outcome: CallOutcome,
}

impl CallFeedback {
    #[must_use]
    pub fn new(action: impl Into<std::borrow::Cow<'static, str>>, outcome: CallOutcome) -> Self {
        Self {
            action: action.into(),
            outcome,
        }
    }

    #[must_use]
    pub fn code(&self) -> ErrorCode {
        match &self.outcome {
            CallOutcome::NoResponse { .. } | CallOutcome::Stalled { .. } => {
                ErrorCode::DependencyTimeout
            }
            CallOutcome::Refused { .. } => ErrorCode::PolicyDenied,
            CallOutcome::OwnerFailed { .. } => ErrorCode::DependencyUnavailable,
            CallOutcome::Corrupt { .. } => ErrorCode::ContentIntegrityFailed,
            CallOutcome::Cancelled => ErrorCode::RunTransitionInvalid,
        }
    }

    /// Whether trying again can help. A refusal will be refused again.
    #[must_use]
    pub fn retryable(&self) -> bool {
        !matches!(
            self.outcome,
            CallOutcome::Refused { .. } | CallOutcome::Cancelled
        )
    }

    /// The Agent-facing explanation. Plain facts, no guessed cause.
    #[must_use]
    pub fn message(&self) -> String {
        let action = capitalize(&self.action);
        match &self.outcome {
            CallOutcome::NoResponse { waited } => format!(
                "{action} did not start: no response within {} s. Nothing was received; trying again starts over.",
                waited.as_secs()
            ),
            CallOutcome::Stalled {
                idle,
                received,
                total,
                reopens,
            } => {
                let progress = match total {
                    Some(total) => format!("{} of {}", size(*received), size(*total)),
                    None => size(*received),
                };
                let reconnects = match reopens {
                    0 => String::new(),
                    1 => " after 1 reconnect".to_owned(),
                    n => format!(" after {n} reconnects"),
                };
                format!(
                    "{action} stalled: no data for {} s{reconnects}, {progress} received. The source is slow or unreachable right now; trying again resumes where it stopped.",
                    idle.as_secs()
                )
            }
            CallOutcome::Refused { status, message } => {
                format!("{action} was refused ({status}): {}", bounded(message))
            }
            CallOutcome::OwnerFailed { status, message } => format!(
                "{action} failed on the owning service ({status}): {}",
                bounded(message)
            ),
            CallOutcome::Corrupt { received, total } => format!(
                "{action} failed an integrity check: {} received{}, but size or hash does not match the source record. Nothing was kept.",
                size(*received),
                total.map_or(String::new(), |total| format!(" of {}", size(total)))
            ),
            CallOutcome::Cancelled => {
                format!("{action} stopped because this tool call is being stopped.")
            }
        }
    }
}

fn capitalize(phrase: &str) -> String {
    let mut chars = phrase.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().chain(chars).collect()
    })
}

fn bounded(message: &str) -> String {
    let clean: String = message
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let clean = clean.trim();
    if clean.is_empty() {
        return "no explanation was given.".to_owned();
    }
    if clean.chars().count() <= MAX_OWNER_MESSAGE_CHARS {
        clean.to_owned()
    } else {
        let mut cut: String = clean.chars().take(MAX_OWNER_MESSAGE_CHARS).collect();
        cut.push('…');
        cut
    }
}

fn size(bytes: u64) -> String {
    const MIB: f64 = 1024.0 * 1024.0;
    if bytes >= 1024 * 1024 {
        format!("{:.1} MB", bytes as f64 / MIB)
    } else if bytes >= 1024 {
        format!("{:.1} KB", bytes as f64 / 1024.0)
    } else {
        format!("{bytes} bytes")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ACTION: &str = "reading the warehouse catalog archive";

    #[test]
    fn no_response_corrupt_and_cancelled_outcomes_state_plain_facts() {
        let no_response = CallFeedback::new(
            ACTION,
            CallOutcome::NoResponse {
                waited: Duration::from_secs(15),
            },
        );
        assert_eq!(
            no_response.message(),
            "Reading the warehouse catalog archive did not start: no response within 15 s. Nothing was received; trying again starts over."
        );
        assert_eq!(no_response.code(), ErrorCode::DependencyTimeout);
        assert!(no_response.retryable());

        let corrupt = CallFeedback::new(
            ACTION,
            CallOutcome::Corrupt {
                received: 2_048,
                total: Some(4_096),
            },
        );
        assert_eq!(
            corrupt.message(),
            "Reading the warehouse catalog archive failed an integrity check: 2.0 KB received of 4.0 KB, but size or hash does not match the source record. Nothing was kept."
        );
        assert_eq!(corrupt.code(), ErrorCode::ContentIntegrityFailed);
        assert!(corrupt.retryable());

        let cancelled = CallFeedback::new(ACTION, CallOutcome::Cancelled);
        assert_eq!(
            cancelled.message(),
            "Reading the warehouse catalog archive stopped because this tool call is being stopped."
        );
        assert_eq!(cancelled.code(), ErrorCode::RunTransitionInvalid);
        assert!(!cancelled.retryable());
    }

    #[test]
    fn a_stall_reports_the_silence_and_the_progress_not_an_outage() {
        let feedback = CallFeedback::new(
            ACTION,
            CallOutcome::Stalled {
                idle: Duration::from_secs(60),
                received: 50_593_792,
                total: Some(107_116_509),
                reopens: 3,
            },
        );
        assert_eq!(
            feedback.message(),
            "Reading the warehouse catalog archive stalled: no data for 60 s after 3 reconnects, 48.2 MB of 102.2 MB received. The source is slow or unreachable right now; trying again resumes where it stopped."
        );
        assert_eq!(feedback.code(), ErrorCode::DependencyTimeout);
        assert!(feedback.retryable());

        let single_reconnect = CallFeedback::new(
            ACTION,
            CallOutcome::Stalled {
                idle: Duration::from_secs(10),
                received: 512,
                total: None,
                reopens: 1,
            },
        );
        assert!(
            single_reconnect
                .message()
                .contains("no data for 10 s after 1 reconnect, 512 bytes received.")
        );
    }

    #[test]
    fn an_owner_explanation_is_passed_on_bounded_and_a_refusal_is_final() {
        let refused = CallFeedback::new(
            ACTION,
            CallOutcome::Refused {
                status: "permission denied".into(),
                message: format!("This catalog is private.\n{}", "x".repeat(400)),
            },
        );
        let message = refused.message();
        assert!(message.starts_with(
            "Reading the warehouse catalog archive was refused (permission denied): This catalog is private. x"
        ));
        assert!(message.ends_with('…') && !message.contains('\n'));
        assert_eq!(refused.code(), ErrorCode::PolicyDenied);
        assert!(!refused.retryable());

        let failed = CallFeedback::new(
            ACTION,
            CallOutcome::OwnerFailed {
                status: "internal".into(),
                message: String::new(),
            },
        );
        assert!(
            failed
                .message()
                .ends_with("(internal): no explanation was given.")
        );
        assert_eq!(failed.code(), ErrorCode::DependencyUnavailable);
        assert!(failed.retryable());
    }
}
