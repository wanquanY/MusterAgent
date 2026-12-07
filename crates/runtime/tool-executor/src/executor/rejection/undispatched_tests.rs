//! A call that never started returns its failure to the model as that call's
//! result; only failures after which the Runtime cannot go on end the Attempt.
use musteragent_runtime_capability::ToolTerminalOutcome;
use musteragent_runtime_contract::{ErrorCode, RetryDisposition};
use musteragent_tool::ToolRetryContract;

use super::*;

fn failed(code: ErrorCode, retryable: bool) -> Option<ToolTerminalOutcome> {
    undispatched_outcome(
        &LoopPortError { code, retryable },
        ToolRetryContract::NotReplayable,
    )
    .expect("classification")
}

#[test]
fn a_tool_side_failure_before_start_is_the_calls_result_even_for_a_write() {
    for code in [
        ErrorCode::DependencyUnavailable,
        ErrorCode::DependencyTimeout,
        ErrorCode::PolicyDenied,
        ErrorCode::CapabilityUnavailable,
        ErrorCode::InvalidCommand,
        ErrorCode::RuntimeSnapshotInvalid,
        ErrorCode::ContentUnavailable,
        ErrorCode::InteractionExpired,
        ErrorCode::QuotaExceeded,
    ] {
        let Some(ToolTerminalOutcome::Failed {
            error,
            retry_disposition,
            ..
        }) = failed(code, false)
        else {
            panic!("{code:?} must reach the model as the call's result");
        };
        assert_eq!(error.code, code);
        assert!(!error.safe_message.as_str().is_empty());
        assert_eq!(retry_disposition, RetryDisposition::DoNotRetry);
    }
}

#[test]
fn a_bare_code_keeps_whether_the_same_call_may_succeed_later() {
    let Some(ToolTerminalOutcome::Failed { error, .. }) =
        failed(ErrorCode::InteractionExpired, true)
    else {
        panic!("an expired interaction is the call's result");
    };
    assert!(error.retryable);
    assert!(error.safe_message.as_str().contains("interaction_expired"));
}

#[test]
fn a_failure_the_runtime_cannot_go_on_after_still_ends_the_attempt() {
    for code in [
        ErrorCode::AttemptLeaseStale,
        ErrorCode::RunTerminal,
        ErrorCode::RunNotFound,
        ErrorCode::RunTransitionInvalid,
        ErrorCode::ConversationArchived,
        ErrorCode::IdempotencyConflict,
        ErrorCode::ContentIntegrityFailed,
        ErrorCode::InternalInvariantViolated,
        ErrorCode::CreditsExhausted,
        ErrorCode::ModelNotEntitled,
        ErrorCode::ModelPaymentRequired,
    ] {
        assert!(ends_attempt(code), "{code:?}");
        assert_eq!(failed(code, false), None, "{code:?}");
    }
}
