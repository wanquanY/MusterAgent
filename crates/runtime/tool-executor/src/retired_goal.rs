//! The Goal mechanism was retired on 2026-12-09. Historical Snapshots and
//! frozen product releases may still disclose its Tools (`goal.*`,
//! `goal.sources.*`, `goal.draft.*` and the Evaluation Agent protocol). Every
//! such invocation ends here with one typed `goal_retired` Tool result: it is
//! never authorized, dispatched or allowed to write any Goal state.
use musteragent_loop::LoopPortError;
use musteragent_runtime_capability::ToolTerminalOutcome;
use musteragent_runtime_contract::{ErrorCode, ErrorInfo, RetryDisposition, SafeDisplayText};
use musteragent_tool::ToolManifest;

/// Stable model- and client-facing reason for every retired Goal Tool.
pub const GOAL_RETIRED: &str = "goal_retired";
/// The closed Runtime error taxonomy has no Goal-specific code; the typed
/// reason travels in the safe message so callers never confuse it with a
/// transient capability outage.
pub const GOAL_RETIRED_ERROR_CODE: ErrorCode = ErrorCode::CapabilityUnavailable;
pub const GOAL_RETIRED_MESSAGE: &str = "goal_retired: Goal has been retired. This Tool no longer \
     runs and nothing was changed; do not retry it.";

const RETIRED_LOGICAL_PREFIXES: [&str; 2] = ["goal.", "runtime.evaluation."];
const RETIRED_WIRE_NAMES: [&str; 2] = ["evaluation_decide", "evaluation_read_evidence"];

/// True for every Tool that belonged to the retired Goal mechanism.
#[must_use]
pub fn is_retired_goal_tool(manifest: &ToolManifest) -> bool {
    let logical = manifest.key.as_str();
    let capability = manifest.capability_key.as_str();
    RETIRED_LOGICAL_PREFIXES
        .iter()
        .any(|prefix| logical.starts_with(prefix) || capability.starts_with(prefix))
        || RETIRED_WIRE_NAMES.contains(&manifest.wire_name.as_str())
}

/// The only result a retired Goal Tool can produce.
pub(crate) fn goal_retired_outcome() -> Result<ToolTerminalOutcome, LoopPortError> {
    let safe_message = SafeDisplayText::new(GOAL_RETIRED_MESSAGE).map_err(|_| LoopPortError {
        code: ErrorCode::InternalInvariantViolated,
        retryable: false,
    })?;
    Ok(ToolTerminalOutcome::Failed {
        error: ErrorInfo {
            code: GOAL_RETIRED_ERROR_CODE,
            category: GOAL_RETIRED_ERROR_CODE.category(),
            safe_message,
            retryable: false,
            dependency_ref: None,
            diagnostic_ref: None,
        },
        retry_disposition: RetryDisposition::DoNotRetry,
        diagnostic_result: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retired_goal_outcome_is_a_final_typed_failure() {
        let outcome = goal_retired_outcome().expect("static message");
        let ToolTerminalOutcome::Failed {
            error,
            retry_disposition,
            diagnostic_result,
        } = outcome
        else {
            panic!("retired Goal Tool must fail");
        };
        assert_eq!(error.code, GOAL_RETIRED_ERROR_CODE);
        assert!(!error.retryable);
        assert!(error.safe_message.as_str().starts_with(GOAL_RETIRED));
        assert!(
            error
                .safe_message
                .as_str()
                .contains("Goal has been retired")
        );
        assert_eq!(retry_disposition, RetryDisposition::DoNotRetry);
        assert!(diagnostic_result.is_none());
    }

    #[test]
    fn active_catalogs_omit_goal_tools_and_historical_goal_or_evaluation_manifests_are_retired() {
        use musteragent_identity::{CapabilityProviderId, VersionedKey};
        use musteragent_tool::{BuiltinToolCatalog, ToolKey, WireName};

        let provider = CapabilityProviderId::generate();
        for catalog in [
            BuiltinToolCatalog::load_cloud().expect("cloud catalog"),
            BuiltinToolCatalog::load_device().expect("device catalog"),
        ] {
            for definition in catalog.definitions() {
                let manifest = definition.pin(provider);
                assert!(
                    !is_retired_goal_tool(&manifest),
                    "active catalog must not expose retired tool {}",
                    manifest.key.as_str()
                );
            }
        }

        let sample = BuiltinToolCatalog::load_cloud()
            .expect("cloud catalog")
            .definitions()[0]
            .pin(provider);
        for (tool_key, cap_key, wire) in [
            ("goal.create@3", "goal.create@3", "create_goal"),
            ("goal.get@3", "goal.get@3", "get_goal"),
            ("goal.list@2", "goal.list@2", "list_goals"),
            ("goal.update@3", "goal.update@3", "update_goal"),
            ("goal.change_status@2", "goal.change_status@2", "change_goal_status"),
            ("goal.report_progress@2", "goal.report_progress@2", "report_goal_progress"),
            ("goal.draft.save@1", "goal.draft.save@1", "save_goal_draft"),
            ("goal.sources.catalog@1", "goal.sources.catalog@1", "list_goal_source_catalog"),
            ("goal.sources.configure@1", "goal.sources.configure@1", "configure_goal_sources"),
            ("goal.sources.list@1", "goal.sources.list@1", "list_goal_sources"),
            ("goal.sources.resources@1", "goal.sources.resources@1", "list_goal_source_resources"),
            ("runtime.evaluation.decide@1", "runtime.evaluation.decide@1", "evaluation_decide"),
            (
                "runtime.evaluation.read-evidence@1",
                "runtime.evaluation.read-evidence@1",
                "evaluation_read_evidence",
            ),
        ] {
            let mut manifest = sample.clone();
            manifest.key =
                ToolKey::from_versioned_key(VersionedKey::new(tool_key).expect("tool key"));
            manifest.capability_key = VersionedKey::new(cap_key).expect("cap key");
            manifest.wire_name = WireName::new(wire).expect("wire name");
            assert!(is_retired_goal_tool(&manifest), "{tool_key}");
        }
    }
}
