//! Unit tests for `ScheduleView` `pause_reason` serialization, `@2` tool schema
//! projection, and `ScheduleAdmissionHookError` constructors.

use musteragent_identity::UtcTimestamp;
use musteragent_runtime_automation::{
    ScheduleAdmissionHookError, ScheduleTriggerOwner, ScheduleView, ScheduledDefinition,
};
use musteragent_runtime_contract::{ErrorCode, SafeDisplayText};
use musteragent_schedule::{ConcurrencyPolicy, LatenessPolicy, RetrySpec, ScheduleSpec};

#[test]
fn schedule_view_serializes_pause_reason_for_hosts_and_strips_for_frozen_v2_tools() {
    let definition = ScheduledDefinition {
        title: "Hourly Reconciliation".into(),
        instructions: "Reconcile latest records.".into(),
        timing: ScheduleSpec::Interval {
            every_millis: 3_600_000,
            anchor: UtcTimestamp::from_unix_millis(0),
        },
        timezone: "UTC".into(),
        concurrency: ConcurrencyPolicy::Skip,
        lateness: LatenessPolicy::Skip,
        lateness_window_millis: 60_000,
        retry: RetrySpec::default(),
    };
    definition.validate().expect("valid schedule definition");

    let reason = SafeDisplayText::new("Required external capability was disabled by administrator")
        .expect("valid reason");
    let paused_view = ScheduleView {
        schedule_id: uuid::Uuid::nil(),
        revision: 2,
        definition,
        status: "paused".into(),
        next_run_at_unix_ms: None,
        owner: ScheduleTriggerOwner::Cloud,
        owner_epoch: 1,
        pending_owner: None,
        handover_due_at_unix_ms: None,
        pause_reason: Some(reason.clone()),
    };

    let host_json = serde_json::to_value(&paused_view).expect("serialize host ScheduleView");
    assert_eq!(host_json["status"], "paused");
    assert_eq!(host_json["pause_reason"], reason.as_str());
    let roundtrip: ScheduleView =
        serde_json::from_value(host_json.clone()).expect("roundtrip host ScheduleView");
    assert_eq!(roundtrip, paused_view);

    let v2_tool_json =
        serde_json::to_value(paused_view.without_pause_reason()).expect("serialize v2 tool view");
    assert!(
        v2_tool_json.get("pause_reason").is_none(),
        "without_pause_reason omits pause_reason for additionalProperties: false @2 tools"
    );
    let legacy_roundtrip: ScheduleView =
        serde_json::from_value(v2_tool_json).expect("deserialize legacy receipt without field");
    assert_eq!(legacy_roundtrip.pause_reason, None);

    // Control characters or empty strings in serialized pause_reason are rejected on decode.
    let mut corrupt = host_json;
    corrupt["pause_reason"] = serde_json::json!("bad\0reason");
    assert!(serde_json::from_value::<ScheduleView>(corrupt).is_err());

    let retryable = ScheduleAdmissionHookError::retryable(reason.clone())
        .with_runtime_code(ErrorCode::DependencyUnavailable);
    assert!(retryable.retryable);
    assert_eq!(
        retryable.runtime_code,
        Some(ErrorCode::DependencyUnavailable)
    );
    let permanent = ScheduleAdmissionHookError::permanent(reason);
    assert!(!permanent.retryable);
}
