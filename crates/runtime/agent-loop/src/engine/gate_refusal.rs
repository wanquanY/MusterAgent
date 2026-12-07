//! A call the batch gate refuses reaches no Tool owner, so no invocation
//! exists for it. The Loop, which refused it, answers it as not run: the
//! model learns which call was refused and why, and the batch's other calls
//! still run.
use musteragent_runtime_contract::ErrorCode;
use musteragent_runtime_model::{CanonicalContentPart, CanonicalMessage, CanonicalRole, ModelText};

use crate::{LoopPortError, PlannedToolCall, ToolResultCommit};

/// The model-visible result of `call`, refused by the gate with `code`. It
/// has the shape of any failed call's result and says that nothing ran.
pub(super) fn gate_refusal(
    call: &PlannedToolCall,
    code: ErrorCode,
    retryable: bool,
) -> Result<ToolResultCommit, LoopPortError> {
    let feedback = serde_json::json!({
        "ok": false,
        "outcome": "failed",
        "execution": "not_executed",
        "error": {
            "code": code.as_str(),
            "message": "This tool is not available to this task, so the call was not run.",
            "retryable": retryable,
            "next_step": "Do not repeat this call. Continue with the tools you have, \
                          or tell the user what could not be done.",
        },
    });
    let text = ModelText::new(feedback.to_string()).map_err(|_| LoopPortError {
        code: ErrorCode::InternalInvariantViolated,
        retryable: false,
    })?;
    Ok(ToolResultCommit {
        call_id: call.call_id.clone(),
        message: CanonicalMessage {
            role: CanonicalRole::Tool,
            content: vec![CanonicalContentPart::Text(text)],
            tool_calls: Vec::new(),
            tool_call_id: Some(call.call_id.clone()),
            tool_name: Some(call.name.clone()),
            reasoning: None,
        },
    })
}
