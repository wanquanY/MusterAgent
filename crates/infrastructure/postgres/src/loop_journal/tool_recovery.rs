//! Same original-fact recovery boundary as the SQLite Home.
use futures_util::TryStreamExt as _;
use musteragent_content_ref::Sha256;
use musteragent_identity::{RunId, TenantId};
use musteragent_loop::{
    PROGRESS_WINDOW_CALLS, ToolObservation, ToolProgressHistory, ToolRecoveryHistory,
    ToolRecoveryOutcome, ToolRecoveryStop,
};
use musteragent_runtime_contract::ErrorCode;
use sqlx::Row as _;

use super::PostgresAgentLoopJournalError;

pub(super) async fn read_stop(
    connection: &mut sqlx::PgConnection,
    tenant: TenantId,
    run: RunId,
) -> Result<Option<ToolRecoveryStop>, PostgresAgentLoopJournalError> {
    // A response that called no Tool came after every recorded Tool call:
    // it was the turn's final call, so any prior Tool-recovery stop is answered.
    let answered: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1
             FROM runtime.model_invocations AS model
             WHERE model.tenant_id = $1
               AND model.run_id = $2
               AND model.status = 2
               AND NOT EXISTS (
                   SELECT 1
                   FROM runtime.pending_tool_calls AS pending
                   WHERE pending.run_id = model.run_id
                     AND pending.invocation_id = model.invocation_id
               )
               AND model.started_conversation_seq > COALESCE(
                   (
                       SELECT MAX(tool_model.started_conversation_seq)
                       FROM runtime.pending_tool_calls AS done
                       JOIN runtime.model_invocations AS tool_model
                         ON tool_model.invocation_id = done.invocation_id
                        AND tool_model.run_id = done.run_id
                        AND tool_model.tenant_id = $1
                       WHERE done.run_id = $2
                         AND done.completed_at_ms IS NOT NULL
                         AND done.result_content_id IS NOT NULL
                         AND done.result_content_hash IS NOT NULL
                   ),
                   0
               )
         )",
    )
    .bind(tenant.into_uuid())
    .bind(run.into_uuid())
    .fetch_one(&mut *connection)
    .await?;
    if answered {
        return Ok(None);
    }
    let mut history = ToolRecoveryHistory::default();
    let mut rows = sqlx::query(
        "SELECT tool.tool_ref, tool.request_hash, tool.status, tool.effect, tool.terminal_error
         FROM tool.tool_invocations AS tool
         JOIN runtime.pending_tool_calls AS pending
           ON pending.run_id=tool.run_id AND pending.tool_call_id=tool.tool_call_id
         JOIN runtime.model_invocations AS model
           ON model.invocation_id=pending.invocation_id AND model.run_id=tool.run_id
          AND model.tenant_id=tool.tenant_id
         WHERE tool.tenant_id=$1 AND tool.run_id=$2 AND tool.status IN (4,5,6)
           AND pending.completed_at_ms IS NOT NULL
           AND pending.result_content_id IS NOT NULL AND pending.result_content_hash IS NOT NULL
         ORDER BY model.started_conversation_seq DESC, pending.ordinal DESC",
    )
    .bind(tenant.into_uuid())
    .bind(run.into_uuid())
    .fetch(&mut *connection);
    while let Some(row) = rows.try_next().await? {
        let tool: String = row.try_get("tool_ref")?;
        let hash = Sha256::from_bytes(row.try_get::<Vec<u8>, _>("request_hash")?)
            .map_err(|_| PostgresAgentLoopJournalError::CorruptState)?;
        let effect: i16 = row.try_get("effect")?;
        if !(1..=4).contains(&effect) {
            return Err(PostgresAgentLoopJournalError::CorruptState);
        }
        let code: Option<Vec<u8>> = row.try_get("terminal_error")?;
        let code = code
            .map(|value| {
                std::str::from_utf8(&value)
                    .ok()
                    .and_then(ErrorCode::from_safe_code)
                    .ok_or(PostgresAgentLoopJournalError::CorruptState)
            })
            .transpose()?;
        let outcome = match row.try_get::<i16, _>("status")? {
            4 => ToolRecoveryOutcome::Succeeded,
            5 => ToolRecoveryOutcome::Failed(
                code.ok_or(PostgresAgentLoopJournalError::CorruptState)?,
            ),
            6 => ToolRecoveryOutcome::Indeterminate {
                observed_error: code,
                may_have_side_effect: effect != 1,
            },
            _ => return Err(PostgresAgentLoopJournalError::CorruptState),
        };
        if let Some(stop) = history.observe(&tool, hash, outcome) {
            tracing::warn!(tool, reason=?stop.reason, failures=stop.observed_failures,
                code=stop.code.as_str(), "automatic Tool recovery stopped before model admission");
            return Ok(Some(stop));
        }
    }
    drop(rows);
    read_progress_stop(connection, tenant, run).await
}

/// The no-progress fuse over the latest committed calls of this Run, grouped
/// by the model step that requested them (`ToolProgressHistory`).
async fn read_progress_stop(
    connection: &mut sqlx::PgConnection,
    tenant: TenantId,
    run: RunId,
) -> Result<Option<ToolRecoveryStop>, PostgresAgentLoopJournalError> {
    let rows = sqlx::query(
        "SELECT model.invocation_id AS step, tool.tool_ref, tool.request_hash, tool.status,
                tool.terminal_error, result.result_hash
         FROM tool.tool_invocations AS tool
         JOIN runtime.pending_tool_calls AS pending
           ON pending.run_id=tool.run_id AND pending.tool_call_id=tool.tool_call_id
         JOIN runtime.model_invocations AS model
           ON model.invocation_id=pending.invocation_id AND model.run_id=tool.run_id
          AND model.tenant_id=tool.tenant_id
         LEFT JOIN tool.tool_results AS result ON result.invocation_id=tool.invocation_id
         WHERE tool.tenant_id=$1 AND tool.run_id=$2 AND pending.completed_at_ms IS NOT NULL
         ORDER BY model.started_conversation_seq DESC, pending.ordinal DESC
         LIMIT $3",
    )
    .bind(tenant.into_uuid())
    .bind(run.into_uuid())
    .bind(i64::from(PROGRESS_WINDOW_CALLS))
    .fetch_all(connection)
    .await?;
    let mut history = ToolProgressHistory::default();
    let mut current_step = None;
    for row in rows.iter().rev() {
        let step: uuid::Uuid = row.try_get("step")?;
        if current_step.is_some_and(|current| current != step) {
            history.end_step();
        }
        current_step = Some(step);
        let tool: String = row.try_get("tool_ref")?;
        let request_hash = Sha256::from_bytes(row.try_get::<Vec<u8>, _>("request_hash")?)
            .map_err(|_| PostgresAgentLoopJournalError::CorruptState)?;
        let observation = match row.try_get::<i16, _>("status")? {
            4 => match row.try_get::<Option<Vec<u8>>, _>("result_hash")? {
                Some(hash) => ToolObservation::Result(
                    Sha256::from_bytes(hash)
                        .map_err(|_| PostgresAgentLoopJournalError::CorruptState)?,
                ),
                None => ToolObservation::Unsettled,
            },
            5 => match row.try_get::<Option<Vec<u8>>, _>("terminal_error")? {
                Some(code) => ToolObservation::Failed(
                    std::str::from_utf8(&code)
                        .ok()
                        .and_then(ErrorCode::from_safe_code)
                        .ok_or(PostgresAgentLoopJournalError::CorruptState)?,
                ),
                None => ToolObservation::Unsettled,
            },
            _ => ToolObservation::Unsettled,
        };
        history.observe(&tool, request_hash, observation);
    }
    let stop = history.stop();
    if let Some(stop) = stop {
        tracing::warn!(
            steps = stop.observed_failures,
            "Agent repeated unchanged Tool steps; pausing the Run before model admission"
        );
    }
    Ok(stop)
}
