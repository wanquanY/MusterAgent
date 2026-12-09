//! A record its Run's terminal left Stopping, closed by one statement.
//! No Attempt owns the Run any more: the statement requires the Run terminal
//! and no lease of it left, and the stored row to match the caller's record
//! (binding, revision, hash) and still be open. It writes the row alone: a
//! terminal Run's sequence takes no more records.
use super::*;
use crate::numeric::encode_u64;
use musteragent_execution_liveness::{TerminalCleanup, TerminalCleanupDue};
use musteragent_persistence_codec::encode_execution_liveness_record;

impl PostgresFencedExecutionLivenessJournal {
    pub(super) async fn close_after_terminal_inner(
        &self,
        record: &ExecutionRecord,
        cleanup: TerminalCleanup,
    ) -> Result<Option<ExecutionRecord>, StoreError> {
        let now = self.clock.sample().map_err(StoreError::Rejected)?;
        let Some(transition) = record
            .close_after_terminal(cleanup, now)
            .map_err(StoreError::Rejected)?
        else {
            return Ok(None);
        };
        let current_binding = record.binding();
        let next = &transition.next;
        let next_binding = next.binding();
        let (scope_kind, invocation) = scope_parts(current_binding.scope);
        let current_hash = Sha256::digest(encode_execution_liveness_record(record));
        let next_bytes = encode_execution_liveness_record(next);
        let next_hash = Sha256::digest(&next_bytes);
        let next_due = next
            .next_due_utc()
            .map_err(|_| StoreError::Invalid)?
            .map(UtcTimestamp::unix_millis);
        let row = sqlx::query(
            "WITH liveness_run_settled AS (
                 SELECT 1 AS settled
                 FROM runtime.runs AS run
                 WHERE run.tenant_id = $1
                   AND run.run_id = $2
                   AND run.status IN (5, 6, 7, 8)
                   AND NOT EXISTS (
                       SELECT 1 FROM runtime.leases AS lease
                       WHERE lease.run_id = run.run_id
                   )
             ),
             liveness_current AS (
                 SELECT 1 AS current
                 FROM runtime.execution_liveness
                 WHERE tenant_id = $1
                   AND run_id = $2
                   AND scope_kind = $3
                   AND scope_invocation_id = $4
                   AND revision = $5
                   AND record_kind = $6
                   AND owner_attempt_id = $7
                   AND owner_fence = $8
                   AND record_hash = $9
                   AND NOT closed
                   AND EXISTS (SELECT 1 FROM liveness_run_settled)
                 FOR UPDATE
             ),
             liveness_written AS (
                 UPDATE runtime.execution_liveness
                 SET owner_attempt_id = $10,
                     owner_fence = $11,
                     revision = $12,
                     record_kind = $13,
                     encoded_record = $14,
                     record_hash = $15,
                     due_at_ms = $16,
                     closed = $17,
                     holds_stopping = (held_resource IS NOT NULL AND $18)
                 WHERE tenant_id = $1
                   AND run_id = $2
                   AND scope_kind = $3
                   AND scope_invocation_id = $4
                   AND revision = $5
                   AND record_kind = $6
                   AND owner_attempt_id = $7
                   AND owner_fence = $8
                   AND record_hash = $9
                   AND NOT closed
                   AND EXISTS (SELECT 1 FROM liveness_current)
                 RETURNING 1
             )
             SELECT EXISTS (SELECT 1 FROM liveness_run_settled) AS liveness_run_settled,
                    EXISTS (SELECT 1 FROM liveness_current) AS liveness_current,
                    EXISTS (SELECT 1 FROM liveness_written) AS liveness_written",
        )
        .bind(current_binding.tenant_id.into_uuid())
        .bind(current_binding.run_id.into_uuid())
        .bind(scope_kind)
        .bind(invocation.into_uuid())
        .bind(encode_u64(record.revision(), "liveness.counter")?)
        .bind(storage::kind(record))
        .bind(current_binding.owner_attempt_id.into_uuid())
        .bind(encode_u64(current_binding.owner_fence.get(), "liveness.counter")?)
        .bind(current_hash.into_bytes().to_vec())
        .bind(next_binding.owner_attempt_id.into_uuid())
        .bind(encode_u64(next_binding.owner_fence.get(), "liveness.counter")?)
        .bind(encode_u64(next.revision(), "liveness.counter")?)
        .bind(storage::kind(next))
        .bind(&next_bytes)
        .bind(next_hash.into_bytes().to_vec())
        .bind(next_due)
        .bind(next.is_closed())
        .bind(storage::stopping(next))
        .fetch_one(self.database.pool())
        .await?;
        if !row.try_get::<bool, _>("liveness_run_settled")? {
            return Err(StoreError::Stale);
        }
        if !row.try_get::<bool, _>("liveness_current")? {
            return Err(StoreError::Conflict);
        }
        if !row.try_get::<bool, _>("liveness_written")? {
            return Err(StoreError::Corrupt);
        }
        Ok(Some(transition.next))
    }

    pub(super) async fn terminal_cleanup_due_inner(
        &self,
        before: UtcTimestamp,
        limit: NonZeroU16,
    ) -> Result<Vec<ExecutionRecord>, StoreError> {
        let rows = sqlx::query(
            "SELECT liveness.* FROM runtime.execution_liveness AS liveness
             JOIN runtime.runs AS run
               ON run.tenant_id = liveness.tenant_id AND run.run_id = liveness.run_id
             WHERE NOT liveness.closed AND liveness.due_at_ms IS NOT NULL
               AND liveness.due_at_ms <= $1 AND run.status IN (5, 6, 7, 8)
             ORDER BY liveness.due_at_ms, liveness.run_id, liveness.scope_kind,
                      liveness.scope_invocation_id
             LIMIT $2",
        )
        .bind(before.unix_millis())
        .bind(i64::from(
            limit
                .get()
                .min(musteragent_execution_liveness::MAX_DUE_SCOPES),
        ))
        .fetch_all(self.database.pool())
        .await?;
        rows.iter()
            .map(storage::decode)
            .filter(|record| record.as_ref().map_or(true, storage::stopping))
            .collect()
    }
}

impl TerminalCleanupDue for PostgresFencedExecutionLivenessJournal {
    fn terminal_cleanup_due<'a>(
        &'a self,
        before: UtcTimestamp,
        limit: NonZeroU16,
    ) -> ApplicationFuture<'a, Result<Vec<ExecutionRecord>, LivenessJournalError>> {
        Box::pin(async move {
            self.terminal_cleanup_due_inner(before, limit)
                .await
                .map_err(StoreError::port)
        })
    }
}
