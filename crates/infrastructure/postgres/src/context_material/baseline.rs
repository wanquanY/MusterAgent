//! Durable PostgreSQL compaction baseline lookup.

use super::*;

pub(crate) struct PlanPredecessor {
    pub(crate) next_iteration: u32,
    pub(crate) source_seq_to: ConversationSeq,
    pub(crate) same_iteration_predecessor: Option<ContextSnapshotId>,
}

impl PostgresContextMaterialSource {
    pub(super) async fn load_previous_plan(
        &self,
        tenant_id: TenantId,
        conversation_id: ConversationId,
        run_id: RunId,
        PlanPredecessor {
            next_iteration,
            source_seq_to,
            same_iteration_predecessor,
        }: PlanPredecessor,
        branch_facts: &LedgerFacts,
    ) -> Result<Option<PreviousContextPlan>, PostgresContextMaterialError> {
        // Candidates in selection order, a page at a time: the newest
        // applicable checkpoint is almost always the first one, so a long
        // conversation's older checkpoints are never read.
        let mut after: Option<(String, i64, uuid::Uuid)> = None;
        let selected = loop {
            let rows = sqlx::query(
                "SELECT plan.snapshot_id,
                        plan.source_sequence_to::text AS source_sequence_to,
                        plan.created_at_ms,
                        plan.retained_record_ids,
                        plan.summary_content_id,
                        plan.summary_content_hash,
                        plan.summary_content_bytes::text AS summary_content_bytes,
                        checkpoint.context_branch_id AS checkpoint_branch_id,
                        checkpoint.conversation_seq::text AS checkpoint_sequence
                 FROM runtime.context_plans AS plan
                 JOIN artifact.content_refs AS content
                   ON content.tenant_id = $1
                  AND content.content_id = plan.summary_content_id
                  AND content.content_hash = plan.summary_content_hash
                  AND content.byte_length = plan.summary_content_bytes
                  AND content.state = 2
                 JOIN runtime.context_compaction_slots AS slot
                   ON slot.tenant_id = plan.tenant_id
                  AND slot.run_id = plan.run_id
                  AND slot.loop_iteration = plan.iteration
                 JOIN runtime.model_invocations AS invocation
                   ON invocation.invocation_id = slot.invocation_id
                  AND invocation.status = 2
                 JOIN event_store.ledger_records AS checkpoint
                   ON checkpoint.record_id = plan.ledger_record_id
                  AND checkpoint.tenant_id = plan.tenant_id
                  AND checkpoint.conversation_id = plan.conversation_id
                 WHERE plan.tenant_id = $1
                   AND plan.conversation_id = $2
                   AND plan.source_sequence_to <= $5::bigint
                   AND plan.input_tokens_after < plan.input_tokens_before
                   AND (
                        (plan.run_id = $3 AND plan.iteration < $4)
                        OR (plan.run_id = $3 AND plan.iteration = $4 AND
                            COALESCE(plan.lineage_generation,1) <= (
                                SELECT COALESCE(parent.lineage_generation,1)
                                FROM runtime.context_plans parent
                                WHERE parent.tenant_id=$1 AND parent.run_id=$3
                                  AND parent.iteration=$4 AND parent.snapshot_id=$6
                            ))
                        OR plan.run_id <> $3
                   )
                   AND ($7::bigint IS NULL
                        OR (plan.source_sequence_to, plan.created_at_ms, plan.snapshot_id)
                           < ($7::bigint, $8::bigint, $9::uuid))
                 ORDER BY plan.source_sequence_to DESC,
                          plan.created_at_ms DESC,
                          plan.snapshot_id DESC
                 LIMIT $10",
            )
            .bind(tenant_id.into_uuid())
            .bind(conversation_id.into_uuid())
            .bind(run_id.into_uuid())
            .bind(i32::try_from(next_iteration)?)
            .bind(source_seq_to.get().to_string())
            .bind(same_iteration_predecessor.map(|id| id.into_uuid()))
            .bind(after.as_ref().map(|(sequence, _, _)| sequence.clone()))
            .bind(after.as_ref().map(|(_, created, _)| *created))
            .bind(after.as_ref().map(|(_, _, snapshot)| *snapshot))
            .bind(PREVIOUS_PLAN_PAGE)
            .fetch_all(&self.pool)
            .await?;
            let exhausted = rows.len() < usize::try_from(PREVIOUS_PLAN_PAGE)?;
            let mut found = None;
            for row in rows {
                after = Some((
                    row.try_get::<String, _>("source_sequence_to")?,
                    row.try_get::<i64, _>("created_at_ms")?,
                    row.try_get::<uuid::Uuid, _>("snapshot_id")?,
                ));
                let checkpoint_branch_id = row
                    .try_get::<Option<uuid::Uuid>, _>("checkpoint_branch_id")?
                    .map(ContextBranchId::from_uuid)
                    .transpose()
                    .map_err(|_| PostgresContextMaterialError::CorruptState)?;
                let checkpoint_sequence =
                    ConversationSeq::new(parse_u64(row.try_get("checkpoint_sequence")?)?)
                        .map_err(|_| PostgresContextMaterialError::CorruptState)?;
                if branch_facts.active_branch_includes(checkpoint_branch_id, checkpoint_sequence)? {
                    found = Some(row);
                    break;
                }
            }
            if found.is_some() || exhausted {
                break found;
            }
        };
        let Some(row) = selected else {
            return Ok(None);
        };
        let summary_ref = ContentRef {
            content_id: id(row.try_get("summary_content_id")?)?,
            media_type: MediaType::new("application/vnd.musteragent.legacy.context-summary+json")
                .map_err(|_| PostgresContextMaterialError::CorruptState)?,
            byte_length: parse_u64(row.try_get("summary_content_bytes")?)?,
            sha256: Sha256::from_bytes(row.try_get::<Vec<u8>, _>("summary_content_hash")?)
                .map_err(|_| PostgresContextMaterialError::CorruptState)?,
        };
        let bytes = self.content.read(tenant_id, &summary_ref).await?;
        verify_content(&summary_ref, &bytes)
            .map_err(|_| PostgresContextMaterialError::CorruptState)?;
        Ok(Some(PreviousContextPlan {
            snapshot_id: ContextSnapshotId::from_uuid(row.try_get("snapshot_id")?)
                .map_err(|_| PostgresContextMaterialError::CorruptState)?,
            source_seq_to: ConversationSeq::new(parse_u64(row.try_get("source_sequence_to")?)?)
                .map_err(|_| PostgresContextMaterialError::CorruptState)?,
            retained_record_ids: row
                .try_get::<Vec<uuid::Uuid>, _>("retained_record_ids")?
                .into_iter()
                .map(|value| {
                    LedgerRecordId::from_uuid(value)
                        .map_err(|_| PostgresContextMaterialError::CorruptState)
                })
                .collect::<Result<Vec<_>, _>>()?,
            summary: MaterializedContent {
                content_ref: summary_ref,
                bytes,
            },
        }))
    }
}

/// Checkpoint candidates read per round trip, newest first.
const PREVIOUS_PLAN_PAGE: i64 = 8;

pub(super) struct PreviousContextPlan {
    pub(super) snapshot_id: ContextSnapshotId,
    pub(super) source_seq_to: ConversationSeq,
    pub(super) retained_record_ids: Vec<LedgerRecordId>,
    pub(super) summary: MaterializedContent,
}

pub(super) struct RejectedRequestSizes {
    pub(super) rejected_request_bytes: Option<u64>,
    pub(super) rejected_encoded_body_bytes: Option<u64>,
    pub(super) run_request_too_large_rejected_bytes: Option<u64>,
}

impl PostgresContextMaterialSource {
    pub(super) async fn rejected_request_bytes(
        &self,
        context: &musteragent_run::RunContext,
        rejected: bool,
        invocation_id: Option<InvocationId>,
    ) -> Result<RejectedRequestSizes, PostgresContextMaterialError> {
        // Run-scoped learned 413 limit: persists for every later plan in the Run
        // once any HTTP 413 (`request_too_large`) has occurred.
        let run_min_413: Option<String> = sqlx::query_scalar(
            "SELECT MIN(rejected_encoded_body_bytes)::text
             FROM runtime.model_invocations
             WHERE tenant_id = $1 AND conversation_id = $2 AND run_id = $3
               AND status = 3
               AND terminal_error = $4
               AND rejected_encoded_body_bytes IS NOT NULL",
        )
        .bind(context.tenant_id.into_uuid())
        .bind(context.conversation_id.into_uuid())
        .bind(context.run_id.into_uuid())
        .bind(
            musteragent_runtime_contract::ErrorCode::RequestTooLarge
                .as_str()
                .as_bytes()
                .to_vec(),
        )
        .fetch_one(&self.pool)
        .await?;
        let run_request_too_large_rejected_bytes = run_min_413.map(parse_u64).transpose()?;

        if !rejected {
            return Ok(RejectedRequestSizes {
                rejected_request_bytes: None,
                rejected_encoded_body_bytes: None,
                run_request_too_large_rejected_bytes,
            });
        }
        let invocation_id = invocation_id.ok_or(PostgresContextMaterialError::CorruptState)?;
        let row = sqlx::query(
            "SELECT COALESCE(invocation.request_byte_length::text, content.byte_length::text) AS canonical_bytes,
                    invocation.rejected_encoded_body_bytes::text AS encoded_bytes
             FROM runtime.model_invocations AS invocation
             LEFT JOIN artifact.content_refs AS content
               ON content.tenant_id=invocation.tenant_id
              AND content.content_id=invocation.request_content_id
              AND content.content_hash=invocation.request_hash
             WHERE invocation.tenant_id=$1 AND invocation.conversation_id=$2
               AND invocation.run_id=$3 AND invocation.invocation_id=$4",
        )
        .bind(context.tenant_id.into_uuid())
        .bind(context.conversation_id.into_uuid())
        .bind(context.run_id.into_uuid())
        .bind(invocation_id.into_uuid())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(PostgresContextMaterialError::CorruptState)?;
        let canonical: Option<String> = row.try_get("canonical_bytes")?;
        let encoded: Option<String> = row.try_get("encoded_bytes")?;
        let canonical = parse_u64(canonical.ok_or(PostgresContextMaterialError::CorruptState)?)?;
        let encoded = encoded.map(parse_u64).transpose()?;
        Ok(RejectedRequestSizes {
            rejected_request_bytes: Some(canonical),
            rejected_encoded_body_bytes: encoded,
            run_request_too_large_rejected_bytes,
        })
    }
}

/// The length of the exact request a model invocation began with. Never
/// inferred from the most recently prepared ContextPlan. Since migration 0013
/// the invocation records it; an invocation begun by a writer from before
/// that migration (a rolling deploy) still names its stored request, whose
/// row carries the length. One statement serves both.
#[cfg(test)]
pub(super) async fn invocation_request_length(
    pool: &sqlx::PgPool,
    tenant_id: TenantId,
    conversation_id: ConversationId,
    run_id: RunId,
    invocation_id: InvocationId,
) -> Result<u64, PostgresContextMaterialError> {
    let bytes: Option<String> = sqlx::query_scalar(
        "SELECT COALESCE(invocation.request_byte_length::text, content.byte_length::text)
         FROM runtime.model_invocations AS invocation
         LEFT JOIN artifact.content_refs AS content
           ON content.tenant_id=invocation.tenant_id
          AND content.content_id=invocation.request_content_id
          AND content.content_hash=invocation.request_hash
         WHERE invocation.tenant_id=$1 AND invocation.conversation_id=$2
           AND invocation.run_id=$3 AND invocation.invocation_id=$4",
    )
    .bind(tenant_id.into_uuid())
    .bind(conversation_id.into_uuid())
    .bind(run_id.into_uuid())
    .bind(invocation_id.into_uuid())
    .fetch_optional(pool)
    .await?
    .flatten();
    parse_u64(bytes.ok_or(PostgresContextMaterialError::CorruptState)?)
}
