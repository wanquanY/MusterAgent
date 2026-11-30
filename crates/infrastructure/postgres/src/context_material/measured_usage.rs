//! Same-Run physical input usage; an installed summary invalidates older facts.
use super::*;
use musteragent_context::MeasuredContextUsage;

/// The latest current-Run Assistant entry with a proven physical origin.
pub(super) struct MeasuredUsageSource {
    origin: AssistantOrigin,
    source_sequence: ConversationSeq,
}

impl MeasuredUsageSource {
    pub(super) fn latest(context: &RunContext, entries: &[ContextEntry]) -> Option<Self> {
        entries
            .iter()
            .filter(|entry| {
                entry.source_run_id == Some(context.run_id)
                    && entry.message.role == CanonicalRole::Assistant
                    && entry.assistant_origin.is_some()
            })
            .max_by_key(|entry| entry.source_sequence)
            .and_then(|entry| {
                Some(Self {
                    origin: entry.assistant_origin.clone()?,
                    source_sequence: entry.source_sequence,
                })
            })
    }
}

impl PostgresContextMaterialSource {
    /// A bounded load may leave out a current-Run Assistant entry at or before
    /// the baseline's cut; its usage is already invalidated by that checkpoint
    /// (the plan committed after every record it covers), so the result is
    /// the one complete material gives.
    pub(super) async fn load_measured_usage(
        &self,
        context: &RunContext,
        latest: Option<MeasuredUsageSource>,
        baseline: Option<&MaterializedContextBaseline>,
        recovery: Option<&AssistantOrigin>,
    ) -> Result<Option<MeasuredContextUsage>, PostgresContextMaterialError> {
        let Some(origin) = recovery.or_else(|| latest.as_ref().map(|latest| &latest.origin)) else {
            return Ok(None);
        };
        let row = sqlx::query(
            "SELECT (usage.input_tokens_uncached::numeric + usage.provider_cache_read_tokens + usage.provider_cache_write_tokens)::text AS input_tokens,
                    invocation.started_conversation_seq::text AS source_sequence
             FROM runtime.model_invocations invocation JOIN runtime.model_usage_facts usage ON usage.invocation_id=invocation.invocation_id AND usage.tenant_id=invocation.tenant_id
             WHERE invocation.tenant_id=$1 AND invocation.conversation_id=$2 AND invocation.run_id=$3
               AND invocation.invocation_id=$4 AND invocation.purpose=1
               AND (invocation.status=2 OR (invocation.status=3 AND invocation.terminal_stop_reason IN (3,7)))")
            .bind(context.tenant_id.into_uuid()).bind(context.conversation_id.into_uuid()).bind(context.run_id.into_uuid())
            .bind(origin.invocation_id.into_uuid()).fetch_optional(&self.pool).await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let source_sequence = if recovery.is_some() {
            ConversationSeq::new(parse_u64(row.try_get("source_sequence")?)?)
                .map_err(|_| PostgresContextMaterialError::CorruptState)?
        } else {
            latest
                .as_ref()
                .ok_or(PostgresContextMaterialError::CorruptState)?
                .source_sequence
        };
        if let Some(baseline) = baseline {
            let checkpoint: String = sqlx::query_scalar("SELECT committed_sequence::text FROM runtime.context_plans WHERE tenant_id=$1 AND conversation_id=$2 AND snapshot_id=$3")
                .bind(context.tenant_id.into_uuid()).bind(context.conversation_id.into_uuid()).bind(baseline.snapshot_id.into_uuid())
                .fetch_one(&self.pool).await?;
            if parse_u64(checkpoint)? >= source_sequence.get() {
                return Ok(None);
            }
        }
        Ok(Some(MeasuredContextUsage {
            source_sequence,
            input_tokens: parse_u64(row.try_get("input_tokens")?)?,
            recovery_origin: recovery.cloned(),
        }))
    }
}
