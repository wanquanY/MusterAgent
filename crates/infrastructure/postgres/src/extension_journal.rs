//! Extension facts share the original conversation commit lane and worker fence.
use crate::{PostgresDatabaseRuntime, commit_lane};
use futures_util::TryStreamExt;
use musteragent_content_ref::Sha256;
use musteragent_extension::*;
use musteragent_runtime_contract::ApplicationFuture;
use sqlx::Row;

/// Durable multi-worker implementation of the P5 audit boundary.
#[derive(Clone)]
pub struct PostgresExtensionJournal {
    database: PostgresDatabaseRuntime,
}
impl PostgresExtensionJournal {
    /// Share the scheduler database and its original conversation commit lane.
    pub fn new(database: impl Into<PostgresDatabaseRuntime>) -> Self {
        Self {
            database: database.into(),
        }
    }
}
fn error(value: impl std::fmt::Display) -> ExtensionError {
    ExtensionError::Audit(value.to_string())
}
fn terminal_observation(fact: &ExtensionFact) -> bool {
    let terminal_hook = |hook: &Hook| {
        matches!(
            hook,
            Hook::AgentEnd
                | Hook::SessionEnd
                | Hook::SessionShutdown
                | Hook::ServiceStop
                | Hook::SubagentSpawned
                | Hook::SubagentEnded
        )
    };
    match fact {
        ExtensionFact::Lifecycle { hook, .. } | ExtensionFact::Service { hook, .. } => {
            terminal_hook(hook)
        }
        ExtensionFact::HookFailed {
            failure,
            continues: true,
        } => terminal_hook(&failure.hook),
        _ => false,
    }
}
impl ExtensionJournal for PostgresExtensionJournal {
    fn append<'a>(
        &'a self,
        context: &'a ExtensionContext,
        key: &'a str,
        fact: ExtensionFact,
    ) -> ApplicationFuture<'a, Result<(), ExtensionError>> {
        Box::pin(async move {
            if context.run.run_id != context.attempt.run_id || key.is_empty() || key.len() > 512 {
                return Err(ExtensionError::IdentityMismatch);
            }
            if let ExtensionFact::Lifecycle {
                hook,
                child_run_id: Some(child),
                ..
            } = &fact
                && matches!(hook, Hook::SubagentSpawned | Hook::SubagentEnded)
            {
                let kind = if *hook == Hook::SubagentSpawned {
                    "subagent_spawned"
                } else {
                    "subagent_ended"
                };
                let valid:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM runtime.delegations d JOIN runtime.delegation_events e ON e.delegation_id=d.delegation_id WHERE d.tenant_id=$1 AND d.parent_run_id=$2 AND d.child_run_id=$3 AND e.kind=$4)")
                    .bind(context.run.tenant_id.into_uuid()).bind(context.run.run_id.into_uuid()).bind(child.into_uuid()).bind(kind).fetch_one(self.database.pool()).await.map_err(error)?;
                if !valid {
                    return Err(ExtensionError::IdentityMismatch);
                }
            }
            let terminal = terminal_observation(&fact);
            let replacement: Option<uuid::Uuid> = match &fact {
                ExtensionFact::ArgumentsRewritten { content, .. }
                | ExtensionFact::MemoryRewritten { content, .. } => {
                    Some(content.content_id.parse().map_err(error)?)
                }
                _ => None,
            };
            let call_id = match &fact {
                ExtensionFact::ArgumentsRewritten { call_id, .. }
                | ExtensionFact::ToolDenied { call_id, .. } => Some(call_id.clone()),
                _ => None,
            };
            let loop_level: Option<i16> = None;
            let record = ExtensionFactRecord {
                run_id: context.run.run_id,
                attempt_id: context.attempt.attempt_id,
                key: key.to_owned(),
                fact,
            };
            let payload = serde_json::to_vec(&record).map_err(error)?;
            if payload.len() > 1024 * 1024 {
                return Err(error("extension fact exceeds byte budget"));
            }
            let hash = Sha256::digest(&payload).into_bytes();
            let mut tx = commit_lane::acquire_for_run(&self.database, context.run.run_id)
                .await
                .map_err(error)?
                .ok_or(ExtensionError::IdentityMismatch)?;
            // A completed attempt may append only terminal observer facts and only
            // while it remains the latest generation. Lost leases cannot dispatch
            // hooks or manufacture terminal receipts.
            let authorized: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM runtime.runs r JOIN runtime.attempts a ON a.run_id=r.run_id AND a.tenant_id=r.tenant_id LEFT JOIN runtime.leases l ON l.run_id=r.run_id AND l.attempt_id=a.attempt_id WHERE r.run_id=$1 AND r.tenant_id=$2 AND r.conversation_id=$3 AND r.home_epoch=$4 AND a.attempt_id=$5 AND a.attempt_number=$6 AND a.fencing_token=$7 AND a.worker_id=$8 AND NOT EXISTS(SELECT 1 FROM runtime.attempts newer WHERE newer.run_id=r.run_id AND newer.attempt_number>a.attempt_number) AND ((a.status=1 AND l.lease_id=$9 AND l.worker_id=$8 AND l.fencing_token=$7 AND l.expires_at_ms>floor(extract(epoch FROM clock_timestamp())*1000)::bigint) OR ($10 AND a.status IN (2,3,4,5))))")
                .bind(context.run.run_id.into_uuid()).bind(context.run.tenant_id.into_uuid()).bind(context.run.conversation_id.into_uuid()).bind(i64::try_from(context.run.home_epoch.get()).map_err(error)?)
                .bind(context.attempt.attempt_id.into_uuid()).bind(i32::try_from(context.attempt.attempt_number.get()).map_err(error)?).bind(i64::try_from(context.attempt.fencing_token.get()).map_err(error)?)
                .bind(context.attempt.worker_id.as_str()).bind(context.attempt.lease_id.into_uuid()).bind(terminal).fetch_one(&mut *tx).await.map_err(error)?;
            if !authorized {
                return Err(error("extension attempt fence is stale"));
            }
            let existing: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as("SELECT payload,payload_hash FROM runtime.extension_facts WHERE tenant_id=$1 AND run_id=$2 AND attempt_id=$3 AND fact_key=$4")
                .bind(context.run.tenant_id.into_uuid()).bind(context.run.run_id.into_uuid()).bind(context.attempt.attempt_id.into_uuid()).bind(key).fetch_optional(&mut *tx).await.map_err(error)?;
            if let Some((bytes, digest)) = existing {
                if bytes != payload || digest != hash {
                    return Err(error("extension fact idempotency conflict"));
                }
                tx.commit().await.map_err(error)?;
                return Ok(());
            }
            let id = uuid::Uuid::now_v7();
            let now = crate::ledger::database_now_ms(&mut tx)
                .await
                .map_err(error)?;
            sqlx::query("INSERT INTO runtime.extension_facts(record_id,tenant_id,conversation_id,run_id,attempt_id,fact_key,payload,payload_hash,committed_at_ms,call_id,loop_level,replacement_content_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)")
                .bind(id).bind(context.run.tenant_id.into_uuid()).bind(context.run.conversation_id.into_uuid()).bind(context.run.run_id.into_uuid()).bind(context.attempt.attempt_id.into_uuid()).bind(key).bind(&payload).bind(hash.as_slice()).bind(now.unix_millis()).bind(call_id).bind(loop_level).bind(replacement).execute(&mut *tx).await.map_err(error)?;
            sqlx::query("INSERT INTO event_store.outbox(message_id,tenant_id,conversation_id,topic,payload,payload_hash,committed_at_ms,available_at_ms) VALUES($1,$2,$3,$4,$5,$6,$7,$7)")
                .bind(id).bind(context.run.tenant_id.into_uuid()).bind(context.run.conversation_id.into_uuid()).bind(EXTENSION_OUTBOX_TOPIC).bind(payload).bind(hash.as_slice()).bind(now.unix_millis()).execute(&mut *tx).await.map_err(error)?;
            tx.commit().await.map_err(error)
        })
    }
    fn select<'a>(
        &'a self,
        context: &'a ExtensionContext,
        query: FactQuery,
    ) -> ApplicationFuture<'a, Result<Vec<ExtensionFactRecord>, ExtensionError>> {
        Box::pin(async move {
            let (selection, key) = match query {
                FactQuery::All => ("SELECT * FROM runtime.extension_facts WHERE tenant_id=$1 AND run_id=$3 AND attempt_id=$4 AND $6::text[] IS NULL".to_owned(), None),
                FactQuery::Key(key) => ("SELECT * FROM runtime.extension_facts WHERE tenant_id=$1 AND run_id=$3 AND attempt_id=$4 AND fact_key=($6::text[])[1]".into(), Some(vec![key])),
                FactQuery::Call(call) => ("SELECT * FROM runtime.extension_facts WHERE tenant_id=$1 AND run_id=$3 AND attempt_id=$4 AND call_id=($6::text[])[1]".into(), Some(vec![call])),
            };
            let sql = format!(
                "SELECT f.payload,f.payload_hash FROM ({selection}) f JOIN runtime.runs r ON r.run_id=f.run_id AND r.tenant_id=f.tenant_id AND r.conversation_id=f.conversation_id WHERE f.conversation_id=$2 AND r.home_epoch=$5 ORDER BY f.record_id"
            );
            let mut rows = sqlx::query(&sql)
                .bind(context.run.tenant_id.into_uuid())
                .bind(context.run.conversation_id.into_uuid())
                .bind(context.run.run_id.into_uuid())
                .bind(context.attempt.attempt_id.into_uuid())
                .bind(i64::try_from(context.run.home_epoch.get()).map_err(error)?)
                .bind(key)
                .fetch(self.database.pool());
            let mut decoded = Vec::new();
            let mut total = 0usize;
            while let Some(row) = rows.try_next().await.map_err(error)? {
                let bytes: Vec<u8> = row.try_get("payload").map_err(error)?;
                total = total
                    .checked_add(bytes.len())
                    .ok_or_else(|| error("extension history byte overflow"))?;
                if total > 16 * 1024 * 1024 || decoded.len() >= 16384 {
                    return Err(error("extension history exceeds read budget"));
                }
                let hash: Vec<u8> = row.try_get("payload_hash").map_err(error)?;
                if Sha256::digest(&bytes).into_bytes().as_slice() != hash.as_slice() {
                    return Err(error("extension fact integrity mismatch"));
                }
                let record = decode_extension_fact(&bytes)?;
                if record.run_id != context.run.run_id
                    || record.attempt_id != context.attempt.attempt_id
                {
                    return Err(ExtensionError::IdentityMismatch);
                }
                decoded.push(record);
            }
            Ok(decoded)
        })
    }
}

/// Indexed admission check over the original kernel tool invocations.
/// No extension-specific admission/result rows are created.
pub struct PostgresExtensionToolHistory {
    database: PostgresDatabaseRuntime,
}
impl PostgresExtensionToolHistory {
    /// Reuse the same database as the durable loop.
    pub fn new(database: impl Into<PostgresDatabaseRuntime>) -> Self {
        Self {
            database: database.into(),
        }
    }
}
impl ToolHistory for PostgresExtensionToolHistory {
    fn requested<'a>(
        &'a self,
        context: &'a ExtensionContext,
        call_id: &'a str,
    ) -> ApplicationFuture<'a, Result<bool, ExtensionError>> {
        Box::pin(async move {
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM tool.tool_invocations i JOIN runtime.runs r ON r.run_id=i.run_id AND r.tenant_id=i.tenant_id WHERE i.tenant_id=$1 AND i.run_id=$2 AND i.requested_by_attempt_id=$3 AND i.tool_call_id=$4 AND r.conversation_id=$5 AND r.home_epoch=$6)")
                .bind(context.run.tenant_id.into_uuid()).bind(context.run.run_id.into_uuid()).bind(context.attempt.attempt_id.into_uuid()).bind(call_id).bind(context.run.conversation_id.into_uuid()).bind(i64::try_from(context.run.home_epoch.get()).map_err(error)?).fetch_one(self.database.pool()).await.map_err(error)
        })
    }
}
