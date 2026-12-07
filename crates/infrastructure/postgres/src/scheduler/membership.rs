//! Durable Worker membership behind the `WorkerMembershipStore` port: one row
//! per live Worker process with its free execution permits (migration 0007).
use std::time::Duration;

use musteragent_identity::UtcTimestamp;
use musteragent_run::WorkerId;
use musteragent_runtime_contract::ApplicationFuture;
use musteragent_scheduler::{DispatchError, MembershipView, WorkerMember, WorkerMembershipStore};
use sqlx::{PgPool, Row as _};

use super::{contract_error, database_error};

/// Rows of departed Workers are removed this long after their last heartbeat;
/// liveness itself is decided by the caller's window.
const DEPARTED_MEMBER_RETENTION: Duration = Duration::from_secs(10 * 60);

#[derive(Clone)]
pub struct PostgresWorkerMembership {
    pool: PgPool,
}

impl PostgresWorkerMembership {
    #[must_use]
    pub fn new(database: impl Into<crate::PostgresDatabaseRuntime>) -> Self {
        Self {
            pool: database.into().pool().clone(),
        }
    }

    async fn heartbeat_inner(
        &self,
        member_id: &WorkerId,
        free_permits: u32,
        liveness_window: Duration,
    ) -> Result<MembershipView, DispatchError> {
        let liveness_ms =
            i64::try_from(liveness_window.as_millis()).map_err(|_| contract_error())?;
        let retention_ms = i64::try_from(DEPARTED_MEMBER_RETENTION.as_millis())
            .map_err(|_| contract_error())?
            .max(liveness_ms);
        let rows = sqlx::query(
            "WITH clock AS (
                 SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint AS now_ms
             ), beat AS (
                 INSERT INTO runtime.worker_members AS member
                     (member_id, heartbeat_at_ms, free_permits)
                 SELECT $1, clock.now_ms, $2 FROM clock
                 ON CONFLICT (member_id) DO UPDATE
                    SET heartbeat_at_ms = EXCLUDED.heartbeat_at_ms,
                        free_permits = EXCLUDED.free_permits
                 RETURNING member.member_id, member.heartbeat_at_ms, member.free_permits
             ), departed AS (
                 DELETE FROM runtime.worker_members AS member
                 USING clock
                 WHERE member.member_id <> $1
                   AND member.heartbeat_at_ms < clock.now_ms - $4
             )
             SELECT beat.member_id, beat.heartbeat_at_ms, beat.free_permits,
                    clock.now_ms
             FROM beat CROSS JOIN clock
             UNION ALL
             SELECT member.member_id, member.heartbeat_at_ms, member.free_permits,
                    clock.now_ms
             FROM runtime.worker_members AS member CROSS JOIN clock
             WHERE member.member_id <> $1
               AND member.heartbeat_at_ms >= clock.now_ms - $3",
        )
        .bind(member_id.as_str())
        .bind(i32::try_from(free_permits).unwrap_or(i32::MAX))
        .bind(liveness_ms)
        .bind(retention_ms)
        .fetch_all(&self.pool)
        .await
        .map_err(database_error)?;
        let mut database_now = None;
        let mut members = Vec::with_capacity(rows.len());
        for row in rows {
            database_now = Some(row.try_get::<i64, _>("now_ms").map_err(database_error)?);
            members.push(WorkerMember {
                member_id: WorkerId::new(
                    row.try_get::<String, _>("member_id")
                        .map_err(database_error)?,
                )
                .map_err(|_| contract_error())?,
                heartbeat_at: UtcTimestamp::from_unix_millis(
                    row.try_get("heartbeat_at_ms").map_err(database_error)?,
                ),
                free_permits: u32::try_from(
                    row.try_get::<i32, _>("free_permits")
                        .map_err(database_error)?,
                )
                .map_err(|_| contract_error())?,
            });
        }
        // The upsert always returns this Worker's own row.
        let database_now = database_now.ok_or_else(contract_error)?;
        Ok(MembershipView {
            database_now: UtcTimestamp::from_unix_millis(database_now),
            members,
        })
    }
}

impl WorkerMembershipStore for PostgresWorkerMembership {
    fn heartbeat(
        &self,
        member_id: &WorkerId,
        free_permits: u32,
        liveness_window: Duration,
    ) -> ApplicationFuture<'_, Result<MembershipView, DispatchError>> {
        let member_id = member_id.clone();
        Box::pin(async move {
            self.heartbeat_inner(&member_id, free_permits, liveness_window)
                .await
        })
    }

    fn leave(&self, member_id: &WorkerId) -> ApplicationFuture<'_, Result<(), DispatchError>> {
        let member_id = member_id.clone();
        Box::pin(async move {
            sqlx::query("DELETE FROM runtime.worker_members WHERE member_id = $1")
                .bind(member_id.as_str())
                .execute(&self.pool)
                .await
                .map_err(database_error)?;
            Ok(())
        })
    }
}
