//! Claim of one notified Run by id: one read of the Run's claim facts and the
//! fenced claim transaction, with no scan and no maintenance in front; and the
//! stop reads that route a stop to the Attempt this Worker owns.
use super::*;

impl PostgresDispatchStore {
    pub(super) async fn claim_targeted(
        &self,
        run_id: RunId,
        worker_id: &WorkerId,
        lease_duration: Duration,
    ) -> Result<TargetedClaim, DispatchError> {
        let Some(TargetedCandidate {
            candidate,
            database_now: now,
            not_before,
        }) = self.ready_candidate(run_id).await?
        else {
            return Ok(TargetedClaim::NotClaimable);
        };
        if let Some(due_at) = not_before.filter(|due_at| *due_at > now) {
            return Ok(TargetedClaim::NotDue {
                due_at,
                database_now: now,
            });
        }
        let lease_millis =
            i64::try_from(lease_duration.as_millis()).map_err(|_| contract_error())?;
        let lease_expires_at = now
            .checked_add_millis(lease_millis)
            .ok_or_else(contract_error)?;
        let batch = self.claim_batch(candidate, worker_id.clone(), now, lease_expires_at)?;
        match observation::observe("claim_commit", self.ledger.claim_attempt(batch)).await {
            Ok(receipt) => Ok(TargetedClaim::Claimed(receipt)),
            Err(error) if is_append_race(&error) => Ok(TargetedClaim::Raced),
            Err(error) if is_claim_race(&error) => Ok(TargetedClaim::NotClaimable),
            Err(error) => Err(map_execution_error(error)),
        }
    }

    async fn stopping_runs_inner(&self, run_ids: Vec<RunId>) -> Result<Vec<RunId>, DispatchError> {
        let ids: Vec<uuid::Uuid> = run_ids.into_iter().map(RunId::into_uuid).collect();
        let stopping: Vec<uuid::Uuid> = sqlx::query_scalar(
            "SELECT run.run_id
             FROM runtime.runs AS run
             WHERE run.run_id = ANY($1::uuid[])
               AND run.status = 4",
        )
        .bind(ids)
        .fetch_all(&self.pool)
        .await
        .map_err(database_error)?;
        stopping
            .into_iter()
            .map(|run_id| RunId::from_uuid(run_id).map_err(|_| contract_error()))
            .collect()
    }

    /// The stop state of one owned Attempt under its complete fence, by the
    /// same rule as the lease heartbeat.
    async fn read_stop_intent_inner(
        &self,
        fence: &AttemptFence,
    ) -> Result<Option<AttemptStopIntent>, AttemptControlError> {
        let status: i16 = sqlx::query_scalar(
            "SELECT run.status
             FROM runtime.leases AS lease
             JOIN runtime.runs AS run
               ON run.tenant_id = lease.tenant_id AND run.run_id = lease.run_id
             JOIN runtime.attempts AS attempt
               ON attempt.tenant_id = lease.tenant_id
              AND attempt.attempt_id = lease.attempt_id
             WHERE lease.run_id = $1
               AND lease.attempt_id = $2
               AND lease.worker_id = $3
               AND lease.lease_id = $4
               AND lease.fencing_token = $5::bigint
               AND run.home_epoch = $6::bigint
               AND run.status IN (2, 4)
               AND attempt.status = 1",
        )
        .bind(fence.run_id.into_uuid())
        .bind(fence.attempt_id.into_uuid())
        .bind(fence.worker_id.as_str())
        .bind(fence.lease_id.into_uuid())
        .bind(fence.fencing_token.get().to_string())
        .bind(fence.home_epoch.get().to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| AttemptControlError::DatabaseUnavailable)?
        .ok_or(AttemptControlError::LeaseLost)?;
        Ok((status == 4).then_some(AttemptStopIntent::UserCancellation))
    }
}

impl TargetedDispatchStore for PostgresDispatchStore {
    fn claim_run(
        &self,
        run_id: RunId,
        worker_id: &WorkerId,
        lease_duration: Duration,
    ) -> ApplicationFuture<'_, Result<TargetedClaim, DispatchError>> {
        let worker_id = worker_id.clone();
        Box::pin(async move {
            observation::observe(
                "claim",
                self.claim_targeted(run_id, &worker_id, lease_duration),
            )
            .await
        })
    }

    fn stopping_runs(
        &self,
        run_ids: Vec<RunId>,
    ) -> ApplicationFuture<'_, Result<Vec<RunId>, DispatchError>> {
        Box::pin(self.stopping_runs_inner(run_ids))
    }
}

impl AttemptStopReader for PostgresDispatchStore {
    fn read_stop_intent(
        &self,
        fence: &AttemptFence,
    ) -> ApplicationFuture<'_, Result<Option<AttemptStopIntent>, AttemptControlError>> {
        let fence = fence.clone();
        Box::pin(async move { self.read_stop_intent_inner(&fence).await })
    }
}
