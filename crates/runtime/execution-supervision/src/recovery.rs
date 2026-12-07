//! Durable closure of an unobserved physical execution on takeover or
//! unconfirmed emergency cleanup. Closes immediately as `StopUnconfirmed` in
//! one commit with no challenge wait and no cleanup wait.
use super::*;
use musteragent_runtime_contract::execution_liveness::{ExecutionLivenessPolicy, ExecutionScope};

pub async fn close_unobserved_execution(
    journal: &dyn FencedExecutionLivenessJournal<Owner = AttemptContext>,
    _clock: &dyn LivenessHomeClock,
    owner: &AttemptContext,
    scope: ExecutionScope,
    policy: &ExecutionLivenessPolicy,
) -> Result<(), ExecutionSupervisionError> {
    use musteragent_execution_liveness::{ExecutionRecord, RecordMutation};
    let budget = policy.windows().observation_request;
    let record = tokio::time::timeout(budget, journal.load(owner, scope))
        .await
        .map_err(|_| ExecutionSupervisionError::JournalRequestExpired)??
        .ok_or(LivenessError::InvalidPhase)?;
    if record.binding().scope != scope
        || record.binding().run_id != owner.run_id
        || record.policy() != policy
    {
        return Err(LivenessError::BindingMismatch.into());
    }
    if record.is_closed() {
        return Ok(());
    }
    if matches!(
        &record,
        ExecutionRecord::Checkpoint(checkpoint)
            if matches!(checkpoint.state().phase(), Phase::Waiting { .. })
    ) {
        return Err(LivenessError::InvalidPhase.into());
    }
    let mut rebound = record.binding();
    rebound.owner_attempt_id = owner.attempt_id;
    rebound.owner_fence = owner.fencing_token;
    let transition = tokio::time::timeout(
        budget,
        journal.mutate(
            owner,
            scope,
            record.revision(),
            RecordMutation::AbandonRecovery { rebound },
        ),
    )
    .await
    .map_err(|_| ExecutionSupervisionError::JournalRequestExpired)??;
    if !transition.next.is_closed() {
        return Err(LivenessError::InvalidPhase.into());
    }
    Ok(())
}
