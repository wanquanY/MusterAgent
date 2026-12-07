//! Per-Run Dialogue authority comes from the original immutable Snapshot. Goal
//! sessions retain routing identity only, so they cannot carry mutable Run pins.
use super::*;
use musteragent_runtime_snapshot::OwnerGoalSnapshotAuthority;

pub(crate) async fn goal_authority(
    tx: &mut PgConnection,
    actor: Actor,
    agent: AgentId,
    run: RunId,
) -> Result<OwnerGoalSnapshotAuthority, DialogueStoreError> {
    let row = sqlx::query("SELECT snapshot.runtime_snapshot_id,snapshot.content_hash,snapshot.body_sha256,s.source_goal_id,s.goal_binding_revision,s.dialogue_id
        FROM runtime.runs r JOIN capability.runtime_snapshots snapshot
          ON snapshot.runtime_snapshot_id=r.runtime_snapshot_id AND snapshot.tenant_id=r.tenant_id
          AND snapshot.conversation_id=r.conversation_id AND snapshot.run_id=r.run_id
        JOIN agent.dialogue_sessions s ON s.tenant_id=r.tenant_id AND s.conversation_id=r.conversation_id
        WHERE r.tenant_id=$1 AND r.run_id=$2 AND s.owner_id=$3 AND s.agent_id=$4
          AND s.subject_kind='goal' AND s.purpose='goal_execution' AND r.erasure_job_id IS NULL")
        .bind(actor.tenant_id.into_uuid()).bind(run.into_uuid()).bind(actor.principal_id.into_uuid())
        .bind(agent.into_uuid()).fetch_optional(&mut *tx).await.map_err(db)?
        .ok_or(DialogueStoreError::Unavailable)?;
    decode_goal_authority(tx, &row, actor, agent).await
}

/// Shared proof verification. Callers select visibility separately: active
/// execution excludes erased runs; historical usage retains financial identity.
pub(crate) async fn decode_goal_authority(
    tx: &mut PgConnection,
    row: &sqlx::postgres::PgRow,
    actor: Actor,
    agent: AgentId,
) -> Result<OwnerGoalSnapshotAuthority, DialogueStoreError> {
    let reference = crate::sealed_snapshot_ref(actor.tenant_id, row, crate::SnapshotColumns::PLAIN)
        .map_err(|_| DialogueStoreError::Corrupt)?;
    let sealed = crate::load_sealed_snapshot(
        tx,
        &musteragent_persistence_codec::ProtobufSnapshotCodec,
        reference,
    )
    .await
    .map_err(|error| match error {
        crate::SnapshotStoreError::Database(error) => db(error),
        _ => DialogueStoreError::Corrupt,
    })?;
    let snapshot = sealed.content();
    let authority = snapshot
        .owner_goal_authority
        .clone()
        .ok_or(DialogueStoreError::Corrupt)?;
    if actor.principal_kind != PrincipalKind::User
        || authority.context_cut.tenant_id != actor.tenant_id
        || authority.context_cut.owner_id != actor.principal_id
        || authority.context_cut.agent_id != agent
        || snapshot.agent.agent_id != agent
        || authority.context_cut.dialogue_id.into_uuid()
            != row.try_get::<uuid::Uuid, _>("dialogue_id").map_err(db)?
        || authority.goal_id.into_uuid()
            != row.try_get::<uuid::Uuid, _>("source_goal_id").map_err(db)?
        || authority.binding_revision
            != unsigned(row.try_get("goal_binding_revision").map_err(db)?)?
    {
        return Err(DialogueStoreError::RevisionConflict);
    }
    Ok(authority)
}
