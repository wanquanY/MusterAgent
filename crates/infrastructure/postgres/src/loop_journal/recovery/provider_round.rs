use super::*;
pub(super) async fn require(
    tx: &mut sqlx::PgConnection,
    state: &JournalState,
    attempt: &AttemptContext,
    fence: musteragent_persistence_codec::ProviderRoundFence,
) -> Result<(), PostgresAgentLoopJournalError> {
    let row = sqlx::query("SELECT s.runtime_snapshot_id,s.content_hash,s.body_sha256 FROM runtime.runs r
        JOIN capability.runtime_snapshots s ON s.runtime_snapshot_id=r.runtime_snapshot_id AND s.tenant_id=r.tenant_id AND s.run_id=r.run_id AND s.conversation_id=r.conversation_id
        WHERE r.tenant_id=$1 AND r.conversation_id=$2 AND r.run_id=$3")
        .bind(state.tenant_id.into_uuid()).bind(state.conversation_id.into_uuid()).bind(attempt.run_id.into_uuid())
        .fetch_optional(&mut *tx).await?.ok_or(PostgresAgentLoopJournalError::CorruptState)?;
    let reference =
        crate::sealed_snapshot_ref(state.tenant_id, &row, crate::SnapshotColumns::PLAIN)
            .map_err(|_| PostgresAgentLoopJournalError::CorruptState)?;
    let sealed = crate::load_sealed_snapshot(
        tx,
        &musteragent_persistence_codec::ProtobufSnapshotCodec,
        reference,
    )
    .await
    .map_err(|error| match error {
        crate::SnapshotStoreError::Database(error) => error.into(),
        _ => PostgresAgentLoopJournalError::CorruptState,
    })?;
    if !fence.permits(
        sealed.content(),
        state.checkpoint.active_model_route_ordinal,
    ) {
        return Err(PostgresAgentLoopJournalError::InvalidModelBatch);
    }
    Ok(())
}
