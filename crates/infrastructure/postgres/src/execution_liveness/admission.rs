use super::*;
use musteragent_runtime_contract::execution_liveness::{
    ExecutionOperationKind, execution_operation_identity,
};
pub(super) struct Operation {
    pub kind: ExecutionOperationKind,
    pub request_hash: Sha256,
    pub tool_key: Option<String>,
    pub terminal: bool,
}
pub(super) async fn operation(
    tx: &mut sqlx::PgConnection,
    binding: ExecutionBinding,
) -> Result<Operation, StoreError> {
    let (_, invocation) = scope_parts(binding.scope);
    let rows=sqlx::query("SELECT 1 AS kind,request_hash,tool_ref AS tool_key,(status IN (4,5,7)) AS terminal FROM tool.tool_invocations WHERE tenant_id=$1 AND run_id=$2 AND invocation_id=$3 UNION ALL SELECT CASE WHEN assistant_message_id IS NOT NULL THEN 2 ELSE 3 END,request_hash,NULL,(status!=1) FROM runtime.model_invocations WHERE tenant_id=$1 AND run_id=$2 AND invocation_id=$3")
        .bind(binding.tenant_id.into_uuid()).bind(binding.run_id.into_uuid()).bind(invocation.into_uuid()).fetch_all(&mut *tx).await?;
    if rows.len() != 1 {
        return Err(StoreError::Invalid);
    }
    let row = &rows[0];
    let kind = match row.try_get::<i32, _>("kind")? {
        1 => ExecutionOperationKind::Tool,
        2 => ExecutionOperationKind::Model,
        3 => ExecutionOperationKind::AuxiliaryModel,
        _ => return Err(StoreError::Corrupt),
    };
    Ok(Operation {
        kind,
        request_hash: Sha256::from_bytes(row.try_get::<Vec<u8>, _>("request_hash")?)
            .map_err(|_| StoreError::Corrupt)?,
        tool_key: row.try_get("tool_key")?,
        terminal: row.try_get("terminal")?,
    })
}
/// Validate an admission against its source operation and return that
/// operation (its Tool key decides what the record holds).
pub(super) async fn validate(
    journal: &PostgresFencedExecutionLivenessJournal,
    tx: &mut sqlx::PgConnection,
    state: &CommitLaneState,
    owner: &AttemptContext,
    admission: &ExecutionAdmission,
) -> Result<Operation, StoreError> {
    let binding = admission.binding;
    let source = operation(tx, binding).await?;
    if matches!(binding.scope, ExecutionScope::RunHandoff { .. }) != source.terminal {
        return Err(StoreError::Invalid);
    }
    let (profile, hash) = run_profile(journal, tx, state, owner).await?;
    let policy = match binding.scope {
        ExecutionScope::RunHandoff { .. } => profile.handoff_policy(),
        ExecutionScope::Invocation(_) => match source.kind {
            ExecutionOperationKind::Tool => {
                let key = source.tool_key.as_deref().ok_or(StoreError::Invalid)?;
                let identity = snapshot_identity(tx, state, owner).await?;
                if let Some(private) = private_tool(journal, tx, &identity, key).await? {
                    private.liveness.as_ref().clone()
                } else {
                    let sealed = sealed(journal, tx, &identity).await?;
                    let hash = identity.hash();
                    let tool = match sealed
                        .content()
                        .tools
                        .iter()
                        .find(|tool| tool.manifest.key.as_str() == key)
                    {
                        Some(tool) => tool,
                        None => journal.prepared_tool(hash, key)?,
                    };
                    tool.manifest
                        .execution_policy
                        .liveness()
                        .ok_or(StoreError::Invalid)?
                        .as_ref()
                        .clone()
                }
            }
            ExecutionOperationKind::Model | ExecutionOperationKind::AuxiliaryModel => {
                profile.model_policy()
            }
        },
    };
    if matches!(binding.scope, ExecutionScope::Invocation(_))
        && source.kind == ExecutionOperationKind::Tool
    {
        let (_, invocation) = scope_parts(binding.scope);
        let row = sqlx::query("SELECT deadline_ms,activity_timing,activity_timing_hash FROM tool.tool_invocations WHERE tenant_id=$1 AND invocation_id=$2")
            .bind(state.tenant_id.into_uuid()).bind(invocation.into_uuid()).fetch_one(&mut *tx).await?;
        let timing = musteragent_persistence_codec::decode_invocation_timing_columns(
            musteragent_persistence_codec::EncodedInvocationTiming {
                legacy_deadline_ms: row.try_get("deadline_ms")?,
                activity: row.try_get("activity_timing")?,
                activity_hash: row.try_get("activity_timing_hash")?,
            },
        )
        .map_err(|_| StoreError::Corrupt)?;
        if !matches!(timing, musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming::ActivityV1(ref value)
            if &value.policy == policy.reference() && value.business_deadline == admission.business_deadline)
        {
            return Err(StoreError::Invalid);
        }
    }
    if admission.policy.as_ref() != &policy
        || binding.operation_identity
            != execution_operation_identity(
                state.tenant_id,
                owner.run_id,
                binding.scope,
                source.kind,
                hash,
                source.request_hash,
            )
    {
        return Err(StoreError::Invalid);
    }
    Ok(source)
}

pub(super) fn validate_initial(
    state: &CommitLaneState,
    owner: &AttemptContext,
    admission: &ExecutionAdmission,
) -> Result<(), StoreError> {
    let binding = admission.binding;
    validate_owner(binding, state, owner)?;
    if binding.producer_generation.get() != 1 || admission.business_deadline.is_some() {
        return Err(StoreError::Invalid);
    }
    Ok(())
}

/// The Run's Snapshot as its fenced row names it. Private Snapshot contracts
/// (Dream maintenance) keep their own codec; an interactive Snapshot is decoded
/// at most once per process by the Snapshot store.
pub(super) struct RunSnapshotIdentity {
    pub schema: String,
    pub reference: musteragent_runtime_snapshot::SealedSnapshotRef,
    pub evaluation_run: bool,
}

impl RunSnapshotIdentity {
    pub(super) const fn hash(&self) -> Sha256 {
        self.reference.content_hash
    }

    fn is_private(&self) -> bool {
        musteragent_persistence_codec::is_private_runtime_snapshot_schema(&self.schema)
    }
}

pub(super) async fn snapshot_identity(
    tx: &mut sqlx::PgConnection,
    state: &CommitLaneState,
    owner: &AttemptContext,
) -> Result<RunSnapshotIdentity, StoreError> {
    let row = sqlx::query(
        "SELECT snapshot.schema_version, snapshot.runtime_snapshot_id, snapshot.content_hash,
                snapshot.body_sha256, (run.activity_kind = 6) AS evaluation_run
         FROM runtime.runs run
         JOIN capability.runtime_snapshots snapshot
           ON snapshot.runtime_snapshot_id = run.runtime_snapshot_id
          AND snapshot.tenant_id = run.tenant_id AND snapshot.run_id = run.run_id
         WHERE run.tenant_id = $1 AND run.run_id = $2",
    )
    .bind(state.tenant_id.into_uuid())
    .bind(owner.run_id.into_uuid())
    .fetch_one(&mut *tx)
    .await?;
    Ok(RunSnapshotIdentity {
        schema: row.try_get("schema_version")?,
        reference: crate::sealed_snapshot_ref(state.tenant_id, &row, crate::SnapshotColumns::PLAIN)
            .map_err(store_error)?,
        evaluation_run: row.try_get("evaluation_run")?,
    })
}

async fn private_bytes(
    tx: &mut sqlx::PgConnection,
    identity: &RunSnapshotIdentity,
) -> Result<Vec<u8>, StoreError> {
    crate::load_snapshot_bytes(tx, identity.reference)
        .await
        .map_err(store_error)
}

pub(super) async fn sealed(
    journal: &PostgresFencedExecutionLivenessJournal,
    tx: &mut sqlx::PgConnection,
    identity: &RunSnapshotIdentity,
) -> Result<Arc<musteragent_runtime_snapshot::SealedRunSnapshot>, StoreError> {
    if identity.is_private() {
        return Err(StoreError::Invalid);
    }
    crate::load_sealed_snapshot(tx, journal.snapshots.as_ref(), identity.reference)
        .await
        .map_err(store_error)
}

fn store_error(error: crate::SnapshotStoreError) -> StoreError {
    match error {
        crate::SnapshotStoreError::Database(error) => error.into(),
        _ => StoreError::Corrupt,
    }
}

pub(super) async fn run_profile(
    journal: &PostgresFencedExecutionLivenessJournal,
    tx: &mut sqlx::PgConnection,
    state: &CommitLaneState,
    owner: &AttemptContext,
) -> Result<(musteragent_runtime_snapshot::RunLivenessPolicyV1, Sha256), StoreError> {
    let identity = snapshot_identity(tx, state, owner).await?;
    let policy = if identity.is_private() {
        let bytes = private_bytes(tx, &identity).await?;
        musteragent_persistence_codec::decode_private_run_execution_policy(&identity.schema, &bytes)
            .map_err(|_| StoreError::Corrupt)?
            .ok_or(StoreError::Corrupt)?
    } else {
        let sealed = sealed(journal, tx, &identity).await?;
        sealed
            .content()
            .validate_liveness_schema()
            .map_err(|_| StoreError::Invalid)?;
        sealed.content().execution_policy
    };
    Ok((policy.liveness.ok_or(StoreError::Invalid)?, identity.hash()))
}
pub(super) async fn snapshot(
    journal: &PostgresFencedExecutionLivenessJournal,
    tx: &mut sqlx::PgConnection,
    state: &CommitLaneState,
    owner: &AttemptContext,
) -> Result<(Arc<musteragent_runtime_snapshot::SealedRunSnapshot>, Sha256), StoreError> {
    let identity = snapshot_identity(tx, state, owner).await?;
    Ok((sealed(journal, tx, &identity).await?, identity.hash()))
}

/// Resolve the original Tool intent against the frozen Snapshot, before any
/// start clock or effect exists. The caller owns the existing Tool transaction.
pub(super) async fn tool_intent(
    journal: &PostgresFencedExecutionLivenessJournal,
    tx: &mut sqlx::PgConnection,
    state: &CommitLaneState,
    owner: &AttemptContext,
    invocation: &musteragent_tool::ToolInvocation,
    retry_contract: musteragent_tool::ToolRetryContract,
) -> Result<ExecutionAdmission, StoreError> {
    use musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming;
    let InvocationExecutionTiming::ActivityV1(_) = &invocation.timing else {
        return Err(StoreError::Invalid);
    };
    let identity = snapshot_identity(tx, state, owner).await?;
    let snapshot_hash = identity.hash();
    let policy = if let Some(private) =
        private_tool(journal, tx, &identity, invocation.tool_key.as_str()).await?
    {
        if private.provider_id != invocation.capability_provider_id
            || private.retry != retry_contract
            || invocation.effect != musteragent_policy::Effect::Read
            || invocation.approval != musteragent_policy::ApprovalRequirement::Never
        {
            return Err(StoreError::Invalid);
        }
        private.liveness
    } else {
        let sealed = sealed(journal, tx, &identity).await?;
        let hash = identity.hash();
        let snapshot = sealed.content();
        snapshot
            .validate_liveness_schema()
            .map_err(|_| StoreError::Invalid)?;
        let tool = match snapshot
            .tools
            .iter()
            .find(|tool| tool.manifest.key == invocation.tool_key)
        {
            Some(tool) => tool,
            None => journal.prepared_tool(hash, invocation.tool_key.as_str())?,
        };
        if tool.manifest.capability_provider_id != invocation.capability_provider_id
            || tool.manifest.retry_contract != retry_contract
            || tool.manifest.effect != invocation.effect
            || tool.manifest.approval != invocation.approval
        {
            return Err(StoreError::Invalid);
        }
        tool.manifest
            .execution_policy
            .liveness()
            .ok_or(StoreError::Invalid)?
            .clone()
    };
    bind_tool(state, owner, invocation, snapshot_hash, policy)
}

fn bind_tool(
    state: &CommitLaneState,
    owner: &AttemptContext,
    invocation: &musteragent_tool::ToolInvocation,
    snapshot_hash: Sha256,
    policy: Arc<musteragent_runtime_contract::execution_liveness::ExecutionLivenessPolicy>,
) -> Result<ExecutionAdmission, StoreError> {
    let musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming::ActivityV1(
        timing,
    ) = &invocation.timing
    else {
        return Err(StoreError::Invalid);
    };
    // A source label alone is not proof of a Job/user deadline. This path
    // remains closed until the original admission freezes that control.
    if timing.policy != *policy.reference()
        || timing.business_deadline.is_some()
        || invocation.run_id != owner.run_id
    {
        return Err(StoreError::Invalid);
    }
    let scope = ExecutionScope::Invocation(invocation.invocation_id);
    Ok(ExecutionAdmission {
        binding: ExecutionBinding {
            tenant_id: state.tenant_id,
            run_id: owner.run_id,
            scope,
            operation_identity: execution_operation_identity(
                state.tenant_id,
                owner.run_id,
                scope,
                ExecutionOperationKind::Tool,
                snapshot_hash,
                invocation.request_ref.sha256,
            ),
            owner_attempt_id: owner.attempt_id,
            owner_fence: owner.fencing_token,
            producer_generation: std::num::NonZeroU64::new(1).expect("first generation"),
        },
        policy,
        business_deadline: None,
    })
}

pub(super) async fn private_tool(
    journal: &PostgresFencedExecutionLivenessJournal,
    tx: &mut sqlx::PgConnection,
    identity: &RunSnapshotIdentity,
    key: &str,
) -> Result<Option<musteragent_runtime_snapshot::PrivateToolPolicy>, StoreError> {
    if identity.is_private() {
        let bytes = private_bytes(tx, identity).await?;
        return musteragent_persistence_codec::decode_private_tool_policy(
            &identity.schema,
            &bytes,
            key,
            identity.evaluation_run,
            journal.snapshots.as_ref(),
        )
        .map_err(|_| StoreError::Invalid);
    }
    let sealed = sealed(journal, tx, identity).await?;
    sealed
        .content()
        .validate_liveness_schema()
        .map_err(|_| StoreError::Invalid)?;
    if sealed.content().execution_policy.liveness.is_none() {
        return Err(StoreError::Invalid);
    }
    // Standing Goal evaluation runs authorize their protocol tools via the
    // locked Run role (`activity_kind = 6`).
    if identity.evaluation_run {
        Ok(
            musteragent_runtime_snapshot::PrivateToolPolicy::evaluation(key).map(|policy| {
                policy.with_minimum_window(
                    sealed
                        .content()
                        .execution_policy
                        .private_tool_minimum_window,
                )
            }),
        )
    } else {
        Ok(None)
    }
}

/// Terminal custody uses the already-admitted immutable policy and original
/// invocation identity, never a new executable lookup or dispatch permission.
pub(super) async fn retained_tool_intent(
    tx: &mut sqlx::PgConnection,
    state: &CommitLaneState,
    owner: &AttemptContext,
    invocation: &musteragent_tool::ToolInvocation,
    prior: &ExecutionRecord,
) -> Result<ExecutionAdmission, StoreError> {
    let source = operation(tx, prior.binding()).await?;
    if source.kind != ExecutionOperationKind::Tool
        || source.tool_key.as_deref() != Some(invocation.tool_key.as_str())
        || source.request_hash != invocation.request_ref.sha256
        || prior.binding().scope != ExecutionScope::Invocation(invocation.invocation_id)
    {
        return Err(StoreError::Invalid);
    }
    let hash = snapshot_identity(tx, state, owner).await?.hash();
    let admission = bind_tool(
        state,
        owner,
        invocation,
        hash,
        Arc::new(prior.policy().clone()),
    )?;
    if admission.binding.operation_identity != prior.binding().operation_identity {
        return Err(StoreError::Invalid);
    }
    Ok(admission)
}
