//! The resource a Tool's local work holds and the Tool start guard on it: a
//! stopped operation whose process or sandbox may still run keeps its
//! workspace until its stop closes, so a Tool that would occupy the same
//! workspace refuses to start meanwhile. The resource is fixed at admission
//! from the Run's execution scope (`HeldResource::of_local_work`) and the
//! Tool's contract (`ToolExecutionPolicy::held_resource`); it is stored on the
//! record (`held_resource`) with `holds_stopping` while the record is Stopping.
use super::*;
use musteragent_event_envelope::ExecutionScope as RunScope;
use musteragent_identity::{DeviceId, RunId, WorkspaceId};
use musteragent_runtime_contract::execution_liveness::HeldResource;
use musteragent_tool::ToolExecutionPolicy;

/// What a newly admitted record of `scope` holds: only a Tool invocation
/// (never a model call or a Run hand-off) holds the Run's resource.
pub(super) async fn admitted(
    tx: &mut sqlx::PgConnection,
    tenant: TenantId,
    run: RunId,
    scope: ExecutionScope,
    source: &admission::Operation,
) -> Result<Option<HeldResource>, StoreError> {
    match (scope, source.tool_key.as_deref()) {
        (ExecutionScope::Invocation(_), Some(key)) => tool_resource(tx, tenant, run, key).await,
        _ => Ok(None),
    }
}

/// The resource a Tool of `run` holds while it executes: `None` unless the
/// Tool runs long local work in a Run whose scope names a workspace or a
/// device. Other Tools read nothing here.
pub(super) async fn tool_resource(
    tx: &mut sqlx::PgConnection,
    tenant: TenantId,
    run: RunId,
    tool_key: &str,
) -> Result<Option<HeldResource>, StoreError> {
    if !ToolExecutionPolicy::runs_long_process(tool_key) {
        return Ok(None);
    }
    let row = sqlx::query(
        "SELECT execution_scope_kind, workspace_id, device_id FROM runtime.runs
         WHERE tenant_id = $1 AND run_id = $2",
    )
    .bind(tenant.into_uuid())
    .bind(run.into_uuid())
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::Invalid)?;
    let scope = run_scope(
        tenant,
        row.try_get("execution_scope_kind")?,
        row.try_get("workspace_id")?,
        row.try_get("device_id")?,
    )?;
    Ok(ToolExecutionPolicy::held_resource(
        tool_key,
        HeldResource::of_local_work(&scope),
    ))
}

fn run_scope(
    tenant_id: TenantId,
    kind: i16,
    workspace: Option<uuid::Uuid>,
    device: Option<uuid::Uuid>,
) -> Result<RunScope, StoreError> {
    let workspace = workspace
        .map(WorkspaceId::from_uuid)
        .transpose()
        .map_err(|_| StoreError::Corrupt)?;
    match (kind, workspace, device) {
        (1, None, None) => Ok(RunScope::Tenant { tenant_id }),
        (2, Some(workspace_id), None) => Ok(RunScope::Workspace { workspace_id }),
        (3, workspace_id, Some(device)) => Ok(RunScope::DevicePrivate {
            device_id: DeviceId::from_uuid(device).map_err(|_| StoreError::Corrupt)?,
            workspace_id,
        }),
        _ => Err(StoreError::Corrupt),
    }
}

/// Tool start guard inside a start transaction: fails with
/// `LivenessError::ResourceStillStopping` while any Stopping record of
/// `tenant` holds `resource` (using index `execution_liveness_stopping_resource`).
pub(super) async fn require_resource_free(
    tx: &mut sqlx::PgConnection,
    tenant: TenantId,
    resource: Option<HeldResource>,
) -> Result<(), StoreError> {
    let Some(resource) = resource else {
        return Ok(());
    };
    let free: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (
             SELECT 1 FROM runtime.execution_liveness
             WHERE tenant_id = $1 AND held_resource = $2 AND holds_stopping
         )",
    )
    .bind(tenant.into_uuid())
    .bind(resource.key().into_bytes().to_vec())
    .fetch_one(&mut *tx)
    .await?;
    if !free {
        return Err(StoreError::Rejected(
            musteragent_execution_liveness::LivenessError::ResourceStillStopping,
        ));
    }
    Ok(())
}
