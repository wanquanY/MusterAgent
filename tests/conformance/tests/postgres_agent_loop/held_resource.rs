//! The Tool start guard on a held workspace: a Stopping liveness record of a
//! Tool whose process may still run holds the Run's workspace, and a Tool that
//! would occupy the same workspace refuses to start until that stop closes.
//! The guard keys by tenant and resource, never by Run, so the record of an
//! earlier Run and an earlier Tool of the same Run refuse alike.
use super::execution_liveness_support as support;
use super::*;
use musteragent_conformance::fixtures::liveness_admission as admission;
use musteragent_execution_liveness::{
    ControlStop, Event, FencedExecutionLivenessJournal as _, RecordMutation, TerminalCleanup,
    TerminalCleanupDue as _,
};
use musteragent_postgres::PostgresFencedExecutionLivenessJournal;
use musteragent_runtime_contract::execution_liveness::{
    ExecutionScope as LivenessScope, HeldResource,
};
use musteragent_wire::ProtobufSnapshotCodec;
use std::num::NonZeroU16;

/// What a Tool's record holds and whether it holds it Stopping.
async fn held(pool: &sqlx::PgPool, call: &ToolInvocation) -> Option<(Option<Vec<u8>>, bool)> {
    sqlx::query_as(
        "SELECT held_resource, holds_stopping FROM runtime.execution_liveness
         WHERE scope_kind = 1 AND scope_invocation_id = $1",
    )
    .bind(call.invocation_id.into_uuid())
    .fetch_optional(pool)
    .await
    .expect("liveness row")
}

pub(super) async fn run() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("PostgreSQL");
    let pool = postgres.pool().await.expect("pool");
    migrate(&pool).await.expect("migrate");
    let (fixture, attempt) = seed_running_loop(&pool).await;
    let owner = &attempt;
    // The Run works in one workspace; its local work holds that workspace.
    let workspace = musteragent_identity::WorkspaceId::generate();
    sqlx::query(
        "UPDATE runtime.runs SET execution_scope_kind = 2, workspace_id = $1 WHERE run_id = $2",
    )
    .bind(workspace.into_uuid())
    .bind(fixture.run_id.into_uuid())
    .execute(&pool)
    .await
    .expect("workspace Run");
    let resource = HeldResource::Workspace(workspace)
        .key()
        .into_bytes()
        .to_vec();
    let initial = support::record(fixture.tenant_id, owner);
    let clock = Arc::new(support::ManualHomeClock::new(support::clock(&initial, 0)));
    let content = Arc::new(PostgresContentStore::new(
        pool.clone(),
        Arc::new(MemoryBlobs::in_memory()),
        keyring(),
    ));
    let (snapshot, invocation, retry) = admission::fixture_for_tool(
        content,
        run_context(fixture),
        owner,
        Arc::new(initial.policy().clone()),
        "data.python.run",
    )
    .await;
    sqlx::query("WITH body AS (INSERT INTO capability.runtime_snapshot_bodies (tenant_id, body_sha256, encoded_snapshot_body, created_at_ms) SELECT tenant_id, $2, $3, created_at_ms FROM capability.runtime_snapshots WHERE runtime_snapshot_id = $4 ON CONFLICT DO NOTHING) UPDATE capability.runtime_snapshots SET schema_version = $1, content_hash = $2, body_sha256 = $2, encoded_snapshot_envelope = ''::bytea WHERE runtime_snapshot_id = $4")
        .bind(snapshot.content.schema_version.as_str())
        .bind(snapshot.content_hash.into_bytes().to_vec())
        .bind(&snapshot.encoded_content)
        .bind(fixture.runtime_snapshot_id.into_uuid())
        .execute(&pool)
        .await
        .expect("full Snapshot");
    let journal = PostgresFencedToolInvocationJournal::new(
        pool.clone(),
        Arc::new(ProtobufLedgerPayloadCodec),
        Arc::new(ProtobufLedgerPayloadCodec),
        keyring(),
    )
    .with_execution_liveness(Arc::new(ProtobufSnapshotCodec), clock.clone());
    let liveness = PostgresFencedExecutionLivenessJournal::new(
        pool.clone(),
        Arc::new(ProtobufSnapshotCodec),
        Arc::new(ProtobufLedgerPayloadCodec),
        Arc::new(ProtobufLedgerPayloadCodec),
        clock.clone(),
    );
    let call = |name: &str| {
        let mut call = invocation.clone();
        call.invocation_id = InvocationId::generate();
        call.tool_call_id = ToolCallId::new(format!("call_{name}")).expect("call");
        call.idempotency_key = IdempotencyKey::new(format!("held.{name}")).expect("key");
        call
    };
    // A process Tool is not replayable: its start binds the reconciliation
    // identity the dispatcher derives.
    let start = |call: &ToolInvocation| {
        journal.start_with_reconciliation_identity(
            owner,
            call.invocation_id,
            ToolStartMode::Initial,
            Some(
                musteragent_runtime_contract::OpaqueExternalRef::new(format!(
                    "held:{}",
                    call.invocation_id
                ))
                .expect("reconciliation identity"),
            ),
            ToolExecutionStart {
                started_at: UtcTimestamp::from_unix_millis(1),
                timing: call.timing.clone(),
            },
        )
    };
    let stop = |call: &ToolInvocation| {
        let scope = LivenessScope::Invocation(call.invocation_id);
        let liveness = &liveness;
        async move {
            let active = liveness
                .load(owner, scope)
                .await
                .expect("read")
                .expect("admitted");
            liveness
                .mutate(
                    owner,
                    scope,
                    active.revision(),
                    RecordMutation::Event(Event::Stop(ControlStop::UserCancelled)),
                )
                .await
                .expect("committed stop")
                .next
        }
    };

    let first = call("first");
    journal
        .load_or_begin(owner, first.clone(), retry)
        .await
        .expect("request");
    start(&first)
        .await
        .expect("a free workspace admits the Tool");
    assert_eq!(
        held(&pool, &first).await,
        Some((Some(resource.clone()), false))
    );
    let stopping = stop(&first).await;
    assert_eq!(
        held(&pool, &first).await,
        Some((Some(resource.clone()), true)),
        "a Stopping record holds its workspace"
    );

    let next = call("next");
    journal
        .load_or_begin(owner, next.clone(), retry)
        .await
        .expect("request");
    let refused = start(&next)
        .await
        .expect_err("a Stopping record holds the workspace");
    assert_eq!(refused.code, ErrorCode::DependencyUnavailable);
    assert!(
        refused.retryable,
        "the start may succeed once the stop closes"
    );
    let status: i64 = sqlx::query_scalar(
        "SELECT status::bigint FROM tool.tool_invocations WHERE invocation_id = $1",
    )
    .bind(next.invocation_id.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("status");
    assert_eq!(status, 1, "the refused Tool never ran");
    assert_eq!(held(&pool, &next).await, None, "and admitted no record");

    liveness
        .mutate(
            owner,
            LivenessScope::Invocation(first.invocation_id),
            stopping.revision(),
            RecordMutation::Event(Event::StopConfirmed),
        )
        .await
        .expect("positive stop proof");
    assert_eq!(
        held(&pool, &first).await,
        Some((Some(resource.clone()), false)),
        "a closed record releases its workspace"
    );
    start(&next)
        .await
        .expect("the released workspace admits the Tool");

    stop(&next).await;
    let other = call("other");
    journal
        .load_or_begin(owner, other.clone(), retry)
        .await
        .expect("request");
    start(&other)
        .await
        .expect_err("the same workspace is held again");
    // A record keeps the resource it was admitted with.
    assert!(
        sqlx::query(
            "UPDATE runtime.execution_liveness SET held_resource = NULL
             WHERE scope_invocation_id = $1",
        )
        .bind(next.invocation_id.into_uuid())
        .execute(&pool)
        .await
        .is_err()
    );
    // The next Tool targets another workspace of the tenant.
    let elsewhere = musteragent_identity::WorkspaceId::generate();
    sqlx::query("UPDATE runtime.runs SET workspace_id = $1 WHERE run_id = $2")
        .bind(elsewhere.into_uuid())
        .bind(fixture.run_id.into_uuid())
        .execute(&pool)
        .await
        .expect("another workspace");
    start(&other)
        .await
        .expect("a stop holding a different workspace does not hold this one");
    assert_eq!(
        held(&pool, &other).await,
        Some((
            Some(
                HeldResource::Workspace(elsewhere)
                    .key()
                    .into_bytes()
                    .to_vec()
            ),
            false
        ))
    );
    assert_eq!(
        held(&pool, &next).await,
        Some((Some(resource.clone()), true))
    );
    closes_after_terminal(&pool, &liveness, &clock, owner, &next, &resource).await;
}

/// A record its Run's terminal left Stopping (§7.12): no Attempt owns the
/// Run, so only the record's own closure releases the workspace, and only
/// once the Run is terminal with no lease left. The closure writes the row
/// alone: the terminal Run's sequence does not move.
async fn closes_after_terminal(
    pool: &sqlx::PgPool,
    liveness: &PostgresFencedExecutionLivenessJournal,
    clock: &support::ManualHomeClock,
    owner: &AttemptContext,
    call: &ToolInvocation,
    resource: &[u8],
) {
    let scope = LivenessScope::Invocation(call.invocation_id);
    let stopping = liveness
        .load(owner, scope)
        .await
        .expect("read")
        .expect("record");
    let early = liveness
        .close_after_terminal(&stopping, TerminalCleanup::StopUnconfirmable)
        .await
        .expect_err("an Attempt still owns the Run");
    assert_eq!(early.code, ErrorCode::AttemptLeaseStale);
    assert!(
        liveness
            .terminal_cleanup_due(UtcTimestamp::from_unix_millis(i64::MAX), NonZeroU16::MIN)
            .await
            .expect("due")
            .is_empty(),
        "a Running Run's record is its Attempt's to close"
    );
    sqlx::query("DELETE FROM runtime.leases WHERE run_id = $1")
        .bind(owner.run_id.into_uuid())
        .execute(pool)
        .await
        .expect("lease released");
    sqlx::query("UPDATE runtime.runs SET status = 7, finished_at_ms = 1 WHERE run_id = $1")
        .bind(owner.run_id.into_uuid())
        .execute(pool)
        .await
        .expect("Run cancelled");
    let sequence = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT last_run_sequence::bigint FROM runtime.runs WHERE run_id = $1",
        )
        .bind(owner.run_id.into_uuid())
        .fetch_one(pool)
    };
    let terminal_sequence = sequence().await.expect("sequence");

    // The cleanup window is still open: nothing is written.
    let due = liveness
        .terminal_cleanup_due(UtcTimestamp::from_unix_millis(i64::MAX), NonZeroU16::MIN)
        .await
        .expect("due");
    assert_eq!(due, vec![stopping.clone()], "the due pass finds the record");
    assert_eq!(
        liveness
            .close_after_terminal(&stopping, TerminalCleanup::CleanupDue)
            .await
            .expect("not due yet"),
        None
    );
    assert_eq!(
        held(pool, call).await,
        Some((Some(resource.to_vec()), true))
    );

    // Past the window, in the record's own clock epoch.
    clock.set(support::clock(&stopping, 10_000));
    let closed = liveness
        .close_after_terminal(&stopping, TerminalCleanup::CleanupDue)
        .await
        .expect("closed")
        .expect("the window passed");
    assert!(closed.is_closed());
    assert_eq!(
        closed.binding(),
        stopping.binding(),
        "the record keeps its owner"
    );
    assert_eq!(
        held(pool, call).await,
        Some((Some(resource.to_vec()), false))
    );
    assert_eq!(
        sequence().await.expect("sequence"),
        terminal_sequence,
        "a terminal Run's sequence takes no closure fact"
    );
    let again = liveness
        .close_after_terminal(&stopping, TerminalCleanup::CleanupDue)
        .await
        .expect_err("a closed record stays closed");
    assert_eq!(again.code, ErrorCode::IdempotencyConflict);
    assert!(
        liveness
            .terminal_cleanup_due(UtcTimestamp::from_unix_millis(i64::MAX), NonZeroU16::MIN)
            .await
            .expect("due")
            .is_empty()
    );
}
