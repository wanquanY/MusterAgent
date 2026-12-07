//! Worker wake, designated claims and stop routing against PostgreSQL.
use std::sync::Arc;

use musteragent_postgres::PostgresWorkerMembership;
use musteragent_scheduler::{
    AttemptStopIntent, AttemptStopReader, TargetedClaim, TargetedDispatchStore,
    WorkerMembershipStore,
};

use super::*;

const LEASE: Duration = Duration::from_secs(30);

async fn listen(postgres: &IsolatedPostgres) -> PgListener {
    let mut listener = PgListener::connect(postgres.connection_url())
        .await
        .expect("connect dispatch listener");
    listener
        .listen("musteragent_runtime_dispatch")
        .await
        .expect("listen for dispatch hints");
    listener
}

async fn next_hint(listener: &mut PgListener) -> String {
    tokio::time::timeout(Duration::from_secs(1), listener.recv())
        .await
        .expect("dispatch hint")
        .expect("receive dispatch hint")
        .payload()
        .to_owned()
}

async fn no_hint(listener: &mut PgListener) {
    assert!(
        tokio::time::timeout(Duration::from_millis(300), listener.recv())
            .await
            .is_err(),
        "no dispatch hint expected"
    );
}

fn store(pool: &PgPool) -> PostgresDispatchStore {
    PostgresDispatchStore::new(pool.clone(), Arc::new(ProtobufSchedulerEventEncoder))
}

#[tokio::test]
async fn a_claim_by_id_sends_no_running_hint_and_a_stop_reaches_its_owner() {
    let (postgres, pool) = runtime_pool().await;
    let mut listener = listen(&postgres).await;
    let run = seed_queued_run(&pool).await;
    assert_eq!(next_hint(&mut listener).await, format!("{}:1", run.run_id));

    let store = store(&pool);
    let worker = WorkerId::new("worker-targeted").expect("worker");
    let TargetedClaim::Claimed(receipt) = store
        .claim_run(run.run_id, &worker, LEASE)
        .await
        .expect("claim by id")
    else {
        panic!("a queued Run is claimed by id");
    };
    assert_eq!(receipt.fence.run_id, run.run_id);
    // Running wakes nobody: the claimer's own transition used to re-scan
    // every Scheduler.
    no_hint(&mut listener).await;
    assert_eq!(
        store
            .claim_run(run.run_id, &worker, LEASE)
            .await
            .expect("second claim by id"),
        TargetedClaim::NotClaimable
    );
    assert_eq!(
        store
            .read_stop_intent(&receipt.fence)
            .await
            .expect("fenced stop read"),
        None
    );

    sqlx::query("UPDATE runtime.runs SET status = 4, cancel_requested_at_ms = 1 WHERE run_id = $1")
        .bind(run.run_id.into_uuid())
        .execute(&pool)
        .await
        .expect("request stop");
    assert_eq!(next_hint(&mut listener).await, format!("{}:4", run.run_id));
    assert_eq!(
        store
            .read_stop_intent(&receipt.fence)
            .await
            .expect("fenced stop read"),
        Some(AttemptStopIntent::UserCancellation)
    );
    assert_eq!(
        store
            .stopping_runs(vec![run.run_id, RunId::generate()])
            .await
            .expect("owned stop states"),
        vec![run.run_id]
    );
    let mut stale = receipt.fence.clone();
    stale.lease_id = LeaseId::generate();
    assert_eq!(
        store.read_stop_intent(&stale).await,
        Err(musteragent_scheduler::AttemptControlError::LeaseLost)
    );

    store
        .surrender(&receipt.fence, InterruptionReason::SystemShutdown)
        .await
        .expect("surrender owned Attempt");
    assert_eq!(next_hint(&mut listener).await, "scan");
    pool.close().await;
}

#[tokio::test]
async fn a_claim_by_id_waits_for_the_run_deadline() {
    let (_postgres, pool) = runtime_pool().await;
    let run = seed_queued_run(&pool).await;
    let due = database_now(&pool).await.unix_millis() + 60_000;
    sqlx::query("UPDATE runtime.runs SET not_before_ms = $2 WHERE run_id = $1")
        .bind(run.run_id.into_uuid())
        .bind(due)
        .execute(&pool)
        .await
        .expect("install merge window");
    let store = store(&pool);
    let worker = WorkerId::new("worker-deadline").expect("worker");
    let claim = store
        .claim_run(run.run_id, &worker, LEASE)
        .await
        .expect("claim before the deadline");
    let TargetedClaim::NotDue {
        due_at,
        database_now,
    } = claim
    else {
        panic!("a Run before its deadline is not due: {claim:?}");
    };
    assert_eq!(due_at.unix_millis(), due);
    assert!(database_now.unix_millis() < due);
    assert_eq!(
        store
            .claim_run(RunId::generate(), &worker, LEASE)
            .await
            .expect("claim of an unknown Run"),
        TargetedClaim::NotClaimable
    );

    sqlx::query("UPDATE runtime.runs SET not_before_ms = $2 WHERE run_id = $1")
        .bind(run.run_id.into_uuid())
        .bind(database_now.unix_millis() - 1)
        .execute(&pool)
        .await
        .expect("deadline passed");
    assert!(matches!(
        store
            .claim_run(run.run_id, &worker, LEASE)
            .await
            .expect("claim when due"),
        TargetedClaim::Claimed(_)
    ));
    pool.close().await;
}

#[tokio::test]
async fn membership_reports_live_members_with_their_free_permits() {
    let (_postgres, pool) = runtime_pool().await;
    let membership = PostgresWorkerMembership::new(pool.clone());
    let a = WorkerId::new("worker-a:1").expect("member");
    let b = WorkerId::new("worker-b:1").expect("member");
    let window = Duration::from_secs(15);
    membership.heartbeat(&b, 0, window).await.expect("b joins");
    let view = membership.heartbeat(&a, 3, window).await.expect("a joins");
    let mut members: Vec<_> = view
        .members
        .iter()
        .map(|member| (member.member_id.as_str().to_owned(), member.free_permits))
        .collect();
    members.sort();
    assert_eq!(
        members,
        vec![("worker-a:1".to_owned(), 3), ("worker-b:1".to_owned(), 0)]
    );
    assert!(
        view.members
            .iter()
            .all(|member| member.heartbeat_at <= view.database_now)
    );

    sqlx::query(
        "UPDATE runtime.worker_members SET heartbeat_at_ms = heartbeat_at_ms - 20000
         WHERE member_id = $1",
    )
    .bind(b.as_str())
    .execute(&pool)
    .await
    .expect("b stops heartbeating");
    let view = membership.heartbeat(&a, 2, window).await.expect("a beats");
    assert_eq!(view.members.len(), 1);
    assert_eq!(view.members[0].member_id, a);
    assert_eq!(view.members[0].free_permits, 2);

    membership.leave(&a).await.expect("a leaves");
    let remaining: Vec<String> =
        sqlx::query_scalar("SELECT member_id FROM runtime.worker_members ORDER BY member_id")
            .fetch_all(&pool)
            .await
            .expect("read members");
    assert_eq!(remaining, vec!["worker-b:1".to_owned()]);
    pool.close().await;
}
