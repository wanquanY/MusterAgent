use std::sync::Arc;
use std::time::Duration;

use musteragent_postgres::{
    PostgresPoolClass, PostgresPoolConfig, PostgresPoolSnapshot, PostgresTimeouts,
    PostgresTransactionAccess, PostgresTransactionError, PostgresTransactionPolicy,
    begin_transaction, execute_transaction,
};
use musteragent_telemetry::machine::{
    MachineTelemetry, MachineTelemetryBackend, RuntimeSpanDescriptor, TypedMachineEvent,
};
use musteragent_telemetry::{
    DataEdgeOperation, DbCommitKind, DbTransactionPhase, DbTransactionResult, RuntimeSpan,
    TelemetryOutcome,
};
use musteragent_testkit::IsolatedPostgres;
use sqlx::Row as _;

struct NoopTelemetry;

impl MachineTelemetryBackend for NoopTelemetry {
    fn start_span(&self, _descriptor: RuntimeSpanDescriptor) -> RuntimeSpan {
        RuntimeSpan::none()
    }

    fn emit(&self, _event: TypedMachineEvent) {}

    fn record_data_edge(
        &self,
        _operation: DataEdgeOperation,
        _outcome: TelemetryOutcome,
        _duration: Duration,
    ) {
    }

    fn record_db_commit(
        &self,
        _kind: DbCommitKind,
        _outcome: TelemetryOutcome,
        _duration: Duration,
    ) {
    }

    fn record_db_transaction(
        &self,
        _kind: DbCommitKind,
        _phase: DbTransactionPhase,
        _result: DbTransactionResult,
        _duration: Duration,
    ) {
    }
}

const SESSION_POLICY: &str = "SELECT current_setting('application_name') AS application_name,
        current_setting('statement_timeout')::interval = interval '17 seconds'
            AS statement_timeout_matches,
        current_setting('lock_timeout')::interval = interval '3 seconds'
            AS lock_timeout_matches,
        current_setting('idle_in_transaction_session_timeout')::interval
            = interval '11 seconds' AS idle_transaction_timeout_matches,
        current_setting('plan_cache_mode') AS plan_cache_mode";

fn policy_timeouts() -> PostgresTimeouts {
    PostgresTimeouts {
        acquire: Duration::from_secs(2),
        idle: Duration::from_secs(60),
        max_lifetime: Duration::from_secs(120),
        statement: Duration::from_secs(17),
        lock: Duration::from_secs(3),
        idle_in_transaction: Duration::from_secs(11),
    }
}

#[tokio::test]
async fn governed_pool_applies_identity_lifecycle_and_session_timeouts() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start isolated PostgreSQL");
    let config = PostgresPoolConfig::new("conformance", "pool-policy", 2, 3, policy_timeouts())
        .expect("valid governed pool config");
    let telemetry = MachineTelemetry::from_backend(Arc::new(NoopTelemetry)).db_commit();
    let database = config
        .connect_runtime(postgres.connection_url(), telemetry)
        .await
        .expect("connect through governed pool factory");
    let pool = database.pool();

    assert!(pool.size() >= 2, "configured minimum was not established");
    assert_eq!(pool.options().get_max_connections(), 3);
    let snapshot = PostgresPoolSnapshot::capture(pool);
    assert_eq!(snapshot.max, 3);
    assert_eq!(snapshot.used + snapshot.idle, pool.size());
    let row = sqlx::query(SESSION_POLICY)
        .fetch_one(pool)
        .await
        .expect("read governed session policy");
    assert_eq!(
        row.get::<String, _>("application_name"),
        "musteragent-runtime/conformance/pool-policy"
    );
    assert!(row.get::<bool, _>("statement_timeout_matches"));
    assert!(row.get::<bool, _>("lock_timeout_matches"));
    assert!(row.get::<bool, _>("idle_transaction_timeout_matches"));
    assert_eq!(row.get::<String, _>("plan_cache_mode"), "force_custom_plan");

    let deadline = tokio::time::Instant::now() + Duration::from_millis(20);
    let deadline_result = execute_transaction(
        &database,
        PostgresTransactionPolicy::single_attempt(
            &database,
            DbCommitKind::Projection,
            PostgresTransactionAccess::ReadWrite,
        )
        .with_deadline(deadline),
        |_connection| {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok::<(), sqlx::Error>(())
            })
        },
    )
    .await;
    assert!(matches!(
        deadline_result,
        Err(PostgresTransactionError::DeadlineExceeded { .. })
    ));
    let connection_is_reusable: i32 = sqlx::query_scalar("SELECT 1")
        .fetch_one(pool)
        .await
        .expect("deadline rollback returns the pool to service");
    assert_eq!(connection_is_reusable, 1);

    pool.close().await;
    drop(postgres);
}

/// A process with a maintenance pool keeps it apart from its request pool:
/// its own connections and identity, the same session and planning policy on
/// every connection of both, and transactions that wait on their own pool.
#[tokio::test]
async fn request_and_maintenance_pools_are_separate_and_plan_every_execution() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start isolated PostgreSQL");
    let config = PostgresPoolConfig::new("conformance", "pool-split", 2, 3, policy_timeouts())
        .expect("valid request pool config");
    let maintenance_config = config
        .maintenance(2)
        .expect("valid maintenance pool config");
    let telemetry = || MachineTelemetry::from_backend(Arc::new(NoopTelemetry)).db_commit();
    let requests = config
        .connect_runtime(postgres.connection_url(), telemetry())
        .await
        .expect("connect request pool");
    let maintenance = maintenance_config
        .connect_runtime(postgres.connection_url(), telemetry())
        .await
        .expect("connect maintenance pool");

    assert_eq!(requests.class(), PostgresPoolClass::Request);
    assert_eq!(maintenance.class(), PostgresPoolClass::Maintenance);
    assert_eq!(requests.max_connections(), 3);
    assert_eq!(maintenance.max_connections(), 2);
    for (database, application_name) in [
        (&requests, "musteragent-runtime/conformance/pool-split"),
        (
            &maintenance,
            "musteragent-runtime/conformance-maintenance/pool-split",
        ),
    ] {
        // Hold every connection of the pool so each one reports its own
        // session, not one connection reused for every probe.
        let mut held = Vec::new();
        for _ in 0..database.max_connections() {
            held.push(database.pool().acquire().await.expect("hold a connection"));
        }
        for connection in &mut held {
            let row = sqlx::query(SESSION_POLICY)
                .fetch_one(&mut **connection)
                .await
                .expect("read session policy");
            assert_eq!(row.get::<String, _>("application_name"), application_name);
            assert!(row.get::<bool, _>("statement_timeout_matches"));
            assert!(row.get::<bool, _>("lock_timeout_matches"));
            assert!(row.get::<bool, _>("idle_transaction_timeout_matches"));
            assert_eq!(row.get::<String, _>("plan_cache_mode"), "force_custom_plan");
        }
    }

    // A maintenance Unit of Work runs on a maintenance connection, and only
    // the maintenance pool counts its acquisition wait.
    let before = (requests.acquire_wait(), maintenance.acquire_wait());
    let mut transaction = begin_transaction(
        &maintenance,
        PostgresTransactionPolicy::single_attempt(
            &maintenance,
            DbCommitKind::Projection,
            PostgresTransactionAccess::ReadOnly,
        ),
    )
    .await
    .expect("begin maintenance transaction");
    let application_name: String = sqlx::query_scalar("SELECT current_setting('application_name')")
        .fetch_one(&mut *transaction)
        .await
        .expect("read transaction connection identity");
    transaction
        .rollback()
        .await
        .expect("end maintenance transaction");
    assert_eq!(
        application_name,
        "musteragent-runtime/conformance-maintenance/pool-split"
    );
    assert_eq!(requests.acquire_wait(), before.0);
    assert_eq!(
        maintenance.acquire_wait().acquisitions,
        before.1.acquisitions + 1
    );

    // Saturating the request pool makes request transactions wait; the
    // maintenance pool is unaffected.
    let mut held = Vec::new();
    for _ in 0..requests.max_connections() {
        held.push(requests.pool().acquire().await.expect("saturate requests"));
    }
    let waiting = {
        let requests = requests.clone();
        tokio::spawn(async move {
            begin_transaction(
                &requests,
                PostgresTransactionPolicy::single_attempt(
                    &requests,
                    DbCommitKind::Projection,
                    PostgresTransactionAccess::ReadOnly,
                ),
            )
            .await
            .expect("begin after the pool frees a connection")
            .rollback()
            .await
            .expect("end waiting transaction");
        })
    };
    tokio::time::sleep(Duration::from_millis(60)).await;
    let maintenance_before = maintenance.acquire_wait();
    begin_transaction(
        &maintenance,
        PostgresTransactionPolicy::single_attempt(
            &maintenance,
            DbCommitKind::Projection,
            PostgresTransactionAccess::ReadOnly,
        ),
    )
    .await
    .expect("maintenance is not blocked by saturated requests")
    .rollback()
    .await
    .expect("end maintenance transaction");
    drop(held);
    waiting.await.expect("waiting request transaction");
    let request_wait = requests.acquire_wait();
    assert_eq!(request_wait.acquisitions, before.0.acquisitions + 1);
    assert!(
        request_wait.max_us >= 50_000,
        "the request transaction waited for a connection: {request_wait:?}"
    );
    assert_eq!(
        maintenance.acquire_wait().acquisitions,
        maintenance_before.acquisitions + 1
    );

    requests.pool().close().await;
    maintenance.pool().close().await;
    drop(postgres);
}
