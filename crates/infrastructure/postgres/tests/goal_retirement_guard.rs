//! Migration 0018: retired Goal tables reject every new write with
//! `goal_retired` (`SQLSTATE 55000`), keep their historical rows readable, and
//! still allow the deletes that privacy erasure and cascades depend on.

use musteragent_postgres::{migrate, migration_set};
use musteragent_testkit::IsolatedPostgres;
use sqlx::PgPool;
use sqlx::migrate::Migrate as _;
use uuid::Uuid;

const GOAL_RETIREMENT_MIGRATION: i64 = 18;

fn new_id() -> Uuid {
    musteragent_identity::CorrelationId::generate().into_uuid()
}

fn assert_goal_retired(result: Result<sqlx::postgres::PgQueryResult, sqlx::Error>) {
    let error = result.expect_err("a retired Goal write must be rejected");
    let sqlx::Error::Database(database) = &error else {
        panic!("expected a database error, got {error:?}");
    };
    assert_eq!(database.code().as_deref(), Some("55000"), "{error:?}");
    assert_eq!(database.message(), "goal_retired");
}

async fn insert_goal_deletion(
    pool: &PgPool,
    tenant: Uuid,
    goal: Uuid,
) -> sqlx::Result<sqlx::postgres::PgQueryResult> {
    sqlx::query(
        "INSERT INTO runtime.goal_deletions
             (tenant_id, goal_id, owner_principal_id, conversation_id, created_at_ms, deleted_at_ms)
         VALUES ($1, $2, $3, $4, 1, 2)",
    )
    .bind(tenant)
    .bind(goal)
    .bind(new_id())
    .bind(new_id())
    .execute(pool)
    .await
}

#[tokio::test]
async fn retired_goal_tables_reject_new_rows_after_fresh_migration() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("isolated PostgreSQL");
    let pool = postgres.pool().await.expect("connect");
    migrate(&pool).await.expect("migrate to head");

    assert_goal_retired(insert_goal_deletion(&pool, new_id(), new_id()).await);
    // The BEFORE trigger runs before constraint checks, so even an incomplete
    // row is refused as retired rather than as malformed.
    assert_goal_retired(
        sqlx::query("INSERT INTO runtime.standing_goals (goal_id, tenant_id) VALUES ($1, $2)")
            .bind(new_id())
            .bind(new_id())
            .execute(&pool)
            .await,
    );
    assert_goal_retired(
        sqlx::query("INSERT INTO agent.owner_goal_draft_registrations (creation_id) VALUES ($1)")
            .bind(new_id())
            .execute(&pool)
            .await,
    );
    assert_goal_retired(
        sqlx::query(
            "INSERT INTO agent.owner_event_subscriptions (subscription_id, tenant_id) VALUES ($1, $2)",
        )
        .bind(new_id())
        .bind(new_id())
        .execute(&pool)
        .await,
    );
    assert_goal_retired(
        sqlx::query(
            "INSERT INTO agent.dialogue_sessions (conversation_id, tenant_id, subject_kind)
             VALUES ($1, $2, 'goal')",
        )
        .bind(new_id())
        .bind(new_id())
        .execute(&pool)
        .await,
    );
    pool.close().await;
}

#[tokio::test]
async fn historical_goal_rows_stay_readable_and_deletable_but_immutable() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("isolated PostgreSQL");
    let pool = postgres.pool().await.expect("connect");
    let mut connection = pool.acquire().await.expect("acquire");
    connection
        .ensure_migrations_table()
        .await
        .expect("migrations table");
    for migration in migration_set()
        .iter()
        .filter(|migration| migration.version < GOAL_RETIREMENT_MIGRATION)
    {
        connection.apply(migration).await.expect("apply prefix");
    }
    drop(connection);

    let tenant = new_id();
    let (kept, erased) = (new_id(), new_id());
    for goal in [kept, erased] {
        insert_goal_deletion(&pool, tenant, goal)
            .await
            .expect("historical Goal row before retirement");
    }

    migrate(&pool).await.expect("upgrade to head");

    let read: Vec<Uuid> = sqlx::query_scalar(
        "SELECT goal_id FROM runtime.goal_deletions WHERE tenant_id = $1 ORDER BY goal_id",
    )
    .bind(tenant)
    .fetch_all(&pool)
    .await
    .expect("historical Goal rows stay readable");
    let mut expected = vec![kept, erased];
    expected.sort();
    assert_eq!(read, expected);

    assert_goal_retired(
        sqlx::query("UPDATE runtime.goal_deletions SET deleted_at_ms = 3 WHERE tenant_id = $1")
            .bind(tenant)
            .execute(&pool)
            .await,
    );
    assert_goal_retired(insert_goal_deletion(&pool, tenant, new_id()).await);

    let deleted =
        sqlx::query("DELETE FROM runtime.goal_deletions WHERE tenant_id = $1 AND goal_id = $2")
            .bind(tenant)
            .bind(erased)
            .execute(&pool)
            .await
            .expect("erasure may still delete retired Goal rows");
    assert_eq!(deleted.rows_affected(), 1);
    let remaining: i64 =
        sqlx::query_scalar("SELECT count(*) FROM runtime.goal_deletions WHERE tenant_id = $1")
            .bind(tenant)
            .fetch_one(&pool)
            .await
            .expect("count");
    assert_eq!(remaining, 1);
    pool.close().await;
}
