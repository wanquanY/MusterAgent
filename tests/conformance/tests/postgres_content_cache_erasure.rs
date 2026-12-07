//! The content cache needs no cluster-wide revision: caches key bytes by the
//! row versions a read authorized, and a deletion only notifies the tenants
//! whose entries processes should drop.
use std::time::Duration;

use musteragent_postgres::{connect_listener, migrate, migration_set, verify_migrations};
use musteragent_testkit::IsolatedPostgres;
use sqlx::PgPool;
use sqlx::migrate::Migrate;
use sqlx::postgres::PgListener;

const ERASURE_CHANNEL: &str = "musteragent_content_erased";
const SENTINEL: &str = "sentinel";

async fn seed_content(pool: &PgPool, tenant_id: Option<uuid::Uuid>) -> uuid::Uuid {
    let content_id = uuid::Uuid::now_v7();
    sqlx::query(
        "INSERT INTO artifact.content_refs
         (content_id, tenant_id, media_type, byte_length, content_hash, storage_ref,
          ownership_kind, created_at_ms)
         VALUES ($1, $2, 'text/plain', 3, decode(repeat('01', 32), 'hex'),
                 CASE WHEN $2::uuid IS NULL THEN 'runtime-builtin://fixture' ELSE 'fixture://content' END,
                 CASE WHEN $2::uuid IS NULL THEN 2 ELSE 1 END, 1)",
    )
    .bind(content_id)
    .bind(tenant_id)
    .execute(pool)
    .await
    .expect("seed published content");
    if let Some(tenant_id) = tenant_id {
        sqlx::query(
            "INSERT INTO artifact.inline_content_blobs
             (tenant_id, content_id, byte_length, content_hash, content_bytes)
             VALUES ($1, $2, 3, decode(repeat('01', 32), 'hex'), decode('616263', 'hex'))",
        )
        .bind(tenant_id)
        .bind(content_id)
        .execute(pool)
        .await
        .expect("seed inline bytes");
    }
    content_id
}

async fn notified(pool: &PgPool, listener: &mut PgListener, statement: &str) -> Vec<String> {
    sqlx::raw_sql(statement)
        .execute(pool)
        .await
        .expect("statement under test");
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(ERASURE_CHANNEL)
        .bind(SENTINEL)
        .execute(pool)
        .await
        .expect("sentinel");
    let mut payloads = Vec::new();
    loop {
        let notification = tokio::time::timeout(Duration::from_secs(5), listener.recv())
            .await
            .expect("notification within the deadline")
            .expect("listener");
        if notification.payload() == SENTINEL {
            return payloads;
        }
        payloads.push(notification.payload().to_owned());
    }
}

#[tokio::test]
async fn erasure_notifies_each_affected_tenant_once_per_statement_and_nothing_else() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("isolated PostgreSQL");
    let pool = postgres.pool().await.expect("PostgreSQL pool");
    migrate(&pool).await.expect("migrate");
    verify_migrations(&pool).await.expect("verify");
    let revision_objects: (Option<String>, i64, i64) = sqlx::query_as(
        "SELECT to_regclass('artifact.content_cache_revision')::text,
                (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                  WHERE n.nspname = 'artifact' AND p.proname = 'invalidate_content_cache'),
                (SELECT count(*) FROM pg_trigger WHERE tgname LIKE 'content_cache_%')",
    )
    .fetch_one(&pool)
    .await
    .expect("revision objects");
    assert_eq!(revision_objects, (None, 0, 0));

    let mut listener = connect_listener(&pool).await.expect("listener");
    listener.listen(ERASURE_CHANNEL).await.expect("listen");
    let first = uuid::Uuid::now_v7();
    let second = uuid::Uuid::now_v7();
    let first_a = seed_content(&pool, Some(first)).await;
    let first_b = seed_content(&pool, Some(first)).await;
    let second_a = seed_content(&pool, Some(second)).await;
    let second_b = seed_content(&pool, Some(second)).await;
    let public = seed_content(&pool, None).await;

    assert_eq!(
        notified(
            &pool,
            &mut listener,
            &format!(
                "UPDATE artifact.content_refs SET gc_eligible_at_ms = 5
                 WHERE content_id IN ('{first_a}', '{second_a}', '{public}')"
            ),
        )
        .await,
        Vec::<String>::new()
    );
    assert_eq!(
        notified(
            &pool,
            &mut listener,
            &format!(
                "UPDATE artifact.content_refs SET state = 3
                 WHERE content_id IN ('{first_a}', '{first_b}')"
            ),
        )
        .await,
        vec![first.to_string()]
    );
    assert_eq!(
        notified(
            &pool,
            &mut listener,
            &format!(
                "UPDATE artifact.content_refs SET updated_at_ms = 9 WHERE content_id = '{first_a}'"
            ),
        )
        .await,
        Vec::<String>::new()
    );
    assert_eq!(
        notified(
            &pool,
            &mut listener,
            &format!("DELETE FROM artifact.content_refs WHERE content_id = '{second_a}'"),
        )
        .await,
        vec![second.to_string()]
    );
    assert_eq!(
        notified(
            &pool,
            &mut listener,
            &format!("DELETE FROM artifact.inline_content_blobs WHERE content_id = '{second_b}'"),
        )
        .await,
        vec![second.to_string()]
    );
    assert_eq!(
        notified(
            &pool,
            &mut listener,
            &format!("DELETE FROM artifact.content_refs WHERE content_id = '{public}'"),
        )
        .await,
        Vec::<String>::new()
    );
    let mut both = notified(
        &pool,
        &mut listener,
        &format!(
            "DELETE FROM artifact.content_refs WHERE content_id IN ('{first_b}', '{second_b}')"
        ),
    )
    .await;
    both.sort();
    let mut expected = vec![first.to_string(), second.to_string()];
    expected.sort();
    assert_eq!(both, expected);
}

#[tokio::test]
async fn deployment_migration_keeps_the_notifications_in_the_content_owners_boundary() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("isolated PostgreSQL");
    let pool = postgres.pool().await.expect("PostgreSQL pool");
    let mut connection = pool.acquire().await.expect("migration connection");
    connection
        .ensure_migrations_table()
        .await
        .expect("migration table");
    for migration in migration_set().iter().filter(|m| m.version < 9) {
        connection.apply(migration).await.expect("pre-R3 DDL");
    }
    sqlx::raw_sql(
        "CREATE ROLE content_store_owner NOLOGIN;
         GRANT USAGE ON SCHEMA artifact TO content_store_owner;
         ALTER TABLE artifact.content_refs OWNER TO content_store_owner;
         ALTER TABLE artifact.inline_content_blobs OWNER TO content_store_owner;",
    )
    .execute(&mut *connection)
    .await
    .expect("production-style separated identities");
    drop(connection);
    migrate(&pool).await.expect("deployment migrations");
    sqlx::raw_sql("GRANT ALL ON ALL TABLES IN SCHEMA artifact TO content_store_owner")
        .execute(&pool)
        .await
        .expect("content store reaches its schema's tables");

    let owners: Vec<String> = sqlx::query_scalar(
        "SELECT r.rolname::text FROM pg_proc p
         JOIN pg_namespace n ON n.oid = p.pronamespace
         JOIN pg_roles r ON r.oid = p.proowner
         WHERE n.nspname = 'artifact'
           AND p.proname IN ('notify_content_erased', 'notify_content_retired')",
    )
    .fetch_all(&pool)
    .await
    .expect("function owners");
    assert_eq!(owners, vec!["content_store_owner"; 2]);

    let tenant_id = uuid::Uuid::now_v7();
    let content_id = seed_content(&pool, Some(tenant_id)).await;
    let mut listener = connect_listener(&pool).await.expect("listener");
    listener.listen(ERASURE_CHANNEL).await.expect("listen");
    let mut connection = pool.acquire().await.expect("content store connection");
    sqlx::query("SET ROLE content_store_owner")
        .execute(&mut *connection)
        .await
        .expect("switch to content store owner");
    let schema_create: bool = sqlx::query_scalar(
        "SELECT has_schema_privilege('content_store_owner', 'artifact', 'CREATE')",
    )
    .fetch_one(&mut *connection)
    .await
    .expect("schema create privilege");
    assert!(
        !schema_create,
        "migration must not broaden schema privileges"
    );
    sqlx::query("UPDATE artifact.content_refs SET state = 3 WHERE content_id = $1")
        .bind(content_id)
        .execute(&mut *connection)
        .await
        .expect("restricted owner tombstones content through the invoker trigger");
    sqlx::query("RESET ROLE")
        .execute(&mut *connection)
        .await
        .expect("reset before returning pool connection");
    let notification = tokio::time::timeout(Duration::from_secs(5), listener.recv())
        .await
        .expect("notification within the deadline")
        .expect("listener");
    assert_eq!(notification.payload(), tenant_id.to_string());
}
