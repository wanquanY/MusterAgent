//! Migration 0014 moves stored Runtime Snapshots into bodies and envelopes in
//! bounded batches, moves their content references to the body, keeps
//! encoded_snapshot (expand-only) and resumes exactly when it runs again.
use musteragent_content_ref::Sha256;
use musteragent_identity::{RunId, TenantId};
use musteragent_postgres::{
    load_snapshot_bytes, migrate, migration_set, sealed_snapshot_ref_of_run, verify_migrations,
};
use musteragent_testkit::IsolatedPostgres;
use sqlx::Executor;
use sqlx::migrate::Migrate;

const SNAPSHOTS: usize = 300;

#[tokio::test]
async fn populated_v13_moves_snapshots_to_bodies_and_resumes_exactly() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("isolated PostgreSQL");
    let pool = postgres.pool().await.expect("PostgreSQL pool");
    let mut connection = pool.acquire().await.expect("migration connection");
    connection
        .ensure_migrations_table()
        .await
        .expect("migration ledger");
    for migration in migration_set()
        .iter()
        .filter(|migration| migration.version <= 13)
    {
        connection
            .apply(migration)
            .await
            .expect("apply old migration prefix");
    }
    drop(connection);

    let tenant = uuid::Uuid::now_v7();
    let conversation = uuid::Uuid::now_v7();
    let content = uuid::Uuid::now_v7();
    sqlx::query(
        "INSERT INTO artifact.content_refs
         (content_id, tenant_id, media_type, byte_length, content_hash, storage_ref, created_at_ms)
         VALUES ($1, $2, 'text/plain', 3, decode(repeat('01', 32), 'hex'), 'fixture://content', 1)",
    )
    .bind(content)
    .bind(tenant)
    .execute(&pool)
    .await
    .expect("seed content");
    let mut rows = Vec::new();
    for index in 0..SNAPSHOTS {
        let snapshot = uuid::Uuid::now_v7();
        let run = uuid::Uuid::now_v7();
        // A historical encoding: field 1 (schema version) of the Snapshot message.
        let schema = format!("historical snapshot {index}").into_bytes();
        let mut bytes = vec![0x0a, u8::try_from(schema.len()).expect("short field")];
        bytes.extend_from_slice(&schema);
        sqlx::query(
            "INSERT INTO capability.runtime_snapshots (
                 runtime_snapshot_id, tenant_id, conversation_id, run_id,
                 schema_version, encoded_snapshot, content_hash, created_at_ms
             ) VALUES ($1, $2, $3, $4, 'musteragent.runtime.snapshot.v17', $5, $6, 1)",
        )
        .bind(snapshot)
        .bind(tenant)
        .bind(conversation)
        .bind(run)
        .bind(&bytes)
        .bind(Sha256::digest(&bytes).into_bytes().to_vec())
        .execute(&pool)
        .await
        .expect("seed historical Snapshot");
        sqlx::query(
            "INSERT INTO capability.runtime_snapshot_content_references
             (runtime_snapshot_id, tenant_id, content_id) VALUES ($1, $2, $3)",
        )
        .bind(snapshot)
        .bind(tenant)
        .bind(content)
        .execute(&pool)
        .await
        .expect("seed Snapshot content reference");
        rows.push((run, bytes));
    }

    migrate(&pool)
        .await
        .expect("apply 0014 over populated history");
    verify_migrations(&pool)
        .await
        .expect("verify migration history");

    let (bodies, references, legacy, kept): (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT
             (SELECT count(*) FROM capability.runtime_snapshot_bodies WHERE tenant_id = $1),
             (SELECT count(*) FROM capability.runtime_snapshot_body_content_references
              WHERE tenant_id = $1 AND content_id = $2),
             (SELECT count(*) FROM capability.runtime_snapshot_content_references),
             (SELECT count(*) FROM capability.runtime_snapshots
              WHERE tenant_id = $1 AND encoded_snapshot IS NOT NULL
                AND body_sha256 = content_hash AND encoded_snapshot_envelope = ''::bytea)",
    )
    .bind(tenant)
    .bind(content)
    .fetch_one(&pool)
    .await
    .expect("count moved rows");
    assert_eq!(
        bodies, SNAPSHOTS as i64,
        "every historical Snapshot has its body"
    );
    assert_eq!(
        references, SNAPSHOTS as i64,
        "references moved to the bodies"
    );
    assert_eq!(legacy, 0, "no per-Snapshot reference remains");
    assert_eq!(
        kept, SNAPSHOTS as i64,
        "encoded_snapshot is kept until the contraction"
    );

    let tenant_id = TenantId::from_uuid(tenant).expect("tenant");
    let mut connection = pool.acquire().await.expect("connection");
    for (run, bytes) in rows.iter().step_by(37) {
        let reference = sealed_snapshot_ref_of_run(
            &mut connection,
            tenant_id,
            RunId::from_uuid(*run).expect("run"),
        )
        .await
        .expect("reference");
        assert_eq!(
            &load_snapshot_bytes(&mut connection, reference)
                .await
                .expect("bytes"),
            bytes,
            "the moved parts rebuild the historical bytes"
        );
    }

    // An interrupted or repeated run resumes from the stored state.
    let source = migration_set()
        .iter()
        .find(|migration| migration.version == 14)
        .expect("migration 0014");
    connection
        .execute(&*source.sql)
        .await
        .expect("rerun of 0014 is idempotent");
    let bodies_again: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM capability.runtime_snapshot_bodies WHERE tenant_id = $1",
    )
    .bind(tenant)
    .fetch_one(&pool)
    .await
    .expect("count bodies");
    assert_eq!(bodies_again, SNAPSHOTS as i64);
    migrate(&pool).await.expect("repeat migration is a no-op");
}
