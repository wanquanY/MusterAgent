use super::*;
use musteragent_testkit::IsolatedPostgres;
use std::collections::BTreeSet;

#[test]
fn migration_set_contains_baseline_and_expand_only_migrations() {
    let migrations: Vec<_> = migration_set().iter().collect();
    assert_eq!(migrations.len(), 17);
    let baseline = migrations[0];
    assert_eq!(baseline.version, 1);
    assert_eq!(baseline.description, "kernel baseline");
    let pause_reason = migrations[1];
    assert_eq!(pause_reason.version, 2);
    assert_eq!(pause_reason.description, "schedule pause reason");
    let skill_retention = migrations[2];
    assert_eq!(skill_retention.version, 3);
    assert_eq!(
        skill_retention.description,
        "skill version content retention"
    );
    let orphan_closures = migrations[3];
    assert_eq!(orphan_closures.version, 4);
    assert_eq!(
        orphan_closures.description,
        "loop checkpoint orphan closures"
    );
    let held_resource = migrations[4];
    assert_eq!(held_resource.version, 5);
    assert_eq!(held_resource.description, "liveness held resource");
    let metering_erasure = migrations[5];
    assert_eq!(metering_erasure.version, 6);
    assert_eq!(
        metering_erasure.description,
        "metering outlives work item erasure"
    );
    let worker_wake = migrations[6];
    assert_eq!(worker_wake.version, 7);
    assert_eq!(worker_wake.description, "worker wake and membership");
    let dream_repair = migrations[7];
    assert_eq!(dream_repair.version, 8);
    assert_eq!(dream_repair.description, "dream completed output repair");
    let content_erasure = migrations[8];
    assert_eq!(content_erasure.version, 9);
    assert_eq!(content_erasure.description, "content cache tenant erasure");
    let inline_results = migrations[9];
    assert_eq!(inline_results.version, 10);
    assert_eq!(inline_results.description, "inline model visible results");
    let semantic_identity = migrations[10];
    assert_eq!(semantic_identity.version, 11);
    assert_eq!(semantic_identity.description, "content semantic identity");
    let semantic_unique = migrations[11];
    assert_eq!(semantic_unique.version, 12);
    assert_eq!(
        semantic_unique.description,
        "content semantic identity unique"
    );
    let planner_requests = migrations[12];
    assert_eq!(planner_requests.version, 13);
    assert_eq!(planner_requests.description, "planner request records");
    let snapshot_bodies = migrations[13];
    assert_eq!(snapshot_bodies.version, 14);
    assert_eq!(snapshot_bodies.description, "runtime snapshot bodies");
    let image_renditions = migrations[14];
    assert_eq!(image_renditions.version, 15);
    assert_eq!(image_renditions.description, "model image renditions");
    let rejected_encoded_bytes = migrations[15];
    assert_eq!(rejected_encoded_bytes.version, 16);
    assert_eq!(
        rejected_encoded_bytes.description,
        "model invocation rejected encoded bytes"
    );
    let plan_request_base = migrations[16];
    assert_eq!(plan_request_base.version, 17);
    assert_eq!(
        plan_request_base.description,
        "context plan request base bytes"
    );
    let mut tables: BTreeSet<_> = migrations
        .iter()
        .flat_map(|migration| migration.sql.lines())
        .filter_map(|line| {
            let trimmed = line.trim_start();
            trimmed
                .strip_prefix("CREATE TABLE IF NOT EXISTS ")
                .or_else(|| trimmed.strip_prefix("CREATE TABLE "))
        })
        .map(|line| {
            line.split_whitespace()
                .next()
                .expect("table name")
                .trim_end_matches(';')
                .split_once('.')
                .expect("schema-qualified table")
        })
        .collect();
    for dropped in migrations
        .iter()
        .flat_map(|migration| migration.sql.lines())
        .filter_map(|line| line.strip_prefix("DROP TABLE "))
        .map(|line| {
            line.split_whitespace()
                .next()
                .expect("table name")
                .trim_end_matches(';')
                .split_once('.')
                .expect("schema-qualified table")
        })
    {
        tables.remove(&dropped);
    }
    assert_eq!(tables, RUNTIME_TABLES.iter().copied().collect());
    assert_eq!(tables.len(), RUNTIME_TABLES.len(), "no duplicates");
    assert_eq!(
        tables
            .iter()
            .map(|(schema, _)| *schema)
            .collect::<BTreeSet<_>>(),
        RUNTIME_SCHEMAS.iter().copied().collect()
    );
}

#[tokio::test]
async fn empty_database_migrates_verifies_and_matches_kernel_inventory() {
    let database = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start disposable pgvector database");
    let pool = database.pool().await.expect("connect disposable database");
    assert!(matches!(
        verify_migrations(&pool).await,
        Err(MigrationVerificationError::NotInitialized)
    ));
    migrate(&pool)
        .await
        .expect("install baseline on empty database");
    verify_migrations(&pool).await.expect("verify baseline");
    migrate(&pool).await.expect("idempotent migration retry");
    let tables: Vec<(String, String)> = sqlx::query_as(
        "SELECT schemaname::text, tablename::text FROM pg_tables
         WHERE schemaname = ANY($1) ORDER BY schemaname, tablename",
    )
    .bind(RUNTIME_SCHEMAS)
    .fetch_all(&pool)
    .await
    .expect("read installed table inventory");
    let expected: Vec<_> = RUNTIME_TABLES
        .iter()
        .map(|(schema, table)| (schema.to_string(), table.to_string()))
        .collect();
    assert_eq!(tables, expected);
    let history: Vec<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&pool)
            .await
            .expect("read installed migration checksums");
    assert_eq!(history.len(), 17);
    assert_eq!(history[0].0, 1);
    assert_eq!(
        history[0]
            .1
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>(),
        "f6b7502c04f384d9efbbad8ff9f7868fd96c8c22689b4db595d276564f81967a3b21cdc5fef7b01f480e0071b3c35400"
    );
    for (index, migration) in migration_set().iter().enumerate().skip(1) {
        assert_eq!(history[index].0, migration.version);
        assert_eq!(history[index].1.as_slice(), migration.checksum.as_ref());
    }
    let cursor: (i64, String) = sqlx::query_as(
        "SELECT created_at_ms, content_id::text
         FROM artifact.content_blob_compaction_cursor WHERE singleton",
    )
    .fetch_one(&pool)
    .await
    .expect("initialized blob compaction cursor");
    assert_eq!(cursor, (-1, "00000000-0000-0000-0000-000000000000".into()));
    let capabilities: Vec<(String, bool)> = sqlx::query_as(
        "SELECT backend, available FROM memory.embedding_capability WHERE singleton
         UNION ALL
         SELECT backend, available FROM resource.embedding_capability WHERE singleton",
    )
    .fetch_all(&pool)
    .await
    .expect("initialized vector projections");
    assert_eq!(capabilities, vec![("pgvector".into(), true); 2]);
    pool.close().await;
}

#[tokio::test]
async fn verification_rejects_dirty_unknown_changed_and_missing_history() {
    let database = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start disposable pgvector database");
    let pool = database.pool().await.expect("connect disposable database");
    migrate(&pool).await.expect("install baseline");

    sqlx::query("UPDATE _sqlx_migrations SET success = false WHERE version = 1")
        .execute(&pool)
        .await
        .expect("simulate interrupted migration");
    assert!(matches!(
        verify_migrations(&pool).await,
        Err(MigrationVerificationError::Dirty(1))
    ));
    let foreign_version = i64::MAX;
    sqlx::query("UPDATE _sqlx_migrations SET success = true, version = $1 WHERE version = 1")
        .bind(foreign_version)
        .execute(&pool)
        .await
        .expect("simulate foreign lineage");
    assert!(matches!(
        verify_migrations(&pool).await,
        Err(MigrationVerificationError::UnknownVersion(version)) if version == foreign_version
    ));
    sqlx::query("UPDATE _sqlx_migrations SET version = 1, checksum = ''::bytea WHERE version = $1")
        .bind(foreign_version)
        .execute(&pool)
        .await
        .expect("simulate altered checksum");
    assert!(matches!(
        verify_migrations(&pool).await,
        Err(MigrationVerificationError::ChecksumMismatch(1))
    ));
    sqlx::query("UPDATE _sqlx_migrations SET checksum = $1 WHERE version = 1")
        .bind(
            migration_set()
                .iter()
                .next()
                .expect("baseline")
                .checksum
                .as_ref(),
        )
        .execute(&pool)
        .await
        .expect("restore baseline checksum");
    let latest_version = migration_set()
        .iter()
        .last()
        .expect("latest migration")
        .version;
    sqlx::query("DELETE FROM _sqlx_migrations WHERE version = $1")
        .bind(latest_version)
        .execute(&pool)
        .await
        .expect("simulate pending follow-up migration");
    assert!(matches!(
        verify_migrations(&pool).await,
        Err(MigrationVerificationError::Pending(version)) if version == latest_version
    ));
    sqlx::query("DELETE FROM _sqlx_migrations")
        .execute(&pool)
        .await
        .expect("simulate missing baseline history");
    assert!(matches!(
        verify_migrations(&pool).await,
        Err(MigrationVerificationError::Pending(1))
    ));
    pool.close().await;
}
