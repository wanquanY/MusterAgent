//! Planner request bytes are never stored: the upgrade releases every
//! historical planner request copy (plan and the invocation begun from it),
//! records the invocation's request length and leaves maintenance requests
//! untouched; content GC then reclaims the released copies although their
//! plans' SnapshotCreated records still name them.

#[path = "dialogue_fixture/blobs.rs"]
mod blobs;

use std::sync::Arc;
use std::time::Duration;

use musteragent_content_ref::ContentRef;
use musteragent_identity::{DottedKey, TenantId, UtcTimestamp};
use musteragent_postgres::{
    ContentGcPolicy, ObservedObjectTier, PostgresContentStore, migration_set,
};
use musteragent_runtime_content::{ContentStore, PutContent};
use musteragent_storage_protection::OpaqueRefKeyring;
use musteragent_testkit::IsolatedPostgres;
use sqlx::PgPool;
use sqlx::Row as _;
use sqlx::migrate::Migrate as _;
use uuid::Uuid;

const RELEASE_MIGRATION: &str = "planner request records";
const REQUEST_MEDIA: &str = "application/vnd.musteragent.model-request+json";

fn id() -> Uuid {
    musteragent_identity::CorrelationId::generate().into_uuid()
}

fn release_version() -> i64 {
    migration_set()
        .iter()
        .find(|migration| migration.description == RELEASE_MIGRATION)
        .expect("planner request release migration")
        .version
}

fn content_store(pool: &PgPool) -> PostgresContentStore {
    let key = DottedKey::new("test.planner-request-records").expect("key id");
    let keys = Arc::new(OpaqueRefKeyring::new(key.clone(), [(key, [53; 32])]).expect("keys"));
    let blobs = Arc::new(ObservedObjectTier::new(Arc::new(
        blobs::MemoryBlobs::default(),
    )));
    PostgresContentStore::new(pool.clone(), blobs, keys)
}

async fn put(store: &PostgresContentStore, tenant: Uuid, media: &str, bytes: &str) -> ContentRef {
    store
        .put(PutContent {
            tenant_id: TenantId::from_uuid(tenant).expect("tenant"),
            media_type: musteragent_content_ref::MediaType::new(media).expect("media"),
            bytes: bytes.as_bytes().to_vec(),
        })
        .await
        .expect("put content")
}

async fn insert_invocation(
    pool: &PgPool,
    tenant: Uuid,
    conversation: Uuid,
    run: Uuid,
    invocation: Uuid,
    request: &ContentRef,
    key: &str,
) {
    sqlx::query(
        "INSERT INTO runtime.model_invocations (
             invocation_id, tenant_id, conversation_id, run_id, attempt_id,
             purpose, route_role, status, model_route_ref,
             credential_grant_ref, requested_model_key, pricing_version_ref,
             idempotency_key, request_content_id, request_hash,
             started_at_ms, finished_at_ms, terminal_error
         ) VALUES (
             $1, $2, $3, $4, $5, 1, 0, 3, 'cloud.chat-primary@1',
             'grant_release_fixture', 'release-model', 'catalog:test.price@1',
             $6, $7, $8, 1, 1, $9
         )",
    )
    .bind(invocation)
    .bind(tenant)
    .bind(conversation)
    .bind(run)
    .bind(id())
    .bind(key)
    .bind(request.content_id.into_uuid())
    .bind(request.sha256.into_bytes().to_vec())
    .bind(b"fixture".as_slice())
    .execute(pool)
    .await
    .expect("seed model invocation");
}

/// The historical shape before the release: a plan whose SnapshotCreated
/// record roots both its summary and its stored request, and the invocation
/// begun from it; plus a maintenance invocation with its own stored request.
struct Historical {
    tenant: Uuid,
    planner_invocation: Uuid,
    maintenance_invocation: Uuid,
    request: ContentRef,
    summary: ContentRef,
    maintenance_request: ContentRef,
}

async fn seed_historical(pool: &PgPool, store: &PostgresContentStore) -> Historical {
    let tenant = id();
    let conversation = id();
    let run = id();
    let request = put(store, tenant, REQUEST_MEDIA, "historical planner request").await;
    let summary = put(
        store,
        tenant,
        "application/vnd.musteragent.legacy.context-summary+json",
        "{}",
    )
    .await;
    let maintenance_request = put(store, tenant, REQUEST_MEDIA, "maintenance request").await;
    let record = id();
    sqlx::query(
        "INSERT INTO event_store.ledger_records (
             record_id, schema_version, record_kind, tenant_id,
             conversation_id, conversation_seq, activity_id, run_id,
             run_seq, attempt_id, participant_id, home_epoch, producer,
             occurred_at_ms, committed_at_ms, causation_id, correlation_id,
             idempotency_key, payload_hash
         ) VALUES (
             $1, 'musteragent.runtime.record.v1', 1, $2, $3, 1, NULL, $4,
             1, $5, NULL, 1, 2, 1, 1, NULL, $6, 'release-plan-record', $7
         )",
    )
    .bind(record)
    .bind(tenant)
    .bind(conversation)
    .bind(run)
    .bind(id())
    .bind(id())
    .bind([3_u8; 32].as_slice())
    .execute(pool)
    .await
    .expect("seed SnapshotCreated record");
    for root in [&summary, &request] {
        sqlx::query(
            "INSERT INTO event_store.ledger_content_references(
                 record_id, tenant_id, content_id, media_type, byte_length, content_hash)
             VALUES($1, $2, $3, $4, $5::numeric, $6)",
        )
        .bind(record)
        .bind(tenant)
        .bind(root.content_id.into_uuid())
        .bind(root.media_type.as_str())
        .bind(root.byte_length.to_string())
        .bind(root.sha256.into_bytes().to_vec())
        .execute(pool)
        .await
        .expect("seed SnapshotCreated content root");
    }
    sqlx::query(
        "UPDATE event_store.ledger_records SET content_reference_coverage=1 WHERE record_id=$1",
    )
    .bind(record)
    .execute(pool)
    .await
    .expect("complete root projection");
    let planner_invocation = id();
    sqlx::query(
        "INSERT INTO runtime.context_plans (
             snapshot_id, tenant_id, conversation_id, run_id, attempt_id,
             iteration, parent_snapshot_id, source_sequence_from,
             source_sequence_to, retained_record_ids, summary_content_id,
             summary_content_hash, summary_content_bytes, request_content_id,
             request_content_hash, request_content_bytes, input_tokens_before,
             input_tokens_after, model_route_ref, checksum, invocation_id,
             assistant_message_id, assistant_output_id, reasoning_output_id,
             ledger_record_id, committed_sequence, created_at_ms
         ) VALUES (
             $1, $2, $3, $4, $5, 1, NULL, 1, 1, $6, $7, $8, $9::bigint,
             $10, $11, $12::bigint, 1, 1, 'cloud.chat-primary@1', $11, $13,
             $14, $15, $16, $17, 1, 1
         )",
    )
    .bind(id())
    .bind(tenant)
    .bind(conversation)
    .bind(run)
    .bind(id())
    .bind(vec![record])
    .bind(summary.content_id.into_uuid())
    .bind(summary.sha256.into_bytes().to_vec())
    .bind(summary.byte_length.to_string())
    .bind(request.content_id.into_uuid())
    .bind(request.sha256.into_bytes().to_vec())
    .bind(request.byte_length.to_string())
    .bind(planner_invocation)
    .bind(id())
    .bind(id())
    .bind(id())
    .bind(record)
    .execute(pool)
    .await
    .expect("seed historical plan");
    insert_invocation(
        pool,
        tenant,
        conversation,
        run,
        planner_invocation,
        &request,
        "release:planner",
    )
    .await;
    let maintenance_invocation = id();
    insert_invocation(
        pool,
        tenant,
        conversation,
        run,
        maintenance_invocation,
        &maintenance_request,
        "release:maintenance",
    )
    .await;
    Historical {
        tenant,
        planner_invocation,
        maintenance_invocation,
        request,
        summary,
        maintenance_request,
    }
}

async fn migrated_historical() -> (IsolatedPostgres, PgPool, PostgresContentStore, Historical) {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    let release = release_version();
    let mut connection = pool.acquire().await.expect("acquire");
    connection
        .ensure_migrations_table()
        .await
        .expect("migrations table");
    for migration in migration_set()
        .iter()
        .filter(|migration| migration.version < release)
    {
        connection.apply(migration).await.expect("apply prefix");
    }
    drop(connection);
    let store = content_store(&pool);
    let historical = seed_historical(&pool, &store).await;
    musteragent_postgres::migrate(&pool)
        .await
        .expect("apply the release migration");
    (postgres, pool, store, historical)
}

async fn gc_eligible(pool: &PgPool, content: &ContentRef) -> Option<Option<i64>> {
    sqlx::query_scalar::<_, Option<i64>>(
        "SELECT gc_eligible_at_ms FROM artifact.content_refs WHERE content_id=$1",
    )
    .bind(content.content_id.into_uuid())
    .fetch_optional(pool)
    .await
    .expect("content row")
}

#[tokio::test]
async fn upgrade_releases_historical_planner_requests_and_keeps_maintenance_requests() {
    let (_postgres, pool, _store, h) = migrated_historical().await;
    let plan = sqlx::query(
        "SELECT request_content_id, request_content_hash, request_content_bytes::text AS bytes,
                request_codec, request_logical_sha256
         FROM runtime.context_plans WHERE invocation_id=$1",
    )
    .bind(h.planner_invocation)
    .fetch_one(&pool)
    .await
    .expect("plan");
    assert_eq!(plan.get::<Option<Uuid>, _>("request_content_id"), None);
    assert_eq!(
        plan.get::<Vec<u8>, _>("request_content_hash"),
        h.request.sha256.into_bytes()
    );
    assert_eq!(
        plan.get::<String, _>("bytes"),
        h.request.byte_length.to_string()
    );
    assert_eq!(plan.get::<Option<i16>, _>("request_codec"), None);
    assert_eq!(
        plan.get::<Option<Vec<u8>>, _>("request_logical_sha256"),
        None,
        "a historical plan has no fingerprint; its takeover fails closed"
    );
    let invocation = |invocation: Uuid| {
        sqlx::query(
            "SELECT request_content_id, request_byte_length FROM runtime.model_invocations
             WHERE invocation_id=$1",
        )
        .bind(invocation)
        .fetch_one(&pool)
    };
    let planner = invocation(h.planner_invocation).await.expect("planner");
    assert_eq!(planner.get::<Option<Uuid>, _>("request_content_id"), None);
    assert_eq!(
        planner.get::<Option<i64>, _>("request_byte_length"),
        Some(i64::try_from(h.request.byte_length).unwrap())
    );
    let maintenance = invocation(h.maintenance_invocation)
        .await
        .expect("maintenance");
    assert_eq!(
        maintenance.get::<Option<Uuid>, _>("request_content_id"),
        Some(h.maintenance_request.content_id.into_uuid())
    );
    assert!(gc_eligible(&pool, &h.request).await.flatten().is_some());
    assert_eq!(
        gc_eligible(&pool, &h.maintenance_request).await,
        Some(None),
        "maintenance requests stay FK-retained content"
    );

    // A new planner plan records its request; it can never also store one.
    let violation = sqlx::query(
        "UPDATE runtime.context_plans SET request_codec=4, request_logical_sha256=$2,
             request_content_id=$3
         WHERE invocation_id=$1",
    )
    .bind(h.planner_invocation)
    .bind([1_u8; 32].as_slice())
    .bind(h.request.content_id.into_uuid())
    .execute(&pool)
    .await
    .expect_err("a recorded request cannot name stored content");
    assert_eq!(
        violation
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("23514")
    );
}

#[tokio::test]
async fn gc_reclaims_released_planner_requests_but_keeps_every_other_ledger_root() {
    let (_postgres, pool, store, h) = migrated_historical().await;
    // The summary is rooted by the same SnapshotCreated record; make it a
    // candidate too, so only the rule decides between the two roots.
    sqlx::query("UPDATE artifact.content_refs SET gc_eligible_at_ms=1 WHERE content_id=$1")
        .bind(h.summary.content_id.into_uuid())
        .execute(&pool)
        .await
        .expect("summary candidate");
    let report = store
        .sweep_unreferenced_content(
            UtcTimestamp::from_unix_millis(4_000_000_000_000),
            ContentGcPolicy {
                referenced_recheck_interval: Duration::from_secs(3600),
                ..ContentGcPolicy::default()
            },
        )
        .await
        .expect("sweep");
    assert_eq!(report.reclaimed, 1, "{report:?}");
    assert_eq!(
        gc_eligible(&pool, &h.request).await,
        None,
        "the released request copy is reclaimed although its plan's record still names it"
    );
    assert!(
        gc_eligible(&pool, &h.summary).await.is_some(),
        "the summary root on the same record still retains its content"
    );
    let tenant = TenantId::from_uuid(h.tenant).expect("tenant");
    assert!(store.read(tenant, &h.summary).await.is_ok());
    assert!(store.read(tenant, &h.maintenance_request).await.is_ok());
}
