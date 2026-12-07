use std::sync::Arc;
use std::time::Duration;

use musteragent_content_ref::{ContentRef, MediaType};
use musteragent_identity::{ContentId, DottedKey, TenantId, UtcTimestamp};
use musteragent_object_store::ObjectStoreBlobStore;
use musteragent_postgres::{
    ContentGcPolicy, PostgresContentStore, PostgresModelImageRenditions, migrate,
};
use musteragent_runtime_content::{
    ContentStore, ContentStoreError, ModelImageRenditionEntry, ModelImageRenditionError,
    ModelImageRenditionProfile, ModelImageRenditions, PutContent,
};
use musteragent_storage_protection::OpaqueRefKeyring;
use musteragent_testkit::IsolatedPostgres;

fn reference_keys() -> Arc<OpaqueRefKeyring> {
    Arc::new(
        OpaqueRefKeyring::new(
            DottedKey::new("runtime.content.active").expect("key id"),
            [(
                DottedKey::new("runtime.content.active").expect("key id"),
                [29_u8; 32],
            )],
        )
        .expect("reference keyring"),
    )
}

/// Builds a minimal valid 1x1 8-bit RGB PNG (no metadata chunks).
fn minimal_clean_png_1x1() -> Vec<u8> {
    let mut raw = Vec::new();
    raw.extend_from_slice(b"\x89PNG\r\n\x1a\n");
    write_png_chunk(&mut raw, b"IHDR", &[0, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0]);
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut encoder, &[0, 0x80, 0x40, 0x20]).expect("zlib write");
    let compressed = encoder.finish().expect("zlib finish");
    write_png_chunk(&mut raw, b"IDAT", &compressed);
    write_png_chunk(&mut raw, b"IEND", &[]);
    raw
}

fn minimal_png_with_text_metadata() -> Vec<u8> {
    let clean = minimal_clean_png_1x1();
    let iend_pos = clean.len() - 12;
    let mut out = clean[..iend_pos].to_vec();
    write_png_chunk(&mut out, b"tEXt", b"Author\0secret");
    out.extend_from_slice(&clean[iend_pos..]);
    out
}

fn write_png_chunk(out: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    let start = out.len();
    out.extend_from_slice(kind);
    out.extend_from_slice(data);
    let crc = crc32(&out[start..]);
    out.extend_from_slice(&crc.to_be_bytes());
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

#[tokio::test]
async fn postgres_model_image_renditions_ensure_object_store_only_idempotency_and_erasure() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");
    let blobs = Arc::new(ObjectStoreBlobStore::in_memory());
    let store = PostgresContentStore::new(pool.clone(), blobs, reference_keys());
    let renditions =
        PostgresModelImageRenditions::with_default_encoder(pool.clone(), store.clone());

    let tenant_a = TenantId::generate();
    let tenant_b = TenantId::generate();

    let src_with_meta = store
        .put(PutContent {
            tenant_id: tenant_a,
            media_type: MediaType::new("image/png").expect("media"),
            bytes: minimal_png_with_text_metadata(),
        })
        .await
        .expect("put png with metadata");
    let src_clean = store
        .put(PutContent {
            tenant_id: tenant_a,
            media_type: MediaType::new("image/png").expect("media"),
            bytes: minimal_clean_png_1x1(),
        })
        .await
        .expect("put clean png");
    let src_heic = store
        .put(PutContent {
            tenant_id: tenant_a,
            media_type: MediaType::new("image/heic").expect("media"),
            bytes: b"\x00\x00\x00\x18ftypheic\x00\x00\x00\x00mif1heic".to_vec(),
        })
        .await
        .expect("put heic");

    let (a, b) = tokio::join!(
        renditions.ensure(
            tenant_a,
            &src_with_meta,
            ModelImageRenditionProfile::ModelImageV1
        ),
        renditions.ensure(
            tenant_a,
            &src_with_meta,
            ModelImageRenditionProfile::ModelImageV1
        ),
    );
    let a = a.expect("first ensure");
    let b = b.expect("second concurrent ensure");
    assert_eq!(a, b);
    let ModelImageRenditionEntry::Ready(ref derived) = a else {
        panic!("expected Ready derived rendition");
    };
    assert_ne!(derived.content_ref.content_id, src_with_meta.content_id);
    assert_eq!(derived.content_ref.media_type.as_str(), "image/png");
    assert_eq!((derived.width, derived.height), (1, 1));

    // Derived rendition MUST use ObjectStoreOnly (never written into inline_content_blobs).
    let inline_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM artifact.inline_content_blobs WHERE content_id = $1",
    )
    .bind(derived.content_ref.content_id.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("count inline rows");
    assert_eq!(inline_rows, 0, "derived rendition must be ObjectStoreOnly");

    let derived_bytes = store
        .read(tenant_a, &derived.content_ref)
        .await
        .expect("read derived rendition");
    assert!(!derived_bytes.windows(4).any(|w| w == b"tEXt"));

    let same = renditions
        .ensure(
            tenant_a,
            &src_clean,
            ModelImageRenditionProfile::ModelImageV1,
        )
        .await
        .expect("ensure clean png");
    assert_eq!(
        same,
        ModelImageRenditionEntry::Ready(musteragent_runtime_content::ModelImageRendition {
            content_ref: src_clean.clone(),
            width: 1,
            height: 1,
        })
    );

    let unsupported = renditions
        .ensure(
            tenant_a,
            &src_heic,
            ModelImageRenditionProfile::ModelImageV1,
        )
        .await
        .expect("ensure heic");
    assert_eq!(unsupported, ModelImageRenditionEntry::Unsupported);

    assert_eq!(
        renditions
            .lookup(
                tenant_b,
                src_with_meta.content_id,
                ModelImageRenditionProfile::ModelImageV1
            )
            .await
            .expect("tenant_b lookup"),
        None
    );

    let batch = renditions
        .lookup_batch(
            tenant_a,
            &[
                src_with_meta.content_id,
                src_clean.content_id,
                src_heic.content_id,
            ],
            ModelImageRenditionProfile::ModelImageV1,
        )
        .await
        .expect("lookup_batch");
    assert_eq!(batch.len(), 3);
    assert_eq!(batch.get(&src_with_meta.content_id), Some(&a));
    assert_eq!(batch.get(&src_clean.content_id), Some(&same));
    assert_eq!(
        batch.get(&src_heic.content_id),
        Some(&ModelImageRenditionEntry::Unsupported)
    );

    store
        .delete(tenant_a, &src_with_meta)
        .await
        .expect("erase source");
    assert_eq!(
        renditions
            .lookup(
                tenant_a,
                src_with_meta.content_id,
                ModelImageRenditionProfile::ModelImageV1
            )
            .await
            .expect("lookup after erasure"),
        None
    );
    assert_eq!(
        store.read(tenant_a, &derived.content_ref).await,
        Err(ContentStoreError::NotFound)
    );
    pool.close().await;
}

#[tokio::test]
async fn postgres_gc_retains_derived_rendition_while_source_is_live_and_reclaims_after_source_gc() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");
    let blobs = Arc::new(ObjectStoreBlobStore::in_memory());
    let store = PostgresContentStore::new(pool.clone(), blobs, reference_keys());
    let renditions =
        PostgresModelImageRenditions::with_default_encoder(pool.clone(), store.clone());

    let tenant = TenantId::generate();
    let source: ContentRef = store
        .put_reclaimable_at(
            ContentId::generate(),
            PutContent {
                tenant_id: tenant,
                media_type: MediaType::new("image/png").expect("media"),
                bytes: minimal_png_with_text_metadata(),
            },
        )
        .await
        .expect("put reclaimable source");

    let ModelImageRenditionEntry::Ready(derived) = renditions
        .ensure(tenant, &source, ModelImageRenditionProfile::ModelImageV1)
        .await
        .expect("ensure derived rendition")
    else {
        panic!("expected Ready derived rendition");
    };
    assert_ne!(derived.content_ref.content_id, source.content_id);

    sqlx::query(
        "UPDATE artifact.content_refs SET gc_eligible_at_ms = NULL
         WHERE tenant_id = $1 AND content_id = $2",
    )
    .bind(tenant.into_uuid())
    .bind(source.content_id.into_uuid())
    .execute(&pool)
    .await
    .expect("keep source live");
    sqlx::query(
        "UPDATE artifact.content_refs SET gc_eligible_at_ms = 0
         WHERE tenant_id = $1 AND content_id = $2",
    )
    .bind(tenant.into_uuid())
    .bind(derived.content_ref.content_id.into_uuid())
    .execute(&pool)
    .await
    .expect("mark derived rendition gc eligible");

    let now = UtcTimestamp::from_unix_millis(10_000);
    let policy = ContentGcPolicy {
        batch_size: 32,
        referenced_recheck_interval: Duration::from_secs(60),
        failed_delete_retry_interval: Duration::from_secs(60),
    };
    let report = store
        .sweep_unreferenced_content(now, policy)
        .await
        .expect("gc sweep while source is live");
    assert_eq!(report.reclaimed, 0);
    assert_eq!(report.still_referenced, 1);
    assert!(store.read(tenant, &source).await.is_ok());
    assert!(store.read(tenant, &derived.content_ref).await.is_ok());

    sqlx::query(
        "UPDATE artifact.content_refs SET gc_eligible_at_ms = 0
         WHERE tenant_id = $1 AND content_id IN ($2, $3)",
    )
    .bind(tenant.into_uuid())
    .bind(source.content_id.into_uuid())
    .bind(derived.content_ref.content_id.into_uuid())
    .execute(&pool)
    .await
    .expect("mark both gc eligible");

    let sweep1 = store
        .sweep_unreferenced_content(now, policy)
        .await
        .expect("gc sweep 1");
    sqlx::query(
        "UPDATE artifact.content_refs SET gc_eligible_at_ms = 0
         WHERE tenant_id = $1 AND content_id = $2",
    )
    .bind(tenant.into_uuid())
    .bind(derived.content_ref.content_id.into_uuid())
    .execute(&pool)
    .await
    .expect("reset derived gc eligible");
    let sweep2 = store
        .sweep_unreferenced_content(now, policy)
        .await
        .expect("gc sweep 2");
    assert_eq!(sweep1.reclaimed + sweep2.reclaimed, 2);
    assert_eq!(
        store.read(tenant, &source).await,
        Err(ContentStoreError::NotFound)
    );
    assert_eq!(
        store.read(tenant, &derived.content_ref).await,
        Err(ContentStoreError::NotFound)
    );
    pool.close().await;
}

#[tokio::test]
async fn postgres_erasure_executor_physically_deletes_derived_rendition_blobs_and_fk_indexes_exist()
{
    use musteragent_identity::{Actor, ErasureJobId, IdempotencyKey, PrincipalId, PrincipalKind};
    use musteragent_postgres::PostgresPrivacyErasureStore;
    use musteragent_runtime_content::{BlobIdentity, BlobStoreError};
    use musteragent_runtime_contract::{DataRetentionPolicyRef, ResourceRef};
    use musteragent_runtime_privacy::{
        ErasureDataClass, ErasureExecutor, ErasureJobStatus, ErasureJobStore as _,
        ErasurePlanSnapshot, ErasurePlanVersion, ErasureRequest, ErasureTransition,
        ErasureTransitionSequence,
    };

    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");

    let index_defs: Vec<String> = sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes
         WHERE schemaname = 'artifact' AND tablename = 'model_image_renditions'",
    )
    .fetch_all(&pool)
    .await
    .expect("list indexes");
    assert!(
        index_defs
            .iter()
            .any(|def| def.contains("(source_content_id)")),
        "missing leading source_content_id FK index: {index_defs:?}"
    );
    assert!(
        index_defs
            .iter()
            .any(|def| def.contains("(rendition_content_id")),
        "missing leading rendition_content_id FK index: {index_defs:?}"
    );

    let blobs: Arc<dyn musteragent_runtime_content::BlobStore> =
        Arc::new(ObjectStoreBlobStore::in_memory());
    let store = PostgresContentStore::new(pool.clone(), Arc::clone(&blobs), reference_keys());
    let renditions =
        PostgresModelImageRenditions::with_default_encoder(pool.clone(), store.clone());
    let tenant = TenantId::generate();
    let source = store
        .put(PutContent {
            tenant_id: tenant,
            media_type: MediaType::new("image/png").expect("media"),
            bytes: minimal_png_with_text_metadata(),
        })
        .await
        .expect("put source");
    let ModelImageRenditionEntry::Ready(derived) = renditions
        .ensure(tenant, &source, ModelImageRenditionProfile::ModelImageV1)
        .await
        .expect("ensure derived")
    else {
        panic!("expected Ready derived rendition");
    };
    assert_ne!(derived.content_ref.content_id, source.content_id);

    let derived_identity = BlobIdentity {
        tenant_id: tenant,
        content_id: derived.content_ref.content_id,
    };
    let derived_locator = blobs
        .derive_locator(derived_identity)
        .expect("derive locator");
    assert!(
        blobs.read(derived_identity, &derived_locator).await.is_ok(),
        "derived rendition blob must exist in object store before erasure"
    );

    let privacy = PostgresPrivacyErasureStore::new(pool.clone());
    let now_ms: i64 =
        sqlx::query_scalar("SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint")
            .fetch_one(&pool)
            .await
            .expect("db clock");
    let request = ErasureRequest {
        schema_version: DottedKey::new("musteragent.privacy.erasure.v1").expect("schema"),
        erasure_job_id: ErasureJobId::generate(),
        tenant_id: tenant,
        requested_by: Actor {
            tenant_id: tenant,
            principal_id: PrincipalId::generate(),
            principal_kind: PrincipalKind::User,
        },
        root_resource_refs: vec![ResourceRef::Content(source.clone())],
        retention_policy_ref: DataRetentionPolicyRef::new("privacy.standard@1").expect("policy"),
        idempotency_key: IdempotencyKey::new("pg-erase:img-source").expect("idem"),
        requested_at: UtcTimestamp::from_unix_millis(now_ms - 10_000),
        complete_by: UtcTimestamp::from_unix_millis(now_ms + 600_000),
    };
    privacy.create(request.clone()).await.expect("create job");
    let plan = ErasurePlanSnapshot::new(
        request.schema_version.clone(),
        request.erasure_job_id,
        ErasurePlanVersion::new(1).expect("v1"),
        request.root_resource_refs.clone(),
        vec![ErasureDataClass::ContentCiphertext],
        Vec::new(),
        request.fingerprint().expect("fp"),
        UtcTimestamp::from_unix_millis(now_ms - 9_000),
    )
    .expect("plan");
    privacy
        .append_plan(tenant, plan.clone())
        .await
        .expect("append plan");
    for (seq, status, at) in [
        (2, ErasureJobStatus::Planned, now_ms - 8_000),
        (3, ErasureJobStatus::Fenced, now_ms - 7_000),
    ] {
        privacy
            .append_transition(
                tenant,
                request.erasure_job_id,
                ErasureTransition {
                    sequence: ErasureTransitionSequence::new(seq).expect("seq"),
                    status,
                    occurred_at: UtcTimestamp::from_unix_millis(at),
                },
            )
            .await
            .expect("transition");
    }

    let resolved_roots = privacy
        .resolve_execution_roots(tenant, plan)
        .await
        .expect("resolve execution roots");
    assert!(
        resolved_roots.contains(&ResourceRef::Content(derived.content_ref.clone())),
        "resolve_execution_roots must include distinct derived renditions"
    );

    let executor = ErasureExecutor::new(&privacy, &store);
    let receipt = executor
        .execute(
            tenant,
            request.erasure_job_id,
            UtcTimestamp::from_unix_millis(now_ms),
        )
        .await
        .expect("execute erasure");
    assert_eq!(receipt.job.status(), Some(ErasureJobStatus::Completed));

    assert!(
        matches!(
            blobs.read(derived_identity, &derived_locator).await,
            Err(BlobStoreError::NotFound)
        ),
        "derived rendition blob must be physically deleted from object store"
    );
    let (state, has_protected): (i16, bool) = sqlx::query_as(
        "SELECT state, storage_ref_protected IS NOT NULL
         FROM artifact.content_refs
         WHERE tenant_id = $1 AND content_id = $2",
    )
    .bind(tenant.into_uuid())
    .bind(derived.content_ref.content_id.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("fetch derived content_ref");
    assert_eq!(state, 3, "derived rendition must be tombstoned");
    assert!(!has_protected, "derived rendition locator must be cleared");
    pool.close().await;
}

#[tokio::test]
async fn postgres_ensure_interleaved_with_delete_leaves_no_ready_rendition_or_blob() {
    use musteragent_runtime_content::{
        ApplicationFuture, LoadSourceBytes, ModelImageEncodePriority, ModelImageEncoded,
        ModelImageEncoder, ModelImageRenditionError,
    };

    struct PausedEncoder {
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    impl ModelImageEncoder for PausedEncoder {
        fn encode<'a>(
            &'a self,
            _profile: ModelImageRenditionProfile,
            _source: &'a ContentRef,
            _priority: ModelImageEncodePriority,
            load_bytes: LoadSourceBytes<'a>,
        ) -> ApplicationFuture<'a, Result<ModelImageEncoded, ModelImageRenditionError>> {
            let started = Arc::clone(&self.started);
            let release = Arc::clone(&self.release);
            Box::pin(async move {
                let bytes = load_bytes().await?;
                started.notify_one();
                release.notified().await;
                let mut out = b"pg-raced-rend:".to_vec();
                out.extend_from_slice(&bytes);
                Ok(ModelImageEncoded::Encoded {
                    media_type: MediaType::new("image/jpeg").expect("media"),
                    bytes: out,
                    width: 64,
                    height: 64,
                })
            })
        }
    }

    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");
    let blobs = Arc::new(ObjectStoreBlobStore::in_memory());
    let store = PostgresContentStore::new(pool.clone(), blobs, reference_keys());
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let renditions = PostgresModelImageRenditions::new(
        pool.clone(),
        store.clone(),
        Arc::new(PausedEncoder {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
        }),
    );
    let tenant = TenantId::generate();
    let source = store
        .put(PutContent {
            tenant_id: tenant,
            media_type: MediaType::new("image/png").expect("media"),
            bytes: minimal_png_with_text_metadata(),
        })
        .await
        .expect("put source");

    let ensure_task = {
        let renditions = renditions.clone();
        let source = source.clone();
        tokio::spawn(async move {
            renditions
                .ensure(tenant, &source, ModelImageRenditionProfile::ModelImageV1)
                .await
        })
    };

    started.notified().await;
    store
        .delete(tenant, &source)
        .await
        .expect("delete source mid-encode");
    release.notify_one();

    let result = ensure_task.await.expect("join ensure");
    assert_eq!(result, Err(ModelImageRenditionError::NotFound));

    let ready_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM artifact.content_refs WHERE tenant_id = $1 AND state = 2",
    )
    .bind(tenant.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("count ready content_refs");
    assert_eq!(
        ready_rows, 0,
        "no READY rendition may survive a raced delete"
    );

    let non_cleared_locators: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM artifact.content_refs
         WHERE tenant_id = $1 AND (storage_ref IS NOT NULL OR storage_ref_protected IS NOT NULL)",
    )
    .bind(tenant.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("count uncleared locators");
    assert_eq!(
        non_cleared_locators, 0,
        "just-stored rendition bytes must be deleted and locator cleared"
    );

    let rendition_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM artifact.model_image_renditions
         WHERE tenant_id = $1 AND source_content_id = $2",
    )
    .bind(tenant.into_uuid())
    .bind(source.content_id.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("count rendition rows");
    assert_eq!(rendition_rows, 0);
    pool.close().await;
}

#[tokio::test]
async fn postgres_corrupt_derived_rendition_is_quarantined_and_rederived_while_corrupt_source_fails_closed()
 {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");
    let blobs = Arc::new(ObjectStoreBlobStore::in_memory());
    let store = PostgresContentStore::new(pool.clone(), blobs, reference_keys());
    let renditions =
        PostgresModelImageRenditions::with_default_encoder(pool.clone(), store.clone());
    let tenant = TenantId::generate();

    let source = store
        .put(PutContent {
            tenant_id: tenant,
            media_type: MediaType::new("image/png").expect("media"),
            bytes: minimal_png_with_text_metadata(),
        })
        .await
        .expect("put source");

    let ModelImageRenditionEntry::Ready(r1) = renditions
        .ensure(tenant, &source, ModelImageRenditionProfile::ModelImageV1)
        .await
        .expect("ensure initial rendition R1")
    else {
        panic!("expected Ready rendition R1");
    };
    assert_ne!(r1.content_ref.content_id, source.content_id);

    sqlx::query(
        "UPDATE artifact.content_refs SET state = 3 WHERE tenant_id = $1 AND content_id = $2",
    )
    .bind(tenant.into_uuid())
    .bind(r1.content_ref.content_id.into_uuid())
    .execute(&pool)
    .await
    .expect("tombstone R1");

    let batch = renditions
        .lookup_batch(
            tenant,
            &[source.content_id],
            ModelImageRenditionProfile::ModelImageV1,
        )
        .await
        .expect("corrupt derived rendition lookup_batch must not fail");
    assert!(batch.is_empty());

    let (q_status, q_rend_id, q_old_id, q_reason, q_at): (
        i16,
        Option<uuid::Uuid>,
        Option<uuid::Uuid>,
        Option<String>,
        Option<i64>,
    ) = sqlx::query_as(
        "SELECT status, rendition_content_id, quarantined_rendition_content_id,
                quarantine_reason, quarantined_at_ms
         FROM artifact.model_image_renditions
         WHERE tenant_id = $1 AND source_content_id = $2",
    )
    .bind(tenant.into_uuid())
    .bind(source.content_id.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("read quarantined audit row");
    assert_eq!(q_status, 3);
    assert!(q_rend_id.is_none());
    assert_eq!(q_old_id, Some(r1.content_ref.content_id.into_uuid()));
    assert_eq!(q_reason.as_deref(), Some("missing_rendition_content"));
    assert!(q_at.is_some());

    let ModelImageRenditionEntry::Ready(r2) = renditions
        .ensure(tenant, &source, ModelImageRenditionProfile::ModelImageV1)
        .await
        .expect("re-derive R2")
    else {
        panic!("expected Ready rendition R2");
    };
    assert_ne!(r2.content_ref.content_id, r1.content_ref.content_id);
    assert!(store.read(tenant, &r2.content_ref).await.is_ok());

    let mut bad_hash = r2.content_ref.sha256.into_bytes().to_vec();
    bad_hash[0] ^= 0xff;
    sqlx::query(
        "UPDATE artifact.content_refs SET content_hash = $3
         WHERE tenant_id = $1 AND content_id = $2",
    )
    .bind(tenant.into_uuid())
    .bind(r2.content_ref.content_id.into_uuid())
    .bind(&bad_hash)
    .execute(&pool)
    .await
    .expect("corrupt R2 hash");

    let ModelImageRenditionEntry::Ready(r3) = renditions
        .ensure(tenant, &source, ModelImageRenditionProfile::ModelImageV1)
        .await
        .expect("quarantine corrupt R2 and re-derive R3")
    else {
        panic!("expected Ready rendition R3");
    };
    assert_ne!(r3.content_ref.content_id, r2.content_ref.content_id);
    assert!(store.read(tenant, &r3.content_ref).await.is_ok());

    let quarantined_reasons: Vec<String> = sqlx::query_scalar(
        "SELECT quarantine_reason
         FROM artifact.model_image_renditions
         WHERE tenant_id = $1 AND source_content_id = $2 AND status = 3
         ORDER BY quarantine_reason ASC",
    )
    .bind(tenant.into_uuid())
    .bind(source.content_id.into_uuid())
    .fetch_all(&pool)
    .await
    .expect("list quarantined rows");
    assert_eq!(
        quarantined_reasons,
        vec![
            "hash_mismatch".to_string(),
            "missing_rendition_content".to_string()
        ]
    );

    assert_eq!(
        renditions
            .lookup(
                tenant,
                source.content_id,
                ModelImageRenditionProfile::ModelImageV1
            )
            .await
            .expect("lookup active R3"),
        Some(ModelImageRenditionEntry::Ready(r3))
    );

    let mut bad_source_png = minimal_clean_png_1x1();
    let iend_offset = bad_source_png.len() - 12;
    let iend = bad_source_png.split_off(iend_offset);
    write_png_chunk(&mut bad_source_png, b"tEXt", b"Comment\0source-to-corrupt");
    bad_source_png.extend_from_slice(&iend);
    let bad_source = store
        .put(PutContent {
            tenant_id: tenant,
            media_type: MediaType::new("image/png").expect("media"),
            bytes: bad_source_png,
        })
        .await
        .expect("put bad_source");
    assert_ne!(bad_source.content_id, source.content_id);
    let mut bad_source_hash = bad_source.sha256.into_bytes().to_vec();
    bad_source_hash[0] ^= 0xff;
    sqlx::query(
        "UPDATE artifact.content_refs SET content_hash = $3
         WHERE tenant_id = $1 AND content_id = $2",
    )
    .bind(tenant.into_uuid())
    .bind(bad_source.content_id.into_uuid())
    .bind(&bad_source_hash)
    .execute(&pool)
    .await
    .expect("corrupt bad_source hash");

    assert_eq!(
        renditions
            .ensure(
                tenant,
                &bad_source,
                ModelImageRenditionProfile::ModelImageV1
            )
            .await,
        Err(ModelImageRenditionError::SourceCorrupt),
        "source content verification failure must fail closed"
    );

    pool.close().await;
}
