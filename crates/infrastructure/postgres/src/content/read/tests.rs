use std::collections::HashMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

use musteragent_content_ref::{ContentRef, MediaType, Sha256};
use musteragent_identity::{DottedKey, TenantId};
use musteragent_runtime_content::{
    ApplicationFuture, BlobIdentity, BlobPutDisposition, BlobStore, BlobStoreError, ContentStore,
    ContentStoreError, PutBlob, PutBlobReceipt, PutContent, StorageLocator,
};
use musteragent_storage_protection::OpaqueRefKeyring;
use musteragent_testkit::{IsolatedPostgres, PostgresRoundTripMeter};
use sqlx::PgPool;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::{ObservedObjectTier, PostgresContentStore, migrate};

struct Blobs {
    bodies: Mutex<HashMap<BlobIdentity, Vec<u8>>>,
    reads: AtomicUsize,
    pause: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
}
impl Default for Blobs {
    fn default() -> Self {
        Self {
            bodies: Mutex::default(),
            reads: AtomicUsize::new(0),
            pause: AtomicBool::new(false),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
}
impl BlobStore for Blobs {
    fn put_stream<'a>(
        &'a self,
        _identity: musteragent_runtime_content::BlobIdentity,
        _length: u64,
        _hash: musteragent_content_ref::Sha256,
        _source: &'a mut dyn musteragent_runtime_content::ContentSource,
    ) -> musteragent_runtime_content::ApplicationFuture<
        'a,
        Result<
            musteragent_runtime_content::PutBlobReceipt,
            musteragent_runtime_content::ContentStoreError,
        >,
    > {
        panic!("cache fixture does not exercise streaming writes")
    }
    fn copy_to<'a>(
        &'a self,
        _identity: musteragent_runtime_content::BlobIdentity,
        _locator: &'a musteragent_runtime_content::StorageLocator,
        _length: u64,
        _hash: musteragent_content_ref::Sha256,
        _sink: &'a mut dyn musteragent_runtime_content::ContentSink,
    ) -> musteragent_runtime_content::ApplicationFuture<
        'a,
        Result<(), musteragent_runtime_content::ContentStoreError>,
    > {
        panic!("cache fixture does not exercise streaming reads")
    }

    fn put(
        &self,
        request: PutBlob,
    ) -> ApplicationFuture<'_, Result<PutBlobReceipt, BlobStoreError>> {
        Box::pin(async move {
            let locator = self.derive_locator(request.identity)?;
            let mut bodies = self.bodies.lock().expect("read put fixture");
            let disposition = if let Some(previous) = bodies.get(&request.identity) {
                if *previous != request.bytes {
                    return Err(BlobStoreError::IdentityConflict);
                }
                BlobPutDisposition::AlreadyPresent
            } else {
                bodies.insert(request.identity, request.bytes);
                BlobPutDisposition::Created
            };
            Ok(PutBlobReceipt {
                locator,
                disposition,
            })
        })
    }
    fn read<'a>(
        &'a self,
        identity: BlobIdentity,
        locator: &'a StorageLocator,
    ) -> ApplicationFuture<'a, Result<Vec<u8>, BlobStoreError>> {
        Box::pin(async move {
            self.validate_locator(identity, locator)?;
            self.reads.fetch_add(1, Ordering::SeqCst);
            let bytes = self
                .bodies
                .lock()
                .expect("read read fixture")
                .get(&identity)
                .cloned()
                .ok_or(BlobStoreError::Unavailable)?;
            if self.pause.load(Ordering::SeqCst) {
                self.entered.add_permits(1);
                self.release
                    .acquire()
                    .await
                    .expect("read read fixture")
                    .forget();
            }
            Ok(bytes)
        })
    }
    fn delete<'a>(
        &'a self,
        identity: BlobIdentity,
        locator: &'a StorageLocator,
    ) -> ApplicationFuture<'a, Result<(), BlobStoreError>> {
        Box::pin(async move {
            self.validate_locator(identity, locator)?;
            self.bodies
                .lock()
                .expect("read delete fixture")
                .remove(&identity);
            Ok(())
        })
    }
    fn derive_locator(&self, identity: BlobIdentity) -> Result<StorageLocator, BlobStoreError> {
        StorageLocator::new(format!("{}/{}", identity.tenant_id, identity.content_id))
    }
}
struct Fixture {
    _postgres: IsolatedPostgres,
    pool: PgPool,
    store: PostgresContentStore,
    blobs: Arc<Blobs>,
    tenant: TenantId,
}
impl Fixture {
    async fn new() -> Self {
        let postgres = IsolatedPostgres::start_with_pgvector()
            .await
            .expect("read new fixture");
        let pool = postgres.pool().await.expect("read new fixture");
        migrate(&pool).await.expect("read new fixture");
        let key_id = DottedKey::new("test.lossless.content").expect("read new fixture");
        let keys = Arc::new(
            OpaqueRefKeyring::new(key_id.clone(), [(key_id, [31; 32])]).expect("read new fixture"),
        );
        let blobs = Arc::new(Blobs::default());
        let tiered = Arc::new(ObservedObjectTier::new(blobs.clone()));
        Self {
            store: PostgresContentStore::new(pool.clone(), tiered, keys),
            pool,
            blobs,
            tenant: TenantId::generate(),
            _postgres: postgres,
        }
    }
    async fn put(&self, bytes: Vec<u8>) -> ContentRef {
        self.store
            .put(PutContent {
                tenant_id: self.tenant,
                media_type: MediaType::new("application/octet-stream").expect("read put fixture"),
                bytes,
            })
            .await
            .expect("read put fixture")
    }
    async fn tombstone(&self, reference: &ContentRef) {
        sqlx::query("UPDATE artifact.content_refs SET state=3 WHERE content_id=$1")
            .bind(reference.content_id.into_uuid())
            .execute(&self.pool)
            .await
            .expect("tombstone fixture");
    }
}

#[tokio::test]
async fn hot_batch_preserves_144_items_duplicates_and_fresh_full_reference_authorization() {
    let f = Fixture::new().await;
    let mut refs = Vec::new();
    let mut expected = Vec::new();
    for n in 0_u32..144 {
        let bytes = n.to_le_bytes().repeat(if n == 2 { 80_000 } else { 1024 });
        refs.push(f.put(bytes.clone()).await);
        expected.push(bytes);
    }
    refs.reverse();
    expected.reverse();
    refs.push(refs[1].clone());
    expected.push(expected[1].clone());
    assert_eq!(
        f.store
            .read_batch(f.tenant, &refs)
            .await
            .expect("first batch"),
        expected
    );
    let reads = f.blobs.reads.load(Ordering::SeqCst);
    assert_eq!(reads, 1);
    let stats = f.store.cache_stats().expect("stats");
    assert_eq!(stats.entries, 144);
    // Inline puts left their bytes in the cache: only the object-tier item
    // was read.
    assert_eq!(stats.hits, 143);
    // A new publication changes no row an earlier read authorized.
    f.put(b"new publication does not invalidate history".to_vec())
        .await;
    assert_eq!(
        f.store
            .read_batch(f.tenant, &refs)
            .await
            .expect("second batch"),
        expected
    );
    assert_eq!(f.blobs.reads.load(Ordering::SeqCst), reads);
    assert_eq!(f.store.cache_stats().expect("stats").hits, stats.hits + 144);
    assert_eq!(
        f.store.read(TenantId::generate(), &refs[0]).await,
        Err(ContentStoreError::Unauthorized)
    );
    let mut forged = refs[0].clone();
    forged.byte_length += 1;
    assert_eq!(
        f.store.read(f.tenant, &forged).await,
        Err(ContentStoreError::Invariant)
    );
}

#[tokio::test]
async fn public_release_batches_preserve_storage_scope_and_fresh_revocation() {
    let f = Fixture::new().await;
    let public_inline_bytes = b"public inline release".to_vec();
    let public_external_bytes = vec![29; 300_000];
    let mut public = Vec::new();
    for bytes in [&public_inline_bytes, &public_external_bytes] {
        public.push(
            f.store
                .put_runtime_release(PutContent {
                    tenant_id: f.tenant,
                    media_type: MediaType::new("application/octet-stream").expect("media type"),
                    bytes: bytes.clone(),
                })
                .await
                .expect("public release"),
        );
    }
    let private_bytes = b"private material".to_vec();
    let private = f.put(private_bytes.clone()).await;
    let refs = vec![
        public[1].clone(),
        private.clone(),
        public[0].clone(),
        public[1].clone(),
    ];
    let expected = vec![
        public_external_bytes.clone(),
        private_bytes,
        public_inline_bytes.clone(),
        public_external_bytes.clone(),
    ];
    for _ in 0..2 {
        assert_eq!(
            f.store
                .read_batch(f.tenant, &refs)
                .await
                .expect("mixed batch"),
            expected
        );
    }
    assert_eq!(f.blobs.reads.load(Ordering::SeqCst), 1);
    assert_eq!(f.store.cache_stats().expect("cache stats").entries, 3);
    let another = TenantId::generate();
    assert_eq!(
        f.store
            .read_batch(another, &public)
            .await
            .expect("public batch"),
        vec![public_inline_bytes, public_external_bytes]
    );
    assert_eq!(
        f.store.read_batch(another, &refs).await,
        Err(ContentStoreError::Unauthorized)
    );
    let mut forged = public[0].clone();
    forged.byte_length += 1;
    assert_eq!(
        f.store.read(another, &forged).await,
        Err(ContentStoreError::Invariant)
    );

    // Without any notification, a changed inline row has a new version: the
    // cached public body is not served and the stored one fails verification.
    sqlx::query("UPDATE artifact.inline_content_blobs SET content_bytes=$1 WHERE content_id=$2")
        .bind(vec![0_u8; public[0].byte_length as usize])
        .bind(public[0].content_id.into_uuid())
        .execute(&f.pool)
        .await
        .expect("alter public body");
    assert!(f.store.read(f.tenant, &public[0]).await.is_err());
    f.tombstone(&public[1]).await;
    assert_eq!(
        f.store.read(another, &public[1]).await,
        Err(ContentStoreError::NotFound)
    );
}

#[tokio::test]
async fn a_read_takes_no_lock_a_deletion_could_hold() {
    let f = Fixture::new().await;
    let reference = f.put(b"bounded cache publication".to_vec()).await;
    // A deletion in progress holds the reference row until it commits.
    let mut blocker = f.pool.begin().await.expect("deletion transaction");
    sqlx::query("SELECT 1 FROM artifact.content_refs WHERE content_id=$1 FOR UPDATE")
        .bind(reference.content_id.into_uuid())
        .fetch_one(&mut *blocker)
        .await
        .expect("hold the reference row");

    let result = tokio::time::timeout(Duration::from_secs(2), f.store.read(f.tenant, &reference))
        .await
        .expect("a read takes no lock a deletion could hold");
    assert_eq!(result.expect("read"), b"bounded cache publication");
    assert_eq!(f.store.cache_stats().expect("cache stats").entries, 1);
    blocker.rollback().await.expect("release the row");
}

#[tokio::test]
async fn deletion_is_authoritative_even_when_no_notification_was_consumed() {
    let f = Fixture::new().await;
    let reference = f.put(b"original".to_vec()).await;
    f.store
        .read(f.tenant, &reference)
        .await
        .expect("cached read");
    let cached = f.store.cache_stats().expect("stats");
    assert_eq!(cached.entries, 1);
    // No listener runs: the cached entry stays in memory, never served.
    f.tombstone(&reference).await;
    assert_eq!(
        f.store.read(f.tenant, &reference).await,
        Err(ContentStoreError::NotFound)
    );
    let stats = f.store.cache_stats().expect("stats");
    assert_eq!(stats.invalidations, 0);
    assert_eq!(
        stats.hits, cached.hits,
        "the metadata refused the read before any lookup"
    );
}

#[tokio::test]
async fn an_external_read_concurrent_with_a_deletion_leaves_nothing_a_later_read_is_served() {
    let f = Fixture::new().await;
    let reference = f.put(vec![7; 300_000]).await;
    f.blobs.pause.store(true, Ordering::SeqCst);
    let store = f.store.clone();
    let tenant = f.tenant;
    let delayed = reference.clone();
    let reader = tokio::spawn(async move { store.read(tenant, &delayed).await });
    tokio::time::timeout(Duration::from_secs(2), f.blobs.entered.acquire())
        .await
        .expect("external read entered")
        .expect("read signal")
        .forget();
    f.tombstone(&reference).await;
    f.blobs.release.add_permits(1);
    // The read was authorized before the deletion committed and is ordered
    // before it, as any read that started first.
    assert_eq!(reader.await.expect("reader task"), Ok(vec![7; 300_000]));
    f.blobs.pause.store(false, Ordering::SeqCst);
    let reads = f.blobs.reads.load(Ordering::SeqCst);
    assert_eq!(
        f.store.read(f.tenant, &reference).await,
        Err(ContentStoreError::NotFound)
    );
    assert_eq!(f.blobs.reads.load(Ordering::SeqCst), reads);
}

#[tokio::test]
async fn unrelated_tenant_deletions_do_not_restart_or_fail_an_authorized_external_read() {
    let f = Fixture::new().await;
    let bytes = vec![9; 300_000];
    let reference = f.put(bytes.clone()).await;
    let other_tenant = TenantId::generate();
    let unrelated = f
        .store
        .put(PutContent {
            tenant_id: other_tenant,
            media_type: MediaType::new("application/octet-stream").expect("media type"),
            bytes: b"another tenant's disposable content".to_vec(),
        })
        .await
        .expect("unrelated content");
    f.blobs.pause.store(true, Ordering::SeqCst);
    let store = f.store.clone();
    let tenant = f.tenant;
    let reader = tokio::spawn(async move { store.read(tenant, &reference).await });
    tokio::time::timeout(Duration::from_secs(2), f.blobs.entered.acquire())
        .await
        .expect("external read entered")
        .expect("read signal")
        .forget();
    f.store
        .delete(other_tenant, &unrelated)
        .await
        .expect("unrelated deletion");
    f.blobs.release.add_permits(1);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .expect("unrelated deletion must not restart object I/O")
            .expect("reader task"),
        Ok(bytes),
    );
    assert_eq!(f.blobs.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_changed_inline_body_is_verified_again_although_its_old_bytes_are_cached() {
    let f = Fixture::new().await;
    let inline = f.put(b"original".to_vec()).await;
    f.store
        .read(f.tenant, &inline)
        .await
        .expect("warm inline bytes");
    let warm = f.store.cache_stats().expect("stats").hits;
    // Leave declared hash/length intact: metadata identity alone cannot detect
    // this change. The inline row's new version forces a fresh body read.
    sqlx::query("UPDATE artifact.inline_content_blobs SET content_bytes=$2 WHERE content_id=$1")
        .bind(inline.content_id.into_uuid())
        .bind(b"tampered".as_slice())
        .execute(&f.pool)
        .await
        .expect("tamper inline body");
    assert_eq!(
        f.store.read(f.tenant, &inline).await,
        Err(ContentStoreError::HashMismatch),
    );
    assert_eq!(f.store.cache_stats().expect("cache stats").hits, warm);
}

#[tokio::test]
async fn a_rolled_back_deletion_keeps_serving_cached_bytes() {
    let f = Fixture::new().await;
    let reference = f.put(b"original".to_vec()).await;
    f.store
        .read(f.tenant, &reference)
        .await
        .expect("cached read");
    let warm = f.store.cache_stats().expect("stats").hits;
    let mut tx = f.pool.begin().await.expect("deletion transaction");
    sqlx::query("UPDATE artifact.content_refs SET state=3 WHERE content_id=$1")
        .bind(reference.content_id.into_uuid())
        .execute(&mut *tx)
        .await
        .expect("tombstone");
    tx.rollback().await.expect("roll back");
    assert_eq!(
        f.store
            .read(f.tenant, &reference)
            .await
            .expect("cached read"),
        b"original"
    );
    assert_eq!(f.store.cache_stats().expect("stats").hits, warm + 1);
}

/// Tenant A's deletions (GC deletes rows, erasure tombstones them) free only
/// tenant A's entries in every process; tenant B's entries, tenant B's reads
/// in flight and public release material stay.
#[tokio::test]
async fn a_tenants_deletions_free_only_that_tenants_entries_in_every_process() {
    let f = Fixture::new().await;
    let other = TenantId::generate();
    let put_for = |tenant: TenantId, bytes: &'static [u8]| {
        let store = f.store.clone();
        async move {
            store
                .put(PutContent {
                    tenant_id: tenant,
                    media_type: MediaType::new("text/plain").expect("media type"),
                    bytes: bytes.to_vec(),
                })
                .await
                .expect("put")
        }
    };
    let erased_by_gc = put_for(f.tenant, b"tenant A, collected").await;
    let erased_by_erasure = put_for(f.tenant, b"tenant A, erased").await;
    let kept = put_for(other, b"tenant B").await;
    // A second process sharing the database.
    let peer = PostgresContentStore::new(
        f.pool.clone(),
        Arc::new(ObservedObjectTier::new(f.blobs.clone())),
        Arc::new(
            OpaqueRefKeyring::new(
                DottedKey::new("test.lossless.content").expect("key id"),
                [(
                    DottedKey::new("test.lossless.content").expect("key id"),
                    [31; 32],
                )],
            )
            .expect("keys"),
        ),
    );
    let mut watches = Vec::new();
    let cancellation = CancellationToken::new();
    for store in [&f.store, &peer] {
        let watch = store.connect_cache_watch().await.expect("erasure listener");
        watches.push(tokio::spawn(watch.run(cancellation.clone())));
        store
            .read_batch(f.tenant, &[erased_by_gc.clone(), erased_by_erasure.clone()])
            .await
            .expect("tenant A reads");
        store.read(other, &kept).await.expect("tenant B read");
        let cache = store.material_cache().expect("cache");
        cache
            .publish_public_release_material(
                "test.catalogue.v1",
                Sha256::digest(b"page"),
                PublicPage(vec![1; 64]),
            )
            .expect("public material");
        assert_eq!(store.cache_stats().expect("stats").entries, 4);
    }
    let in_flight = peer
        .material_cache()
        .expect("cache")
        .begin_read(other)
        .expect("tenant B read in flight");

    // GC deletes rows; erasure tombstones them.
    sqlx::query("DELETE FROM artifact.content_refs WHERE content_id=$1")
        .bind(erased_by_gc.content_id.into_uuid())
        .execute(&f.pool)
        .await
        .expect("collect");
    f.tombstone(&erased_by_erasure).await;
    for store in [&f.store, &peer] {
        tokio::time::timeout(Duration::from_secs(3), async {
            while store.cache_stats().expect("stats").entries != 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("tenant A's entries freed");
        assert_eq!(
            store.read(other, &kept).await.expect("tenant B"),
            b"tenant B"
        );
        assert!(
            store
                .material_cache()
                .expect("cache")
                .public_release_material::<PublicPage>(
                    "test.catalogue.v1",
                    Sha256::digest(b"page"),
                )
                .expect("public lookup")
                .is_some()
        );
    }
    assert!(
        peer.material_cache()
            .expect("cache")
            .publish_material_after_authorization(
                &in_flight,
                "test.derived.v1",
                Sha256::digest(b"derived"),
                PublicPage(vec![2; 8]),
            )
            .is_ok(),
        "tenant A's erasure does not fence tenant B"
    );
    cancellation.cancel();
    for watch in watches {
        watch.await.expect("watch task").expect("watch result");
    }
}

struct PublicPage(Vec<u8>);
impl musteragent_runtime_content::RetainedContentMaterial for PublicPage {
    fn retained_bytes(&self) -> usize {
        self.0.len()
    }
}

#[tokio::test]
async fn the_store_hands_out_one_retaining_cache_from_composition_on() {
    let f = Fixture::new().await;
    // Consumers take their handle at composition, before any listener exists.
    let handle = f.store.material_cache().expect("cache handle");
    assert!(Arc::ptr_eq(
        &handle,
        &f.store.material_cache().expect("the same cache")
    ));
    let digest = Sha256::digest(b"catalogue page");
    handle
        .publish_public_release_material("composition.v1", digest, PublicPage(vec![1; 128]))
        .expect("publication");
    assert!(
        handle
            .public_release_material::<PublicPage>("composition.v1", digest)
            .expect("lookup")
            .is_some()
    );
    let body = b"read before any listener".to_vec();
    let reference = f.put(body.clone()).await;
    assert_eq!(f.store.read(f.tenant, &reference).await, Ok(body.clone()));
    assert_eq!(f.store.read(f.tenant, &reference).await, Ok(body));
    // The put left its bytes in the cache: both reads hit, as did the
    // public lookup.
    let stats = f.store.cache_stats().expect("stats");
    assert_eq!((stats.entries, stats.hits), (2, 3));
}

#[tokio::test]
async fn a_cached_read_costs_its_metadata_statement_and_a_miss_one_body_statement_more() {
    let f = Fixture::new().await;
    let meter = PostgresRoundTripMeter::start(f._postgres.connection_url())
        .await
        .expect("round-trip meter");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(meter.connection_url())
        .await
        .expect("metered pool");
    let key_id = DottedKey::new("test.lossless.content").expect("key id");
    let keys = Arc::new(OpaqueRefKeyring::new(key_id.clone(), [(key_id, [31; 32])]).expect("keys"));
    let tiered = Arc::new(ObservedObjectTier::new(f.blobs.clone()));
    let store = PostgresContentStore::new(pool.clone(), tiered, keys);
    // Warm the connection and its prepared statements first.
    let warm = f.put(b"warm".to_vec()).await;
    store.read(f.tenant, &warm).await.expect("warm read");
    // Pool liveness pings are the pool's policy, not this read's protocol.
    let statements = || meter.round_trips() - meter.liveness_checks();
    let reference = f.put(b"inline history".to_vec()).await;
    let before = statements();
    assert_eq!(
        store.read(f.tenant, &reference).await.expect("miss"),
        b"inline history"
    );
    assert_eq!(statements() - before, 2, "metadata and body");
    let before = statements();
    assert_eq!(
        store.read(f.tenant, &reference).await.expect("hit"),
        b"inline history"
    );
    assert_eq!(statements() - before, 1, "metadata only");
    // Another reference's deletion changes nothing this read authorized.
    let other = f.put(b"disposable".to_vec()).await;
    f.store
        .delete(f.tenant, &other)
        .await
        .expect("unrelated deletion");
    let before = statements();
    assert_eq!(
        store
            .read(f.tenant, &reference)
            .await
            .expect("after deletion"),
        b"inline history"
    );
    assert_eq!(statements() - before, 1);
    f.tombstone(&reference).await;
    assert_eq!(
        store.read(f.tenant, &reference).await,
        Err(ContentStoreError::NotFound)
    );
}

#[tokio::test]
async fn listener_reconnect_gap_clears_cached_bytes_without_waiting_for_another_notification() {
    let f = Fixture::new().await;
    let reference = f
        .put(b"history at risk of missed deletion notification".to_vec())
        .await;
    let mut watch = f
        .store
        .connect_cache_watch()
        .await
        .expect("connect cache watch");
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut watch.listener)
        .await
        .expect("read backend pid");
    f.store
        .read(f.tenant, &reference)
        .await
        .expect("warm cached read");
    let before = f.store.cache_stats().expect("cache stats").invalidations;
    sqlx::query("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .execute(&f.pool)
        .await
        .expect("terminate listener backend");
    // The listener was not polled at termination. Start its supervisor only
    // now to deterministically exercise the reconnect gap with retained data.
    let cancellation = CancellationToken::new();
    let task = tokio::spawn(watch.run(cancellation.clone()));
    tokio::time::timeout(Duration::from_secs(3), async {
        while f.store.cache_stats().expect("cache stats").invalidations == before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("reconnect gap invalidated cache");
    assert_eq!(f.store.cache_stats().expect("cache stats").entries, 0);
    cancellation.cancel();
    task.await.expect("watch task").expect("watch result");
}

/// Readers accept model-visible Tool results up to the request's inline limit;
/// the table refuses anything larger.
#[tokio::test]
async fn inline_rows_up_to_the_model_visible_limit_are_readable_and_larger_ones_refused() {
    let f = Fixture::new().await;
    let bytes = vec![11_u8; 600_000];
    // Above the ordinary write boundary: written to the object tier.
    let reference = f.put(bytes.clone()).await;
    let identity = BlobIdentity {
        tenant_id: f.tenant,
        content_id: reference.content_id,
    };
    let insert = |content_id: uuid::Uuid, body: Vec<u8>| {
        let pool = f.pool.clone();
        let tenant = f.tenant;
        async move {
            sqlx::query(
                "INSERT INTO artifact.inline_content_blobs
                 (tenant_id, content_id, byte_length, content_hash, content_bytes)
                 VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(tenant.into_uuid())
            .bind(content_id)
            .bind(i64::try_from(body.len()).expect("length"))
            .bind(Sha256::digest(&body).into_bytes().to_vec())
            .bind(body)
            .execute(&pool)
            .await
        }
    };
    insert(reference.content_id.into_uuid(), bytes.clone())
        .await
        .expect("inline row up to the model-visible limit");
    f.blobs.bodies.lock().expect("bodies").remove(&identity);
    assert_eq!(
        f.store
            .read(f.tenant, &reference)
            .await
            .expect("inline read"),
        bytes
    );
    let mut connection = f.pool.acquire().await.expect("connection");
    assert_eq!(
        crate::content_blob::read_inline(&mut connection, identity)
            .await
            .expect("inline tier read"),
        Some(bytes)
    );
    drop(connection);
    let refused = insert(
        uuid::Uuid::now_v7(),
        vec![1; crate::INLINE_CONTENT_READ_MAX_BYTES + 1],
    )
    .await
    .expect_err("larger than any model-visible result");
    assert_eq!(
        refused
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("23514")
    );
}
