use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use musteragent_content_ref::{MediaType, Sha256};
use musteragent_identity::{ContentId, DottedKey, TenantId};
use musteragent_runtime_content::{
    ApplicationFuture, BlobIdentity, BlobPutDisposition, BlobStore, BlobStoreError, ContentSink,
    ContentSource, ContentStore, ContentStoreError, PutBlob, PutBlobReceipt, PutContent,
    StorageLocator,
};
use musteragent_storage_protection::OpaqueRefKeyring;
use musteragent_testkit::{IsolatedPostgres, PostgresRoundTripMeter};
use sqlx::{PgPool, Postgres, QueryBuilder, Row as _};

use super::{InlineContent, InlineIdentity, InlineWrite};
use crate::{INLINE_CONTENT_MAX_BYTES, ObservedObjectTier, PostgresContentStore, migrate};

/// An object tier that counts its calls.
#[derive(Default)]
struct Objects {
    bodies: Mutex<HashMap<BlobIdentity, Vec<u8>>>,
    calls: AtomicUsize,
}

impl BlobStore for Objects {
    fn put_stream<'a>(
        &'a self,
        _identity: BlobIdentity,
        _length: u64,
        _hash: Sha256,
        _source: &'a mut dyn ContentSource,
    ) -> ApplicationFuture<'a, Result<PutBlobReceipt, ContentStoreError>> {
        panic!("inline fixture does not stream")
    }

    fn copy_to<'a>(
        &'a self,
        _identity: BlobIdentity,
        _locator: &'a StorageLocator,
        _length: u64,
        _hash: Sha256,
        _sink: &'a mut dyn ContentSink,
    ) -> ApplicationFuture<'a, Result<(), ContentStoreError>> {
        panic!("inline fixture does not stream")
    }

    fn put(
        &self,
        request: PutBlob,
    ) -> ApplicationFuture<'_, Result<PutBlobReceipt, BlobStoreError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let locator = self.derive_locator(request.identity)?;
            let mut bodies = self.bodies.lock().expect("bodies");
            let disposition = if let std::collections::hash_map::Entry::Vacant(e) =
                bodies.entry(request.identity)
            {
                e.insert(request.bytes);
                BlobPutDisposition::Created
            } else {
                BlobPutDisposition::AlreadyPresent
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
        _locator: &'a StorageLocator,
    ) -> ApplicationFuture<'a, Result<Vec<u8>, BlobStoreError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.bodies
                .lock()
                .expect("bodies")
                .get(&identity)
                .cloned()
                .ok_or(BlobStoreError::NotFound)
        })
    }

    fn delete<'a>(
        &'a self,
        identity: BlobIdentity,
        _locator: &'a StorageLocator,
    ) -> ApplicationFuture<'a, Result<(), BlobStoreError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.bodies.lock().expect("bodies").remove(&identity);
            Ok(())
        })
    }

    fn derive_locator(&self, identity: BlobIdentity) -> Result<StorageLocator, BlobStoreError> {
        StorageLocator::new(format!("{}/{}", identity.tenant_id, identity.content_id))
    }
}

struct Fixture {
    postgres: IsolatedPostgres,
    pool: PgPool,
    objects: Arc<Objects>,
    keys: Arc<OpaqueRefKeyring>,
    tenant: TenantId,
}

impl Fixture {
    async fn new() -> Self {
        let postgres = IsolatedPostgres::start_with_pgvector()
            .await
            .expect("PostgreSQL");
        let pool = postgres.pool().await.expect("pool");
        migrate(&pool).await.expect("migrate");
        let key_id = DottedKey::new("test.inline.content").expect("key id");
        Self {
            postgres,
            pool,
            objects: Arc::new(Objects::default()),
            keys: Arc::new(
                OpaqueRefKeyring::new(key_id.clone(), [(key_id, [43; 32])]).expect("keyring"),
            ),
            tenant: TenantId::generate(),
        }
    }

    fn store(&self, pool: &PgPool) -> PostgresContentStore {
        PostgresContentStore::new(
            pool.clone(),
            Arc::new(ObservedObjectTier::new(self.objects.clone())),
            self.keys.clone(),
        )
    }

    fn request(&self, bytes: &[u8]) -> PutContent {
        PutContent {
            tenant_id: self.tenant,
            media_type: MediaType::new("text/plain").expect("media type"),
            bytes: bytes.to_vec(),
        }
    }

    async fn rows(&self, bytes: &[u8]) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM artifact.content_refs WHERE content_hash = $1")
            .bind(Sha256::digest(bytes).into_bytes().to_vec())
            .fetch_one(&self.pool)
            .await
            .expect("row count")
    }
}

/// An inline put is one statement; it also leaves its bytes in the cache, so
/// the next read is its metadata statement only.
#[tokio::test]
async fn an_inline_put_is_one_statement_and_its_read_hits_the_cache() {
    let f = Fixture::new().await;
    let meter = PostgresRoundTripMeter::start(f.postgres.connection_url())
        .await
        .expect("round-trip meter");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(meter.connection_url())
        .await
        .expect("metered pool");
    let store = f.store(&pool);
    // Warm the connection and the statements' preparation.
    let warm = store.put(f.request(b"warm")).await.expect("warm put");
    store.read(f.tenant, &warm).await.expect("warm read");
    let statements = || meter.round_trips() - meter.liveness_checks();

    let before = statements();
    let semantic = store.put(f.request(b"semantic")).await.expect("put");
    assert_eq!(statements() - before, 1, "a new ordinary put");
    let before = statements();
    assert_eq!(
        store.put(f.request(b"semantic")).await.expect("again"),
        semantic
    );
    assert_eq!(
        statements() - before,
        1,
        "an ordinary put of existing bytes"
    );

    let exact_id = ContentId::generate();
    store
        .put_at(ContentId::generate(), f.request(b"warm exact"))
        .await
        .expect("warm exact");
    let before = statements();
    let exact = store
        .put_at(exact_id, f.request(b"exact"))
        .await
        .expect("put_at");
    assert_eq!(statements() - before, 1, "a new exact put");
    let before = statements();
    assert_eq!(
        store
            .put_at(exact_id, f.request(b"exact"))
            .await
            .expect("replay"),
        exact
    );
    assert_eq!(statements() - before, 1, "an exact replay");

    let before = statements();
    assert_eq!(store.read(f.tenant, &exact).await.expect("read"), b"exact");
    assert_eq!(statements() - before, 1, "metadata, bytes from the cache");
    assert_eq!(f.objects.calls.load(Ordering::SeqCst), 0);
}

/// The database, not a lock, keeps concurrent ordinary puts of the same new
/// bytes to one row.
#[tokio::test]
async fn concurrent_ordinary_puts_of_new_bytes_converge_on_one_row() {
    let f = Fixture::new().await;
    let store = f.store(&f.pool);
    for bytes in [b"concurrent inline bytes".to_vec(), vec![3_u8; 300_000]] {
        let puts = (0..8).map(|_| {
            let store = store.clone();
            let request = f.request(&bytes);
            tokio::spawn(async move { store.put(request).await })
        });
        let mut references = Vec::new();
        for put in puts {
            references.push(put.await.expect("task").expect("put"));
        }
        assert!(references.windows(2).all(|pair| pair[0] == pair[1]));
        assert_eq!(f.rows(&bytes).await, 1);
        assert_eq!(
            store.read(f.tenant, &references[0]).await.expect("read"),
            bytes
        );
    }
}

/// The row builder writes inside the caller's transaction and composes with
/// other parts into one statement.
#[tokio::test]
async fn inline_rows_write_in_the_callers_transaction_and_compose_into_one_statement() {
    let f = Fixture::new().await;
    let store = f.store(&f.pool);
    let row = |bytes: &[u8]| {
        store
            .inline_row(InlineContent {
                identity: InlineIdentity::Exact(ContentId::generate()),
                owner: Some(f.tenant),
                reclaimable: false,
                invocation: None,
                media_type: MediaType::new("text/plain").expect("media type"),
                bytes: bytes.to_vec(),
            })
            .expect("row")
    };

    let rolled_back = row(b"rolled back");
    let mut transaction = f.pool.begin().await.expect("transaction");
    assert!(matches!(
        rolled_back.write(&mut transaction).await.expect("write"),
        InlineWrite::Written(_)
    ));
    transaction.rollback().await.expect("rollback");
    assert_eq!(
        store.read(f.tenant, rolled_back.reference()).await,
        Err(ContentStoreError::NotFound)
    );

    let first = row(b"first part");
    let second = row(b"second part");
    let mut query = QueryBuilder::<Postgres>::new("WITH ");
    first.push_ctes(&mut query, "first");
    query.push(", ");
    second.push_ctes(&mut query, "second");
    query.push(
        " SELECT (SELECT written_version FROM first_result) IS NOT NULL
             AND (SELECT written_version FROM second_result) IS NOT NULL AS written",
    );
    let written: bool = query
        .build()
        .fetch_one(&f.pool)
        .await
        .expect("composed statement")
        .try_get("written")
        .expect("written");
    assert!(written);
    assert_eq!(
        store
            .read(f.tenant, first.reference())
            .await
            .expect("first"),
        b"first part"
    );
    assert_eq!(
        store
            .read(f.tenant, second.reference())
            .await
            .expect("second"),
        b"second part"
    );
}

#[tokio::test]
async fn exact_identity_conflicts_reservations_and_tombstones_are_refused() {
    let f = Fixture::new().await;
    let store = f.store(&f.pool);
    let id = ContentId::generate();
    store.put_at(id, f.request(b"original")).await.expect("put");
    assert_eq!(
        store.put_at(id, f.request(b"different")).await,
        Err(ContentStoreError::IdentityConflict)
    );
    let reference = store
        .put_at(id, f.request(b"original"))
        .await
        .expect("replay");
    store.delete(f.tenant, &reference).await.expect("delete");
    assert_eq!(
        f.objects.calls.load(Ordering::SeqCst),
        0,
        "inline bytes are deleted in PostgreSQL"
    );
    let inline: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM artifact.inline_content_blobs WHERE content_id = $1",
    )
    .bind(id.into_uuid())
    .fetch_one(&f.pool)
    .await
    .expect("inline rows");
    assert_eq!(inline, 0);
    assert!(
        store.put_at(id, f.request(b"original")).await.is_err(),
        "a tombstone cannot be recreated"
    );
    // An above-threshold write stays out of PostgreSQL and uses the object tier.
    let large = vec![9_u8; INLINE_CONTENT_MAX_BYTES + 1];
    let objects = store
        .put_at(ContentId::generate(), f.request(&large))
        .await
        .expect("object tier");
    assert_eq!(store.read(f.tenant, &objects).await.expect("read"), large);
    assert!(f.objects.calls.load(Ordering::SeqCst) >= 2);
}
