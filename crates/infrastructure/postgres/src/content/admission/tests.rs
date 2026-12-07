use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use musteragent_content_ref::{MediaType, Sha256};
use musteragent_identity::{CommandId, ContentId, DottedKey, TenantId};
use musteragent_runtime_content::{
    AdmissionContentPlan, AdmissionContentSlot, AdmissionContentSource, ApplicationFuture,
    BlobIdentity, BlobPutDisposition, BlobStore, BlobStoreError, ContentSink, ContentSource,
    ContentStore, ContentStoreError, PutBlob, PutBlobReceipt, StorageLocator,
};
use musteragent_storage_protection::OpaqueRefKeyring;
use musteragent_testkit::IsolatedPostgres;

use crate::{PostgresContentStore, migrate};

/// An object tier that counts every call made while it is closed.
#[derive(Default)]
struct Objects {
    bodies: Mutex<HashMap<BlobIdentity, Vec<u8>>>,
    closed: AtomicBool,
    calls_while_closed: AtomicUsize,
}

impl Objects {
    fn call(&self) -> Result<(), BlobStoreError> {
        if self.closed.load(Ordering::SeqCst) {
            self.calls_while_closed.fetch_add(1, Ordering::SeqCst);
            return Err(BlobStoreError::Unavailable);
        }
        Ok(())
    }
}

impl BlobStore for Objects {
    fn put_stream<'a>(
        &'a self,
        _identity: BlobIdentity,
        _length: u64,
        _hash: Sha256,
        _source: &'a mut dyn ContentSource,
    ) -> ApplicationFuture<'a, Result<PutBlobReceipt, ContentStoreError>> {
        panic!("admission fixture does not stream")
    }

    fn copy_to<'a>(
        &'a self,
        _identity: BlobIdentity,
        _locator: &'a StorageLocator,
        _length: u64,
        _hash: Sha256,
        _sink: &'a mut dyn ContentSink,
    ) -> ApplicationFuture<'a, Result<(), ContentStoreError>> {
        panic!("admission fixture does not stream")
    }

    fn put(
        &self,
        request: PutBlob,
    ) -> ApplicationFuture<'_, Result<PutBlobReceipt, BlobStoreError>> {
        Box::pin(async move {
            self.call()?;
            let locator = self.derive_locator(request.identity)?;
            self.bodies
                .lock()
                .expect("bodies")
                .insert(request.identity, request.bytes);
            Ok(PutBlobReceipt {
                locator,
                disposition: BlobPutDisposition::Created,
            })
        })
    }

    fn read<'a>(
        &'a self,
        identity: BlobIdentity,
        _locator: &'a StorageLocator,
    ) -> ApplicationFuture<'a, Result<Vec<u8>, BlobStoreError>> {
        Box::pin(async move {
            self.call()?;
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
            self.call()?;
            self.bodies.lock().expect("bodies").remove(&identity);
            Ok(())
        })
    }

    fn derive_locator(&self, identity: BlobIdentity) -> Result<StorageLocator, BlobStoreError> {
        StorageLocator::new(format!("{}/{}", identity.tenant_id, identity.content_id))
    }
}

fn keys() -> Arc<OpaqueRefKeyring> {
    let key_id = DottedKey::new("test.admission.content").expect("key id");
    Arc::new(OpaqueRefKeyring::new(key_id.clone(), [(key_id, [37; 32])]).expect("keyring"))
}

/// The transaction that publishes a staged message holds the lane and account
/// locks. Publication must use that transaction's own connection only: on a
/// one-connection pool any second borrow times out, and the object tier is
/// closed.
#[tokio::test]
async fn publication_in_a_locked_transaction_uses_only_its_own_connection() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("PostgreSQL");
    let pool = postgres.pool().await.expect("pool");
    migrate(&pool).await.expect("migrate");
    let objects = Arc::new(Objects::default());
    let keys = keys();
    let staging = PostgresContentStore::new(pool.clone(), objects.clone(), keys.clone());
    let tenant_id = TenantId::generate();
    let stage = staging
        .prepare_admission(AdmissionContentPlan {
            tenant_id,
            command_id: CommandId::generate(),
            command_fingerprint: Sha256::digest(b"command"),
            slot: AdmissionContentSlot::SubmitMessage,
            proposed_content_id: ContentId::generate(),
            source: AdmissionContentSource::Inline {
                media_type: MediaType::new("text/plain").expect("media type"),
                bytes: b"the user's message".to_vec(),
            },
        })
        .await
        .expect("staged message");

    let single = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_millis(500))
        .connect(postgres.connection_url())
        .await
        .expect("one-connection pool");
    let committing = PostgresContentStore::new(single.clone(), objects.clone(), keys);
    objects.closed.store(true, Ordering::SeqCst);
    let mut transaction = single.begin().await.expect("product transaction");
    tokio::time::timeout(
        Duration::from_secs(5),
        committing.publish_admission_stage(&mut transaction, &stage),
    )
    .await
    .expect("publication never waits for another connection")
    .expect("publication");
    transaction.commit().await.expect("commit");
    assert_eq!(objects.calls_while_closed.load(Ordering::SeqCst), 0);

    objects.closed.store(false, Ordering::SeqCst);
    assert_eq!(
        staging
            .read(tenant_id, &stage.content)
            .await
            .expect("published content"),
        b"the user's message"
    );
    let state: i16 = sqlx::query_scalar(
        "SELECT state FROM artifact.admission_content_stages
         WHERE tenant_id = $1 AND command_id = $2",
    )
    .bind(tenant_id.into_uuid())
    .bind(stage.command_id.into_uuid())
    .fetch_one(&pool)
    .await
    .expect("stage state");
    assert_eq!(state, super::STAGE_PUBLISHED);
}
