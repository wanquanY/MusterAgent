//! The two byte tiers behind `PostgresContentStore`.
//!
//! Content up to [`INLINE_CONTENT_MAX_BYTES`] lives in PostgreSQL,
//! `artifact.inline_content_blobs`, and the content store writes it in the
//! same statement as its reference row (`content/inline_put.rs`). Larger
//! content lives in the remote object tier, which every call reaches through
//! [`ObservedObjectTier`]. The content store's metadata decides the tier of
//! every read and deletion, so the object tier never looks for inline rows.
//! Both tiers derive an object's locator from its identity alone.
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use musteragent_content_ref::Sha256;
use musteragent_runtime_content::{
    ApplicationFuture, BlobIdentity, BlobStore, BlobStoreError, ContentSink, ContentSource,
    ContentStoreError, PutBlob, PutBlobReceipt, StorageLocator,
};
use sqlx::{PgConnection, Row as _};

use crate::lock_scope::ObjectTierOperation;

/// Size up to which ordinary writes keep content inline. Larger bytes go to the
/// object tier. Both tiers derive the same locator from the identity, so the
/// boundary never changes a locator.
pub const INLINE_CONTENT_MAX_BYTES: usize = 256 * 1024;

/// Largest inline body a reader accepts, and the `inline_content_blobs`
/// length CHECK: model-visible Tool results stay inline up to the request's
/// limit. Readers accept them before any writer stores them.
pub const INLINE_CONTENT_READ_MAX_BYTES: usize =
    musteragent_runtime_content::MAX_MODEL_VISIBLE_TOOL_RESULT_BYTES;

/// Records the cost of an object-tier call. The object tier behind this store
/// is remote, so each call is a wide-area round trip that a local development
/// store never shows. Only the operation, size and duration are recorded,
/// never identities or bytes.
fn object_tier_timing(operation: ObjectTierOperation, bytes: u64, started: std::time::Instant) {
    tracing::info!(
        content.store.op = operation.as_str(),
        content.store.bytes = bytes,
        content.store.duration_us =
            u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
        "object tier operation"
    );
}

/// The remote object tier as the content store's blob store.
///
/// Every remote call goes through here: it is reported to lock-scope
/// observation (a lock-holding transaction must never reach it) and timed.
#[derive(Clone)]
pub struct ObservedObjectTier(Arc<dyn BlobStore>);

impl ObservedObjectTier {
    #[must_use]
    pub fn new(objects: Arc<dyn BlobStore>) -> Self {
        Self(objects)
    }

    async fn observed<T>(
        operation: ObjectTierOperation,
        call: impl std::future::Future<Output = T>,
        bytes: impl FnOnce(&T) -> u64,
    ) -> T {
        crate::lock_scope::object_tier_called(operation);
        let started = std::time::Instant::now();
        let output = call.await;
        object_tier_timing(operation, bytes(&output), started);
        output
    }
}

impl Debug for ObservedObjectTier {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ObservedObjectTier")
            .finish_non_exhaustive()
    }
}

impl BlobStore for ObservedObjectTier {
    fn put_stream<'a>(
        &'a self,
        identity: BlobIdentity,
        length: u64,
        hash: Sha256,
        source: &'a mut dyn ContentSource,
    ) -> ApplicationFuture<'a, Result<PutBlobReceipt, ContentStoreError>> {
        Box::pin(Self::observed(
            ObjectTierOperation::PutStream,
            self.0.put_stream(identity, length, hash, source),
            move |_| length,
        ))
    }

    fn copy_to<'a>(
        &'a self,
        identity: BlobIdentity,
        locator: &'a StorageLocator,
        length: u64,
        hash: Sha256,
        sink: &'a mut dyn ContentSink,
    ) -> ApplicationFuture<'a, Result<(), ContentStoreError>> {
        Box::pin(Self::observed(
            ObjectTierOperation::Copy,
            self.0.copy_to(identity, locator, length, hash, sink),
            move |_| length,
        ))
    }

    fn put(
        &self,
        request: PutBlob,
    ) -> ApplicationFuture<'_, Result<PutBlobReceipt, BlobStoreError>> {
        let bytes = u64::try_from(request.bytes.len()).unwrap_or(u64::MAX);
        Box::pin(Self::observed(
            ObjectTierOperation::Put,
            self.0.put(request),
            move |_| bytes,
        ))
    }

    fn read<'a>(
        &'a self,
        identity: BlobIdentity,
        locator: &'a StorageLocator,
    ) -> ApplicationFuture<'a, Result<Vec<u8>, BlobStoreError>> {
        Box::pin(Self::observed(
            ObjectTierOperation::Read,
            self.0.read(identity, locator),
            |bytes| {
                bytes
                    .as_ref()
                    .map_or(0, |bytes| u64::try_from(bytes.len()).unwrap_or(u64::MAX))
            },
        ))
    }

    fn delete<'a>(
        &'a self,
        identity: BlobIdentity,
        locator: &'a StorageLocator,
    ) -> ApplicationFuture<'a, Result<(), BlobStoreError>> {
        Box::pin(Self::observed(
            ObjectTierOperation::Delete,
            self.0.delete(identity, locator),
            |_| 0,
        ))
    }

    fn derive_locator(&self, identity: BlobIdentity) -> Result<StorageLocator, BlobStoreError> {
        self.0.derive_locator(identity)
    }

    fn validate_locator(
        &self,
        identity: BlobIdentity,
        locator: &StorageLocator,
    ) -> Result<(), BlobStoreError> {
        self.0.validate_locator(identity, locator)
    }
}

/// The verified inline body of `identity`, if the inline tier holds it.
pub(crate) async fn read_inline(
    connection: &mut PgConnection,
    identity: BlobIdentity,
) -> Result<Option<Vec<u8>>, BlobStoreError> {
    let inline = sqlx::query(
        "SELECT byte_length, content_hash, content_bytes
         FROM artifact.inline_content_blobs WHERE tenant_id = $1 AND content_id = $2",
    )
    .bind(identity.tenant_id.into_uuid())
    .bind(identity.content_id.into_uuid())
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| map_inline_database_error("read", identity, error))?;
    let Some(inline) = inline else {
        return Ok(None);
    };
    let byte_length: i64 = inline
        .try_get("byte_length")
        .map_err(|_| BlobStoreError::Unavailable)?;
    let content_hash: Vec<u8> = inline
        .try_get("content_hash")
        .map_err(|_| BlobStoreError::Unavailable)?;
    let bytes: Vec<u8> = inline
        .try_get("content_bytes")
        .map_err(|_| BlobStoreError::Unavailable)?;
    if bytes.len() > INLINE_CONTENT_READ_MAX_BYTES
        || byte_length != i64::try_from(bytes.len()).unwrap_or(i64::MAX)
        || content_hash.as_slice() != Sha256::digest(&bytes).into_bytes().as_slice()
    {
        return Err(BlobStoreError::IdentityConflict);
    }
    Ok(Some(bytes))
}

/// Keeps verified bytes inline before any reference row names them (an
/// admission stage, a relocated release builtin). Idempotent for identical
/// bytes; different bytes at the identity are a conflict.
pub(crate) async fn insert_inline(
    connection: &mut PgConnection,
    request: &PutBlob,
) -> Result<(), BlobStoreError> {
    if request.bytes.len() > INLINE_CONTENT_MAX_BYTES {
        return Err(BlobStoreError::TooLarge);
    }
    if Sha256::digest(&request.bytes) != request.sha256 {
        return Err(BlobStoreError::IdentityConflict);
    }
    let identity = request.identity;
    let inserted = sqlx::query(
        "INSERT INTO artifact.inline_content_blobs (
             tenant_id, content_id, byte_length, content_hash, content_bytes
         ) VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (tenant_id, content_id) DO NOTHING
         RETURNING content_id",
    )
    .bind(identity.tenant_id.into_uuid())
    .bind(identity.content_id.into_uuid())
    .bind(i64::try_from(request.bytes.len()).map_err(|_| BlobStoreError::TooLarge)?)
    .bind(request.sha256.into_bytes().as_slice())
    .bind(&request.bytes)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| map_inline_database_error("put", identity, error))?;
    if inserted.is_some() {
        return Ok(());
    }
    match read_inline(connection, identity).await? {
        Some(existing) if existing == request.bytes => Ok(()),
        Some(_) => Err(BlobStoreError::IdentityConflict),
        None => Err(BlobStoreError::Unavailable),
    }
}

/// Deletes the inline body of `identity`; `false` when the inline tier did not
/// hold it, so the bytes, if any, are in the object tier.
pub(crate) async fn delete_inline(
    connection: &mut PgConnection,
    identity: BlobIdentity,
) -> Result<bool, BlobStoreError> {
    let deleted = sqlx::query(
        "DELETE FROM artifact.inline_content_blobs
         WHERE tenant_id = $1 AND content_id = $2",
    )
    .bind(identity.tenant_id.into_uuid())
    .bind(identity.content_id.into_uuid())
    .execute(connection)
    .await
    .map_err(|error| map_inline_database_error("delete", identity, error))?;
    Ok(deleted.rows_affected() != 0)
}

fn map_inline_database_error(
    operation: &'static str,
    identity: BlobIdentity,
    error: sqlx::Error,
) -> BlobStoreError {
    tracing::warn!(
        operation,
        tenant_id = %identity.tenant_id,
        content_id = %identity.content_id,
        error = %error,
        "inline content blob database operation failed"
    );
    BlobStoreError::Unavailable
}
