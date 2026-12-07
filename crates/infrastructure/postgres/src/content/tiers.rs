//! Byte access for paths that know an object's identity but not yet its tier:
//! admission stages, staged-row reconciliation, release relocation and
//! deletion jobs. A read, copy or deletion looks in the inline tier first and
//! reaches the object tier only when the inline tier does not hold the
//! object. Hot reads never come here: their metadata statement already says
//! which tier holds the bytes (`read.rs`, `stream.rs`).
use super::{PostgresContentError, PostgresContentStore};
use crate::content_blob::{delete_inline, insert_inline, read_inline};
use musteragent_content_ref::Sha256;
use musteragent_runtime_content::{
    BlobIdentity, BlobStoreError, ContentSink, PutBlob, StorageLocator, transfer_content,
};

impl PostgresContentStore {
    /// Keeps verified bytes at `identity` before or without a reference row
    /// statement: inline up to the boundary, else in the object tier.
    pub(super) async fn put_bytes(
        &self,
        request: PutBlob,
    ) -> Result<StorageLocator, PostgresContentError> {
        if request.bytes.len() <= crate::INLINE_CONTENT_MAX_BYTES {
            let mut connection = self.pool.acquire().await?;
            insert_inline(&mut connection, &request).await?;
            return Ok(self.blobs.derive_locator(request.identity)?);
        }
        Ok(self.blobs.put(request).await?.locator)
    }

    pub(super) async fn read_bytes(
        &self,
        identity: BlobIdentity,
        locator: &StorageLocator,
    ) -> Result<Vec<u8>, PostgresContentError> {
        self.blobs.validate_locator(identity, locator)?;
        let mut connection = self.pool.acquire().await?;
        if let Some(bytes) = read_inline(&mut connection, identity).await? {
            return Ok(bytes);
        }
        drop(connection);
        Ok(self.blobs.read(identity, locator).await?)
    }

    pub(super) async fn copy_bytes(
        &self,
        identity: BlobIdentity,
        locator: &StorageLocator,
        length: u64,
        hash: Sha256,
        sink: &mut dyn ContentSink,
    ) -> Result<(), PostgresContentError> {
        self.blobs.validate_locator(identity, locator)?;
        let mut connection = self.pool.acquire().await?;
        if let Some(bytes) = read_inline(&mut connection, identity).await? {
            drop(connection);
            return Ok(transfer_content(&mut bytes.as_slice(), sink, length, hash).await?);
        }
        drop(connection);
        Ok(self
            .blobs
            .copy_to(identity, locator, length, hash, sink)
            .await?)
    }

    /// Deletes the object at `identity` from whichever tier holds it. An
    /// object neither tier holds is already deleted.
    pub(super) async fn delete_bytes(
        &self,
        identity: BlobIdentity,
        locator: &StorageLocator,
    ) -> Result<(), PostgresContentError> {
        self.blobs.validate_locator(identity, locator)?;
        let mut connection = self.pool.acquire().await?;
        if delete_inline(&mut connection, identity).await? {
            return Ok(());
        }
        drop(connection);
        match self.blobs.delete(identity, locator).await {
            Ok(()) | Err(BlobStoreError::NotFound) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}
