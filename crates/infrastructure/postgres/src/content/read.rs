//! Metadata-first batches. One statement authorizes every reference of the
//! batch (tenant, READY state, the full ContentRef and its storage identity)
//! and returns the PostgreSQL row versions of the reference row and of the
//! inline row holding its bytes. Process memory serves bytes only under
//! exactly those versions, so no byte is served without a current READY row in
//! the same read, and no deletion anywhere has to revoke or revalidate
//! anything: a later erasure or rewrite changes the versions the next read
//! sees. Inline misses cost one more statement; bytes the metadata places in
//! the object tier are read there. No lock is taken.
use super::{
    BatchContentRow, CONTENT_READY, CONTENT_TOMBSTONED, MAX_CONCURRENT_EXTERNAL_CONTENT_READS,
    PostgresContentError, PostgresContentStore, protection_context,
    runtime_release_storage_tenant_id, tenant_blob_identity,
};
use futures_util::{StreamExt as _, TryStreamExt as _, stream};
use musteragent_content_ref::ContentRef;
use musteragent_identity::{ContentId, TenantId};
use musteragent_runtime_content::{
    ContentCacheError, ContentStoreError, ContentVersion, StorageLocator, verify_content,
};
use musteragent_storage_protection::ProtectedOpaqueRef;
use sqlx::Row as _;
use std::collections::{BTreeMap, HashMap};

const METADATA_BATCH_SIZE: usize = 128;

impl PostgresContentStore {
    pub(super) async fn read_batch_inner(
        &self,
        tenant: TenantId,
        references: &[ContentRef],
    ) -> Result<Vec<Vec<u8>>, PostgresContentError> {
        if references.is_empty() {
            return Ok(Vec::new());
        }
        // Taken before the metadata view: a slow read whose tenant is erased
        // meanwhile must not put the erased bytes back into memory.
        let token = cache_hint(self.content_cache.begin_read(tenant))?;
        let mut positions = HashMap::new();
        let mut unique = Vec::new();
        let mut order = Vec::with_capacity(references.len());
        for reference in references {
            let next = unique.len();
            let index = *positions.entry(reference).or_insert_with(|| {
                unique.push(reference);
                next
            });
            order.push(index);
        }
        let release = runtime_release_storage_tenant_id()?;
        let mut persisted = BTreeMap::new();
        for group in unique.chunks(METADATA_BATCH_SIZE) {
            let ids: Vec<_> = group.iter().map(|r| r.content_id.into_uuid()).collect();
            let rows = sqlx::query(
                "SELECT content.content_id, content.xmin::text AS reference_version,
                        inline.xmin::text AS inline_version, content.tenant_id, content.media_type,
                        content.byte_length::text AS byte_length, content.content_hash,
                        content.state, content.storage_ref, content.storage_ref_protected,
                        content.blob_content_id,
                        inline.byte_length AS inline_byte_length, inline.content_hash AS inline_content_hash
                 FROM artifact.content_refs content
                 LEFT JOIN artifact.inline_content_blobs inline
                   ON inline.content_id=COALESCE(content.blob_content_id, content.content_id)
                   AND inline.tenant_id=COALESCE(content.tenant_id, $2)
                 WHERE content.content_id=ANY($1)",
            )
            .bind(ids)
            .bind(release.into_uuid())
            .fetch_all(&self.pool)
            .await?;
            for row in rows {
                let id: uuid::Uuid = row.try_get("content_id")?;
                persisted.insert(
                    ContentId::from_uuid(id).map_err(|_| PostgresContentError::Corrupt)?,
                    BatchContentRow {
                        reference_version: row.try_get("reference_version")?,
                        inline_version: row.try_get("inline_version")?,
                        owner: row.try_get("tenant_id")?,
                        media_type: row.try_get("media_type")?,
                        byte_length: row.try_get("byte_length")?,
                        content_hash: row.try_get("content_hash")?,
                        state: row.try_get("state")?,
                        storage_ref: row.try_get("storage_ref")?,
                        storage_ref_protected: row.try_get("storage_ref_protected")?,
                        inline_byte_length: row.try_get("inline_byte_length")?,
                        inline_content_hash: row.try_get("inline_content_hash")?,
                        blob_content_id: row.try_get("blob_content_id")?,
                    },
                );
            }
        }
        let mut payloads: Vec<Option<Vec<u8>>> = vec![None; unique.len()];
        let mut versions: Vec<Option<ContentVersion>> = vec![None; unique.len()];
        let mut inline = BTreeMap::<TenantId, Vec<_>>::new();
        let mut external = Vec::new();
        for (index, reference) in unique.iter().enumerate() {
            let row = persisted
                .get(&reference.content_id)
                .ok_or(ContentStoreError::NotFound)?;
            if row.content_ref(reference.content_id)? != **reference {
                return Err(ContentStoreError::Invariant.into());
            }
            match row.state {
                CONTENT_READY => (),
                CONTENT_TOMBSTONED => return Err(ContentStoreError::NotFound.into()),
                _ => return Err(ContentStoreError::Invariant.into()),
            }
            let storage_tenant = match row.owner {
                None if row.storage_ref_protected.is_none() => {
                    // Historical builtin URIs retain their original resolver.
                    payloads[index] = Some(self.read_uncached_inner(tenant, reference).await?);
                    continue;
                }
                None => {
                    if row.blob_content_id.is_some() {
                        return Err(ContentStoreError::Invariant.into());
                    }
                    release
                }
                Some(owner) if owner == tenant.into_uuid() => tenant,
                Some(_) => return Err(ContentStoreError::Unauthorized.into()),
            };
            if row.storage_ref.is_some() {
                return Err(ContentStoreError::Invariant.into());
            }
            let protected = row
                .storage_ref_protected
                .as_ref()
                .ok_or(ContentStoreError::Invariant)?;
            let identity =
                tenant_blob_identity(storage_tenant, reference.content_id, row.blob_content_id)?;
            let locator = StorageLocator::new(self.reference_keys.open(
                &protection_context(identity),
                &ProtectedOpaqueRef::from_bytes(protected.clone())?,
            )?)?;
            self.blobs.validate_locator(identity, &locator)?;
            let is_inline = match (row.inline_byte_length, row.inline_content_hash.as_deref()) {
                (Some(length), Some(hash))
                    if u64::try_from(length).ok() == Some(reference.byte_length)
                        && hash == reference.sha256.into_bytes().as_slice() =>
                {
                    true
                }
                (None, None) => false,
                _ => return Err(ContentStoreError::Invariant.into()),
            };
            let version = row.version();
            if let Some(token) = &token
                && let Some(Some(bytes)) = cache_hint(
                    self.content_cache
                        .get_after_authorization(token, reference, &version),
                )?
            {
                payloads[index] = Some(bytes.to_vec());
                continue;
            }
            versions[index] = Some(version);
            if is_inline {
                inline.entry(storage_tenant).or_default().push((
                    index,
                    identity.content_id,
                    *reference,
                ));
            } else {
                external.push((index, identity, locator, (*reference).clone()));
            }
        }
        // Fetch only authorized misses. No object I/O holds a SQL transaction.
        // Public release objects use their own storage namespace. They share
        // batching and verified retention, never a caller's private blob scope.
        for (storage_tenant, pending) in inline {
            for group in pending.chunks(METADATA_BATCH_SIZE) {
                let ids: Vec<_> = group.iter().map(|(_, blob, _)| blob.into_uuid()).collect();
                let rows = sqlx::query(
                    "SELECT content_id, content_bytes FROM artifact.inline_content_blobs
                     WHERE tenant_id=$1 AND content_id=ANY($2)",
                )
                .bind(storage_tenant.into_uuid())
                .bind(ids)
                .fetch_all(&self.pool)
                .await?;
                let mut bytes = BTreeMap::new();
                for row in rows {
                    bytes.insert(
                        row.try_get::<uuid::Uuid, _>("content_id")?,
                        row.try_get::<Vec<u8>, _>("content_bytes")?,
                    );
                }
                for (index, blob, reference) in group {
                    // Several references of one batch may share an inline body.
                    let body = bytes
                        .get(&blob.into_uuid())
                        .cloned()
                        .ok_or(ContentStoreError::NotFound)?;
                    verify_content(reference, &body)?;
                    payloads[*index] = Some(body);
                }
            }
        }
        let materialized = stream::iter(external.into_iter().map(
            |(index, identity, locator, reference)| {
                let blobs = self.blobs.clone();
                let permits = self.read_permits.clone();
                async move {
                    let _permit = permits
                        .acquire()
                        .await
                        .map_err(|_| ContentStoreError::Unavailable)?;
                    let bytes = blobs.read(identity, &locator).await?;
                    verify_content(&reference, &bytes)?;
                    Ok::<_, PostgresContentError>((index, bytes))
                }
            },
        ))
        .buffer_unordered(MAX_CONCURRENT_EXTERNAL_CONTENT_READS)
        .try_collect::<Vec<_>>()
        .await?;
        for (index, bytes) in materialized {
            payloads[index] = Some(bytes);
        }
        // Keep every miss under the versions its metadata authorized. Bytes
        // of a row erased meanwhile are kept under versions no later read can
        // see; the erasure's notification frees them.
        if let Some(token) = &token {
            for (index, reference) in unique.iter().enumerate() {
                if let Some(version) = &versions[index] {
                    let body = payloads[index]
                        .as_ref()
                        .ok_or(PostgresContentError::Corrupt)?
                        .clone();
                    cache_hint(
                        self.content_cache
                            .publish_after_authorization(token, reference, version, body),
                    )?;
                }
            }
        }
        order
            .into_iter()
            .map(|index| payloads[index].clone().ok_or(PostgresContentError::Corrupt))
            .collect()
    }
}

impl BatchContentRow {
    fn version(&self) -> ContentVersion {
        content_version(&self.reference_version, self.inline_version.as_deref())
    }
}

/// The cache version of a reference row and the inline row holding its bytes
/// (none for the object tier). Writers that keep the bytes they just wrote
/// use the same form, so a later read finds them.
pub(super) fn content_version(
    reference_version: &str,
    inline_version: Option<&str>,
) -> ContentVersion {
    ContentVersion::new(format!(
        "{reference_version}:{}",
        inline_version.unwrap_or("-")
    ))
}

// The cache is an optional accelerator. A fence that moved because the read's
// tenant was erased meanwhile only means nothing is kept this time. Integrity
// failures remain fatal.
fn cache_hint<T>(result: Result<T, ContentCacheError>) -> Result<Option<T>, PostgresContentError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(ContentCacheError::Invalidated | ContentCacheError::Unavailable) => Ok(None),
        Err(error) => Err(error.into()),
    }
}
