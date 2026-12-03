//! Per-materialization verified bytes. This is an owned result of a fresh
//! authoritative batch read, not a ContentStore or a cross-request cache.

use std::collections::HashMap;
use std::fmt::{Debug, Formatter};

use musteragent_content_ref::ContentRef;
use musteragent_identity::TenantId;

use crate::{
    ContentCacheRead, ContentStore, ContentStoreError, RetainedContentMaterial,
    VerifiedContentCache, verify_content,
};
use std::sync::Arc;

pub struct ContentBatch {
    payloads: HashMap<ContentRef, Vec<u8>>,
    reuse: Option<(Arc<VerifiedContentCache>, ContentCacheRead)>,
}

impl Debug for ContentBatch {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ContentBatch")
            .field("entries", &self.payloads.len())
            .finish_non_exhaustive()
    }
}

impl ContentBatch {
    pub async fn load(
        store: &dyn ContentStore,
        tenant_id: TenantId,
        references: &[ContentRef],
    ) -> Result<Self, ContentStoreError> {
        // Capture before any metadata/bytes read, preserving deletion fencing
        // through decoding and publication of derived immutable material.
        let reuse = store
            .material_cache()
            .and_then(|cache| cache.begin_read(tenant_id).ok().map(|read| (cache, read)));
        let mut seen = std::collections::HashSet::new();
        let unique = references
            .iter()
            .filter(|reference| seen.insert(*reference))
            .cloned()
            .collect::<Vec<_>>();
        let bytes = store.read_batch(tenant_id, &unique).await?;
        if bytes.len() != unique.len() {
            return Err(ContentStoreError::Invariant);
        }
        let payloads = unique
            .into_iter()
            .zip(bytes)
            .map(|(reference, bytes)| {
                verify_content(&reference, &bytes)?;
                Ok((reference, bytes))
            })
            .collect::<Result<_, ContentStoreError>>()?;
        Ok(Self { payloads, reuse })
    }

    pub fn bytes(&self, reference: &ContentRef) -> Result<&[u8], ContentStoreError> {
        self.payloads
            .get(reference)
            .map(Vec::as_slice)
            .ok_or(ContentStoreError::Invariant)
    }

    /// Decode one currently authorized immutable value. The versioned purpose
    /// must describe a pure decoder of these bytes; caller-specific expected
    /// IDs or current policy checks belong after this operation, never inside
    /// a decoder whose output is then reused under this ContentRef alone.
    pub fn decode<T, E>(
        &self,
        reference: &ContentRef,
        purpose: &'static str,
        decode: impl FnOnce(&[u8]) -> Result<T, E>,
    ) -> Result<Arc<T>, E>
    where
        T: RetainedContentMaterial,
        E: From<ContentStoreError>,
    {
        let bytes = self.bytes(reference)?;
        let Some((cache, read)) = &self.reuse else {
            return decode(bytes).map(Arc::new);
        };
        let digest = decoded_identity(reference);
        if let Ok(Some(value)) = cache.material_after_authorization::<T>(read, purpose, digest) {
            return Ok(value);
        }
        let value = Arc::new(decode(bytes)?);
        Ok(cache
            .publish_material_arc_after_authorization(read, purpose, digest, value.clone())
            .unwrap_or(value))
    }

    /// Async counterpart for the original document parsers. The same verified
    /// read set, dependency identity, memory budget and deletion fence apply:
    /// a cache invalidation while decoding fails the result. Callers that hold
    /// the store use [`decode_content_async`], which reauthorizes instead.
    pub async fn decode_async<'a, T, E, F>(
        &'a self,
        reference: &ContentRef,
        purpose: &'static str,
        decode: impl FnOnce(&'a [u8]) -> F,
    ) -> Result<Arc<T>, E>
    where
        T: RetainedContentMaterial,
        E: From<ContentStoreError>,
        F: std::future::Future<Output = Result<T, E>>,
    {
        self.decode_fenced(reference, purpose, decode)
            .await
            .map_err(Fenced::into_error)
    }

    async fn decode_fenced<'a, T, E, F>(
        &'a self,
        reference: &ContentRef,
        purpose: &'static str,
        decode: impl FnOnce(&'a [u8]) -> F,
    ) -> Result<Arc<T>, Fenced<E>>
    where
        T: RetainedContentMaterial,
        E: From<ContentStoreError>,
        F: std::future::Future<Output = Result<T, E>>,
    {
        let bytes = self.bytes(reference).map_err(Fenced::from_store)?;
        let Some((cache, read)) = &self.reuse else {
            return decode(bytes).await.map(Arc::new).map_err(Fenced::Failed);
        };
        let digest = decoded_identity(reference);
        if let Ok(Some(value)) = cache.material_after_authorization::<T>(read, purpose, digest) {
            return Ok(value);
        }
        let _permit = cache
            .lock_decoder::<T>(read, purpose, digest)
            .await
            .map_err(Fenced::from_cache)?;
        // Another authorized reader may have populated the cache while we
        // waited. Cancellation drops the guard so the next reader can resume.
        if let Some(value) = cache
            .material_after_authorization::<T>(read, purpose, digest)
            .map_err(Fenced::from_cache)?
        {
            return Ok(value);
        }
        let value = Arc::new(decode(bytes).await.map_err(Fenced::Failed)?);
        cache
            .publish_material_arc_after_authorization(read, purpose, digest, value)
            .map_err(Fenced::from_cache)
    }
}

/// Why a fenced decode produced no value.
enum Fenced<E> {
    /// The cache generation changed after this read's authorization. The
    /// bytes may have been erased since; only a fresh authorization may
    /// return a value now.
    Invalidated,
    Failed(E),
}

impl<E: From<ContentStoreError>> Fenced<E> {
    fn from_store(error: ContentStoreError) -> Self {
        Self::Failed(error.into())
    }
    fn from_cache(error: crate::ContentCacheError) -> Self {
        match error {
            crate::ContentCacheError::Invalidated => Self::Invalidated,
            crate::ContentCacheError::Unavailable => {
                Self::Failed(ContentStoreError::Unavailable.into())
            }
            crate::ContentCacheError::Content(error) => Self::Failed(error.into()),
        }
    }
    fn into_error(self) -> E {
        match self {
            Self::Invalidated => ContentStoreError::Unavailable.into(),
            Self::Failed(error) => error,
        }
    }
}

/// Fenced attempts before a decode stops sharing material for this call.
/// Each one reauthorizes; invalidations come from any tenant's deletion, so a
/// burst of them must not turn into a failed read.
const FENCED_DECODE_ATTEMPTS: usize = 3;

/// Reads, authorizes and decodes one value, sharing the decoded material
/// through the store's cache.
///
/// A cache invalidation while decoding means the bytes may have been erased
/// after this read authorized them, so that result is never returned or
/// retained. Instead of failing the caller, the read starts over with a
/// fresh authorization, which reports an erased reference as such. After
/// [`FENCED_DECODE_ATTEMPTS`] invalidations the value is decoded from a fresh
/// read without the cache, as a store without a cache always does.
pub async fn decode_content_async<T, E, F, Fut>(
    store: &dyn ContentStore,
    tenant_id: TenantId,
    reference: &ContentRef,
    purpose: &'static str,
    decode: F,
) -> Result<Arc<T>, E>
where
    T: RetainedContentMaterial,
    E: From<ContentStoreError>,
    F: Fn(Vec<u8>) -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    for _ in 0..FENCED_DECODE_ATTEMPTS {
        let batch = ContentBatch::load(store, tenant_id, std::slice::from_ref(reference)).await?;
        match batch
            .decode_fenced(reference, purpose, |bytes| decode(bytes.to_vec()))
            .await
        {
            Ok(value) => return Ok(value),
            Err(Fenced::Failed(error)) => return Err(error),
            Err(Fenced::Invalidated) => {}
        }
    }
    let bytes = store.read(tenant_id, reference).await?;
    verify_content(reference, &bytes)?;
    decode(bytes).await.map(Arc::new)
}

#[cfg(test)]
mod tests;

fn decoded_identity(reference: &ContentRef) -> musteragent_content_ref::Sha256 {
    let mut key = b"musteragent.content-decoder.v1\0".to_vec();
    key.extend_from_slice(reference.content_id.into_uuid().as_bytes());
    key.extend_from_slice(&reference.byte_length.to_be_bytes());
    key.extend_from_slice(&reference.sha256.into_bytes());
    key.extend_from_slice(&(reference.media_type.as_str().len() as u64).to_be_bytes());
    key.extend_from_slice(reference.media_type.as_str().as_bytes());
    musteragent_content_ref::Sha256::digest(key)
}
