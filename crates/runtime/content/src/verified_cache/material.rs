//! Typed derived material shares the byte cache's budget, LRU and tenant
//! fences. Owners must use complete dependency fingerprints and perform
//! current source authorization before lookup, exactly as for raw bytes.
use super::*;

/// Conservative total size of this value and every allocation it retains.
/// Count shared allocations in each entry; never discount them because some
/// other request or cache entry happens to share the allocation today.
pub trait RetainedContentMaterial: Any + Send + Sync {
    fn retained_bytes(&self) -> usize;
}

impl VerifiedContentCache {
    pub(crate) async fn lock_decoder<T: RetainedContentMaterial>(
        &self,
        read: &ContentCacheRead,
        purpose: &'static str,
        digest: Sha256,
    ) -> Result<tokio::sync::MutexGuard<'_, ()>, ContentCacheError> {
        let key = material_key::<T>(read, purpose, digest)?;
        let mut hash = DefaultHasher::new();
        key.hash(&mut hash);
        let guard = self.decode_locks[hash.finish() as usize % self.decode_locks.len()]
            .lock()
            .await;
        drop(self.admitted(read)?);
        Ok(guard)
    }

    pub fn material_after_authorization<T: RetainedContentMaterial>(
        &self,
        read: &ContentCacheRead,
        purpose: &'static str,
        digest: Sha256,
    ) -> Result<Option<Arc<T>>, ContentCacheError> {
        let key = material_key::<T>(read, purpose, digest)?;
        let _fences = self.admitted(read)?;
        let found = self.entries.as_ref().and_then(|entries| entries.get(&key));
        let counter = if found.is_some() {
            &self.material_hits
        } else {
            &self.material_misses
        };
        counter.fetch_add(1, Ordering::Relaxed);
        match found.as_deref() {
            None => Ok(None),
            Some(CacheValue::Material(value)) => Arc::clone(value)
                .downcast::<T>()
                .map(Some)
                .map_err(|_| ContentStoreError::Invariant.into()),
            Some(CacheValue::Bytes(_)) => Err(ContentStoreError::Invariant.into()),
        }
    }

    pub fn publish_material_after_authorization<T: RetainedContentMaterial>(
        &self,
        read: &ContentCacheRead,
        purpose: &'static str,
        digest: Sha256,
        value: T,
    ) -> Result<Arc<T>, ContentCacheError> {
        self.publish_material_arc_after_authorization(read, purpose, digest, Arc::new(value))
    }

    pub fn publish_material_arc_after_authorization<T: RetainedContentMaterial>(
        &self,
        read: &ContentCacheRead,
        purpose: &'static str,
        digest: Sha256,
        value: Arc<T>,
    ) -> Result<Arc<T>, ContentCacheError> {
        let weight = value
            .retained_bytes()
            .checked_add(ENTRY_OVERHEAD_BYTES)
            .ok_or(ContentStoreError::TooLarge)?;
        let key = material_key::<T>(read, purpose, digest)?;
        let _fences = self.admitted(read)?;
        let Some(entries) = &self.entries else {
            return Ok(value);
        };
        match entries
            .insert(key, CacheValue::Material(value), weight)
            .as_ref()
        {
            CacheValue::Material(retained) => Arc::clone(retained)
                .downcast::<T>()
                .map_err(|_| ContentStoreError::Invariant.into()),
            CacheValue::Bytes(_) => Err(ContentStoreError::Invariant.into()),
        }
    }
}

fn material_key<T: RetainedContentMaterial>(
    read: &ContentCacheRead,
    purpose: &'static str,
    digest: Sha256,
) -> Result<CacheKey, ContentCacheError> {
    if purpose.is_empty() || purpose.len() > 128 || !purpose.is_ascii() {
        return Err(ContentStoreError::Invariant.into());
    }
    Ok(CacheKey {
        tenant_id: Some(read.tenant_id),
        identity: CacheIdentity::Material {
            purpose,
            digest,
            type_id: TypeId::of::<T>(),
        },
    })
}
