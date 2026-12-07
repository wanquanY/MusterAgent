//! Bounded, disposable immutable bytes for the authoritative ContentStore.
//!
//! This is deliberately not a ContentStore decorator: a cache lookup cannot
//! replace the current tenant, tombstone, retention or locator checks. Every
//! entry is named for all time by its key: raw bytes by the exact ContentRef
//! together with the row versions the store authorized it at
//! ([`ContentVersion`]), derived material by a digest of all of its
//! dependencies. An entry is therefore never stale, and a store needs no
//! revocation protocol to stay correct: it authorizes the complete reference
//! in a current metadata read, then looks up the entry for exactly the versions
//! that read returned. Storage, budget and least-recently-used eviction are an
//! [`ImmutableCache`].
//!
//! Erasure only has to free memory. [`VerifiedContentCache::invalidate_tenant`]
//! drops one tenant's entries and fences that tenant's reads that began
//! before it, so a delayed read cannot put erased bytes back. Fences are kept
//! per tenant stripe, so one tenant's erasure neither discards nor fences
//! another tenant beyond a stripe collision, and public release material
//! (which belongs to no tenant) is never touched by a tenant's erasure.

use std::any::{Any, TypeId};
use std::fmt::{Debug, Formatter};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use musteragent_content_ref::{ContentRef, Sha256};
mod material;
mod public_release;
pub use material::RetainedContentMaterial;
use musteragent_identity::TenantId;
use musteragent_runtime_contract::{ImmutableCache, ImmutableCacheBudget, ImmutableKey};
use thiserror::Error;

use crate::{ContentStoreError, verify_content};

/// Conservative per-entry allowance for keys, LRU/index nodes and allocations.
/// Payload bytes and BOTH copies of the dynamic media type are counted too.
/// Request-owned Arc clones are outside the cache's retained-byte budget.
const ENTRY_OVERHEAD_BYTES: usize = 512;
const DEFAULT_MAX_ENTRIES: usize = 16_384;
pub const DEFAULT_CONTENT_CACHE_BYTES: usize = 128 * 1024 * 1024;
/// Tenant fences are striped: a fixed array instead of a registry that would
/// grow with every tenant ever seen. A collision only fences conservatively.
const FENCE_STRIPES: usize = 64;

/// The durable row versions at which a store's metadata read authorized a
/// ContentRef, for example PostgreSQL's `xmin` of the reference row and of the
/// row holding its bytes.
///
/// Opaque to the cache: equal values name the same stored rows. Cached bytes
/// are served only to a read that authorized the same versions, so a reference
/// row that was erased and written again never reuses bytes cached for the
/// previous one.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct ContentVersion(Arc<str>);

impl ContentVersion {
    #[must_use]
    pub fn new(versions: impl Into<Arc<str>>) -> Self {
        Self(versions.into())
    }
}

/// A local publication fence, never an authorization capability.
///
/// It is bound to the cache instance and tenant. Obtain it before the fresh
/// metadata read, never after authorizing against an older database snapshot.
#[derive(Clone)]
pub struct ContentCacheRead {
    tenant_id: TenantId,
    generation: ContentCacheGeneration,
}

/// Capture before resolving a Run's tenant and reading its metadata. Binding
/// the subsequently authorized tenant preserves this original generation.
#[derive(Clone)]
pub struct ContentCacheGeneration {
    instance: Arc<()>,
    /// The fence sequence when the generation was captured. A later
    /// invalidation of the read's tenant stripe, or a clear, fences it.
    at: u64,
}

impl ContentCacheGeneration {
    pub fn for_tenant(&self, tenant_id: TenantId) -> ContentCacheRead {
        ContentCacheRead {
            tenant_id,
            generation: self.clone(),
        }
    }
}

impl Debug for ContentCacheRead {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ContentCacheRead([REDACTED])")
    }
}

#[derive(Debug, Copy, Clone, Default, Eq, PartialEq)]
pub struct ContentCacheStats {
    pub entries: usize,
    pub retained_bytes: usize,
    pub hits: u64,
    pub misses: u64,
    pub material_hits: u64,
    pub material_misses: u64,
    pub evictions: u64,
    pub invalidations: u64,
}

#[derive(Debug, Error, Copy, Clone, Eq, PartialEq)]
pub enum ContentCacheError {
    #[error("content cache read was invalidated; fresh metadata authorization is required")]
    Invalidated,
    #[error("content cache synchronization is unavailable")]
    Unavailable,
    #[error(transparent)]
    Content(#[from] ContentStoreError),
}

#[derive(Clone, Eq, PartialEq, Hash)]
struct CacheKey {
    tenant_id: Option<TenantId>,
    identity: CacheIdentity,
}

/// Bytes are named by the exact reference and its authorized row versions,
/// material by every dependency's digest: neither value can ever change.
impl ImmutableKey for CacheKey {}

#[derive(Clone, Eq, PartialEq, Hash)]
enum CacheIdentity {
    Bytes {
        reference: ContentRef,
        version: ContentVersion,
    },
    Material {
        purpose: &'static str,
        digest: Sha256,
        type_id: TypeId,
    },
}

#[derive(Clone)]
enum CacheValue {
    Bytes(Arc<[u8]>),
    Material(Arc<dyn Any + Send + Sync>),
}

struct Fences {
    /// Incremented by every invalidation; generations capture it.
    sequence: u64,
    /// Sequence of the last [`VerifiedContentCache::clear`].
    cleared_at: u64,
    /// Sequence of the last invalidation of a tenant in each stripe.
    tenant_invalidated_at: [u64; FENCE_STRIPES],
}

impl Fences {
    fn admit_tenant(&self, read: &ContentCacheRead) -> bool {
        self.cleared_at <= read.generation.at
            && self.tenant_invalidated_at[stripe(read.tenant_id)] <= read.generation.at
    }
}

fn stripe(tenant_id: TenantId) -> usize {
    let mut hasher = DefaultHasher::new();
    tenant_id.hash(&mut hasher);
    usize::try_from(hasher.finish() % FENCE_STRIPES as u64).unwrap_or_default()
}

/// Shared by clones of one storage adapter. Dropping this cache loses no facts.
pub struct VerifiedContentCache {
    max_bytes: usize,
    max_entries: usize,
    instance: Arc<()>,
    /// `None` when either limit is zero: reads succeed and nothing is kept.
    entries: Option<ImmutableCache<CacheKey, CacheValue>>,
    /// Held across a fence check and the lookup or publication it admits, and
    /// across an invalidation's fence update and removal: a publication
    /// either precedes an invalidation (which then removes it) or is fenced.
    fences: Mutex<Fences>,
    material_hits: AtomicU64,
    material_misses: AtomicU64,
    invalidations: AtomicU64,
    // Fixed-memory admission stripes. Colliding identities only serialize;
    // they never share material or authority. No attacker-controlled key map.
    decode_locks: [tokio::sync::Mutex<()>; 64],
}

impl Debug for VerifiedContentCache {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("VerifiedContentCache")
            .field("max_bytes", &self.max_bytes)
            .field("max_entries", &self.max_entries)
            .finish_non_exhaustive()
    }
}

impl Default for VerifiedContentCache {
    fn default() -> Self {
        Self::new(DEFAULT_CONTENT_CACHE_BYTES, DEFAULT_MAX_ENTRIES)
    }
}

impl VerifiedContentCache {
    /// Zero in either limit disables retention without rejecting a valid read.
    #[must_use]
    pub fn new(max_bytes: usize, max_entries: usize) -> Self {
        let entries = NonZeroUsize::new(max_entries)
            .zip(NonZeroUsize::new(max_bytes))
            .map(|(entries, bytes)| ImmutableCache::new(ImmutableCacheBudget::new(entries, bytes)));
        Self {
            max_bytes,
            max_entries,
            instance: Arc::new(()),
            entries,
            fences: Mutex::new(Fences {
                sequence: 0,
                cleared_at: 0,
                tenant_invalidated_at: [0; FENCE_STRIPES],
            }),
            material_hits: AtomicU64::new(0),
            material_misses: AtomicU64::new(0),
            invalidations: AtomicU64::new(0),
            decode_locks: std::array::from_fn(|_| tokio::sync::Mutex::new(())),
        }
    }

    pub fn begin_read(&self, tenant_id: TenantId) -> Result<ContentCacheRead, ContentCacheError> {
        Ok(self.begin_generation()?.for_tenant(tenant_id))
    }

    pub fn begin_generation(&self) -> Result<ContentCacheGeneration, ContentCacheError> {
        Ok(ContentCacheGeneration {
            instance: Arc::clone(&self.instance),
            at: self.fences()?.sequence,
        })
    }

    /// The caller must have just authorized the exact reference at `version`,
    /// including its tenant, current deletion/retention state and storage
    /// identity, in the metadata read that returned `version`.
    pub fn get_after_authorization(
        &self,
        read: &ContentCacheRead,
        reference: &ContentRef,
        version: &ContentVersion,
    ) -> Result<Option<Arc<[u8]>>, ContentCacheError> {
        let _fences = self.admitted(read)?;
        let Some(entries) = &self.entries else {
            return Ok(None);
        };
        match entries.get(&bytes_key(read, reference, version)).as_deref() {
            None => Ok(None),
            Some(CacheValue::Bytes(bytes)) => Ok(Some(Arc::clone(bytes))),
            Some(CacheValue::Material(_)) => Err(ContentStoreError::Invariant.into()),
        }
    }

    /// Verifies immutable bytes outside the lock and keeps them under the
    /// authorized versions unless the read's tenant was invalidated since the
    /// read began. Over-budget objects are returned intact but not retained.
    pub fn publish_after_authorization(
        &self,
        read: &ContentCacheRead,
        reference: &ContentRef,
        version: &ContentVersion,
        bytes: Vec<u8>,
    ) -> Result<Arc<[u8]>, ContentCacheError> {
        verify_content(reference, &bytes)?;
        let weight = bytes
            .len()
            .checked_add(ENTRY_OVERHEAD_BYTES)
            .and_then(|value| value.checked_add(reference.media_type.as_str().len() * 2))
            .ok_or(ContentStoreError::TooLarge)?;
        let bytes: Arc<[u8]> = bytes.into();
        let _fences = self.admitted(read)?;
        let Some(entries) = &self.entries else {
            return Ok(bytes);
        };
        let kept = entries.insert(
            bytes_key(read, reference, version),
            CacheValue::Bytes(bytes),
            weight,
        );
        match kept.as_ref() {
            CacheValue::Bytes(bytes) => Ok(Arc::clone(bytes)),
            CacheValue::Material(_) => Err(ContentStoreError::Invariant.into()),
        }
    }

    /// Discards this tenant's bytes and material and fences the tenant's reads
    /// that began before it. Other tenants and public release material are
    /// untouched; a stripe collision only fences a concurrent read.
    pub fn invalidate_tenant(&self, tenant_id: TenantId) -> Result<(), ContentCacheError> {
        let mut fences = self.fences()?;
        fences.sequence += 1;
        fences.tenant_invalidated_at[stripe(tenant_id)] = fences.sequence;
        if let Some(entries) = &self.entries {
            entries.retain(|key| key.tenant_id != Some(tenant_id));
        }
        drop(fences);
        self.invalidations.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Discards everything, public release material included, and fences
    /// every tenant read that began before it.
    pub fn clear(&self) -> Result<(), ContentCacheError> {
        let mut fences = self.fences()?;
        fences.sequence += 1;
        fences.cleared_at = fences.sequence;
        if let Some(entries) = &self.entries {
            entries.retain(|_| false);
        }
        drop(fences);
        self.invalidations.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub fn stats(&self) -> Result<ContentCacheStats, ContentCacheError> {
        let retained = self
            .entries
            .as_ref()
            .map(ImmutableCache::stats)
            .unwrap_or_default();
        Ok(ContentCacheStats {
            entries: retained.entries,
            retained_bytes: retained.bytes,
            hits: retained.hits,
            misses: retained.misses,
            material_hits: self.material_hits.load(Ordering::Relaxed),
            material_misses: self.material_misses.load(Ordering::Relaxed),
            evictions: retained.evictions,
            invalidations: self.invalidations.load(Ordering::Relaxed),
        })
    }

    fn fences(&self) -> Result<MutexGuard<'_, Fences>, ContentCacheError> {
        self.fences
            .lock()
            .map_err(|_| ContentCacheError::Unavailable)
    }

    /// The fence lock, which the caller holds while it uses the entries, if
    /// no invalidation fenced `read` since it began.
    fn admitted(
        &self,
        read: &ContentCacheRead,
    ) -> Result<MutexGuard<'_, Fences>, ContentCacheError> {
        let fences = self.fences()?;
        if Arc::ptr_eq(&self.instance, &read.generation.instance) && fences.admit_tenant(read) {
            Ok(fences)
        } else {
            Err(ContentCacheError::Invalidated)
        }
    }
}

fn bytes_key(
    read: &ContentCacheRead,
    reference: &ContentRef,
    version: &ContentVersion,
) -> CacheKey {
    CacheKey {
        tenant_id: Some(read.tenant_id),
        identity: CacheIdentity::Bytes {
            reference: reference.clone(),
            version: version.clone(),
        },
    }
}

#[cfg(test)]
mod tests;
