//! A Run's sealed Snapshot as every reader receives it.
//!
//! A sealed Snapshot is stored as two parts. The **body** holds everything that
//! does not depend on the Run (tools, schemas, Skills, prompt sections, policy,
//! discovery, application catalogs) and is addressed by its SHA-256 within its
//! tenant, so every Run of the same Agent version and inputs shares one body.
//! The **envelope** holds the Run's own values: the model routes with their
//! per-Run credential grant refs. The Run's `content_hash` stays the digest of
//! the canonical encoding of the whole content, which the two parts rebuild
//! byte for byte.
//!
//! A store loads a Run's Snapshot once per Attempt through its single accessor
//! (`load_sealed_snapshot`) and hands the decoded [`SealedRunSnapshot`] to
//! every port as an `Arc`. Process memory keeps only values whose key names
//! them forever ([`ImmutableCache`]): verified body bytes by
//! [`SnapshotBodyKey`], and decoded Snapshots by [`SealedSnapshotRef`], the
//! identity of an immutable Snapshot row.

use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};

use musteragent_content_ref::Sha256;
use musteragent_identity::{RuntimeSnapshotId, TenantId};
use musteragent_runtime_contract::immutable_cache::{
    ImmutableCache, ImmutableCacheBudget, ImmutableCacheStats, ImmutableKey,
};

use crate::{RuntimeSnapshotContent, SnapshotContractError};

/// The content address of a shared Snapshot body, scoped by its tenant.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub struct SnapshotBodyKey {
    pub tenant_id: TenantId,
    pub body_sha256: Sha256,
}

impl ImmutableKey for SnapshotBodyKey {}

/// The identity of one immutable Runtime Snapshot row. A reader's fenced
/// statement selects these three values; the decoded Snapshot they name is the
/// same for every reader and every replica.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub struct SealedSnapshotRef {
    pub tenant_id: TenantId,
    pub runtime_snapshot_id: RuntimeSnapshotId,
    pub content_hash: Sha256,
}

impl ImmutableKey for SealedSnapshotRef {}

/// The encoded parts a store keeps for one sealed Snapshot.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct EncodedSnapshotParts {
    /// Digest of the canonical encoding of the whole content.
    pub content_hash: Sha256,
    pub body_sha256: Sha256,
    pub body: Vec<u8>,
    pub envelope: Vec<u8>,
}

/// A Run's decoded, sealed-validated Snapshot. Built once per Run in a
/// process; every port of an Attempt receives it as `Arc<SealedRunSnapshot>`.
#[derive(Debug, PartialEq)]
pub struct SealedRunSnapshot {
    reference: SealedSnapshotRef,
    content: Arc<RuntimeSnapshotContent>,
}

impl SealedRunSnapshot {
    /// Accepts content decoded from bytes the caller already proved to hash to
    /// `reference.content_hash`. Sealed validation runs here, exactly once.
    pub fn new(
        reference: SealedSnapshotRef,
        content: RuntimeSnapshotContent,
    ) -> Result<Self, SnapshotContractError> {
        content.validate_sealed()?;
        Ok(Self {
            reference,
            content: Arc::new(content),
        })
    }

    #[must_use]
    pub const fn reference(&self) -> SealedSnapshotRef {
        self.reference
    }

    #[must_use]
    pub const fn runtime_snapshot_id(&self) -> RuntimeSnapshotId {
        self.reference.runtime_snapshot_id
    }

    #[must_use]
    pub const fn content_hash(&self) -> Sha256 {
        self.reference.content_hash
    }

    #[must_use]
    pub const fn tenant_id(&self) -> TenantId {
        self.reference.tenant_id
    }

    #[must_use]
    pub fn content(&self) -> &RuntimeSnapshotContent {
        &self.content
    }

    /// The decoded content for a consumer that keeps it beside other material.
    #[must_use]
    pub fn shared_content(&self) -> Arc<RuntimeSnapshotContent> {
        Arc::clone(&self.content)
    }
}

const MIB: usize = 1024 * 1024;
const BODY_ENTRIES: usize = 256;
const BODY_BYTES: usize = 256 * MIB;
const SEALED_ENTRIES: usize = 512;
const SEALED_BYTES: usize = 768 * MIB;
/// Decoded content occupies a few times its encoding (owned strings, vectors
/// and the per-Tool schema bytes); the budget counts it at this ratio.
pub const DECODED_SNAPSHOT_SIZE_FACTOR: usize = 3;

/// The process memory every Snapshot store of this process shares.
pub struct SnapshotCaches {
    bodies: ImmutableCache<SnapshotBodyKey, Vec<u8>>,
    sealed: ImmutableCache<SealedSnapshotRef, SealedRunSnapshot>,
}

impl SnapshotCaches {
    #[must_use]
    pub fn new(bodies: ImmutableCacheBudget, sealed: ImmutableCacheBudget) -> Self {
        Self {
            bodies: ImmutableCache::new(bodies),
            sealed: ImmutableCache::new(sealed),
        }
    }

    /// The caches shared by every store in this process.
    pub fn global() -> &'static Self {
        static CACHES: OnceLock<SnapshotCaches> = OnceLock::new();
        CACHES.get_or_init(|| {
            Self::new(
                budget(BODY_ENTRIES, BODY_BYTES),
                budget(SEALED_ENTRIES, SEALED_BYTES),
            )
        })
    }

    /// Verified body bytes by their content address.
    #[must_use]
    pub fn body(&self, key: &SnapshotBodyKey) -> Option<Arc<Vec<u8>>> {
        self.bodies.get(key)
    }

    /// Keeps body bytes the caller proved to hash to `key.body_sha256`.
    pub fn keep_body(&self, key: SnapshotBodyKey, body: Vec<u8>) -> Arc<Vec<u8>> {
        let bytes = body.len();
        self.bodies.insert(key, body, bytes)
    }

    #[must_use]
    pub fn sealed(&self, reference: &SealedSnapshotRef) -> Option<Arc<SealedRunSnapshot>> {
        self.sealed.get(reference)
    }

    /// Keeps a decoded Snapshot whose canonical encoding was `encoded_len`
    /// bytes; returns the value the cache now holds for its reference.
    pub fn keep_sealed(
        &self,
        snapshot: SealedRunSnapshot,
        encoded_len: usize,
    ) -> Arc<SealedRunSnapshot> {
        self.sealed.insert(
            snapshot.reference(),
            snapshot,
            encoded_len.saturating_mul(DECODED_SNAPSHOT_SIZE_FACTOR),
        )
    }

    /// Drops everything of a tenant whose Snapshots were erased.
    pub fn forget_tenant(&self, tenant_id: TenantId) {
        self.bodies.retain(|key| key.tenant_id != tenant_id);
        self.sealed.retain(|key| key.tenant_id != tenant_id);
    }

    #[must_use]
    pub fn body_stats(&self) -> ImmutableCacheStats {
        self.bodies.stats()
    }

    #[must_use]
    pub fn sealed_stats(&self) -> ImmutableCacheStats {
        self.sealed.stats()
    }
}

fn budget(entries: usize, bytes: usize) -> ImmutableCacheBudget {
    ImmutableCacheBudget::new(
        NonZeroUsize::new(entries).unwrap_or(NonZeroUsize::MIN),
        NonZeroUsize::new(bytes).unwrap_or(NonZeroUsize::MIN),
    )
}
