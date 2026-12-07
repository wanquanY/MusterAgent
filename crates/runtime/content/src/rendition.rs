//! Model-facing image rendition port.
//!
//! Renditions are content-addressed derived objects stored in the same
//! [`crate::ContentStore`] as their source image. They inherit authorization
//! from the source image and never appear in user file lists or downloads.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use musteragent_content_ref::{ContentRef, MediaType};
use musteragent_identity::{ContentId, TenantId};
use musteragent_runtime_contract::ApplicationFuture;
use thiserror::Error;
use tokio::sync::{mpsc, watch};

/// Normative profile key for the v1 model-facing image rendition contract.
pub const MODEL_IMAGE_V1_PROFILE: &str = "model-image@1";

/// Versioned profile governing how a source image is normalized for models.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum ModelImageRenditionProfile {
    ModelImageV1,
}

impl ModelImageRenditionProfile {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ModelImageV1 => MODEL_IMAGE_V1_PROFILE,
        }
    }

    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            MODEL_IMAGE_V1_PROFILE => Some(Self::ModelImageV1),
            _ => None,
        }
    }
}

/// Ready model-facing rendition metadata carried in context material.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ModelImageRendition {
    pub content_ref: ContentRef,
    pub width: u32,
    pub height: u32,
}

/// Outcome persisted per `(tenant_id, source_content_id, profile)`.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ModelImageRenditionEntry {
    /// A valid rendition exists (which may be the source `ContentRef` itself
    /// when the source already satisfies every profile constraint).
    Ready(ModelImageRendition),
    /// The source bytes could not be decoded or exceeded decode limits.
    Unsupported,
}

/// Pure encoder output before persistence into a [`crate::ContentStore`].
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ModelImageEncoded {
    /// Source already meets every constraint (format, size, dimensions,
    /// orientation, color space, no metadata); reuse source without copying.
    SameAsSource { width: u32, height: u32 },
    /// Newly encoded normalized image bytes ready to persist.
    Encoded {
        media_type: MediaType,
        bytes: Vec<u8>,
        width: u32,
        height: u32,
    },
    /// Undecodable, unsupported format (e.g. HEIC/AVIF), or exceeds decode caps.
    Unsupported,
}

/// Scheduling priority for rendition encoding.
///
/// Foreground Run material loads must never queue behind background upload
/// hooks or historical backfills.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Default)]
pub enum ModelImageEncodePriority {
    #[default]
    Foreground,
    Background,
}

/// Lazy source-byte loader invoked only after the encoder has validated the
/// declared byte length and acquired a heavy-compute permit.
pub type LoadSourceBytes<'a> = Box<
    dyn FnOnce() -> ApplicationFuture<'a, Result<Vec<u8>, ModelImageRenditionError>> + Send + 'a,
>;

/// Pure image normalization port injected into rendition stores.
pub trait ModelImageEncoder: Send + Sync {
    fn encode<'a>(
        &'a self,
        profile: ModelImageRenditionProfile,
        source: &'a ContentRef,
        priority: ModelImageEncodePriority,
        load_bytes: LoadSourceBytes<'a>,
    ) -> ApplicationFuture<'a, Result<ModelImageEncoded, ModelImageRenditionError>>;
}

/// Typed integrity-violation reason recorded on quarantined derived rendition
/// rows and emitted on error-level `media.rendition.integrity_violation`
/// telemetry.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum ModelImageRenditionIntegrityReason {
    /// Persisted rendition row or joined rendition metadata is malformed.
    CorruptRow,
    /// Persisted `Ready` row points to a missing or tombstoned derived
    /// rendition object while its source image is still live.
    MissingRenditionContent,
    /// Derived rendition bytes failed length verification.
    LengthMismatch,
    /// Derived rendition bytes failed SHA-256 verification.
    HashMismatch,
    /// Derived rendition `ContentId` collided with an existing incompatible
    /// content object.
    IdentityConflict,
    /// Derived rendition storage violated an internal invariant.
    StorageInvariant,
}

impl ModelImageRenditionIntegrityReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CorruptRow => "corrupt_row",
            Self::MissingRenditionContent => "missing_rendition_content",
            Self::LengthMismatch => "length_mismatch",
            Self::HashMismatch => "hash_mismatch",
            Self::IdentityConflict => "identity_conflict",
            Self::StorageInvariant => "storage_invariant",
        }
    }

    /// Maps integrity-related [`crate::ContentStoreError`] variants returned
    /// while reading or writing a derived rendition into a typed quarantine
    /// reason. Returns `None` for non-integrity errors (such as transient
    /// `Unavailable` or `Unauthorized`).
    #[must_use]
    pub const fn from_rendition_content_error(error: crate::ContentStoreError) -> Option<Self> {
        match error {
            crate::ContentStoreError::NotFound => Some(Self::MissingRenditionContent),
            crate::ContentStoreError::LengthMismatch => Some(Self::LengthMismatch),
            crate::ContentStoreError::HashMismatch => Some(Self::HashMismatch),
            crate::ContentStoreError::IdentityConflict => Some(Self::IdentityConflict),
            crate::ContentStoreError::Invariant => Some(Self::StorageInvariant),
            crate::ContentStoreError::Unauthorized
            | crate::ContentStoreError::Unavailable
            | crate::ContentStoreError::TooLarge => None,
        }
    }
}

impl std::fmt::Display for ModelImageRenditionIntegrityReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Error, Copy, Clone, Eq, PartialEq)]
pub enum ModelImageRenditionError {
    #[error("source image content was not found")]
    NotFound,
    #[error("source image content is not authorized for this tenant")]
    Unauthorized,
    #[error("model image rendition storage is temporarily unavailable")]
    Unavailable,
    #[error("source image content failed integrity verification")]
    SourceCorrupt,
    #[error("derived model image rendition failed integrity verification")]
    Corrupt,
}

impl ModelImageRenditionError {
    /// Maps a [`crate::ContentStoreError`] returned when reading/verifying the
    /// authoritative **source** image. Integrity failures become
    /// [`Self::SourceCorrupt`] so callers fail closed.
    #[must_use]
    pub const fn from_source_content_error(error: crate::ContentStoreError) -> Self {
        match error {
            crate::ContentStoreError::NotFound => Self::NotFound,
            crate::ContentStoreError::Unauthorized => Self::Unauthorized,
            crate::ContentStoreError::Unavailable | crate::ContentStoreError::TooLarge => {
                Self::Unavailable
            }
            crate::ContentStoreError::LengthMismatch
            | crate::ContentStoreError::HashMismatch
            | crate::ContentStoreError::IdentityConflict
            | crate::ContentStoreError::Invariant => Self::SourceCorrupt,
        }
    }

    /// Maps a [`crate::ContentStoreError`] returned when storing or verifying a
    /// **derived** rendition. Integrity failures become [`Self::Corrupt`] so
    /// the rendition can be quarantined/re-derived or degraded without failing
    /// the user's Run.
    #[must_use]
    pub const fn from_rendition_content_error(error: crate::ContentStoreError) -> Self {
        match error {
            crate::ContentStoreError::NotFound => Self::NotFound,
            crate::ContentStoreError::Unauthorized => Self::Unauthorized,
            crate::ContentStoreError::Unavailable | crate::ContentStoreError::TooLarge => {
                Self::Unavailable
            }
            crate::ContentStoreError::LengthMismatch
            | crate::ContentStoreError::HashMismatch
            | crate::ContentStoreError::IdentityConflict
            | crate::ContentStoreError::Invariant => Self::Corrupt,
        }
    }
}

/// Reason a derived model-image rendition degraded to the original source image.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum ModelImageDegradationReason {
    Unavailable,
    RenditionCorrupt,
}

/// Resolved model-facing image produced by the single degradation rule shared
/// by the context planner and `vision_analyze`.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ResolvedModelImage {
    /// A ready model-facing rendition (which may share the source `ContentId`
    /// when the source already satisfied every profile constraint).
    Rendition(ModelImageRendition),
    /// No usable rendition was available (`None`, `Unavailable`, or
    /// quarantined/`Corrupt`); the caller uses the original source image within
    /// the wire budget.
    Original {
        content_ref: ContentRef,
        degraded: Option<ModelImageDegradationReason>,
    },
    /// The source image could not be decoded or exceeded decode limits.
    Unsupported,
}

/// Applies the single resolution rule to a pre-fetched rendition entry.
#[must_use]
pub fn resolve_model_image_entry(
    source: &ContentRef,
    entry: Option<&ModelImageRenditionEntry>,
) -> ResolvedModelImage {
    match entry {
        Some(ModelImageRenditionEntry::Ready(rendition)) => {
            ResolvedModelImage::Rendition(rendition.clone())
        }
        Some(ModelImageRenditionEntry::Unsupported) => ResolvedModelImage::Unsupported,
        None => ResolvedModelImage::Original {
            content_ref: source.clone(),
            degraded: None,
        },
    }
}

/// Single rendition resolution owner shared by context material loading and
/// `vision_analyze`.
///
/// - `Ok(Ready(r))` -> `Ok(ResolvedModelImage::Rendition(r))`
/// - `Ok(Unsupported)` -> `Ok(ResolvedModelImage::Unsupported)`
/// - `Err(Unavailable | Corrupt)` (including a quarantined rendition) ->
///   degrades to `Ok(ResolvedModelImage::Original { content_ref, degraded })`;
/// - `Err(SourceCorrupt | NotFound | Unauthorized)` -> returned to the caller.
pub async fn resolve_model_image_rendition(
    renditions: Option<&dyn ModelImageRenditions>,
    tenant_id: TenantId,
    source: &ContentRef,
    profile: ModelImageRenditionProfile,
    priority: ModelImageEncodePriority,
) -> Result<ResolvedModelImage, ModelImageRenditionError> {
    let Some(store) = renditions else {
        return Ok(ResolvedModelImage::Original {
            content_ref: source.clone(),
            degraded: None,
        });
    };
    match store
        .ensure_with_priority(tenant_id, source, profile, priority)
        .await
    {
        Ok(entry) => Ok(resolve_model_image_entry(source, Some(&entry))),
        Err(ModelImageRenditionError::Corrupt) => Ok(ResolvedModelImage::Original {
            content_ref: source.clone(),
            degraded: Some(ModelImageDegradationReason::RenditionCorrupt),
        }),
        Err(ModelImageRenditionError::Unavailable) => Ok(ResolvedModelImage::Original {
            content_ref: source.clone(),
            degraded: Some(ModelImageDegradationReason::Unavailable),
        }),
        Err(
            error @ (ModelImageRenditionError::SourceCorrupt
            | ModelImageRenditionError::NotFound
            | ModelImageRenditionError::Unauthorized),
        ) => Err(error),
    }
}

/// Persistent index and generator for model-facing image renditions.
pub trait ModelImageRenditions: Send + Sync {
    /// Returns the existing rendition for `(tenant_id, source, profile)` or
    /// generates and indexes it idempotently at foreground priority.
    fn ensure<'a>(
        &'a self,
        tenant_id: TenantId,
        source: &'a ContentRef,
        profile: ModelImageRenditionProfile,
    ) -> ApplicationFuture<'a, Result<ModelImageRenditionEntry, ModelImageRenditionError>> {
        self.ensure_with_priority(
            tenant_id,
            source,
            profile,
            ModelImageEncodePriority::Foreground,
        )
    }

    /// Returns the existing rendition for `(tenant_id, source, profile)` or
    /// generates and indexes it idempotently with explicit scheduling priority.
    fn ensure_with_priority<'a>(
        &'a self,
        tenant_id: TenantId,
        source: &'a ContentRef,
        profile: ModelImageRenditionProfile,
        priority: ModelImageEncodePriority,
    ) -> ApplicationFuture<'a, Result<ModelImageRenditionEntry, ModelImageRenditionError>>;

    /// Reads an already indexed rendition without decoding or writing bytes.
    fn lookup<'a>(
        &'a self,
        tenant_id: TenantId,
        source_content_id: ContentId,
        profile: ModelImageRenditionProfile,
    ) -> ApplicationFuture<'a, Result<Option<ModelImageRenditionEntry>, ModelImageRenditionError>>;

    /// Batch metadata lookup for multiple source images in one tenant.
    fn lookup_batch<'a>(
        &'a self,
        tenant_id: TenantId,
        source_content_ids: &'a [ContentId],
        profile: ModelImageRenditionProfile,
    ) -> ApplicationFuture<
        'a,
        Result<BTreeMap<ContentId, ModelImageRenditionEntry>, ModelImageRenditionError>,
    > {
        Box::pin(async move {
            let mut entries = BTreeMap::new();
            for &content_id in source_content_ids {
                if let Some(entry) = self.lookup(tenant_id, content_id, profile).await? {
                    entries.insert(content_id, entry);
                }
            }
            Ok(entries)
        })
    }

    /// Marks the active rendition row for `(tenant_id, source_content_id, profile)`
    /// as quarantined (excluded from lookups, retained for audit) and emits an
    /// error-level `media.rendition.integrity_violation` telemetry event.
    ///
    /// Returns `Ok(true)` if an active row was quarantined, `Ok(false)` if none
    /// was active.
    fn quarantine<'a>(
        &'a self,
        tenant_id: TenantId,
        source_content_id: ContentId,
        profile: ModelImageRenditionProfile,
        reason: ModelImageRenditionIntegrityReason,
    ) -> ApplicationFuture<'a, Result<bool, ModelImageRenditionError>> {
        let _ = (tenant_id, source_content_id, profile, reason);
        Box::pin(async { Ok(false) })
    }
}

type FlightKey = (TenantId, ContentId, ModelImageRenditionProfile);
type FlightOutcome = Result<ModelImageRenditionEntry, ModelImageRenditionError>;

/// Process-local single-flight coordinator for in-flight rendition builds keyed
/// by `(tenant_id, source_content_id, profile)`.
///
/// This holds no cached values: each entry exists only while a leader future is
/// actively executing and is removed unconditionally on completion, panic, or
/// cancellation. Followers waiting on a cancelled leader automatically re-enter
/// and become the next leader.
#[derive(Debug, Default)]
pub struct RenditionFlightCoordinator {
    in_flight: Mutex<HashMap<FlightKey, watch::Receiver<Option<FlightOutcome>>>>,
}

struct FlightLeaderGuard<'a> {
    coordinator: &'a RenditionFlightCoordinator,
    key: FlightKey,
    sender: Option<watch::Sender<Option<FlightOutcome>>>,
}

impl FlightLeaderGuard<'_> {
    fn finish(mut self, outcome: FlightOutcome) {
        self.remove_entry();
        if let Some(sender) = self.sender.take() {
            let _ = sender.send(Some(outcome));
        }
    }

    fn remove_entry(&self) {
        let mut guard = self
            .coordinator
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.remove(&self.key);
    }
}

impl Drop for FlightLeaderGuard<'_> {
    fn drop(&mut self) {
        if self.sender.is_some() {
            self.remove_entry();
        }
    }
}

impl RenditionFlightCoordinator {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Executes `work` at most once concurrently per `(tenant_id, source_content_id, profile)`.
    pub async fn run<F, Fut>(
        &self,
        tenant_id: TenantId,
        source_content_id: ContentId,
        profile: ModelImageRenditionProfile,
        mut work: F,
    ) -> FlightOutcome
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = FlightOutcome>,
    {
        let key = (tenant_id, source_content_id, profile);
        loop {
            let role = {
                let mut guard = self
                    .in_flight
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(receiver) = guard.get(&key) {
                    Err(receiver.clone())
                } else {
                    let (sender, receiver) = watch::channel(None);
                    guard.insert(key, receiver);
                    Ok(FlightLeaderGuard {
                        coordinator: self,
                        key,
                        sender: Some(sender),
                    })
                }
            };
            match role {
                Ok(leader) => {
                    let outcome = work().await;
                    leader.finish(outcome.clone());
                    return outcome;
                }
                Err(mut receiver) => loop {
                    if let Some(outcome) = receiver.borrow_and_update().clone() {
                        return outcome;
                    }
                    if receiver.changed().await.is_err() {
                        break;
                    }
                },
            }
        }
    }
}

/// Bounded capacity of the background historical rendition backfill queue.
pub const MODEL_IMAGE_RENDITION_BACKFILL_QUEUE_CAPACITY: usize = 64;

#[derive(Debug, Clone)]
struct BackfillWorkItem {
    tenant_id: TenantId,
    source: ContentRef,
    profile: ModelImageRenditionProfile,
}

/// Non-blocking enqueue handle used by foreground Run material loads to hand
/// missing historical images off to bounded background rendition generation.
#[derive(Debug, Clone)]
pub struct ModelImageRenditionBackfillSender {
    sender: mpsc::Sender<BackfillWorkItem>,
}

impl ModelImageRenditionBackfillSender {
    /// Enqueues missing historical images without blocking. Items beyond the
    /// bounded queue capacity are dropped cleanly and rediscovered on a later
    /// pass. Returns the number of items accepted into the queue.
    #[must_use]
    pub fn enqueue(
        &self,
        tenant_id: TenantId,
        sources: Vec<ContentRef>,
        profile: ModelImageRenditionProfile,
    ) -> usize {
        let mut accepted = 0usize;
        for source in sources {
            match self.sender.try_send(BackfillWorkItem {
                tenant_id,
                source,
                profile,
            }) {
                Ok(()) => accepted += 1,
                Err(mpsc::error::TrySendError::Full(_) | mpsc::error::TrySendError::Closed(_)) => {
                    break;
                }
            }
        }
        accepted
    }
}

/// Lifecycle-owned worker draining missing historical images serially at
/// [`ModelImageEncodePriority::Background`] priority.
#[derive(Debug)]
pub struct ModelImageRenditionBackfillWorker {
    receiver: mpsc::Receiver<BackfillWorkItem>,
}

impl ModelImageRenditionBackfillWorker {
    /// Drains queued backfill items until `shutdown` completes or all senders
    /// are dropped.
    pub async fn run_until<F>(mut self, renditions: Arc<dyn ModelImageRenditions>, shutdown: F)
    where
        F: std::future::Future<Output = ()>,
    {
        tokio::pin!(shutdown);
        loop {
            let item = tokio::select! {
                biased;
                () = &mut shutdown => break,
                next = self.receiver.recv() => match next {
                    Some(item) => item,
                    None => break,
                },
            };
            let _ = renditions
                .ensure_with_priority(
                    item.tenant_id,
                    &item.source,
                    item.profile,
                    ModelImageEncodePriority::Background,
                )
                .await;
        }
    }
}

/// Creates a bounded background backfill queue pair for historical images.
#[must_use]
pub fn model_image_rendition_backfill_queue() -> (
    ModelImageRenditionBackfillSender,
    ModelImageRenditionBackfillWorker,
) {
    let (sender, receiver) = mpsc::channel(MODEL_IMAGE_RENDITION_BACKFILL_QUEUE_CAPACITY);
    (
        ModelImageRenditionBackfillSender { sender },
        ModelImageRenditionBackfillWorker { receiver },
    )
}

/// Returns `true` when `media_type` has an `image/*` primary type (ignoring
/// optional MIME parameters such as `;charset=...`).
#[must_use]
pub fn is_image_media_type(media_type: &MediaType) -> bool {
    media_type
        .as_str()
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
        .starts_with("image/")
}

#[cfg(test)]
mod flight_tests {
    use super::*;
    use musteragent_content_ref::Sha256;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    fn sample_entry() -> ModelImageRenditionEntry {
        ModelImageRenditionEntry::Ready(ModelImageRendition {
            content_ref: ContentRef {
                content_id: ContentId::generate(),
                media_type: MediaType::new("image/jpeg").expect("media"),
                byte_length: 1024,
                sha256: Sha256::digest(b"rendition"),
            },
            width: 100,
            height: 80,
        })
    }

    #[tokio::test]
    async fn single_flight_deduplicates_concurrent_callers_for_same_key() {
        let coordinator = RenditionFlightCoordinator::new();
        let tenant = TenantId::generate();
        let source = ContentId::generate();
        let runs = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let expected = sample_entry();

        let first = {
            let coordinator = Arc::clone(&coordinator);
            let runs = Arc::clone(&runs);
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            let expected = expected.clone();
            tokio::spawn(async move {
                coordinator
                    .run(
                        tenant,
                        source,
                        ModelImageRenditionProfile::ModelImageV1,
                        || {
                            let runs = Arc::clone(&runs);
                            let started = Arc::clone(&started);
                            let release = Arc::clone(&release);
                            let expected = expected.clone();
                            async move {
                                runs.fetch_add(1, Ordering::SeqCst);
                                started.notify_one();
                                release.notified().await;
                                Ok(expected)
                            }
                        },
                    )
                    .await
            })
        };

        started.notified().await;

        let second = {
            let coordinator = Arc::clone(&coordinator);
            let runs = Arc::clone(&runs);
            tokio::spawn(async move {
                coordinator
                    .run(
                        tenant,
                        source,
                        ModelImageRenditionProfile::ModelImageV1,
                        || {
                            let runs = Arc::clone(&runs);
                            async move {
                                runs.fetch_add(1, Ordering::SeqCst);
                                Ok(ModelImageRenditionEntry::Unsupported)
                            }
                        },
                    )
                    .await
            })
        };

        tokio::task::yield_now().await;
        release.notify_waiters();

        assert_eq!(first.await.expect("first join"), Ok(expected.clone()));
        assert_eq!(second.await.expect("second join"), Ok(expected));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cancelled_leader_cleans_up_and_promotes_waiting_follower() {
        let coordinator = RenditionFlightCoordinator::new();
        let tenant = TenantId::generate();
        let source = ContentId::generate();
        let runs = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let expected = sample_entry();

        let leader = {
            let coordinator = Arc::clone(&coordinator);
            let runs = Arc::clone(&runs);
            let started = Arc::clone(&started);
            tokio::spawn(async move {
                coordinator
                    .run(
                        tenant,
                        source,
                        ModelImageRenditionProfile::ModelImageV1,
                        || {
                            let runs = Arc::clone(&runs);
                            let started = Arc::clone(&started);
                            async move {
                                runs.fetch_add(1, Ordering::SeqCst);
                                started.notify_one();
                                std::future::pending::<FlightOutcome>().await
                            }
                        },
                    )
                    .await
            })
        };

        started.notified().await;

        let follower = {
            let coordinator = Arc::clone(&coordinator);
            let runs = Arc::clone(&runs);
            let expected = expected.clone();
            tokio::spawn(async move {
                coordinator
                    .run(
                        tenant,
                        source,
                        ModelImageRenditionProfile::ModelImageV1,
                        || {
                            let runs = Arc::clone(&runs);
                            let expected = expected.clone();
                            async move {
                                runs.fetch_add(1, Ordering::SeqCst);
                                Ok(expected)
                            }
                        },
                    )
                    .await
            })
        };

        tokio::task::yield_now().await;
        leader.abort();
        let _ = leader.await;

        assert_eq!(follower.await.expect("follower join"), Ok(expected));
        assert_eq!(runs.load(Ordering::SeqCst), 2);
    }
}
