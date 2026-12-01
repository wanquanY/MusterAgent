//! A supervised notification listener clears process memory promptly. A fresh
//! primary-database revision independently fences every read/publication, so a
//! lost notification can never authorize stale content. No detached task.
use super::{PostgresContentError, PostgresContentStore};
use musteragent_runtime_content::{ContentCacheError, ContentCacheStats, VerifiedContentCache};
use sqlx::postgres::PgListener;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

const INVALIDATION_CHANNEL: &str = "musteragent_content_invalidated";

#[cfg(test)]
#[path = "read/tests.rs"]
mod tests;

pub(super) struct ContentCacheState {
    /// Retains only while an invalidation watch is connected. The handle is
    /// the same for the life of the store, so a consumer composed before the
    /// watch connects starts and stops retaining with it.
    pub(super) bytes: Arc<VerifiedContentCache>,
    revision: Mutex<Option<i64>>,
}

impl Default for ContentCacheState {
    fn default() -> Self {
        Self {
            bytes: Arc::new(VerifiedContentCache::suspended()),
            revision: Mutex::new(None),
        }
    }
}

impl ContentCacheState {
    pub(super) fn observe(&self, revision: i64) -> Result<(), ContentCacheError> {
        let mut known = self
            .revision
            .lock()
            .map_err(|_| ContentCacheError::Unavailable)?;
        if revision <= 0 {
            return Err(ContentCacheError::Unavailable);
        }
        match *known {
            Some(old) if old > revision => return Err(ContentCacheError::Invalidated),
            Some(old) if old < revision => {
                self.bytes.clear()?;
                *known = Some(revision);
                return Err(ContentCacheError::Invalidated);
            }
            _ => {
                *known = Some(revision);
            }
        }
        Ok(())
    }

    /// Records that a clear already covers every deletion up to `revision`,
    /// so the first read that observes it does not clear again. A second
    /// clear would only fence reads that began after the first one, and
    /// their authorization already postdates that deletion.
    fn cleared_through(&self, revision: i64) -> Result<(), ContentCacheError> {
        let mut known = self
            .revision
            .lock()
            .map_err(|_| ContentCacheError::Unavailable)?;
        if revision > 0 && known.is_none_or(|old| old < revision) {
            *known = Some(revision);
        }
        Ok(())
    }
}

pub struct PostgresContentCacheWatch {
    listener: PgListener,
    pool: sqlx::PgPool,
    state: Arc<ContentCacheState>,
}

impl Drop for PostgresContentCacheWatch {
    fn drop(&mut self) {
        let _ = self.state.bytes.suspend_retention();
    }
}

impl PostgresContentCacheWatch {
    pub async fn run(
        mut self,
        cancellation: CancellationToken,
    ) -> Result<(), PostgresContentError> {
        loop {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return Ok(()),
                notification = self.listener.try_recv() => {
                    // try_recv surfaces a reconnect gap as None. Both a
                    // notification and a gap clear late-publication tokens.
                    let notified = notification?.is_some();
                    self.state.bytes.clear()?;
                    if notified {
                        // Every notification comes from the trigger that also
                        // advanced the revision. A deletion committed after
                        // this clear has its own notification still queued.
                        let revision: i64 = sqlx::query_scalar(
                            "SELECT revision FROM artifact.content_cache_revision WHERE singleton",
                        )
                        .fetch_one(&self.pool)
                        .await?;
                        self.state.cleared_through(revision)?;
                    }
                }
            }
        }
    }
}

impl PostgresContentStore {
    pub async fn run_cache_invalidation(&self, cancellation: CancellationToken) {
        loop {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return,
                result = async {
                    self.connect_cache_watch().await?.run(cancellation.clone()).await
                } => {
                    if result.is_err() {
                        tracing::warn!("Content cache invalidation listener unavailable; authoritative uncached reads remain active");
                    }
                }
            }
            tokio::select! {
                () = cancellation.cancelled() => return,
                () = tokio::time::sleep(std::time::Duration::from_secs(1)) => (),
            }
        }
    }

    pub async fn connect_cache_watch(
        &self,
    ) -> Result<PostgresContentCacheWatch, PostgresContentError> {
        let mut listener = PgListener::connect_with(&self.pool).await?;
        listener.listen(INVALIDATION_CHANNEL).await?;
        self.content_cache.bytes.resume_retention()?;
        Ok(PostgresContentCacheWatch {
            listener,
            pool: self.pool.clone(),
            state: self.content_cache.clone(),
        })
    }

    pub fn cache_stats(&self) -> Result<ContentCacheStats, PostgresContentError> {
        self.content_cache.bytes.stats().map_err(Into::into)
    }
}
