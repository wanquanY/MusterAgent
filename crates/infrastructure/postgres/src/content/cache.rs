//! Process memory needs no revocation to stay correct: every read authorizes
//! its references in its own metadata statement and serves cached bytes only
//! under the row versions that statement returned (`read.rs`). Erasure only
//! has to free memory, so each statement that deletes a tenant's content, or
//! takes it out of READY, notifies that tenant's id once, and every process
//! drops that tenant's entries. The listener runs no query, and no other
//! tenant's entries or public release material are touched.
use super::{PostgresContentError, PostgresContentStore};
use musteragent_identity::TenantId;
use musteragent_runtime_content::{ContentCacheStats, VerifiedContentCache};
use sqlx::postgres::PgListener;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Written by `artifact.notify_content_erased` and
/// `artifact.notify_content_retired` (migration 0009).
const ERASURE_CHANNEL: &str = "musteragent_content_erased";
/// How often a connected watch reports the cache counters.
const COUNTERS_INTERVAL: Duration = Duration::from_secs(60);

#[cfg(test)]
#[path = "read/tests.rs"]
mod tests;

pub struct PostgresContentCacheWatch {
    listener: PgListener,
    cache: Arc<VerifiedContentCache>,
}

impl PostgresContentCacheWatch {
    pub async fn run(
        mut self,
        cancellation: CancellationToken,
    ) -> Result<(), PostgresContentError> {
        let mut counters = tokio::time::interval(COUNTERS_INTERVAL);
        counters.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut reported = self.cache.stats()?;
        loop {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return Ok(()),
                notification = self.listener.try_recv() => match notification? {
                    Some(notification) => self.erased(notification.payload())?,
                    // A reconnect gap may have lost an erasure: drop every
                    // entry rather than keep erased bytes in memory.
                    None => self.cache.clear()?,
                },
                _ = counters.tick() => reported = report_counters(&self.cache, reported)?,
            }
        }
    }

    fn erased(&self, payload: &str) -> Result<(), PostgresContentError> {
        match uuid::Uuid::parse_str(payload)
            .ok()
            .and_then(|tenant| TenantId::from_uuid(tenant).ok())
        {
            Some(tenant) => self.cache.invalidate_tenant(tenant)?,
            None => self.cache.clear()?,
        }
        Ok(())
    }
}

/// Logs the counters' growth since the last report, only when the cache was used.
fn report_counters(
    cache: &VerifiedContentCache,
    reported: ContentCacheStats,
) -> Result<ContentCacheStats, PostgresContentError> {
    let current = cache.stats()?;
    let hits = current.hits.saturating_sub(reported.hits);
    let misses = current.misses.saturating_sub(reported.misses);
    let evictions = current.evictions.saturating_sub(reported.evictions);
    if hits != 0 || misses != 0 || evictions != 0 {
        tracing::info!(
            content.cache.hits = hits,
            content.cache.misses = misses,
            content.cache.evictions = evictions,
            "content cache counters"
        );
    }
    Ok(current)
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
                        tracing::warn!("Content erasure listener unavailable; cached bytes stay authorized per read");
                    }
                }
            }
            tokio::select! {
                () = cancellation.cancelled() => return,
                () = tokio::time::sleep(Duration::from_secs(1)) => (),
            }
        }
    }

    pub async fn connect_cache_watch(
        &self,
    ) -> Result<PostgresContentCacheWatch, PostgresContentError> {
        let mut listener = crate::connect_listener(&self.pool).await?;
        listener.listen(ERASURE_CHANNEL).await?;
        Ok(PostgresContentCacheWatch {
            listener,
            cache: Arc::clone(&self.content_cache),
        })
    }

    pub fn cache_stats(&self) -> Result<ContentCacheStats, PostgresContentError> {
        self.content_cache.stats().map_err(Into::into)
    }
}
