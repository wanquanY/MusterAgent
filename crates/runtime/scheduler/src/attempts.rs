//! Stop routing to the Attempts this Worker owns.
//!
//! A stop commits `runs.status = 4`; the dispatch notification names the Run.
//! The Worker that owns the Run's Attempt confirms the stop with one fenced
//! read and cancels the Attempt's supervisor, within about one round trip of
//! the stop commit. Workers that own no Attempt of the Run ignore the hint and
//! never scan for it; the lease heartbeat remains the lease, not the stop
//! channel.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use musteragent_identity::RunId;
use musteragent_ledger::AttemptFence;
use musteragent_runtime_contract::ApplicationFuture;
use tokio::sync::Notify;

use crate::{AttemptControlError, AttemptStopIntent};

/// Reads the stop state of one owned Attempt under its complete fence.
pub trait AttemptStopReader: Send + Sync {
    /// `Ok(None)` while the Attempt still owns a Running Run;
    /// `Err(LeaseLost)` once the fence no longer matches.
    fn read_stop_intent(
        &self,
        fence: &AttemptFence,
    ) -> ApplicationFuture<'_, Result<Option<AttemptStopIntent>, AttemptControlError>>;
}

/// Runs whose Attempts execute in this process, keyed for stop routing.
#[derive(Debug, Clone, Default)]
pub struct AttemptRegistry {
    attempts: Arc<Mutex<HashMap<RunId, Arc<Notify>>>>,
}

impl AttemptRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers the executing Attempt of `run_id` until the registration is
    /// dropped.
    #[must_use]
    pub fn register(&self, run_id: RunId) -> AttemptRegistration {
        let stop = Arc::new(Notify::new());
        self.lock().insert(run_id, Arc::clone(&stop));
        AttemptRegistration {
            registry: self.clone(),
            run_id,
            stop,
        }
    }

    /// Asks the owned Attempt of `run_id` to confirm a stop. Returns whether
    /// this process owns one.
    pub fn request_stop(&self, run_id: RunId) -> bool {
        match self.lock().get(&run_id) {
            Some(stop) => {
                stop.notify_one();
                true
            }
            None => false,
        }
    }

    /// Runs with an Attempt in this process.
    #[must_use]
    pub fn owned(&self) -> Vec<RunId> {
        self.lock().keys().copied().collect()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<RunId, Arc<Notify>>> {
        self.attempts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// One executing Attempt's entry in the [`AttemptRegistry`].
#[derive(Debug)]
pub struct AttemptRegistration {
    registry: AttemptRegistry,
    run_id: RunId,
    stop: Arc<Notify>,
}

impl AttemptRegistration {
    /// Resolves when a stop of this Run was routed here. A request that
    /// arrives while nobody waits is kept for the next wait.
    pub async fn stop_requested(&self) {
        self.stop.notified().await;
    }
}

impl Drop for AttemptRegistration {
    fn drop(&mut self) {
        let mut attempts = self.registry.lock();
        if attempts
            .get(&self.run_id)
            .is_some_and(|current| Arc::ptr_eq(current, &self.stop))
        {
            attempts.remove(&self.run_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn a_stop_reaches_only_the_registered_attempt() {
        let registry = AttemptRegistry::new();
        let run_id = RunId::generate();
        assert!(!registry.request_stop(run_id));
        let registration = registry.register(run_id);
        assert_eq!(registry.owned(), vec![run_id]);
        assert!(!registry.request_stop(RunId::generate()));
        assert!(registry.request_stop(run_id));
        tokio::time::timeout(Duration::from_secs(1), registration.stop_requested())
            .await
            .expect("routed stop");
        drop(registration);
        assert!(registry.owned().is_empty());
        assert!(!registry.request_stop(run_id));
    }

    #[test]
    fn a_replaced_registration_survives_the_old_one() {
        let registry = AttemptRegistry::new();
        let run_id = RunId::generate();
        let old = registry.register(run_id);
        let current = registry.register(run_id);
        drop(old);
        assert_eq!(registry.owned(), vec![run_id]);
        drop(current);
        assert!(registry.owned().is_empty());
    }
}
