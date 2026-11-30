//! Observations reused within one physical planning invocation.
//!
//! The immutable Snapshot bytes are decoded once. A Dialogue window that
//! cannot change within the plan (no Dialogue cut, or ledger-native history
//! derived from the Run's fixed cut) is resolved once, so its cut and
//! legacy-binding facts are read once per plan. The caller still reads the
//! Run fence, the Ledger head and the stored Snapshot digest on every access.
//! No lease, content authorization or live grant is held: the plan commit
//! re-reads the Dialogue cut under lock, and dispatch checks it again.
use super::{ContextPlanInput, PostgresContextMaterialError as Error, Sha256};
use musteragent_context::DialogueContextWindow;
use musteragent_runtime_snapshot::RuntimeSnapshotContent;
use std::sync::{Arc, Mutex};

pub(super) struct SnapshotPreparation {
    input: ContextPlanInput,
    snapshot: Mutex<Option<(Sha256, Arc<RuntimeSnapshotContent>)>>,
    stable_window: Mutex<Option<Option<DialogueContextWindow>>>,
}

impl SnapshotPreparation {
    pub(super) fn new(input: ContextPlanInput) -> Self {
        Self {
            input,
            snapshot: Mutex::new(None),
            stable_window: Mutex::new(None),
        }
    }

    pub(super) fn require(&self, input: &ContextPlanInput) -> Result<(), Error> {
        if self.input != *input {
            return Err(Error::StaleFence);
        }
        Ok(())
    }

    pub(super) fn snapshot(
        &self,
        digest: Sha256,
        sealed: Arc<RuntimeSnapshotContent>,
    ) -> Result<Arc<RuntimeSnapshotContent>, Error> {
        let mut retained = self.snapshot.lock().map_err(|_| Error::CorruptState)?;
        if let Some((original, snapshot)) = retained.as_ref() {
            if *original != digest {
                // The same Run cannot switch its sealed Snapshot mid-plan.
                return Err(Error::CorruptStateAt("preparation_snapshot_changed"));
            }
            return Ok(snapshot.clone());
        }
        *retained = Some((digest, sealed.clone()));
        Ok(sealed)
    }

    /// The window an earlier read of this plan resolved, when it cannot have
    /// changed since: `Some(None)` for a Run without a Dialogue cut.
    pub(super) fn stable_window(&self) -> Result<Option<Option<DialogueContextWindow>>, Error> {
        Ok(self
            .stable_window
            .lock()
            .map_err(|_| Error::CorruptState)?
            .clone())
    }

    /// Keeps `window` for this plan's later reads when its content is fixed.
    /// A legacy window changes as the plan binds pages; it is read each time.
    pub(super) fn retain_window(
        &self,
        window: &Option<DialogueContextWindow>,
    ) -> Result<(), Error> {
        if window.is_some() {
            return Ok(());
        }
        *self.stable_window.lock().map_err(|_| Error::CorruptState)? = Some(window.clone());
        Ok(())
    }
}
