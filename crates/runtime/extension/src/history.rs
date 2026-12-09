//! Read-only history port and active per-call execution lanes.
use crate::{ExtensionContext, ExtensionError};
use musteragent_identity::{AttemptId, TenantId};
use musteragent_runtime_contract::ApplicationFuture;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};

/// Supplied by the existing ledger/projection owner, never by extension facts.
pub trait ToolHistory: Send + Sync {
    /// Whether the original executor already recorded this call's request.
    /// Recovery must reuse its admission and recorded rewrites, without running
    /// mutable hooks again. This is an indexed read, never an extension receipt.
    fn requested<'a>(
        &'a self,
        context: &'a ExtensionContext,
        call_id: &'a str,
    ) -> ApplicationFuture<'a, Result<bool, ExtensionError>>;
}
type CallKey = (TenantId, AttemptId, String);
#[derive(Default)]
pub(crate) struct CallLanes(Mutex<BTreeMap<CallKey, Weak<tokio::sync::Mutex<()>>>>);
impl CallLanes {
    pub(crate) fn lane(
        &self,
        context: &ExtensionContext,
        call: &str,
    ) -> Result<Arc<tokio::sync::Mutex<()>>, ExtensionError> {
        let mut lanes = self
            .0
            .lock()
            .map_err(|_| ExtensionError::Audit("call lanes poisoned".into()))?;
        lanes.retain(|_, lane| lane.strong_count() > 0);
        let key = (
            context.run.tenant_id,
            context.attempt.attempt_id,
            call.into(),
        );
        if let Some(lane) = lanes.get(&key).and_then(Weak::upgrade) {
            return Ok(lane);
        }
        let lane = Arc::new(tokio::sync::Mutex::new(()));
        lanes.insert(key, Arc::downgrade(&lane));
        Ok(lane)
    }
}
