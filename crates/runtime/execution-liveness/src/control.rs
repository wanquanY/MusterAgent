//! Resource-owner stop contract. A cancelled waiter or dropped Future is not
//! proof that its process tree or remote operation has stopped.
use crate::StopReason;
use musteragent_runtime_contract::ApplicationFuture;
use musteragent_runtime_contract::execution_liveness::ExecutionBinding;

/// Positive adapter evidence for this exact physical generation. The adapter
/// owns verification (including child processes/remote acknowledgement); the
/// reactor owns durable StopConfirmed and never infers proof from task Drop.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct ExecutionStopConfirmation {
    pub binding: ExecutionBinding,
}

/// What a resource owner knows once its stop request has run.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum StopResult {
    /// Positive evidence that the operation stopped (closes `StopConfirmed`).
    Confirmed(ExecutionStopConfirmation),
    /// Local work has ended and its transport is dropped (an HTTP model call,
    /// a gRPC capability call, an application call already running): no
    /// evidence can ever arrive, so the stop closes `StopUnconfirmed` at once
    /// instead of waiting for the cleanup window.
    Quiesced,
    /// The owner may still hold a process or sandbox and could not confirm
    /// its stop: the cleanup window bounds the wait for later evidence.
    Pending,
}

impl StopResult {
    /// The positive evidence, when the owner had it.
    #[must_use]
    pub const fn confirmation(self) -> Option<ExecutionStopConfirmation> {
        match self {
            Self::Confirmed(proof) => Some(proof),
            Self::Quiesced | Self::Pending => None,
        }
    }
}

/// Bind once at dispatch. Repeated requests must stop/query the same operation,
/// never redispatch it. A local scope may confirm only after all owned resources
/// have quiesced. A remote scope requires the admitted result/stop proof.
pub trait ExecutionStopControl: Send + Sync {
    fn binding(&self) -> ExecutionBinding;
    fn stop(&self, reason: StopReason) -> ApplicationFuture<'_, StopResult>;
}
