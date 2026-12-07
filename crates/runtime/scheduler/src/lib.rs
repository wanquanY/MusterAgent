//! Durable dispatch scheduling driven by database truth and wake-up hints.
//!
//! A signal is only a latency optimization. The claim transaction is the
//! authority for queued, resumed, retryable and expired-Lease work; a claim is
//! made only while holding an execution permit.

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::time::Duration;

use musteragent_conversation::{EditAndResubmitMessage, SubmitMessage};
use musteragent_execution_grant::{ExecutionGrant, SignedExecutionGrant};
use musteragent_identity::{InterruptRequestId, UtcTimestamp, VersionedKey};
use musteragent_ledger::{AttemptFence, DomainEvent, ExecutionReceipt};
use musteragent_run::{AttemptContext, RetryRun, RunEvent, WorkerId};
use musteragent_runtime_contract::{ApplicationFuture, InterruptionReason};
use musteragent_runtime_contract::{CommandAck, CommandEnvelope, ErrorCode, RuntimeError};
use thiserror::Error;

mod attempts;
mod capacity;
mod designation;
mod durable;
mod wake;

pub use attempts::{AttemptRegistration, AttemptRegistry, AttemptStopReader};
pub use capacity::{
    ClaimedAttempt, ClaimedAttempts, ExecutionCapacity, ExecutionCapacityError, ExecutionPermit,
    ExecutionQueueClosed, HeldPermit, MAX_EXECUTION_CAPACITY, execution_capacity,
};
pub use designation::{
    Designation, DesignationPolicy, MembershipView, ObservedMembership, TargetedClaim,
    TargetedDispatchStore, WorkerMember, WorkerMembershipStore, designate, rendezvous_score,
};
pub use durable::{DesignatedClaims, DurableScheduler};
pub use wake::{DispatchWake, LocalScheduleSignal, ScheduleSignal};

pub use musteragent_skill::Surface as AdmissionSurface;

/// Trusted product intent used only while sealing a Run Snapshot.
///
/// It selects Musteragent Skills, never an Agent identity or mutable Runtime
/// configuration. The canonical set is included in the admission
/// idempotency fingerprint.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AdmissionSelection {
    pub surface: AdmissionSurface,
    pub requested_skill_refs: BTreeSet<VersionedKey>,
    /// Trusted host sandbox routing context for the admitted Run. When set,
    /// it is persisted in the admission transaction, so a worker can never
    /// observe the Run without its route authority. Part of the admission
    /// idempotency fingerprint.
    pub sandbox_routing: Option<musteragent_sandbox::SandboxRoutingContext>,
}

impl AdmissionSelection {
    /// Bind the host's sandbox routing context atomically with admission.
    #[must_use]
    pub fn with_sandbox_routing(
        mut self,
        routing: musteragent_sandbox::SandboxRoutingContext,
    ) -> Self {
        self.sandbox_routing = Some(routing);
        self
    }

    #[must_use]
    pub fn web(requested_skill_refs: BTreeSet<VersionedKey>) -> Self {
        Self {
            surface: AdmissionSurface::Web,
            requested_skill_refs,
            sandbox_routing: None,
        }
    }

    #[must_use]
    pub fn studio(requested_skill_refs: BTreeSet<VersionedKey>) -> Self {
        Self {
            surface: AdmissionSurface::Studio,
            requested_skill_refs,
            sandbox_routing: None,
        }
    }

    #[must_use]
    pub fn channel(requested_skill_refs: BTreeSet<VersionedKey>) -> Self {
        Self {
            surface: AdmissionSurface::Channel,
            requested_skill_refs,
            sandbox_routing: None,
        }
    }
}

/// Resource ceilings and Lease policy for one Scheduler process.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct SchedulerPolicy {
    pub claim_batch_size: usize,
    pub lease_duration: Duration,
    pub idle_wakeup_ceiling: Duration,
}

impl SchedulerPolicy {
    pub fn validate(self) -> Result<Self, SchedulerPolicyError> {
        if self.claim_batch_size == 0 || self.claim_batch_size > 1_000 {
            return Err(SchedulerPolicyError::InvalidClaimBatch);
        }
        if self.lease_duration < Duration::from_secs(1)
            || self.lease_duration > Duration::from_secs(5 * 60)
        {
            return Err(SchedulerPolicyError::InvalidLeaseDuration);
        }
        if self.idle_wakeup_ceiling < Duration::from_secs(1)
            || self.idle_wakeup_ceiling > Duration::from_secs(24 * 60 * 60)
        {
            return Err(SchedulerPolicyError::InvalidIdleWakeup);
        }
        Ok(self)
    }
}

#[derive(Debug, Error, Copy, Clone, Eq, PartialEq)]
pub enum SchedulerPolicyError {
    #[error("Scheduler claim batch must be within 1..=1,000")]
    InvalidClaimBatch,
    #[error("Lease duration must be within 1 second..=5 minutes")]
    InvalidLeaseDuration,
    #[error("idle wake-up ceiling must be within 1 second..=24 hours")]
    InvalidIdleWakeup,
}

/// Result of one authoritative claim transaction.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ClaimOutcome {
    Claimed(ExecutionReceipt),
    Idle {
        /// Database-derived next due time, if durable work has a future deadline.
        next_due_at: Option<UtcTimestamp>,
        database_now: UtcTimestamp,
    },
}

/// Application-owned durable claim Port.
///
/// The implementation atomically chooses queued/resumable work or an expired
/// Lease, creates the Attempt, advances fencing, and appends its Ledger facts.
pub trait DispatchStore: Send + Sync {
    /// Advances durable scheduler-owned timers. It runs on the Scheduler's
    /// maintenance timer, never in front of a claim.
    ///
    /// Implementations must use their authoritative database clock and make
    /// each transition idempotent. The default keeps non-timer stores and test
    /// doubles source-compatible while production stores opt in explicitly.
    fn advance_due_work(&self) -> ApplicationFuture<'_, Result<u64, DispatchError>> {
        Box::pin(async { Ok(0) })
    }

    /// Scans for the next ready or recoverable Run and claims it. The caller
    /// holds an execution permit for the duration of the call.
    fn claim_one(
        &self,
        worker_id: &WorkerId,
        lease_duration: Duration,
    ) -> ApplicationFuture<'_, Result<ClaimOutcome, DispatchError>>;

    /// Claims one expired Attempt whose Run has already entered the durable
    /// cancellation lane.
    ///
    /// Cancellation recovery is deliberately separate from ordinary dispatch:
    /// it must be able to converge while the execution queue is saturated by
    /// long-running or non-cooperative work. Implementations atomically fence
    /// the expired Attempt and return a fresh fence, but do not execute model or
    /// Tool work.
    fn claim_one_cancellation(
        &self,
        _worker_id: &WorkerId,
        _lease_duration: Duration,
    ) -> ApplicationFuture<'_, Result<Option<ExecutionReceipt>, DispatchError>> {
        Box::pin(async { Ok(None) })
    }
}

/// Authoritative result of one database-clock lease heartbeat.
///
/// Cancellation is observed through the same locked row as lease ownership so
/// a Worker never races a stale read of Run state against a successful renew.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct LeaseHeartbeat {
    /// Authoritative database time used to interpret any attached deadline
    /// without trusting the Worker's wall clock.
    pub database_now: UtcTimestamp,
    pub lease_expires_at: UtcTimestamp,
    pub stop_intent: Option<AttemptStopIntent>,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum AttemptStopIntent {
    UserCancellation,
    CoordinationInterrupt {
        interrupt_id: InterruptRequestId,
        cooperative_deadline_at: UtcTimestamp,
        forced_abort_deadline_at: UtcTimestamp,
    },
}

/// What the Runtime process could prove after a cooperative interrupt failed
/// to stop its execution future before the forced-abort deadline.
///
/// Dropping the supervised future is a process-local fact only. It must never
/// be interpreted as proof that a child process, remote Provider request, or
/// already-dispatched Tool effect did not occur.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum ForcedAbortTermination {
    ExecutionFutureDropped,
    /// The owning Worker stopped heartbeating and its authoritative lease
    /// expired before it could persist the forced-abort outcome. A Runtime
    /// recovery worker fenced the same Attempt after both database deadlines.
    /// This is not evidence that an unmanaged external process stopped.
    WorkerLeaseExpired,
}

/// Result of one bounded forced-abort recovery pass.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum CoordinationForcedAbortRecovery {
    Recovered {
        interrupt_id: InterruptRequestId,
        run_id: musteragent_identity::RunId,
        attempt_id: musteragent_identity::AttemptId,
    },
    Idle,
}

/// Durable Scheduler-owned forced-abort boundary.
///
/// Implementations must revalidate the complete Attempt fence, the exact
/// interrupt request, and the authoritative database deadline in one commit.
/// The commit must fence the old Attempt before returning success and preserve
/// every unproven external effect as an indeterminate reconciliation obligation.
pub trait CoordinationForcedAbortStore: Send + Sync {
    fn force_abort_coordination(
        &self,
        fence: &AttemptFence,
        interrupt_id: InterruptRequestId,
        termination: ForcedAbortTermination,
    ) -> ApplicationFuture<'_, Result<(), AttemptControlError>>;
}

/// Runtime-home repair boundary for an interrupt whose owning Worker died.
///
/// Implementations may recover an Attempt only when the authoritative forced
/// deadline and the Attempt lease have both expired. They must preserve the
/// original Attempt identity, atomically terminalize the Run, and retain all
/// unproven effects as reconciliation obligations. Ordinary Scheduler recovery
/// must remain blocked while the interrupt is pending.
pub trait CoordinationForcedAbortRecoveryStore: Send + Sync {
    fn recover_one_due_coordination_abort(
        &self,
    ) -> ApplicationFuture<'_, Result<CoordinationForcedAbortRecovery, AttemptControlError>>;
}

/// Worker-side lease and cancellation control Port.
///
/// Implementations extend from database time rather than accepting an
/// application-computed absolute timestamp. This prevents clock skew from
/// shortening or over-extending a distributed lease.
pub trait AttemptControlStore: Send + Sync {
    fn heartbeat(
        &self,
        fence: &AttemptFence,
        lease_duration: Duration,
    ) -> ApplicationFuture<'_, Result<LeaseHeartbeat, AttemptControlError>>;

    /// Relinquishes a still-owned Attempt at a durable process save point.
    ///
    /// Implementations must validate the complete fence and use authoritative
    /// database time. Surrender does not invent a terminal Run outcome: it
    /// makes the lease immediately recoverable so the Scheduler can append the
    /// authoritative `attempt.abandoned` and replacement Attempt facts.
    fn surrender(
        &self,
        fence: &AttemptFence,
        reason: InterruptionReason,
    ) -> ApplicationFuture<'_, Result<(), AttemptControlError>>;
}

/// Worker-owned durable boundary for a cancellation discovered before the
/// Agent Loop is constructed.
///
/// This port deliberately excludes model, Tool and policy dependencies. The
/// implementation must validate the complete Attempt fence and atomically
/// terminalize both the Attempt and Run before returning success.
pub trait AttemptCancellationStore: Send + Sync {
    fn acknowledge_user_cancellation(
        &self,
        attempt: &AttemptContext,
    ) -> ApplicationFuture<'_, Result<(), AttemptControlError>>;
}

#[derive(Debug, Error, Copy, Clone, Eq, PartialEq)]
pub enum AttemptControlError {
    #[error("Attempt ownership or lease was lost")]
    LeaseLost,
    #[error("Attempt control persistence is unavailable")]
    DatabaseUnavailable,
    #[error("Attempt control request violates the runtime contract")]
    ContractViolation,
}

/// Authenticates a control-plane grant signature without resolving Secrets or
/// model routes. Request-specific authorization remains an admission concern.
pub trait ExecutionGrantAuthenticator: Send + Sync {
    fn authenticate(&self, signed: &SignedExecutionGrant) -> Result<ExecutionGrant, ErrorCode>;
}

/// Authorized message admission boundary used by Cloud transport.
///
/// `ConversationApplication::submit_message` intentionally carries no runtime
/// configuration. A Cloud call must cross this port with an authenticated
/// control-plane grant envelope.
pub trait AdmissionApplication: Send + Sync {
    fn submit_message_authorized(
        &self,
        command: CommandEnvelope<SubmitMessage>,
        signed_grant: SignedExecutionGrant,
        selection: AdmissionSelection,
    ) -> ApplicationFuture<'_, Result<CommandAck, RuntimeError>>;

    fn edit_and_resubmit_message_authorized(
        &self,
        command: CommandEnvelope<EditAndResubmitMessage>,
        signed_grant: SignedExecutionGrant,
        selection: AdmissionSelection,
    ) -> ApplicationFuture<'_, Result<CommandAck, RuntimeError>>;

    fn retry_run_authorized(
        &self,
        command: CommandEnvelope<RetryRun>,
        signed_grant: SignedExecutionGrant,
        selection: AdmissionSelection,
    ) -> ApplicationFuture<'_, Result<CommandAck, RuntimeError>>;
}

/// Canonical protocol encoding is injected by composition; Scheduler Core does
/// not depend on Protobuf or a transport crate.
pub trait SchedulerEventEncoder: Send + Sync {
    fn encode_domain_event(&self, event: DomainEvent) -> Result<Vec<u8>, DispatchError>;

    fn encode_run_event(&self, event: RunEvent) -> Result<Vec<u8>, DispatchError> {
        self.encode_domain_event(DomainEvent::Run(event))
    }
}

#[derive(Debug, Error, Clone, Eq, PartialEq)]
#[error("durable dispatch failed: {class:?}")]
pub struct DispatchError {
    pub class: DispatchErrorClass,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum DispatchErrorClass {
    DatabaseUnavailable,
    SerializationConflict,
    ContractViolation,
}

#[derive(Debug, Error, Clone, Eq, PartialEq)]
pub enum SchedulerRunError {
    #[error("Worker dispatch queue closed")]
    WorkerQueueClosed,
    #[error(transparent)]
    Dispatch(DispatchError),
}

#[cfg(test)]
mod tests;
