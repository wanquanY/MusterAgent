//! Designated claims: which Worker claims a notified Run first.
//!
//! Every Worker heartbeats a membership row with its free execution permits.
//! On a dispatch notification the Worker computes the rendezvous owner of the
//! notified Run over the live members that still have a free permit. The
//! owner claims by id at once; the others claim by id only if the Run is still
//! queued after a short grace, or at once when the owner's heartbeat went
//! stale. Membership is a placement hint only: the claim transaction remains
//! the sole authority, so divergent views cost at most a duplicate attempt
//! that the claim's own serialization rejects.

use std::time::{Duration, Instant};

use musteragent_identity::{RunId, UtcTimestamp};
use musteragent_ledger::ExecutionReceipt;
use musteragent_run::WorkerId;
use musteragent_runtime_contract::ApplicationFuture;

use crate::DispatchError;

/// Placement cadence and windows.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct DesignationPolicy {
    /// How often a Worker records its membership row.
    pub heartbeat_interval: Duration,
    /// A member whose heartbeat is older than this is not live.
    pub liveness_window: Duration,
    /// How long a non-designated Worker leaves a notified Run to its owner.
    pub grace: Duration,
}

impl DesignationPolicy {
    pub const DEFAULT: Self = Self {
        heartbeat_interval: Duration::from_secs(5),
        liveness_window: Duration::from_secs(15),
        grace: Duration::from_millis(500),
    };
}

impl Default for DesignationPolicy {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// One live Worker as recorded by its last membership heartbeat.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct WorkerMember {
    pub member_id: WorkerId,
    pub heartbeat_at: UtcTimestamp,
    pub free_permits: u32,
}

/// Live membership as of `database_now`, including the reporting Worker.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MembershipView {
    pub database_now: UtcTimestamp,
    pub members: Vec<WorkerMember>,
}

/// Durable Worker membership. Times come from the database clock.
pub trait WorkerMembershipStore: Send + Sync {
    /// Records the heartbeat and free permits of `member_id` and returns the
    /// members whose heartbeat is within `liveness_window`.
    fn heartbeat(
        &self,
        member_id: &WorkerId,
        free_permits: u32,
        liveness_window: Duration,
    ) -> ApplicationFuture<'_, Result<MembershipView, DispatchError>>;

    /// Removes the membership row of a Worker that is shutting down.
    fn leave(&self, member_id: &WorkerId) -> ApplicationFuture<'_, Result<(), DispatchError>>;
}

/// Result of one claim by Run id.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum TargetedClaim {
    Claimed(ExecutionReceipt),
    /// The Run is not claimable by this Worker now: already claimed, not yet
    /// due, busy behind another Run, or outside this Worker's capabilities.
    NotClaimable,
    /// The Run is still ready but its Conversation moved between the read and
    /// the claim; retry shortly.
    Raced,
    /// The Run waits for a deadline; claim it by id once it is due.
    NotDue {
        due_at: UtcTimestamp,
        database_now: UtcTimestamp,
    },
}

/// Claims one notified Run by id in one fenced claim transaction.
pub trait TargetedDispatchStore: Send + Sync {
    fn claim_run(
        &self,
        run_id: RunId,
        worker_id: &WorkerId,
        lease_duration: Duration,
    ) -> ApplicationFuture<'_, Result<TargetedClaim, DispatchError>>;

    /// Of `run_ids`, the Runs that are stopping, in one statement. Used after
    /// the hint subscription was re-established, when stop hints may be lost.
    fn stopping_runs(
        &self,
        run_ids: Vec<RunId>,
    ) -> ApplicationFuture<'_, Result<Vec<RunId>, DispatchError>>;
}

/// Who claims a notified Run first.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum Designation {
    /// This Worker is the rendezvous owner.
    Owner,
    /// Another live Worker owns it; claim only after the grace.
    Other,
    /// The owner's heartbeat expired since the view was read; claim at once.
    OwnerStale,
    /// No live Worker has a free permit.
    Nobody,
}

/// A membership view and the local instant at which it was read.
#[derive(Debug, Clone)]
pub struct ObservedMembership {
    pub view: MembershipView,
    pub observed_at: Instant,
}

/// Rendezvous owner of `run_id` among live members with a free permit. This
/// Worker's own entry always uses its current local permits.
#[must_use]
pub fn designate(
    observed: Option<&ObservedMembership>,
    member_id: &WorkerId,
    local_free_permits: usize,
    run_id: RunId,
    policy: DesignationPolicy,
    now: Instant,
) -> Designation {
    let local = (local_free_permits > 0).then_some((member_id, None));
    let others = observed.into_iter().flat_map(|observed| {
        observed
            .view
            .members
            .iter()
            .filter(|member| &member.member_id != member_id && member.free_permits > 0)
            .map(|member| (&member.member_id, Some(member.heartbeat_at)))
    });
    let owner = local
        .into_iter()
        .chain(others)
        .max_by_key(|(candidate, _)| rendezvous_score(run_id, candidate));
    match owner {
        None => Designation::Nobody,
        Some((owner, _)) if owner == member_id => Designation::Owner,
        Some((_, heartbeat_at)) => {
            let stale = match (observed, heartbeat_at) {
                (Some(observed), Some(heartbeat_at)) => {
                    let elapsed = now.saturating_duration_since(observed.observed_at);
                    let estimated_now = observed
                        .view
                        .database_now
                        .unix_millis()
                        .saturating_add(i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX));
                    let live_until = heartbeat_at.unix_millis().saturating_add(
                        i64::try_from(policy.liveness_window.as_millis()).unwrap_or(i64::MAX),
                    );
                    live_until <= estimated_now
                }
                _ => false,
            };
            if stale {
                Designation::OwnerStale
            } else {
                Designation::Other
            }
        }
    }
}

/// Highest-random-weight score of one member for one Run. It is a fixed
/// function of the bytes so every Worker binary computes the same owner.
#[must_use]
pub fn rendezvous_score(run_id: RunId, member_id: &WorkerId) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = FNV_OFFSET;
    let run = run_id.into_uuid();
    for byte in run
        .as_bytes()
        .iter()
        .chain(std::iter::once(&0xff_u8))
        .chain(member_id.as_str().as_bytes())
    {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    // SplitMix64 finalizer: spreads FNV's weak high bits over the word.
    hash ^= hash >> 30;
    hash = hash.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash ^= hash >> 27;
    hash = hash.wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ (hash >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(id: &str, heartbeat_at: i64, free_permits: u32) -> WorkerMember {
        WorkerMember {
            member_id: WorkerId::new(id).expect("member id"),
            heartbeat_at: UtcTimestamp::from_unix_millis(heartbeat_at),
            free_permits,
        }
    }

    fn observed(members: Vec<WorkerMember>, at: Instant) -> ObservedMembership {
        ObservedMembership {
            view: MembershipView {
                database_now: UtcTimestamp::from_unix_millis(100_000),
                members,
            },
            observed_at: at,
        }
    }

    #[test]
    fn exactly_one_member_is_designated_for_each_run() {
        let now = Instant::now();
        let ids = ["worker-a", "worker-b", "worker-c"];
        let view = observed(ids.iter().map(|id| member(id, 99_000, 4)).collect(), now);
        let mut owned = [0_usize; 3];
        for _ in 0..300 {
            let run = RunId::generate();
            let owners: Vec<_> = ids
                .iter()
                .map(|id| {
                    designate(
                        Some(&view),
                        &WorkerId::new(*id).expect("member id"),
                        4,
                        run,
                        DesignationPolicy::DEFAULT,
                        now,
                    )
                })
                .collect();
            assert_eq!(
                owners.iter().filter(|d| **d == Designation::Owner).count(),
                1,
                "{owners:?}"
            );
            assert!(
                owners
                    .iter()
                    .all(|d| matches!(d, Designation::Owner | Designation::Other))
            );
            owned[owners
                .iter()
                .position(|d| *d == Designation::Owner)
                .expect("owner")] += 1;
        }
        // Rendezvous spreads Runs over the members.
        assert!(owned.iter().all(|count| *count > 50), "{owned:?}");
    }

    #[test]
    fn a_member_without_free_permits_is_never_designated() {
        let now = Instant::now();
        let full = WorkerId::new("worker-full").expect("member id");
        let view = observed(
            vec![
                member("worker-full", 99_000, 0),
                member("worker-free", 99_000, 3),
            ],
            now,
        );
        for _ in 0..100 {
            let run = RunId::generate();
            assert_ne!(
                designate(Some(&view), &full, 0, run, DesignationPolicy::DEFAULT, now),
                Designation::Owner
            );
        }
        // The busy member's own stale row never overrides its local capacity.
        let only_full = observed(vec![member("worker-full", 99_000, 5)], now);
        assert_eq!(
            designate(
                Some(&only_full),
                &full,
                0,
                RunId::generate(),
                DesignationPolicy::DEFAULT,
                now
            ),
            Designation::Nobody
        );
    }

    #[test]
    fn a_stale_owner_is_bypassed_at_once() {
        let started = Instant::now();
        let me = WorkerId::new("worker-me").expect("member id");
        // The other member heartbeated 14.9 s before the view was read.
        let view = observed(vec![member("worker-other", 85_100, 2)], started);
        let run = (0..1_000)
            .map(|_| RunId::generate())
            .find(|run| {
                designate(
                    Some(&view),
                    &me,
                    1,
                    *run,
                    DesignationPolicy::DEFAULT,
                    started,
                ) == Designation::Other
            })
            .expect("a Run owned by the other member");
        assert_eq!(
            designate(
                Some(&view),
                &me,
                1,
                run,
                DesignationPolicy::DEFAULT,
                started + Duration::from_millis(200)
            ),
            Designation::OwnerStale
        );
    }

    #[test]
    fn without_a_view_the_worker_owns_every_run_it_can_execute() {
        let me = WorkerId::new("worker-me").expect("member id");
        let now = Instant::now();
        assert_eq!(
            designate(
                None,
                &me,
                1,
                RunId::generate(),
                DesignationPolicy::DEFAULT,
                now
            ),
            Designation::Owner
        );
        assert_eq!(
            designate(
                None,
                &me,
                0,
                RunId::generate(),
                DesignationPolicy::DEFAULT,
                now
            ),
            Designation::Nobody
        );
    }
}
