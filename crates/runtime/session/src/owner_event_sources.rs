//! Historical Goal event-source input receipts. The Goal mechanism and its
//! event sources were retired on 2026-12-09; these types only decode receipts
//! accepted before retirement. No store, control or delivery port remains.
use std::num::NonZeroU64;

use musteragent_content_ref::Sha256;
use musteragent_goal::event_subscription::{
    EventSubscriptionGuard, SourceObjectIdentity, SourceObservationIdentity,
};
use musteragent_identity::{GoalId, OwnerEventSubscriptionId, SourceEventId};

pub const MAX_GOAL_EVENT_SUBSCRIPTIONS: usize = 64;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SourceInputMatch {
    pub subscription_id: OwnerEventSubscriptionId,
    pub guard: EventSubscriptionGuard,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct OwnerSourceInputReceipt {
    pub source_observation: Option<SourceObservationIdentity>,
    pub goal_id: GoalId,
    pub event_id: SourceEventId,
    pub evidence_digest: Sha256,
    pub input_sequence: NonZeroU64,
    pub matches: Vec<SourceInputMatch>,
    pub source_object: Option<SourceObjectIdentity>,
}
