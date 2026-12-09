//! Optional admission contract for assembling and sealing a `user.profile`
//! prompt section into a Runtime Snapshot.

use std::collections::BTreeSet;

use musteragent_content_ref::Sha256;
use musteragent_identity::{AgentId, PrincipalId, TenantId, UtcTimestamp, WorkspaceId};
use musteragent_runtime_contract::{ApplicationFuture, ErrorCode};

use crate::{PromptAssemblySnapshot, PromptSectionSnapshot};

/// Canonical prompt section key for user-confirmed profile data.
pub const USER_PROFILE_PROMPT_SECTION: &str = "user.profile";

/// Scope boundary for resolving the immutable `user.profile` prompt section at
/// Run admission.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct UserProfileSectionRequest {
    pub tenant_id: TenantId,
    pub principal_id: PrincipalId,
    pub workspace_ids: BTreeSet<WorkspaceId>,
    pub agent_id: AgentId,
    pub now: UtcTimestamp,
}

/// Content-stored `user.profile` prompt section paired with its exact bytes so
/// callers can append the section and recompute `PromptAssemblySnapshot::assembled_hash`
/// without an extra Content Store round-trip.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AssembledUserProfileSection {
    pub section: PromptSectionSnapshot,
    pub bytes: Vec<u8>,
}

impl AssembledUserProfileSection {
    /// Appends this `user.profile` section to `sections`, extends `prompt_bytes`
    /// with its stored payload, and returns the updated `PromptAssemblySnapshot`.
    #[must_use]
    pub fn into_prompt_assembly(
        self,
        mut sections: Vec<PromptSectionSnapshot>,
        mut prompt_bytes: Vec<u8>,
    ) -> PromptAssemblySnapshot {
        prompt_bytes.extend_from_slice(&self.bytes);
        sections.push(self.section);
        PromptAssemblySnapshot {
            sections,
            assembled_hash: Sha256::digest(&prompt_bytes),
        }
    }
}

/// Optional admission port that assembles the current user profile, stores its
/// rendered bytes in the Content Store, and returns a `user.profile` prompt section.
pub trait UserProfileSectionSource: Send + Sync {
    fn resolve_user_profile_section(
        &self,
        request: UserProfileSectionRequest,
    ) -> ApplicationFuture<'_, Result<Option<AssembledUserProfileSection>, ErrorCode>>;
}
