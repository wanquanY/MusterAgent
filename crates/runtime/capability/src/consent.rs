//! Interactive business consent is separate from execution-environment prompts.
//! A caller may select Owner-scoped account input only after resolving the original
//! account, Agent and intent-coordination binding, never from a client surface.

use crate::TaskProvenanceRecord;
use musteragent_activity::ActivityKind;
use musteragent_identity::{Actor, PrincipalId, PrincipalKind};
use musteragent_policy::{ApprovalRequirement, Effect, PermissionMode};
use musteragent_tool::ToolManifest;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ToolConsentAuthority {
    ExecutionSurface,
    InteractiveChat,
    AccountUserInput,
    /// Authenticated account execution without a current user-authored request.
    DialogueBackgroundInput,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct ToolApprovalPosture {
    pub approval_forbidden: bool,
    pub manifest_approval_not_applicable: bool,
}

impl ToolApprovalPosture {
    #[must_use]
    pub fn resolve(
        tool: &ToolManifest,
        permission: PermissionMode,
        authority: ToolConsentAuthority,
    ) -> Self {
        // A business operation requires consent regardless of who is asking.
        // Execution posture cannot waive this requirement for background work.
        let owner_memory = tool.approval == ApprovalRequirement::Always
            && matches!(
                tool.key.as_str(),
                "user_memory.remember@2" | "experience.publish@1"
            )
            && tool.capability_key.as_str() == tool.key.as_str();
        // A released application may require explicit business consent for an
        // external write. Unattended execution must deny it even when ordinary
        // execution-environment prompts do not apply to the managed surface.
        let application_consent = tool.approval == ApprovalRequirement::Always
            && tool.effect == Effect::WriteExternal
            && tool.application.as_ref().is_some_and(|binding| {
                binding.authority_role.is_none() && binding.runtime_definition.is_none()
            });
        let business_required = owner_memory || application_consent;
        let can_request_consent = if owner_memory {
            authority == ToolConsentAuthority::AccountUserInput
        } else {
            matches!(
                authority,
                ToolConsentAuthority::AccountUserInput | ToolConsentAuthority::InteractiveChat
            )
        };
        let managed_business_consent = permission == PermissionMode::ServiceManaged
            && business_required
            && can_request_consent;
        Self {
            approval_forbidden: (permission.forbids_approval() && !managed_business_consent)
                || (authority == ToolConsentAuthority::DialogueBackgroundInput
                    && business_required),
            manifest_approval_not_applicable: permission.manifest_approval_not_applicable()
                && !business_required,
        }
    }
}

/// Resolves consent authority for a plain conversation without a dialogue
/// input-owner custody envelope.
///
/// Business consent elevates to [`ToolConsentAuthority::AccountUserInput`] only
/// when the Run is an undelegated [`ActivityKind::Chat`] requested by the
/// acting user principal, and `source_records` contains a single
/// user-input-authority record with no other provenance source kind.
#[must_use]
pub fn direct_conversation_consent_authority(
    activity_kind: ActivityKind,
    delegated: bool,
    actor: Actor,
    requested_by_principal: Option<PrincipalId>,
    source_records: &[TaskProvenanceRecord],
) -> ToolConsentAuthority {
    let direct_user_request = activity_kind == ActivityKind::Chat
        && !delegated
        && actor.principal_kind == PrincipalKind::User
        && requested_by_principal == Some(actor.principal_id)
        && matches!(
            source_records,
            [record] if record.source_kind.is_user_input_authority()
        );
    if direct_user_request {
        ToolConsentAuthority::AccountUserInput
    } else if activity_kind == ActivityKind::Chat {
        ToolConsentAuthority::InteractiveChat
    } else {
        ToolConsentAuthority::ExecutionSurface
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{InvocationAuthorization, authorize_invocation};
    use musteragent_capability::{CapabilityGrantSnapshot, CapabilityKey, CapabilityLocation};
    use musteragent_identity::{CapabilityProviderId, ProductId};
    use musteragent_policy::Decision;
    use musteragent_tool::{BuiltinToolCatalog, CapabilityExecutionTarget, ProductExecutionTarget};

    fn decision(
        key: &str,
        authority: ToolConsentAuthority,
        permission: PermissionMode,
        approved: bool,
    ) -> Decision {
        let release = musteragent_tool::compiled_product_release(ProductId::KERNEL);
        let catalog =
            BuiltinToolCatalog::for_product_release(&release, ProductExecutionTarget::Cloud)
                .unwrap();
        let definition = catalog
            .definitions()
            .iter()
            .find(|d| d.key.as_str() == key)
            .unwrap();
        let manifest = definition.pin(CapabilityProviderId::generate());
        let posture = ToolApprovalPosture::resolve(&manifest, permission, authority);
        assert!(
            !posture.manifest_approval_not_applicable,
            "business consent is never an environmental prompt"
        );
        let grant = CapabilityGrantSnapshot {
            key: CapabilityKey::from_versioned_key(manifest.capability_key.clone()),
            provider_id: manifest.capability_provider_id,
            location: match definition.target {
                CapabilityExecutionTarget::BackendNamed(_) => CapabilityLocation::Backend,
                _ => CapabilityLocation::Cloud,
            },
            effect: manifest.effect,
            allowed_scopes: manifest.required_scopes.clone(),
            policy_decision: Decision::Allow,
        };
        authorize_invocation(
            &manifest,
            &grant,
            &definition.target,
            &InvocationAuthorization {
                actor_scopes: manifest.required_scopes.clone(),
                available_contexts: manifest.required_contexts.clone(),
                policy_requires_approval: permission.defaults_by_policy_to_approval(),
                approval_forbidden: posture.approval_forbidden,
                manifest_approval_not_applicable: posture.manifest_approval_not_applicable,
                approval_satisfied: approved,
            },
        )
    }
    #[test]
    fn background_memory_consent_cannot_be_waived_or_borrow_user_approval() {
        for key in ["user_memory.remember@2", "experience.publish@1"] {
            for permission in [
                PermissionMode::ServiceManaged,
                PermissionMode::Supervised,
                PermissionMode::Trusted,
                PermissionMode::FullAccess,
            ] {
                for approved in [false, true] {
                    assert_eq!(
                        decision(
                            key,
                            ToolConsentAuthority::DialogueBackgroundInput,
                            permission,
                            approved
                        ),
                        Decision::Deny
                    );
                }
            }
            for authority in [
                ToolConsentAuthority::ExecutionSurface,
                ToolConsentAuthority::InteractiveChat,
            ] {
                for approved in [false, true] {
                    assert_eq!(
                        decision(key, authority, PermissionMode::ServiceManaged, approved),
                        Decision::Deny
                    );
                }
            }
            assert_eq!(
                decision(
                    key,
                    ToolConsentAuthority::AccountUserInput,
                    PermissionMode::ServiceManaged,
                    false
                ),
                Decision::RequireApproval
            );
            assert_eq!(
                decision(
                    key,
                    ToolConsentAuthority::AccountUserInput,
                    PermissionMode::ServiceManaged,
                    true
                ),
                Decision::Allow
            );
        }
    }

    #[test]
    fn direct_conversation_consent_authority_matrix() {
        use crate::TaskProvenanceSourceKind as K;
        use musteragent_content_ref::{ContentRef, MediaType, Sha256};
        use musteragent_identity::{ContentId, LedgerRecordId, TenantId};

        let user_id = PrincipalId::generate();
        let actor = Actor {
            tenant_id: TenantId::generate(),
            principal_kind: PrincipalKind::User,
            principal_id: user_id,
        };
        let record = |source_kind: K| TaskProvenanceRecord {
            record_id: LedgerRecordId::generate(),
            source_kind,
            content_ref: ContentRef {
                content_id: ContentId::generate(),
                media_type: MediaType::new("text/plain").unwrap(),
                byte_length: 16,
                sha256: Sha256::digest(b"direct-user-request"),
            },
        };

        // Direct chat with a single user-input-authority record -> AccountUserInput -> RequireApproval -> Allow.
        for user_kind in [K::UserMessage, K::UserInputContinuation] {
            let authority = direct_conversation_consent_authority(
                ActivityKind::Chat,
                false,
                actor,
                Some(user_id),
                &[record(user_kind)],
            );
            assert_eq!(authority, ToolConsentAuthority::AccountUserInput);
            for key in ["user_memory.remember@2", "experience.publish@1"] {
                assert_eq!(
                    decision(key, authority, PermissionMode::ServiceManaged, false),
                    Decision::RequireApproval
                );
                assert_eq!(
                    decision(key, authority, PermissionMode::ServiceManaged, true),
                    Decision::Allow
                );
            }
        }

        // Scheduled activity -> ExecutionSurface -> Deny.
        let scheduled_activity = direct_conversation_consent_authority(
            ActivityKind::Automation,
            false,
            actor,
            Some(user_id),
            &[record(K::ScheduledInput)],
        );
        assert_eq!(scheduled_activity, ToolConsentAuthority::ExecutionSurface);
        assert_eq!(
            decision(
                "user_memory.remember@2",
                scheduled_activity,
                PermissionMode::ServiceManaged,
                false
            ),
            Decision::Deny
        );

        // Delegated Run (either delegated flag or Delegation activity) -> Deny.
        let delegated_chat = direct_conversation_consent_authority(
            ActivityKind::Chat,
            true,
            actor,
            Some(user_id),
            &[record(K::UserMessage)],
        );
        assert_eq!(delegated_chat, ToolConsentAuthority::InteractiveChat);
        let delegated_activity = direct_conversation_consent_authority(
            ActivityKind::Delegation,
            true,
            actor,
            Some(user_id),
            &[record(K::DelegatedObjective)],
        );
        assert_eq!(delegated_activity, ToolConsentAuthority::ExecutionSurface);

        // Non-user provenance kinds in Chat (scheduled, imported, delegated, capability continuation, work item report).
        for non_user_kind in [
            K::ScheduledInput,
            K::ImportedUserMessage,
            K::DelegatedObjective,
            K::StandingGoalObjective,
            K::CapabilityContinuation,
            K::WorkItemReport,
        ] {
            let authority = direct_conversation_consent_authority(
                ActivityKind::Chat,
                false,
                actor,
                Some(user_id),
                &[record(non_user_kind)],
            );
            assert_eq!(authority, ToolConsentAuthority::InteractiveChat);
            for key in ["user_memory.remember@2", "experience.publish@1"] {
                for approved in [false, true] {
                    assert_eq!(
                        decision(key, authority, PermissionMode::ServiceManaged, approved),
                        Decision::Deny
                    );
                }
            }
        }

        // Empty or multi-source task records -> InteractiveChat -> Deny.
        for multi_or_empty in [
            vec![],
            vec![record(K::UserMessage), record(K::UserMessage)],
            vec![record(K::UserMessage), record(K::ImportedUserMessage)],
            vec![record(K::UserMessage), record(K::ScheduledInput)],
            vec![record(K::UserMessage), record(K::CapabilityContinuation)],
        ] {
            let authority = direct_conversation_consent_authority(
                ActivityKind::Chat,
                false,
                actor,
                Some(user_id),
                &multi_or_empty,
            );
            assert_eq!(authority, ToolConsentAuthority::InteractiveChat);
            assert_eq!(
                decision(
                    "user_memory.remember@2",
                    authority,
                    PermissionMode::ServiceManaged,
                    false
                ),
                Decision::Deny
            );
        }

        // Requester mismatch or non-user acting principal -> InteractiveChat -> Deny.
        let mismatched_requester = direct_conversation_consent_authority(
            ActivityKind::Chat,
            false,
            actor,
            Some(PrincipalId::generate()),
            &[record(K::UserMessage)],
        );
        assert_eq!(mismatched_requester, ToolConsentAuthority::InteractiveChat);
        let missing_requester = direct_conversation_consent_authority(
            ActivityKind::Chat,
            false,
            actor,
            None,
            &[record(K::UserMessage)],
        );
        assert_eq!(missing_requester, ToolConsentAuthority::InteractiveChat);
        let service_actor = Actor {
            principal_kind: PrincipalKind::Service,
            ..actor
        };
        let non_user_actor = direct_conversation_consent_authority(
            ActivityKind::Chat,
            false,
            service_actor,
            Some(user_id),
            &[record(K::UserMessage)],
        );
        assert_eq!(non_user_actor, ToolConsentAuthority::InteractiveChat);
    }
}
