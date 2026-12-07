use musteragent_content_ref::ContentRef;
use musteragent_identity::{
    ActivityId, ContentId, ContextBranchId, ContextSnapshotId, ConversationSeq,
    DelegationDeliveryId, DelegationId, InstinctId, InvocationId, LedgerRecordId, MemoryVersionId,
    RunId, SkillVersionId, TenantId, VersionNumber, VersionedKey,
};
use musteragent_model::{ModelKey, SignedModelRouteHash};
use musteragent_run::RunContext;
use musteragent_runtime_content::{
    ModelImageDegradationReason, ModelImageEncodePriority, ModelImageRenditionEntry,
    ModelImageRenditionError, ModelImageRenditionProfile, ModelImageRenditions, ResolvedModelImage,
    resolve_model_image_rendition,
};
use musteragent_runtime_model::{CanonicalContentPart, CanonicalMessage, CanonicalRole};
use musteragent_runtime_snapshot::RuntimeSnapshotContent;
use musteragent_tool::{ToolKey, WireName};
use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU32, NonZeroU64};
use std::time::Instant;

/// Immutable bytes resolved from a Snapshot-pinned ContentRef.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MaterializedContent {
    pub content_ref: ContentRef,
    pub bytes: Vec<u8>,
}

/// Latest durable compaction boundary that can seed the active model Context.
///
/// The immutable Ledger remains the source of truth. This boundary is only a
/// projection checkpoint: `summary` replaces the summarized prefix,
/// `retained_record_ids` identifies the exact suffix that was kept when the
/// checkpoint was committed, and records after `source_seq_to` are the new
/// tail. Keeping these three facts together prevents a later Tool iteration
/// from rebuilding and re-compacting the pre-checkpoint history.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MaterializedContextBaseline {
    pub snapshot_id: ContextSnapshotId,
    pub source_seq_to: ConversationSeq,
    pub retained_record_ids: Vec<LedgerRecordId>,
    pub summary: MaterializedContent,
}

/// One canonical model-context entry with exact Ledger provenance.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextEntry {
    /// Original storage-page coverage and typed content. Host-only: the model
    /// request carries the individual messages and data parts, never this page.
    pub history_page: Option<crate::BoundConversationHistory>,
    /// Typed private Runtime observations. For these entries `message` is only
    /// the bounded text view used for sizing/compaction, never a participant
    /// message. Provider history excludes it and emits these typed events.
    pub runtime_events: Vec<musteragent_runtime_model::CanonicalRuntimeEvent>,
    pub source_sequence: ConversationSeq,
    /// Semantic Provider-input order. A completed Tool exchange shares the
    /// Assistant ToolCall record's anchor and uses model-source ordinals for
    /// its Tool Results, while `source_sequence` continues to identify each
    /// fact's actual durable commit position.
    pub presentation_order: ContextPresentationOrder,
    pub source_record_ids: Vec<LedgerRecordId>,
    /// Run that authored this durable fact, when the Ledger record is
    /// Run-scoped. This is execution provenance, not transcript ownership.
    /// The planner uses it to restore logical turn order when multiple root
    /// Chat Runs were admitted before a predecessor finished.
    pub source_run_id: Option<RunId>,
    /// Exact physical model source for an Assistant-authored entry.
    ///
    /// `None` is valid for user/tool entries and for legacy Assistant history
    /// whose physical invocation identity cannot be proven. Unknown provenance
    /// is always projected portably; it must never inherit the active route.
    pub assistant_origin: Option<AssistantOrigin>,
    pub message: CanonicalMessage,
    /// The Provider invocation whose opaque continuation precedes this entry.
    /// Normally this marks Tool results returned after that model response.
    /// On a no-Tool Assistant entry, a marker matching `assistant_origin`
    /// proves a durable generation token-limit terminal and requests continuation.
    pub continuation_delta_for: Option<InvocationId>,
}

/// Immutable source identity of one physical Assistant model completion.
///
/// The signed hash commits every field of the admitted [`ModelRoute`]. The
/// requested and Provider-reported response model keys are retained as an
/// additional issuer guard for signed/opaque Provider artifacts.
/// A provider-visible message and the proof governing private replay. A
/// bound transcript comes from a different Run and never grants its actions.
pub(crate) struct MessageViewMut<'a> {
    pub message: &'a mut CanonicalMessage,
    pub assistant_origin: &'a mut Option<AssistantOrigin>,
    pub source_run_id: Option<RunId>,
}

impl ContextEntry {
    pub fn validate_messages(&self) -> Result<(), crate::ContextPlanError> {
        if let Some(page) = &self.history_page {
            if !self.runtime_events.is_empty()
                || !self.message.content.is_empty()
                || !self.message.tool_calls.is_empty()
                || page.from_seq == 0
                || page.through_seq < page.from_seq
            {
                return Err(crate::ContextPlanError::invariant());
            }
            for item in &page.history.items {
                if let crate::ConversationHistoryItem::Message(message, origin) = item {
                    if origin.is_some()
                        && message.role != musteragent_runtime_model::CanonicalRole::Assistant
                    {
                        return Err(crate::ContextPlanError::invariant());
                    }
                    message
                        .validate()
                        .map_err(|_| crate::ContextPlanError::invariant())?;
                }
            }
        } else {
            self.message
                .validate()
                .map_err(|_| crate::ContextPlanError::invariant())?;
        }
        Ok(())
    }

    pub(crate) fn model_messages_mut(&mut self) -> impl Iterator<Item = MessageViewMut<'_>> {
        let own = (self.history_page.is_none() && self.runtime_events.is_empty()).then_some(
            MessageViewMut {
                message: &mut self.message,
                assistant_origin: &mut self.assistant_origin,
                source_run_id: self.source_run_id,
            },
        );
        own.into_iter()
            .chain(self.history_page.iter_mut().flat_map(|page| {
                page.history.items.iter_mut().filter_map(|item| match item {
                    crate::ConversationHistoryItem::Message(message, origin) => {
                        Some(MessageViewMut {
                            message,
                            assistant_origin: origin,
                            source_run_id: None,
                        })
                    }
                    crate::ConversationHistoryItem::Reference(_) => None,
                })
            }))
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AssistantOrigin {
    pub invocation_id: InvocationId,
    pub model_route_ref: VersionedKey,
    pub route_identity_hash: SignedModelRouteHash,
    pub requested_model_key: ModelKey,
    pub response_model_key: ModelKey,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub struct ContextPresentationOrder {
    pub anchor_sequence: ConversationSeq,
    pub exchange_ordinal: u32,
}

impl ContextPresentationOrder {
    #[must_use]
    pub const fn ledger(sequence: ConversationSeq) -> Self {
        Self {
            anchor_sequence: sequence,
            exchange_ordinal: 0,
        }
    }

    #[must_use]
    pub const fn tool_result(anchor_sequence: ConversationSeq, source_ordinal: u32) -> Self {
        Self {
            anchor_sequence,
            exchange_ordinal: source_ordinal.saturating_add(1),
        }
    }
}

/// Last durable main-model usage that can anchor the next context estimate.
/// Entries after `source_sequence` are estimated locally; all earlier prompt
/// material is already represented by the Provider's physical token count.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct ContextUsageAnchor {
    pub source_sequence: ConversationSeq,
    pub total_tokens: u64,
}

/// One completed provider request's actual input, including cached input.
/// A token-limited empty response is a valid usage observation even though
/// the task needs recovery rather than recording successful progress.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MeasuredContextUsage {
    pub source_sequence: ConversationSeq,
    pub input_tokens: u64,
    /// Only for the current authorized recovery invocation, which may have no
    /// Assistant entry. Home validates its terminal, usage and admitted route.
    pub recovery_origin: Option<AssistantOrigin>,
}

/// A Memory version selected at admission and materialized by exact version ID.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MaterializedMemory {
    pub memory_version_id: MemoryVersionId,
    pub content: MaterializedContent,
}

/// Exact governed Instinct revision pinned into the immutable Run Snapshot.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MaterializedInstinct {
    pub instinct_id: InstinctId,
    pub revision: VersionNumber,
    pub payload: MaterializedContent,
}

/// One authorized Skill disclosed to the model in monotonic Run order.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MaterializedSkill {
    pub skill_ref: VersionedKey,
    pub skill_version_id: SkillVersionId,
    pub instructions_hash: musteragent_content_ref::Sha256,
    pub disclosure_ordinal: std::num::NonZeroU32,
    pub instructions: MaterializedContent,
}

/// Current durable Run execution plan. Its immutable body is re-materialized
/// on every iteration, so compaction and Attempt takeover cannot erase it.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MaterializedExecutionPlan {
    pub revision: NonZeroU64,
    pub content: MaterializedContent,
}

/// One durable asynchronous ChildReport awaiting consumption by the parent
/// Run. This is private Runtime context with exact delegation provenance; it
/// is never projected as a user or peer message in the visible conversation.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MaterializedDelegationCompletion {
    pub delivery_id: DelegationDeliveryId,
    pub delegation_id: DelegationId,
    pub child_activity_id: ActivityId,
    pub child_run_id: RunId,
    pub report: MaterializedContent,
}

/// Durable consumption cut of one typed Run-control stimulus.
///
/// A follow-up or steering message becomes a durable Conversation fact when it
/// is admitted, but it becomes model input only when the owning Attempt
/// atomically records its `ControlConsumed` fence. A message admitted while an
/// older model invocation is still in flight therefore precedes that
/// invocation's committed reply in the immutable Ledger even though it belongs
/// to the *next* logical turn. This cut binds the stimulus' exact Ledger
/// identity to its consumption boundary so presentation can restore the causal
/// turn order without rewriting Ledger order, message identity, or role.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct ConsumedStimulusCut {
    /// Immutable Ledger record of the consumed Conversation message.
    pub stimulus_record_id: LedgerRecordId,
    /// Ledger position of the Run's `ControlConsumed` fence. Everything durable
    /// before this position (including the in-flight reply that follows the
    /// stimulus in Ledger order) belongs to earlier logical turns.
    pub consumed_sequence: ConversationSeq,
    /// Typed control identity of the stimulus. Presentation keeps the
    /// message's own role and provenance; this is never projected as a
    /// synthetic user turn.
    pub kind: musteragent_run::RunControlKind,
}

/// Latest consecutive model-authored action rejection that must be projected
/// as private corrective context. It is never a conversation message and
/// never grants Tool authority.
#[derive(Debug, Clone, Eq, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "The public enum exposes these payloads by value to host implementations."
)]
pub enum MaterializedModelActionRejection {
    InvalidPublicDeliveryWithCandidate {
        contract_ref: musteragent_identity::VersionedKey,
        issue: musteragent_execution_context::PublicDeliveryIssue,
        repair: musteragent_execution_context::PublicDeliveryRejectionV1,
        candidate: MaterializedContent,
        consecutive_count: NonZeroU32,
    },
    InvalidPublicDelivery {
        contract_ref: musteragent_identity::VersionedKey,
        issue: musteragent_execution_context::PublicDeliveryIssue,
        consecutive_count: NonZeroU32,
    },
    ToolNotExposed {
        attempted_name: WireName,
        consecutive_count: NonZeroU32,
    },
    InvalidToolArguments {
        attempted_name: WireName,
        issues: Vec<musteragent_runtime_contract::ToolArgumentValidationIssue>,
        consecutive_count: NonZeroU32,
    },
}

/// Frozen Runtime-core guard against repeatedly receiving the same rejected
/// model action. Two corrective turns are allowed: weaker models often repeat
/// a mistake once before following specific feedback. A third consecutive
/// rejection with the same durable fingerprint terminates with that
/// rejection's real protocol code. A materially different rejection starts a
/// fresh correction boundary.
pub const MAX_CONSECUTIVE_MODEL_ACTION_REJECTIONS: u32 = 3;

/// Complete durable source required to rebuild one model iteration.
#[derive(Debug, Clone, PartialEq)]
pub struct AgentInstructionMaterial {
    pub scene_members: Vec<musteragent_execution_context::AgentSceneMember>,
    pub agent_id: musteragent_identity::AgentId,
    pub revision: NonZeroU64,
    /// None explicitly clears previously admitted instructions.
    pub content: Option<MaterializedContent>,
}

/// Planning locator derived from the original signed input.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DesktopSourceHost {
    pub membership_id: uuid::Uuid,
    pub membership_epoch: NonZeroU64,
}

/// Durable reason a previous primary model invocation entered context-capacity
/// recovery.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum ContextCapacityCause {
    /// Provider reported context-window token overflow (`model_context_exceeded`).
    ContextWindowExceeded,
    /// Provider rejected the HTTP request body size (`request_too_large` / HTTP 413).
    RequestBodyTooLarge,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ContextMaterial {
    /// Immutable orchestration lineage, verified by the source owner. A derived
    /// task retains source permissions without claiming its Goal history window.
    pub derived_source_run_id: Option<RunId>,
    pub desktop_source_host: Option<DesktopSourceHost>,
    /// Current account-owned instructions sampled at this physical planning boundary.
    /// Kept separate from the immutable admission snapshot and preserved in the sealed request.
    pub agent_instructions: Option<AgentInstructionMaterial>,
    /// Current original approval facts; never summarized into narrative history.
    pub dialogue_approval_context: Option<musteragent_execution_context::DialogueApprovalContext>,
    /// Current bounded execution ownership; outside lossy narrative summaries.
    pub dialogue_execution_context: Option<musteragent_execution_context::DialogueExecutionContext>,
    /// Consumed input that superseded the immutable first compression window.
    pub superseding_control_id: Option<LedgerRecordId>,
    /// Original source Owner's observed prepared-plan lineage. None retains
    /// legacy generation-1 behavior; durable forward stores supply a selection
    /// made by the shared rule and revalidate it at commit and model begin.
    pub plan_selection: Option<crate::ContextPlanSelection>,
    /// Successful source reads captured for the final transaction's current
    /// content authorization check. This is metadata, never a cache permit.
    pub source_content_refs: Vec<ContentRef>,
    /// Precomputed `model-image@1` rendition metadata keyed by source image
    /// `ContentId` for images appearing in `entries`.
    pub image_renditions: BTreeMap<ContentId, ModelImageRenditionEntry>,
    /// Verified original display names keyed by source attachment `ContentId`,
    /// preserved from `MessageAccepted` / `MessageImported` and foreign
    /// `AgentDialogueContent::UserMessage` attachments for deterministic
    /// MediaBudget attachment cards.
    pub attachment_display_names: BTreeMap<ContentId, String>,
    pub run_context: RunContext,
    /// Durable admission boundary of the target Run. Records authored by this
    /// Run at or before this sequence are its initial turn stimulus; later
    /// records are its own execution suffix.
    pub admitted_sequence: ConversationSeq,
    /// Exact original user-message Ledger record bound by this Run's retry
    /// admission. Reused as the turn stimulus without changing its provenance
    /// or creating a second conversation message.
    pub retry_stimulus_record_id: Option<LedgerRecordId>,
    /// Typed Run-control stimuli consumed by this Run, each with its exact
    /// durable consumption cut. Sourced from the Run's own ControlQueued /
    /// ControlConsumed facts; unconsumed control messages are not part of the
    /// material at all. Retried or replanned iterations reload the same cuts,
    /// so a failed model call never loses an already-consumed stimulus.
    pub consumed_stimulus_cuts: Vec<ConsumedStimulusCut>,
    pub runtime_snapshot: RuntimeSnapshotContent,
    pub resolved_tools: Vec<crate::ResolvedContextTool>,
    /// Physical Tool surface policy for this model request. `DenyAll` is used
    /// by independent evaluation Runs and is enforced again by the planner;
    /// it is not an advisory prompt instruction.
    pub tool_policy: ContextToolPolicy,
    /// Exact Tool projection rebuilt from the Run Snapshot and discovery
    /// Ledger facts in first-disclosure order.
    pub exposed_tool_keys: Vec<ToolKey>,
    pub prompt_sections: Vec<MaterializedContent>,
    pub disclosed_skills: Vec<MaterializedSkill>,
    pub memories: Vec<MaterializedMemory>,
    pub instincts: Vec<MaterializedInstinct>,
    pub execution_plan: Option<MaterializedExecutionPlan>,
    /// Pending or delivered-but-unacknowledged asynchronous ChildReports,
    /// ordered by their durable delivery timestamp and stable ID.
    pub delegation_completions: Vec<MaterializedDelegationCompletion>,
    /// Private durable feedback derived from the latest physical model
    /// invocation. `None` means the latest invocation was not rejected before
    /// Tool admission.
    pub model_action_rejection: Option<MaterializedModelActionRejection>,
    /// Latest primary invocation is a durable, explicitly classified context
    /// overflow or request-body limit rejection. The pinned compaction policy
    /// decides whether to recover it.
    pub context_capacity_exceeded: bool,
    /// Typed cause of the latest capacity rejection (`ContextWindowExceeded` or
    /// `RequestBodyTooLarge`), when durable recovery was triggered by a capacity
    /// failure. `None` when no capacity recovery is active.
    pub context_capacity_cause: Option<ContextCapacityCause>,
    /// Failed primary invocation whose durable retry/repair release authorizes
    /// this turn. Cleared by the next primary start; never sourced from prose.
    pub model_recovery: Option<InvocationId>,
    /// Exact persisted canonical bytes of the last rejected primary request.
    pub rejected_request_bytes: Option<u64>,
    /// Exact Provider wire-encoded body bytes of the last rejected primary
    /// request (recorded on HTTP 413 / `request_too_large` or context-window
    /// overflow). Drives the `0.70x` learned-limit reduction and shrink guard.
    pub rejected_encoded_body_bytes: Option<u64>,
    /// Smallest Provider wire-encoded body size ever rejected with HTTP 413
    /// (`request_too_large`) earlier in this Run, persisted across subsequent
    /// turns so a Run never re-triggers the same proxy body limit.
    pub run_request_too_large_rejected_bytes: Option<u64>,
    /// True when the latest failed primary invocation could not load an inline
    /// attachment (`ResourceFileUnavailable` or `ContentIntegrityFailed`). The
    /// replan sends every binary attachment as a deterministic reference card so
    /// the conversation does not stall on one unreadable blob.
    pub inline_content_unavailable: bool,
    pub entries: Vec<ContextEntry>,
    /// Entries complete material would carry but this source did not hydrate,
    /// in presentation order. Non-empty only when `previous_context` seeds the
    /// request and Context Core's baseline admission found that no part of the
    /// request can use them (`crate::ContextBaselineAdmission`).
    pub omitted_entries: Vec<crate::ContextEntryOutline>,
    /// One-based identity of the next product-visible Assistant response
    /// owned by this Run. Physical model iterations within one response turn
    /// share the same ordinal; a follow-up/control or another durable wake-up
    /// after a committed response advances it.
    pub next_assistant_response_ordinal: NonZeroU32,
    pub usage_anchor: Option<ContextUsageAnchor>,
    /// Successful current-Run input usage, invalidated by an installed checkpoint.
    pub measured_usage: Option<MeasuredContextUsage>,
    /// Latest applicable durable compaction projection. This is loaded by
    /// exact ContentRef so rolling summaries and post-compaction continuation
    /// never depend on an in-memory Worker or a mutable projection cache.
    pub previous_context: Option<MaterializedContextBaseline>,
    /// Active immutable conversation lineage at the sealed Ledger cutoff.
    pub active_branch_id: Option<ContextBranchId>,
    /// Highest Ledger sequence considered by this rebuild. A persisted
    /// compaction slot freezes this value across replacement Attempts.
    pub ledger_cutoff: ConversationSeq,
    pub source_seq_from: ConversationSeq,
    pub source_seq_to: ConversationSeq,
}

/// Transient dependencies of a candidate plan. The plan store checks these
/// under its existing commit lane; they do not change the sealed request bytes
/// or immutable ContextSnapshot identity.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ContextSourceFence {
    pub content_refs: Vec<ContentRef>,
    pub active_branch_id: Option<ContextBranchId>,
    pub ledger_cutoff: ConversationSeq,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum ContextToolPolicy {
    SnapshotDiscovery,
    DenyAll,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ContextSummaryItem {
    pub source_sequence: ConversationSeq,
    pub source_record_ids: Vec<LedgerRecordId>,
    pub role: ContextSummaryRole,
    pub excerpt: String,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum ContextSummaryRole {
    Runtime,
    User,
    Assistant,
    Tool,
}

impl From<CanonicalRole> for ContextSummaryRole {
    fn from(value: CanonicalRole) -> Self {
        match value {
            CanonicalRole::User => Self::User,
            CanonicalRole::Assistant => Self::Assistant,
            CanonicalRole::Tool => Self::Tool,
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Default)]
pub struct ContextFileOperations {
    pub read: Vec<String>,
    pub written: Vec<String>,
    pub edited: Vec<String>,
}

/// Structured, provenance-complete compaction projection. The narrative is
/// model-generated; `items` remains a bounded inspectable index. Neither is a
/// replacement for the immutable Ledger source range.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ContextSummaryDocument {
    pub schema_version: &'static str,
    pub compacted: bool,
    pub source_seq_from: ConversationSeq,
    pub source_seq_to: ConversationSeq,
    pub summary: Option<String>,
    pub generator_invocation_id: Option<InvocationId>,
    pub previous_summary_ref: Option<ContentRef>,
    pub summarized_record_ids: Vec<LedgerRecordId>,
    pub file_operations: ContextFileOperations,
    pub items: Vec<ContextSummaryItem>,
    pub omitted_item_count: u64,
}

pub const LEGACY_CONTEXT_SUMMARY_SCHEMA: &str = "musteragent.legacy.context.summary.v1";
pub const CONTEXT_SUMMARY_SCHEMA: &str = "musteragent.legacy.context.summary.v2";
/// Summary produced exclusively from execution-isolated context sources.
pub const ISOLATED_CONTEXT_SUMMARY_SCHEMA: &str = "musteragent.context.summary.v3";
pub const NATIVE_CONTEXT_SUMMARY_SCHEMA: &str = "musteragent.context.summary.v4";

impl ContextMaterial {
    /// Closed logical identity; a hosted caller cannot label another cut as steering.
    pub fn runtime_compaction_source(
        &self,
    ) -> Result<crate::CompactionSource, crate::ContextPlanError> {
        let Some(id) = self.superseding_control_id else {
            return Ok(crate::CompactionSource::RuntimeLedger);
        };
        let cut = self
            .plan_selection
            .and_then(|selection| selection.source_control)
            .ok_or_else(crate::ContextPlanError::invariant)?;
        if cut.record_id != id || cut.sequence != self.ledger_cutoff {
            return Err(crate::ContextPlanError::invariant());
        }
        Ok(crate::CompactionSource::AfterControl(id))
    }
}

/// Default per-pass bound for background ready-state rendition prebuilding.
pub const DEFAULT_BACKGROUND_RENDITION_ENSURES_PER_PASS: usize = 8;

/// Controls how context-material loading resolves missing image renditions.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum RenditionLoadMode {
    /// Foreground Run load: batch-lookup every image in the window, generate
    /// missing images belonging to the **current Run** (`source_run_id ==
    /// Some(run_id)` or `source_sequence >= admitted_sequence`) at foreground
    /// priority, and hand any missing **historical** images to bounded
    /// background backfill so the first model call never blocks on history.
    CurrentRunOnly {
        run_id: RunId,
        admitted_sequence: ConversationSeq,
    },
    /// Background prebuild: batch-lookup every image and generate up to
    /// `max_ensures` missing images (newest-first) at background priority;
    /// hand any remainder to bounded background backfill.
    BackgroundBounded { max_ensures: usize },
    /// Only look up already-persisted renditions; never decode/encode on the
    /// hot path.
    LookupOnly,
}

/// Non-overlapping per-batch rendition load telemetry counters.
#[derive(Debug, Default, Copy, Clone, Eq, PartialEq)]
pub struct RenditionLoadSummary {
    pub hit_ready: u64,
    pub hit_unsupported: u64,
    pub miss: u64,
    pub backfill_enqueued: u64,
    pub sync_ready: u64,
    pub sync_unsupported: u64,
    pub degraded: u64,
    pub sync_duration_us: u64,
}

/// Result of resolving `model-image@1` renditions for a context material batch.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct ContextImageRenditionsLoad {
    pub renditions: BTreeMap<ContentId, ModelImageRenditionEntry>,
    pub extra_refs: Vec<ContentRef>,
    pub missing_historical: Vec<ContentRef>,
    pub summary: RenditionLoadSummary,
}

/// Collects every distinct [`CanonicalContentPart::Image`] reference appearing
/// in `entries` (both direct message entries and bound history pages),
/// preserving first-occurrence order.
#[must_use]
pub fn collect_image_content_refs(entries: &[ContextEntry]) -> Vec<ContentRef> {
    collect_image_content_refs_with_scope(entries, None).0
}

fn collect_image_content_refs_with_scope(
    entries: &[ContextEntry],
    current_run: Option<(RunId, ConversationSeq)>,
) -> (Vec<ContentRef>, BTreeSet<ContentId>) {
    let mut seen = BTreeSet::new();
    let mut current_run_ids = BTreeSet::new();
    let mut images = Vec::new();
    for entry in entries {
        let entry_is_current_run = current_run.is_some_and(|(run_id, admitted_seq)| {
            entry.source_run_id == Some(run_id) || entry.source_sequence >= admitted_seq
        });
        for part in &entry.message.content {
            if let CanonicalContentPart::Image(reference) = part {
                if entry_is_current_run {
                    current_run_ids.insert(reference.content_id);
                }
                if seen.insert(reference.content_id) {
                    images.push(reference.clone());
                }
            }
        }
        if let Some(page) = &entry.history_page {
            for item in &page.history.items {
                if let crate::ConversationHistoryItem::Message(message, _) = item {
                    for part in &message.content {
                        if let CanonicalContentPart::Image(reference) = part
                            && seen.insert(reference.content_id)
                        {
                            images.push(reference.clone());
                        }
                    }
                }
            }
        }
    }
    (images, current_run_ids)
}

/// Resolves `model-image@1` rendition metadata for every image referenced by
/// `entries`. Transient storage errors and derived-rendition corruption degrade
/// cleanly to "no rendition" (emitting error-level
/// `media.rendition.integrity_violation` telemetry on rendition corruption so
/// the Run proceeds using the source image); only **source** content integrity
/// failures (`ModelImageRenditionError::SourceCorrupt`) fail closed.
pub async fn load_context_image_renditions(
    renditions: &dyn ModelImageRenditions,
    tenant_id: TenantId,
    entries: &[ContextEntry],
    mode: RenditionLoadMode,
    backfill: Option<&musteragent_runtime_content::ModelImageRenditionBackfillSender>,
) -> Result<ContextImageRenditionsLoad, ModelImageRenditionError> {
    let current_run = match mode {
        RenditionLoadMode::CurrentRunOnly {
            run_id,
            admitted_sequence,
        } => Some((run_id, admitted_sequence)),
        RenditionLoadMode::BackgroundBounded { .. } | RenditionLoadMode::LookupOnly => None,
    };
    let (images, current_run_ids) = collect_image_content_refs_with_scope(entries, current_run);
    if images.is_empty() {
        return Ok(ContextImageRenditionsLoad::default());
    }
    let profile = ModelImageRenditionProfile::ModelImageV1;
    let ids: Vec<ContentId> = images
        .iter()
        .map(|reference| reference.content_id)
        .collect();
    let mut resolved = match renditions.lookup_batch(tenant_id, &ids, profile).await {
        Ok(map) => map,
        Err(ModelImageRenditionError::SourceCorrupt) => {
            return Err(ModelImageRenditionError::SourceCorrupt);
        }
        Err(ModelImageRenditionError::Corrupt) => {
            let degraded = images.len() as u64;
            tracing::error!(
                tenant_id = %tenant_id,
                media.rendition.integrity_violation = 1u64,
                media.rendition.batch.degraded = degraded,
                reason = "corrupt_row",
                "derived model image rendition batch lookup reported corruption; proceeding with source images"
            );
            return Ok(ContextImageRenditionsLoad {
                renditions: BTreeMap::new(),
                extra_refs: Vec::new(),
                missing_historical: Vec::new(),
                summary: RenditionLoadSummary {
                    degraded,
                    ..RenditionLoadSummary::default()
                },
            });
        }
        Err(error) => {
            let degraded = images.len() as u64;
            tracing::warn!(
                tenant_id = %tenant_id,
                error = %error,
                media.rendition.batch.degraded = degraded,
                reason = "lookup_unavailable",
                "degrading model image renditions because batch lookup failed transiently"
            );
            return Ok(ContextImageRenditionsLoad {
                renditions: BTreeMap::new(),
                extra_refs: Vec::new(),
                missing_historical: Vec::new(),
                summary: RenditionLoadSummary {
                    degraded,
                    ..RenditionLoadSummary::default()
                },
            });
        }
    };

    let mut summary = RenditionLoadSummary::default();
    let mut extra_refs = Vec::new();
    let mut missing = Vec::new();

    for source in &images {
        if let Some(entry) = resolved.get(&source.content_id) {
            match entry {
                ModelImageRenditionEntry::Ready(rendition) => {
                    summary.hit_ready += 1;
                    extra_refs.push(source.clone());
                    if rendition.content_ref.content_id != source.content_id {
                        extra_refs.push(rendition.content_ref.clone());
                    }
                }
                ModelImageRenditionEntry::Unsupported => {
                    summary.hit_unsupported += 1;
                }
            }
        } else {
            missing.push(source.clone());
        }
    }

    let mut to_ensure = Vec::new();
    let mut missing_historical = Vec::new();
    let ensure_priority = match mode {
        RenditionLoadMode::LookupOnly => {
            summary.miss = missing.len() as u64;
            ModelImageEncodePriority::Background
        }
        RenditionLoadMode::CurrentRunOnly { .. } => {
            for source in missing {
                if current_run_ids.contains(&source.content_id) {
                    to_ensure.push(source);
                } else {
                    summary.miss += 1;
                    missing_historical.push(source);
                }
            }
            missing_historical.reverse();
            ModelImageEncodePriority::Foreground
        }
        RenditionLoadMode::BackgroundBounded { max_ensures } => {
            missing.reverse();
            for source in missing {
                if to_ensure.len() < max_ensures {
                    to_ensure.push(source);
                } else {
                    summary.miss += 1;
                    missing_historical.push(source);
                }
            }
            ModelImageEncodePriority::Background
        }
    };

    for source in &to_ensure {
        let started = Instant::now();
        match resolve_model_image_rendition(
            Some(renditions),
            tenant_id,
            source,
            profile,
            ensure_priority,
        )
        .await
        {
            Ok(ResolvedModelImage::Rendition(rendition)) => {
                let duration_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                summary.sync_duration_us = summary.sync_duration_us.saturating_add(duration_us);
                summary.sync_ready += 1;
                extra_refs.push(source.clone());
                if rendition.content_ref.content_id != source.content_id {
                    extra_refs.push(rendition.content_ref.clone());
                }
                tracing::info!(
                    tenant_id = %tenant_id,
                    source_content_id = %source.content_id,
                    media.rendition.image.sync_encoded = 1u64,
                    media.rendition.image.duration_us = duration_us,
                    media.rendition.image.unsupported = 0u64,
                    "generated model image rendition during context material loading"
                );
                resolved.insert(
                    source.content_id,
                    ModelImageRenditionEntry::Ready(rendition),
                );
            }
            Ok(ResolvedModelImage::Unsupported) => {
                let duration_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                summary.sync_duration_us = summary.sync_duration_us.saturating_add(duration_us);
                summary.sync_unsupported += 1;
                tracing::info!(
                    tenant_id = %tenant_id,
                    source_content_id = %source.content_id,
                    media.rendition.image.sync_encoded = 1u64,
                    media.rendition.image.duration_us = duration_us,
                    media.rendition.image.unsupported = 1u64,
                    "generated model image rendition during context material loading"
                );
                resolved.insert(source.content_id, ModelImageRenditionEntry::Unsupported);
            }
            Ok(ResolvedModelImage::Original { degraded, .. }) => {
                summary.degraded += 1;
                match degraded {
                    Some(ModelImageDegradationReason::RenditionCorrupt) => {
                        tracing::error!(
                            tenant_id = %tenant_id,
                            source_content_id = %source.content_id,
                            media.rendition.integrity_violation = 1u64,
                            media.rendition.image.degraded = 1u64,
                            reason = "rendition_corrupt",
                            "derived model image rendition failed integrity verification; falling back to source image"
                        );
                    }
                    Some(ModelImageDegradationReason::Unavailable) | None => {
                        tracing::warn!(
                            tenant_id = %tenant_id,
                            source_content_id = %source.content_id,
                            media.rendition.image.degraded = 1u64,
                            reason = "unavailable",
                            "degrading model image rendition after transient storage or encode error"
                        );
                    }
                }
            }
            Err(ModelImageRenditionError::SourceCorrupt) => {
                return Err(ModelImageRenditionError::SourceCorrupt);
            }
            Err(ModelImageRenditionError::NotFound | ModelImageRenditionError::Unauthorized) => {
                summary.degraded += 1;
                tracing::warn!(
                    tenant_id = %tenant_id,
                    source_content_id = %source.content_id,
                    media.rendition.image.degraded = 1u64,
                    reason = "source_inaccessible",
                    "skipping model image rendition for missing or inaccessible source content"
                );
            }
            Err(ModelImageRenditionError::Unavailable | ModelImageRenditionError::Corrupt) => {
                unreachable!("resolve_model_image_rendition degrades Unavailable and Corrupt")
            }
        }
    }

    if !missing_historical.is_empty()
        && let Some(sender) = backfill
    {
        summary.backfill_enqueued =
            sender.enqueue(tenant_id, missing_historical.clone(), profile) as u64;
    }

    tracing::debug!(
        tenant_id = %tenant_id,
        media.rendition.batch.hit_ready = summary.hit_ready,
        media.rendition.batch.hit_unsupported = summary.hit_unsupported,
        media.rendition.batch.miss = summary.miss,
        media.rendition.batch.backfill_enqueued = summary.backfill_enqueued,
        media.rendition.batch.sync_ready = summary.sync_ready,
        media.rendition.batch.sync_unsupported = summary.sync_unsupported,
        media.rendition.batch.degraded = summary.degraded,
        media.rendition.batch.sync_duration_us = summary.sync_duration_us,
        "resolved context material image renditions"
    );
    Ok(ContextImageRenditionsLoad {
        renditions: resolved,
        extra_refs,
        missing_historical,
        summary,
    })
}

#[cfg(test)]
mod image_rendition_tests {
    use super::*;
    use musteragent_content_ref::{MediaType, Sha256};
    use musteragent_runtime_content::{
        ApplicationFuture, ModelImageEncodePriority, ModelImageRendition,
        model_image_rendition_backfill_queue,
    };
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    struct FakeRenditions {
        entries: Mutex<BTreeMap<ContentId, ModelImageRenditionEntry>>,
        lookup_error: Option<ModelImageRenditionError>,
        ensure_errors: BTreeMap<ContentId, ModelImageRenditionError>,
        unsupported_sources: BTreeSet<ContentId>,
        ensure_calls: AtomicUsize,
        priorities: Mutex<Vec<(ContentId, ModelImageEncodePriority)>>,
    }

    impl FakeRenditions {
        fn new(initial: BTreeMap<ContentId, ModelImageRenditionEntry>) -> Self {
            Self {
                entries: Mutex::new(initial),
                lookup_error: None,
                ensure_errors: BTreeMap::new(),
                unsupported_sources: BTreeSet::new(),
                ensure_calls: AtomicUsize::new(0),
                priorities: Mutex::new(Vec::new()),
            }
        }
    }

    impl ModelImageRenditions for FakeRenditions {
        fn ensure_with_priority<'a>(
            &'a self,
            _tenant_id: TenantId,
            source: &'a ContentRef,
            _profile: ModelImageRenditionProfile,
            priority: ModelImageEncodePriority,
        ) -> ApplicationFuture<'a, Result<ModelImageRenditionEntry, ModelImageRenditionError>>
        {
            self.ensure_calls.fetch_add(1, Ordering::SeqCst);
            self.priorities
                .lock()
                .expect("lock")
                .push((source.content_id, priority));
            let source = source.clone();
            Box::pin(async move {
                if let Some(&err) = self.ensure_errors.get(&source.content_id) {
                    return Err(err);
                }
                if self.unsupported_sources.contains(&source.content_id) {
                    self.entries
                        .lock()
                        .expect("lock")
                        .insert(source.content_id, ModelImageRenditionEntry::Unsupported);
                    return Ok(ModelImageRenditionEntry::Unsupported);
                }
                let derived = ModelImageRenditionEntry::Ready(ModelImageRendition {
                    content_ref: ContentRef {
                        content_id: ContentId::generate(),
                        media_type: MediaType::new("image/jpeg").expect("media"),
                        byte_length: 2048,
                        sha256: Sha256::digest(b"derived"),
                    },
                    width: 800,
                    height: 600,
                });
                self.entries
                    .lock()
                    .expect("lock")
                    .insert(source.content_id, derived.clone());
                Ok(derived)
            })
        }

        fn lookup<'a>(
            &'a self,
            _tenant_id: TenantId,
            source_content_id: ContentId,
            _profile: ModelImageRenditionProfile,
        ) -> ApplicationFuture<'a, Result<Option<ModelImageRenditionEntry>, ModelImageRenditionError>>
        {
            Box::pin(async move {
                if let Some(err) = self.lookup_error {
                    return Err(err);
                }
                Ok(self
                    .entries
                    .lock()
                    .expect("lock")
                    .get(&source_content_id)
                    .cloned())
            })
        }
    }

    fn img_ref(tag: &[u8]) -> ContentRef {
        ContentRef {
            content_id: ContentId::generate(),
            media_type: MediaType::new("image/png").expect("media"),
            byte_length: 4096,
            sha256: Sha256::digest(tag),
        }
    }

    fn entry_with_image(
        seq: u64,
        role: CanonicalRole,
        source_run_id: Option<RunId>,
        reference: ContentRef,
    ) -> ContextEntry {
        let seq = ConversationSeq::new(seq).expect("seq");
        ContextEntry {
            history_page: None,
            runtime_events: Vec::new(),
            source_sequence: seq,
            presentation_order: ContextPresentationOrder::ledger(seq),
            source_record_ids: vec![LedgerRecordId::generate()],
            source_run_id,
            assistant_origin: None,
            message: CanonicalMessage {
                role,
                content: vec![CanonicalContentPart::Image(reference)],
                tool_calls: Vec::new(),
                tool_call_id: None,
                tool_name: None,
                reasoning: None,
            },
            continuation_delta_for: None,
        }
    }

    #[tokio::test]
    async fn current_run_only_defers_historical_images_to_background_backfill_and_tracks_distinct_counts()
     {
        let tenant = TenantId::generate();
        let prev_run = RunId::generate();
        let cur_run = RunId::generate();
        let cached_ready = img_ref(b"cached-ready");
        let cached_unsup = img_ref(b"cached-unsup");
        let hist_missing_1 = img_ref(b"hist-1");
        let hist_missing_2 = img_ref(b"hist-2");
        let cur_tool_img = img_ref(b"cur-tool");
        let cur_unsup_img = img_ref(b"cur-unsup");

        let cached_rend = ModelImageRenditionEntry::Ready(ModelImageRendition {
            content_ref: cached_ready.clone(),
            width: 100,
            height: 100,
        });
        let mut initial = BTreeMap::new();
        initial.insert(cached_ready.content_id, cached_rend.clone());
        initial.insert(
            cached_unsup.content_id,
            ModelImageRenditionEntry::Unsupported,
        );
        let mut fake = FakeRenditions::new(initial);
        fake.unsupported_sources.insert(cur_unsup_img.content_id);
        let port = Arc::new(fake);

        let entries = vec![
            entry_with_image(1, CanonicalRole::User, Some(prev_run), cached_ready.clone()),
            entry_with_image(2, CanonicalRole::User, Some(prev_run), cached_unsup.clone()),
            entry_with_image(
                3,
                CanonicalRole::User,
                Some(prev_run),
                hist_missing_1.clone(),
            ),
            entry_with_image(
                4,
                CanonicalRole::User,
                Some(prev_run),
                hist_missing_2.clone(),
            ),
            entry_with_image(5, CanonicalRole::Tool, Some(cur_run), cur_tool_img.clone()),
            entry_with_image(6, CanonicalRole::User, Some(cur_run), cur_unsup_img.clone()),
        ];

        let lookup_out = load_context_image_renditions(
            port.as_ref(),
            tenant,
            &entries,
            RenditionLoadMode::LookupOnly,
            None,
        )
        .await
        .expect("lookup only");
        assert_eq!(port.ensure_calls.load(Ordering::SeqCst), 0);
        assert_eq!(lookup_out.summary.hit_ready, 1);
        assert_eq!(lookup_out.summary.hit_unsupported, 1);
        assert_eq!(lookup_out.summary.miss, 4);
        assert_eq!(lookup_out.summary.sync_ready, 0);
        assert_eq!(lookup_out.summary.sync_unsupported, 0);

        let (backfill_tx, backfill_rx) = model_image_rendition_backfill_queue();
        let cur_out = load_context_image_renditions(
            port.as_ref(),
            tenant,
            &entries,
            RenditionLoadMode::CurrentRunOnly {
                run_id: cur_run,
                admitted_sequence: ConversationSeq::new(5).expect("seq"),
            },
            Some(&backfill_tx),
        )
        .await
        .expect("current run only");
        assert_eq!(port.ensure_calls.load(Ordering::SeqCst), 2);
        assert_eq!(cur_out.summary.hit_ready, 1);
        assert_eq!(cur_out.summary.hit_unsupported, 1);
        assert_eq!(cur_out.summary.miss, 2);
        assert_eq!(cur_out.summary.backfill_enqueued, 2);
        assert_eq!(cur_out.summary.sync_ready, 1);
        assert_eq!(cur_out.summary.sync_unsupported, 1);
        assert_eq!(cur_out.summary.degraded, 0);
        assert_eq!(
            cur_out.missing_historical,
            vec![hist_missing_2.clone(), hist_missing_1.clone()]
        );

        drop(backfill_tx);
        backfill_rx
            .run_until(
                Arc::clone(&port) as Arc<dyn ModelImageRenditions>,
                std::future::pending(),
            )
            .await;
        assert_eq!(port.ensure_calls.load(Ordering::SeqCst), 4);
        let priorities = port.priorities.lock().expect("lock").clone();
        assert_eq!(
            priorities,
            vec![
                (
                    cur_tool_img.content_id,
                    ModelImageEncodePriority::Foreground
                ),
                (
                    cur_unsup_img.content_id,
                    ModelImageEncodePriority::Foreground
                ),
                (
                    hist_missing_2.content_id,
                    ModelImageEncodePriority::Background
                ),
                (
                    hist_missing_1.content_id,
                    ModelImageEncodePriority::Background
                ),
            ]
        );
    }

    #[tokio::test]
    async fn transient_and_derived_rendition_corruption_degrade_while_source_corrupt_fails_closed()
    {
        let tenant = TenantId::generate();
        let run_id = RunId::generate();
        let ok_img = img_ref(b"ok");
        let throttled_img = img_ref(b"throttled");
        let corrupt_rendition_img = img_ref(b"corrupt-rendition");
        let corrupt_source_img = img_ref(b"corrupt-source");

        let mut lookup_down = FakeRenditions::new(BTreeMap::new());
        lookup_down.lookup_error = Some(ModelImageRenditionError::Unavailable);
        let entries = vec![entry_with_image(
            1,
            CanonicalRole::User,
            Some(run_id),
            ok_img.clone(),
        )];
        let degraded = load_context_image_renditions(
            &lookup_down,
            tenant,
            &entries,
            RenditionLoadMode::CurrentRunOnly {
                run_id,
                admitted_sequence: ConversationSeq::new(1).expect("seq"),
            },
            None,
        )
        .await
        .expect("transient lookup outage must degrade cleanly");
        assert!(degraded.renditions.is_empty());
        assert_eq!(degraded.summary.degraded, 1);

        let mut lookup_corrupt = FakeRenditions::new(BTreeMap::new());
        lookup_corrupt.lookup_error = Some(ModelImageRenditionError::Corrupt);
        let degraded_corrupt = load_context_image_renditions(
            &lookup_corrupt,
            tenant,
            &entries,
            RenditionLoadMode::LookupOnly,
            None,
        )
        .await
        .expect("corrupt derived rendition lookup must not fail the Run");
        assert!(degraded_corrupt.renditions.is_empty());
        assert_eq!(degraded_corrupt.summary.degraded, 1);

        let mut partial = FakeRenditions::new(BTreeMap::new());
        partial.ensure_errors.insert(
            throttled_img.content_id,
            ModelImageRenditionError::Unavailable,
        );
        let two_entries = vec![
            entry_with_image(1, CanonicalRole::User, Some(run_id), ok_img.clone()),
            entry_with_image(2, CanonicalRole::User, Some(run_id), throttled_img.clone()),
        ];
        let partial_out = load_context_image_renditions(
            &partial,
            tenant,
            &two_entries,
            RenditionLoadMode::CurrentRunOnly {
                run_id,
                admitted_sequence: ConversationSeq::new(1).expect("seq"),
            },
            None,
        )
        .await
        .expect("transient ensure failure must degrade only that image");
        assert!(partial_out.renditions.contains_key(&ok_img.content_id));
        assert!(
            !partial_out
                .renditions
                .contains_key(&throttled_img.content_id)
        );
        assert_eq!(partial_out.summary.sync_ready, 1);
        assert_eq!(partial_out.summary.degraded, 1);

        let mut corrupt_rendition = FakeRenditions::new(BTreeMap::new());
        corrupt_rendition.ensure_errors.insert(
            corrupt_rendition_img.content_id,
            ModelImageRenditionError::Corrupt,
        );
        let corrupt_rendition_entries = vec![entry_with_image(
            1,
            CanonicalRole::User,
            Some(run_id),
            corrupt_rendition_img.clone(),
        )];
        let corrupt_rendition_out = load_context_image_renditions(
            &corrupt_rendition,
            tenant,
            &corrupt_rendition_entries,
            RenditionLoadMode::CurrentRunOnly {
                run_id,
                admitted_sequence: ConversationSeq::new(1).expect("seq"),
            },
            None,
        )
        .await
        .expect("derived rendition corruption must not fail the Run");
        assert!(corrupt_rendition_out.renditions.is_empty());
        assert_eq!(corrupt_rendition_out.summary.degraded, 1);

        let mut corrupt_source = FakeRenditions::new(BTreeMap::new());
        corrupt_source.ensure_errors.insert(
            corrupt_source_img.content_id,
            ModelImageRenditionError::SourceCorrupt,
        );
        let corrupt_source_entries = vec![entry_with_image(
            1,
            CanonicalRole::User,
            Some(run_id),
            corrupt_source_img.clone(),
        )];
        assert_eq!(
            load_context_image_renditions(
                &corrupt_source,
                tenant,
                &corrupt_source_entries,
                RenditionLoadMode::CurrentRunOnly {
                    run_id,
                    admitted_sequence: ConversationSeq::new(1).expect("seq"),
                },
                None,
            )
            .await,
            Err(ModelImageRenditionError::SourceCorrupt)
        );
    }
}
