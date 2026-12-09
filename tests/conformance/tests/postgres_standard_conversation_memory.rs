//! End-to-end PostgreSQL conformance tests for Package P2:
//! - K1: Direct-conversation consent authority on `ConversationPurpose::Standard` under `PermissionMode::ServiceManaged`
//! - K2: Commit-time task-message origin check (first Run, retried Run, non-admission Run-scoped message, foreign message rejected, non-direct Run rejected)
//! - K3: `experience.publish@1` requires business consent approval under `ServiceManaged`
//! - K4: Delegated/task child Runs see only read-only memory tools (`cf19c4e2cf`), and refused consent calls return to the model as failed tool results (`81fa4918e5`)
//! - K5: `PublishedUserProfileSectionAssembler` + `KernelSnapshotBuilder::with_user_profile`
//! - K6: `musteragent_cloud_worker::LearningWorker` single-iteration execution against disposable PostgreSQL

use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use musteragent_activity::ActivityKind;
use musteragent_approval::{
    ApprovalDecision, InteractionApplication, InteractionResponseAuthority,
    InteractionResponseRef, RespondInteraction,
};
use musteragent_capability::{CapabilityEntitlement, CapabilityKey, CapabilityLocation};
use musteragent_cloud_worker::{
    DurableToolExecutor, LearningSettings, LearningWorker, PostgresWorkerTraceContextSource,
    SystemRuntimeClock, ToolServices, kernel_dispatcher,
};
use musteragent_content_ref::{ContentRef, MediaType, SchemaRef, Sha256};
use musteragent_conversation::{
    ConversationApplication, ConversationEvent, ConversationKind, CreateConversation,
    GetConversation, MessageRole, ParticipantKind, SubmitMessage,
};
use musteragent_definition::{AgentDefinitionStore, PublishedAgentVersionPointer};
use musteragent_event_envelope::{ExecutionScope, LedgerRecordKind, RuntimeHome};
use musteragent_evolution::{
    CandidateStatus, ConfidenceBps, EvolutionEvaluation, EvolutionScope, ExperienceCandidate,
    ExperienceCandidateOrigin, ExperienceKind,
};
use musteragent_execution_grant::{
    EXECUTION_GRANT_SCHEMA_V10, ExecutionGrant, ExecutionGrantAuthorityScope,
    ExecutionGrantIdentityBinding, GrantedAuxiliaryModelRoute, SignedExecutionGrant,
};
use musteragent_execution_liveness_io::{HomeExecutionActivityFactory, SystemLivenessHomeClock};
use musteragent_identity::{
    Actor, AgentId, AgentKey, AttemptNumber, CapabilityProviderId, CommandId, ConversationId,
    ConversationSeq, CorrelationId, DelegationId, DottedKey, EvolutionEvaluationId,
    EvolutionProposalId, IdempotencyKey, InteractionId, InvocationId, LedgerRecordId, MemoryId,
    MemoryVersionId, MessageId, ParticipantId, PrincipalId, PrincipalKind, ProductId, RunId,
    RuntimeSnapshotId, TenantId, ToolCallId, UtcTimestamp, VersionNumber, VersionedKey,
};
use musteragent_ledger::{DomainEvent, LedgerPayload};
use musteragent_loop::{
    AgentLoopJournal, DurableToolCompletion, PlannedToolCall, ToolExecutionOutcome, ToolExecutor,
};
use musteragent_memory::{
    MemoryConfidenceBps, MemoryKind, MemoryLifecycle, MemoryRecord, MemoryScope, MemorySource,
    MemoryVersion,
};
use musteragent_model::{
    ApiFormat, AuxiliaryModelRole, CredentialGrantRef, ModelRoute, PricingVersionRef,
    ProviderStatePolicy,
};
use musteragent_object_store::ObjectStoreBlobStore;
use musteragent_policy::{ApprovalRequirement, DataClassification, Decision, Effect, PermissionMode};
use musteragent_postgres::{
    PostgresAgentDefinitionStore, PostgresAgentLoopJournal, PostgresCloudDelegation,
    PostgresContentStore, PostgresDispatchStore, PostgresFencedMemoryToolCommitter,
    PostgresFencedToolInvocationJournal, PostgresInteractionApplicationStore,
    PostgresMemoryEvolutionStore, PostgresRuntimeApplicationStore, PostgresSecurityAuditPipeline,
    PostgresToolExecutionMaterialSource, PostgresToolInvocationStore, migrate,
};
use musteragent_run::{
    AttemptContext, EnqueueRunControl, GetRun, RetryRun, RunApplication, RunControlKind, RunStatus,
    WorkerId,
};
use musteragent_runtime_application::{
    ApplicationClock, KernelSnapshotBuilder, RuntimeApplication, RuntimeApplicationPorts,
    RuntimeSnapshotResolution, RuntimeSnapshotResolver, SnapshotResolutionRequest,
    USER_PROFILE_PROMPT_SECTION, derive_admission_run_id, runtime_error,
};
use musteragent_runtime_automation::CloudDelegationTools;
use musteragent_runtime_capability::{
    CapabilityResult, DialogueToolInvocation, FencedToolInvocationJournal, ToolExecutionStart,
    ToolInvocationStore, ToolPersistenceDisposition, ToolStartMode,
};
use musteragent_runtime_content::{ContentStore, PutContent};
use musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming;
use musteragent_runtime_contract::{
    ApplicationFuture, CommandDisposition, CommandEnvelope, CommandMetadata, ConversationGuard,
    DisplayText, ErrorCode, InlineInput, InputContent, ModelClass, OpaqueExternalRef,
    RequestedFeatures, RuntimeError, TraceContext, TraceParent,
};
use musteragent_runtime_memory::{
    AutomaticDreamScheduleWorkResult, ClassifyMemoryToolCommitError, CommitPreparedMemoryTool,
    DreamLearningWorkResult, EXPERIENCE_CLAIM_MEDIA_TYPE, EvolutionStore, ExperienceClaimDocument,
    ExperienceSearch, ExplicitRememberAuthorization, FencedMemoryToolCommitter,
    MemoryPersistenceDisposition, MemorySearch, MemorySearchDocument, MemoryStore,
    MemoryToolCommitFailure, MemoryToolMutation, PublishedUserProfileSectionAssembler,
    RecordEvolutionEvaluation, RememberUserMemory, TerminalLearningWorkResult,
    UserAuthoredRunOrigin, UserProfilePromptRequest,
};
use musteragent_runtime_model::{CanonicalModelRequest, JsonValue, ModelEventStream, ModelProvider};
use musteragent_context::RuntimeSnapshotDecoder as _;
use musteragent_runtime_snapshot::{
    RunExecutionPolicySnapshot, RuntimeSnapshot, RuntimeSnapshotContent,
};
use musteragent_scheduler::{
    AdmissionApplication, AdmissionSelection, ClaimOutcome, DispatchStore,
    ExecutionGrantAuthenticator,
};
use musteragent_skill::builtin_skill_catalog_entries;
use musteragent_storage_protection::{OpaqueRefKeyring, ProtectedContentKeyring};
use musteragent_testkit::IsolatedPostgres;
use musteragent_tool::{
    BuiltinToolCatalog, CapabilityExecutionTarget, ToolInvocation, ToolInvocationStatus, ToolKey,
    ToolRetryContract, WireName,
};
use musteragent_wire::{
    ProtobufExecutionGrantProofEncoder, ProtobufLedgerPayloadCodec,
    ProtobufMeteringPublicationEncoder, ProtobufSchedulerEventEncoder, ProtobufSnapshotCodec,
};
use sqlx::{PgPool, Row as _};

#[derive(Debug)]
struct MovingClock(AtomicI64);

impl MovingClock {
    fn new(start: UtcTimestamp) -> Self {
        Self(AtomicI64::new(start.unix_millis()))
    }

    fn advance_to(&self, floor: UtcTimestamp) -> UtcTimestamp {
        let floor_ms = floor.unix_millis();
        let mut current = self.0.load(Ordering::SeqCst);
        loop {
            let issued_ms = current.max(floor_ms);
            let next_ms = issued_ms + 1;
            match self
                .0
                .compare_exchange(current, next_ms, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return UtcTimestamp::from_unix_millis(issued_ms),
                Err(actual) => current = actual,
            }
        }
    }
}

impl ApplicationClock for MovingClock {
    fn now(&self) -> UtcTimestamp {
        UtcTimestamp::from_unix_millis(self.0.fetch_add(1, Ordering::SeqCst))
    }
}

#[derive(Debug, Copy, Clone)]
struct PassthroughGrantAuthenticator;

impl ExecutionGrantAuthenticator for PassthroughGrantAuthenticator {
    fn authenticate(&self, signed: &SignedExecutionGrant) -> Result<ExecutionGrant, ErrorCode> {
        Ok(signed.claims.clone())
    }
}

struct UnusedModelProvider;

impl ModelProvider for UnusedModelProvider {
    fn stream(&self, _request: CanonicalModelRequest) -> ModelEventStream<'_> {
        panic!("tool-executor tests do not dispatch live model HTTP streams")
    }
}

struct ProfileAwareSnapshotResolver {
    builder: KernelSnapshotBuilder,
}

impl RuntimeSnapshotResolver for ProfileAwareSnapshotResolver {
    fn resolve(
        &self,
        request: SnapshotResolutionRequest,
    ) -> ApplicationFuture<'_, Result<RuntimeSnapshotResolution, RuntimeError>> {
        Box::pin(async move {
            let content = self.builder.build_content(&request).await.map_err(|code| {
                runtime_error(
                    code,
                    request.command.metadata.correlation_id,
                    code == ErrorCode::DependencyUnavailable,
                    "Snapshot material build failed",
                )
            })?;
            RuntimeSnapshot::seal(
                request.run_context.runtime_snapshot_id,
                content,
                request.now,
                &ProtobufSnapshotCodec,
            )
            .map(|snapshot| RuntimeSnapshotResolution { snapshot })
            .map_err(|_| {
                runtime_error(
                    ErrorCode::RuntimeSnapshotInvalid,
                    request.command.metadata.correlation_id,
                    false,
                    "Snapshot sealing failed",
                )
            })
        })
    }

    fn reseal_retry(
        &self,
        _tenant: TenantId,
        id: RuntimeSnapshotId,
        source: RuntimeSnapshotContent,
        now: UtcTimestamp,
        correlation: CorrelationId,
    ) -> ApplicationFuture<'_, Result<RuntimeSnapshotResolution, RuntimeError>> {
        Box::pin(async move {
            RuntimeSnapshot::seal(id, source, now, &ProtobufSnapshotCodec)
                .map(|snapshot| RuntimeSnapshotResolution { snapshot })
                .map_err(|_| {
                    runtime_error(
                        ErrorCode::RuntimeSnapshotInvalid,
                        correlation,
                        false,
                        "Retry snapshot sealing failed",
                    )
                })
        })
    }
}

struct StandardMemoryHarness {
    pool: PgPool,
    actor: Actor,
    clock: Arc<MovingClock>,
    agent_id: AgentId,
    agent_identity: musteragent_runtime_session::AgentAdmissionIdentity,
    keys: Arc<OpaqueRefKeyring>,
    recovery_keys: Arc<ProtectedContentKeyring>,
    liveness_clock: Arc<dyn musteragent_execution_liveness::LivenessHomeClock>,
    content: Arc<dyn ContentStore>,
    memory_store: Arc<PostgresMemoryEvolutionStore>,
    tool_journal: Arc<PostgresFencedToolInvocationJournal>,
    profile_assembler: PublishedUserProfileSectionAssembler<PostgresMemoryEvolutionStore>,
    snapshot_builder: KernelSnapshotBuilder,
    application: RuntimeApplication,
    executor: DurableToolExecutor,
}

impl StandardMemoryHarness {
    async fn new(pool: PgPool) -> Self {
        migrate(&pool).await.expect("apply migrations");
        let key_id = DottedKey::new("standard.memory.conformance").expect("key id");
        let keys = Arc::new(
            OpaqueRefKeyring::new(key_id.clone(), [(key_id.clone(), [47_u8; 32])])
                .expect("reference keyring"),
        );
        let recovery_keys = Arc::new(
            ProtectedContentKeyring::new(key_id.clone(), [(key_id, [47_u8; 32])])
                .expect("recovery keyring"),
        );
        let content_store = PostgresContentStore::new(
            pool.clone(),
            Arc::new(ObjectStoreBlobStore::in_memory()),
            Arc::clone(&keys),
        );
        for entry in builtin_skill_catalog_entries().expect("builtin skill catalog") {
            let reference = entry.definition.instructions_ref;
            let bytes = musteragent_skill::builtin_skill_instructions(&reference)
                .expect("compiled skill instructions");
            content_store
                .retain_runtime_release_at(&reference, bytes.as_bytes().to_vec())
                .await
                .expect("retain builtin skill instructions");
        }
        let content: Arc<dyn ContentStore> = Arc::new(content_store.clone());
        let actor = Actor {
            tenant_id: TenantId::generate(),
            principal_id: PrincipalId::generate(),
            principal_kind: PrincipalKind::User,
        };
        let now = db_now(&pool).await;
        let (agent_id, agent_identity) = publish_host_agent(&pool, actor, content.as_ref()).await;

        let memory_store = Arc::new(PostgresMemoryEvolutionStore::new(pool.clone()));
        let profile_assembler = PublishedUserProfileSectionAssembler::new(
            Arc::clone(&memory_store),
            Arc::clone(&content),
        );
        let snapshot_builder = KernelSnapshotBuilder::new(
            Arc::clone(&content),
            RunExecutionPolicySnapshot::production_defaults(),
        )
        .with_user_profile(Arc::new(profile_assembler.clone()));

        let audit = Arc::new(PostgresSecurityAuditPipeline::standard(pool.clone()));
        let app_store = Arc::new(
            PostgresRuntimeApplicationStore::with_security_audit(
                pool.clone(),
                Arc::new(ProtobufSnapshotCodec),
                Arc::clone(&audit),
            )
            .with_admission_content_store(content_store),
        );
        let interactions = Arc::new(PostgresInteractionApplicationStore::with_security_audit(
            pool.clone(),
            Arc::clone(&keys),
            Arc::new(ProtobufLedgerPayloadCodec),
            audit,
        ));
        let clock = Arc::new(MovingClock::new(now));
        let application = RuntimeApplication::new(
            AgentKey::new("assistant").expect("agent key"),
            RuntimeApplicationPorts {
                store: app_store,
                snapshots: Arc::new(ProfileAwareSnapshotResolver {
                    builder: KernelSnapshotBuilder::new(
                        Arc::clone(&content),
                        RunExecutionPolicySnapshot::production_defaults(),
                    )
                    .with_user_profile(Arc::new(profile_assembler.clone())),
                }),
                content: Arc::clone(&content),
                encoder: Arc::new(ProtobufLedgerPayloadCodec),
                clock: Arc::clone(&clock) as Arc<dyn ApplicationClock>,
                grant_authenticator: Arc::new(PassthroughGrantAuthenticator),
                interactions,
            },
        )
        .with_execution_grant_proof_encoder(Arc::new(ProtobufExecutionGrantProofEncoder));

        let codec = Arc::new(ProtobufLedgerPayloadCodec);
        let liveness_clock: Arc<dyn musteragent_execution_liveness::LivenessHomeClock> =
            Arc::new(SystemLivenessHomeClock::default());
        let loop_journal = PostgresAgentLoopJournal::new(
            pool.clone(),
            Arc::clone(&content),
            codec.clone(),
            codec.clone(),
            Arc::new(ProtobufMeteringPublicationEncoder),
            Arc::clone(&keys),
            Arc::clone(&recovery_keys),
        )
        .with_execution_liveness(Arc::new(ProtobufSnapshotCodec), liveness_clock.clone());
        let supervision = loop_journal
            .execution_supervision(Arc::new(HomeExecutionActivityFactory))
            .expect("execution supervision");
        let material_source = Arc::new(PostgresToolExecutionMaterialSource::new(
            pool.clone(),
            Arc::new(ProtobufSnapshotCodec),
            codec.clone(),
        ));
        let tool_journal = Arc::new(
            PostgresFencedToolInvocationJournal::new(
                pool.clone(),
                codec.clone(),
                codec.clone(),
                Arc::clone(&keys),
            )
            .with_execution_liveness(Arc::new(ProtobufSnapshotCodec), liveness_clock.clone()),
        );
        let dispatcher = kernel_dispatcher(ToolServices {
            database: pool.clone().into(),
            content: Arc::clone(&content),
            keys: Arc::clone(&keys),
            clock: Arc::clone(&liveness_clock),
            providers: Vec::new(),
            handlers: Vec::new(),
            media: Vec::new(),
            embeddings: None,
            model: Arc::new(UnusedModelProvider),
            metering: Arc::new(ProtobufMeteringPublicationEncoder),
            releases: Vec::new(),
            browser_unavailable_notice: Default::default(),
            image_renditions: None,
        })
        .expect("kernel dispatcher");
        let executor = DurableToolExecutor::new(
            material_source,
            Arc::clone(&tool_journal) as Arc<dyn FencedToolInvocationJournal>,
            Arc::clone(&content),
            dispatcher,
            Arc::new(SystemRuntimeClock),
            Arc::new(PostgresWorkerTraceContextSource::new(pool.clone())),
        )
        .with_execution_supervision(supervision);

        Self {
            pool,
            actor,
            clock,
            agent_id,
            agent_identity,
            keys,
            recovery_keys,
            liveness_clock,
            content,
            memory_store,
            tool_journal,
            profile_assembler,
            snapshot_builder,
            application,
            executor,
        }
    }

    async fn next_now(&self) -> UtcTimestamp {
        let db = db_now(&self.pool).await;
        self.clock.advance_to(db)
    }

    async fn create_standard_conversation(&self, tag: &str) -> (ConversationId, ParticipantId) {
        let conversation_id = ConversationId::generate();
        let now = self.next_now().await;
        let cmd = CommandEnvelope::new(
            cmd_meta(CommandId::generate(), self.actor, tag, now, None),
            CreateConversation {
                conversation_id,
                workspace_id: None,
                kind: ConversationKind::Direct,
                title: Some(DisplayText::new("Host conversation").expect("title")),
                control_home: RuntimeHome::Cloud,
            },
        )
        .expect("create conversation envelope");
        let ack = self
            .application
            .create_conversation(cmd)
            .await
            .expect("create conversation");
        assert_eq!(ack.disposition, CommandDisposition::Committed);
        let purpose: String = sqlx::query_scalar(
            "SELECT purpose FROM conversation.conversations WHERE tenant_id = $1 AND conversation_id = $2",
        )
        .bind(self.actor.tenant_id.into_uuid())
        .bind(conversation_id.into_uuid())
        .fetch_one(&self.pool)
        .await
        .expect("query conversation purpose");
        assert_eq!(purpose, "standard");

        let view = self
            .application
            .get_conversation(GetConversation {
                actor: self.actor,
                conversation_id,
            })
            .await
            .expect("get conversation");
        let user_participant = view
            .participants
            .iter()
            .find(|p| p.kind == ParticipantKind::User)
            .expect("user participant")
            .participant_id;
        (conversation_id, user_participant)
    }

    async fn current_guard(&self, conversation_id: ConversationId) -> ConversationGuard {
        let view = self
            .application
            .get_conversation(GetConversation {
                actor: self.actor,
                conversation_id,
            })
            .await
            .expect("get conversation for guard");
        ConversationGuard {
            conversation_id,
            expected_home_epoch: view.conversation.home_epoch,
            expected_conversation_seq: Some(
                ConversationSeq::new(
                    view.conversation
                        .next_conversation_seq
                        .get()
                        .saturating_sub(1),
                )
                .expect("conversation seq"),
            ),
        }
    }

    async fn submit_user_message(
        &self,
        conversation_id: ConversationId,
        participant_id: ParticipantId,
        tag: &str,
        text: &str,
    ) -> (MessageId, RunId) {
        let guard = self.current_guard(conversation_id).await;
        let now = self.next_now().await;
        let command_id = CommandId::generate();
        let message_id = MessageId::generate();
        let run_id = derive_admission_run_id(command_id).expect("derive run id");
        let cmd = CommandEnvelope::new(
            cmd_meta(command_id, self.actor, tag, now, Some(guard)),
            SubmitMessage {
                project_task_target: None,
                message_id,
                participant_id,
                content: InputContent::InlineUtf8(InlineInput::new(text).expect("inline input")),
                attachment_refs: Vec::new(),
                requested_model_class: ModelClass::new("chat.balanced").expect("model class"),
                requested_features: RequestedFeatures::default(),
                execution_scope: ExecutionScope::Tenant {
                    tenant_id: self.actor.tenant_id,
                },
            },
        )
        .expect("submit message envelope");
        let ack = self
            .application
            .submit_message_authorized(
                cmd,
                signed_memory_grant(self.actor, run_id, now),
                AdmissionSelection::web(BTreeSet::new()),
            )
            .await
            .expect("submit message authorized");
        assert_eq!(ack.disposition, CommandDisposition::Committed);
        (message_id, run_id)
    }

    async fn retry_failed_run(
        &self,
        conversation_id: ConversationId,
        participant_id: ParticipantId,
        source_run_id: RunId,
        source_message_id: MessageId,
        expected_attempt_number: u32,
        tag: &str,
    ) -> RunId {
        let guard = self.current_guard(conversation_id).await;
        let now = self.next_now().await;
        let command_id = CommandId::generate();
        let retry_run_id = derive_admission_run_id(command_id).expect("derive retry run id");
        let cmd = CommandEnvelope::new(
            cmd_meta(command_id, self.actor, tag, now, Some(guard)),
            RetryRun {
                source_run_id,
                source_message_id,
                expected_attempt_number: AttemptNumber::new(expected_attempt_number)
                    .expect("attempt number"),
                participant_id,
                requested_model_class: ModelClass::new("chat.balanced").expect("model class"),
                execution_scope: ExecutionScope::Tenant {
                    tenant_id: self.actor.tenant_id,
                },
            },
        )
        .expect("retry command envelope");
        let ack = self
            .application
            .retry_run_authorized(
                cmd,
                signed_memory_grant(self.actor, retry_run_id, now),
                AdmissionSelection::web(BTreeSet::new()),
            )
            .await
            .expect("retry failed run");
        assert_eq!(ack.disposition, CommandDisposition::Committed);
        retry_run_id
    }

    async fn claim_for_tool(
        &self,
        conversation_id: ConversationId,
        expected_run_id: RunId,
        worker_tag: &str,
        call_id: &str,
    ) -> AttemptContext {
        let scheduler =
            PostgresDispatchStore::new(self.pool.clone(), Arc::new(ProtobufSchedulerEventEncoder));
        let ClaimOutcome::Claimed(claimed) = scheduler
            .claim_one(
                &WorkerId::new(worker_tag).expect("worker id"),
                Duration::from_secs(120),
            )
            .await
            .expect("claim queued run")
        else {
            panic!("expected Run {expected_run_id} to be claimable");
        };
        assert_eq!(claimed.fence.run_id, expected_run_id);
        let attempt = AttemptContext {
            attempt_id: claimed.fence.attempt_id,
            run_id: claimed.fence.run_id,
            attempt_number: claimed.fence.attempt_number,
            worker_id: claimed.fence.worker_id,
            lease_id: claimed.fence.lease_id,
            fencing_token: claimed.fence.fencing_token,
            lease_expires_at: claimed.lease_expires_at,
        };
        self.prepare_tools_pending_checkpoint(conversation_id, &attempt, call_id)
            .await;
        attempt
    }

    async fn prepare_tools_pending_checkpoint(
        &self,
        conversation_id: ConversationId,
        attempt: &AttemptContext,
        call_id: &str,
    ) {
        let now = db_now(&self.pool).await;
        sqlx::query(
            "INSERT INTO runtime.loop_checkpoints (
                 run_id, tenant_id, conversation_id, attempt_id, iteration, phase,
                 model_invocation_id, remaining_tool_call_ids, waiting_interaction_id,
                 completed_tool_calls, total_tokens, continuation_ref,
                 continuation_invocation_id, checkpoint_version, updated_at_ms
             ) VALUES ($1, $2, $3, $4, 1, 3, $5, ARRAY[$6]::text[], NULL, 0, 0, NULL, NULL, 1, $7)
             ON CONFLICT (run_id) DO UPDATE
               SET attempt_id = EXCLUDED.attempt_id,
                   phase = 3,
                   model_invocation_id = EXCLUDED.model_invocation_id,
                   remaining_tool_call_ids = EXCLUDED.remaining_tool_call_ids,
                   waiting_interaction_id = NULL,
                   updated_at_ms = EXCLUDED.updated_at_ms",
        )
        .bind(attempt.run_id.into_uuid())
        .bind(self.actor.tenant_id.into_uuid())
        .bind(conversation_id.into_uuid())
        .bind(attempt.attempt_id.into_uuid())
        .bind(InvocationId::generate().into_uuid())
        .bind(call_id)
        .bind(now.unix_millis())
        .execute(&self.pool)
        .await
        .expect("seed ToolsPending checkpoint");
    }

    async fn approve_interaction(
        &self,
        conversation_id: ConversationId,
        interaction_id: InteractionId,
        tag: &str,
    ) {
        let guard = self.current_guard(conversation_id).await;
        let now = self.next_now().await;
        let cmd = CommandEnvelope::new(
            cmd_meta(CommandId::generate(), self.actor, tag, now, Some(guard)),
            RespondInteraction {
                interaction_id,
                response_authority: InteractionResponseAuthority::HostUserInput,
                response: InteractionResponseRef::Approval(ApprovalDecision::Approve),
            },
        )
        .expect("respond interaction envelope");
        let ack = self
            .application
            .respond_interaction(cmd)
            .await
            .expect("approve interaction");
        assert_eq!(ack.disposition, CommandDisposition::Committed);
    }

    async fn fail_attempt(&self, attempt: &AttemptContext) {
        sqlx::query(
            "UPDATE runtime.loop_checkpoints
                SET phase = 1,
                    model_invocation_id = NULL,
                    remaining_tool_call_ids = '{}',
                    waiting_interaction_id = NULL
              WHERE tenant_id = $1 AND run_id = $2",
        )
        .bind(self.actor.tenant_id.into_uuid())
        .bind(attempt.run_id.into_uuid())
        .execute(&self.pool)
        .await
        .expect("reset checkpoint to ReadyForModel before failing attempt");
        let audit = Arc::new(PostgresSecurityAuditPipeline::standard(self.pool.clone()));
        let codec = Arc::new(ProtobufLedgerPayloadCodec);
        let journal = musteragent_conformance::fixtures::model_journal::supervise(
            PostgresAgentLoopJournal::with_security_audit(
                self.pool.clone(),
                Arc::clone(&self.content),
                codec.clone(),
                codec,
                Arc::new(ProtobufMeteringPublicationEncoder),
                Arc::clone(&self.keys),
                Arc::clone(&self.recovery_keys),
                audit,
            ),
        );
        let outcome = journal
            .fail(
                attempt,
                ErrorCode::CapabilityUnavailable,
                false,
                None,
                NonZeroU32::new(8).expect("max attempts").into(),
            )
            .await
            .expect("fail attempt");
        assert_eq!(outcome.phase, musteragent_loop::LoopPhase::Failed);
        let view = RunApplication::get_run(
            &self.application,
            GetRun {
                actor: self.actor,
                run_id: attempt.run_id,
            },
        )
        .await
        .expect("get failed run");
        assert_eq!(view.run.state.status(), RunStatus::Failed);
    }

    async fn load_run_snapshot(&self, run_id: RunId) -> RuntimeSnapshotContent {
        let encoded =
            musteragent_postgres::runtime_snapshot_store::test_support::encoded_snapshot_by_run_id(
                &self.pool,
                run_id.into_uuid(),
            )
            .await
            .expect("load encoded snapshot by run_id");
        ProtobufSnapshotCodec
            .decode_runtime_snapshot(&encoded)
            .expect("decode runtime snapshot")
    }
}

fn wire_name_for(tool_key: &str) -> WireName {
    let catalog = BuiltinToolCatalog::load_cloud().expect("cloud catalog");
    catalog
        .definitions()
        .iter()
        .find(|d| d.key.as_str() == tool_key)
        .expect("tool definition in cloud catalog")
        .wire_name
        .clone()
}

fn to_json_value(value: serde_json::Value) -> JsonValue {
    match value {
        serde_json::Value::Null => JsonValue::Null,
        serde_json::Value::Bool(v) => JsonValue::Bool(v),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(JsonValue::Integer)
            .unwrap_or_else(|| JsonValue::Number(n.as_f64().expect("f64"))),
        serde_json::Value::String(s) => JsonValue::String(s),
        serde_json::Value::Array(items) => {
            JsonValue::Array(items.into_iter().map(to_json_value).collect())
        }
        serde_json::Value::Object(map) => JsonValue::Object(
            map.into_iter()
                .map(|(k, v)| (k, to_json_value(v)))
                .collect(),
        ),
    }
}

fn planned_call(call_id: &str, tool_key: &str, args: serde_json::Value) -> PlannedToolCall {
    PlannedToolCall {
        call_id: ToolCallId::new(call_id).expect("tool call id"),
        name: wire_name_for(tool_key),
        arguments: to_json_value(args),
        argument_diagnostic: None,
        provider_replay: None,
        planning_failure: None,
    }
}

#[tokio::test]
async fn standard_service_managed_first_and_retried_runs_save_user_memory_reject_foreign_origin_and_inject_user_profile()
 {
    tokio::time::timeout(Duration::from_secs(120), async {
        let postgres = IsolatedPostgres::start_with_pgvector()
            .await
            .expect("start disposable PostgreSQL");
        let pool = postgres.pool().await.expect("connect PostgreSQL");
        let harness = StandardMemoryHarness::new(pool.clone()).await;

        let (conversation_id, user_participant) =
            harness.create_standard_conversation("conv-k1-k2-k5").await;

        // 1. First Run: Standard + Chat + ServiceManaged prompts for user_memory.remember@2 and commits on approval.
        let (_first_msg_id, first_run_id) = harness
            .submit_user_message(
                conversation_id,
                user_participant,
                "submit-first-run",
                "Please remember that I prefer Celsius for weather forecasts.",
            )
            .await;

        let first_snapshot = harness.load_run_snapshot(first_run_id).await;
        assert!(
            !first_snapshot
                .prompt
                .sections
                .iter()
                .any(|s| s.section_key.as_str() == USER_PROFILE_PROMPT_SECTION),
            "empty profile must omit user.profile prompt section"
        );

        let first_call = planned_call(
            "remember-first-call",
            "user_memory.remember@2",
            serde_json::json!({
                "fact_key": "preference.temperature_unit",
                "content": "Prefer Celsius for weather forecasts."
            }),
        );
        let attempt_1 = harness
            .claim_for_tool(
                conversation_id,
                first_run_id,
                "worker-k1-1",
                "remember-first-call",
            )
            .await;
        let waiting = harness
            .executor
            .execute(&attempt_1, first_call.clone())
            .await
            .expect("first remember call requests approval");
        let interaction_1 = match waiting {
            ToolExecutionOutcome::ApprovalRequired { request } => harness
                .executor
                .request_approval(&attempt_1, request)
                .await
                .expect("commit first approval wait"),
            other => panic!("expected ApprovalRequired on direct Standard Run, got {other:?}"),
        };

        harness
            .approve_interaction(conversation_id, interaction_1, "approve-first-remember")
            .await;
        let attempt_2 = harness
            .claim_for_tool(
                conversation_id,
                first_run_id,
                "worker-k1-2",
                "remember-first-call",
            )
            .await;
        let completed = harness
            .executor
            .execute(&attempt_2, first_call)
            .await
            .expect("approved remember call commits");
        assert!(
            matches!(
                completed,
                ToolExecutionOutcome::Completed {
                    terminal: DurableToolCompletion::Succeeded,
                    ..
                }
            ),
            "expected Succeeded after user approval, got {completed:?}"
        );

        let hits = harness
            .memory_store
            .search(MemorySearch {
                tenant_id: harness.actor.tenant_id,
                principal_id: harness.actor.principal_id,
                workspace_ids: BTreeSet::new(),
                agent_ids: BTreeSet::from([harness.agent_id]),
                kinds: BTreeSet::new(),
                limit: NonZeroU16::new(10).expect("limit"),
                now: UtcTimestamp::from_unix_millis(db_now(&pool).await.unix_millis() + 1_000),
            })
            .await
            .expect("search published user memory");
        assert_eq!(hits.len(), 1);
        assert_eq!(
            hits[0].record.memory_key.as_str(),
            "user-memory:preference.temperature_unit"
        );

        // Capture First Run's user message record_id + content_ref to test foreign-message rejection on Second Run.
        let first_origin = load_message_origin(&pool, harness.actor.tenant_id, first_run_id).await;
        harness.fail_attempt(&attempt_2).await;

        // 2. Second Run: test foreign message rejection at commit time, then fail and retry to test Retried Run!
        let (second_msg_id, second_run_id) = harness
            .submit_user_message(
                conversation_id,
                user_participant,
                "submit-second-run",
                "Remember that my preferred warehouse region is north-east.",
            )
            .await;
        let second_call = planned_call(
            "remember-second-call",
            "user_memory.remember@2",
            serde_json::json!({
                "fact_key": "preference.warehouse_region",
                "content": "Prefer north-east regional warehouse inventory."
            }),
        );
        let second_attempt_1 = harness
            .claim_for_tool(
                conversation_id,
                second_run_id,
                "worker-k2-1",
                "remember-second-call",
            )
            .await;
        let second_waiting = harness
            .executor
            .execute(&second_attempt_1, second_call.clone())
            .await
            .expect("second remember requests approval");
        let interaction_2 = match second_waiting {
            ToolExecutionOutcome::ApprovalRequired { request } => harness
                .executor
                .request_approval(&second_attempt_1, request)
                .await
                .expect("commit second approval wait"),
            other => panic!("expected ApprovalRequired, got {other:?}"),
        };
        harness
            .approve_interaction(conversation_id, interaction_2, "approve-second-remember")
            .await;
        let second_attempt_2 = harness
            .claim_for_tool(
                conversation_id,
                second_run_id,
                "worker-k2-2",
                "remember-second-call",
            )
            .await;

        // Foreign message rejected (K2): attempt to commit using First Run's user message origin on Second Run's approved invocation.
        let foreign_failure = attempt_commit_with_origin(
            &pool,
            &harness,
            &second_attempt_2,
            interaction_2,
            first_origin,
            "preference.warehouse_region",
        )
        .await;
        assert_eq!(foreign_failure, MemoryToolCommitFailure::Authorization);

        // Fail Second Run before committing its memory, then RetryRun (K2 retried Run!).
        harness.fail_attempt(&second_attempt_2).await;
        let retried_run_id = harness
            .retry_failed_run(
                conversation_id,
                user_participant,
                second_run_id,
                second_msg_id,
                2,
                "retry-second-run",
            )
            .await;

        let retry_call = planned_call(
            "remember-retry-call",
            "user_memory.remember@2",
            serde_json::json!({
                "fact_key": "preference.warehouse_region",
                "content": "Prefer north-east regional warehouse inventory."
            }),
        );
        let retry_attempt_1 = harness
            .claim_for_tool(
                conversation_id,
                retried_run_id,
                "worker-retry-1",
                "remember-retry-call",
            )
            .await;
        let retry_waiting = harness
            .executor
            .execute(&retry_attempt_1, retry_call.clone())
            .await
            .expect("retried Run requests approval");
        let retry_interaction = match retry_waiting {
            ToolExecutionOutcome::ApprovalRequired { request } => harness
                .executor
                .request_approval(&retry_attempt_1, request)
                .await
                .expect("commit retried approval wait"),
            other => panic!("expected ApprovalRequired on retried Run, got {other:?}"),
        };
        harness
            .approve_interaction(
                conversation_id,
                retry_interaction,
                "approve-retried-remember",
            )
            .await;
        let retry_attempt_2 = harness
            .claim_for_tool(
                conversation_id,
                retried_run_id,
                "worker-retry-2",
                "remember-retry-call",
            )
            .await;
        let retry_completed = harness
            .executor
            .execute(&retry_attempt_2, retry_call)
            .await
            .expect("retried Run commits approved user memory");
        assert!(
            matches!(
                retry_completed,
                ToolExecutionOutcome::Completed {
                    terminal: DurableToolCompletion::Succeeded,
                    ..
                }
            ),
            "expected Succeeded on retried Run, got {retry_completed:?}"
        );
        harness.fail_attempt(&retry_attempt_2).await;

        // 3. K5: Admit a third Run and verify `user.profile` prompt section is assembled, stored in ContentStore, and hashed into PromptAssemblySnapshot!
        let (_third_msg_id, third_run_id) = harness
            .submit_user_message(
                conversation_id,
                user_participant,
                "submit-third-run",
                "What is the forecast for tomorrow?",
            )
            .await;
        let third_snapshot = harness.load_run_snapshot(third_run_id).await;
        let profile_section = third_snapshot
            .prompt
            .sections
            .iter()
            .find(|s| s.section_key.as_str() == USER_PROFILE_PROMPT_SECTION)
            .expect("admitted snapshot includes user.profile section");
        let mut all_section_bytes = Vec::new();
        for section in &third_snapshot.prompt.sections {
            let bytes = harness
                .content
                .read(harness.actor.tenant_id, &section.content_ref)
                .await
                .expect("read prompt section bytes");
            all_section_bytes.extend_from_slice(&bytes);
        }
        assert_eq!(
            third_snapshot.prompt.assembled_hash,
            Sha256::digest(&all_section_bytes)
        );
        let stored_profile_bytes = harness
            .content
            .read(harness.actor.tenant_id, &profile_section.content_ref)
            .await
            .expect("read stored user.profile bytes");
        let stored_profile_text =
            String::from_utf8(stored_profile_bytes).expect("utf-8 user.profile");
        assert!(stored_profile_text.contains("preference.temperature_unit"));
        assert!(stored_profile_text.contains("Prefer Celsius for weather forecasts."));
        assert!(stored_profile_text.contains("preference.warehouse_region"));
        assert!(stored_profile_text.contains("Prefer north-east regional warehouse inventory."));

        // Standalone host caller check on PublishedUserProfileSectionAssembler::assemble_prompt_section.
        let standalone_section = harness
            .profile_assembler
            .assemble_prompt_section(UserProfilePromptRequest {
                tenant_id: harness.actor.tenant_id,
                principal_id: harness.actor.principal_id,
                workspace_ids: BTreeSet::new(),
                agent_id: harness.agent_id,
                now: db_now(&pool).await,
            })
            .await
            .expect("standalone assemble_prompt_section")
            .expect("non-empty standalone user.profile section");
        assert_eq!(
            standalone_section.section_key.as_str(),
            USER_PROFILE_PROMPT_SECTION
        );

        // 4. K2 `Standard` branch commit-time check: even if an interaction was approved while the
        // Run had a single user message, once a second user control is consumed (violating K1's
        // single-direct-user-source rule), `explicit_publication` rejects commit!
        let third_origin = load_message_origin(&pool, harness.actor.tenant_id, third_run_id).await;
        let third_call = planned_call(
            "remember-third-call",
            "user_memory.remember@2",
            serde_json::json!({
                "fact_key": "preference.wind_unit",
                "content": "Prefer knots for wind speed forecasts."
            }),
        );
        let third_attempt_1 = harness
            .claim_for_tool(
                conversation_id,
                third_run_id,
                "worker-k2-std-1",
                "remember-third-call",
            )
            .await;
        let third_waiting = harness
            .executor
            .execute(&third_attempt_1, third_call)
            .await
            .expect("third remember requests approval");
        let third_interaction = match third_waiting {
            ToolExecutionOutcome::ApprovalRequired { request } => harness
                .executor
                .request_approval(&third_attempt_1, request)
                .await
                .expect("commit third approval wait"),
            other => panic!("expected ApprovalRequired on third Run, got {other:?}"),
        };
        harness
            .approve_interaction(conversation_id, third_interaction, "approve-third-remember")
            .await;
        let third_attempt_2 = harness
            .claim_for_tool(
                conversation_id,
                third_run_id,
                "worker-k2-std-2",
                "remember-third-call",
            )
            .await;
        let third_guard = harness.current_guard(conversation_id).await;
        let third_steer_now = harness.next_now().await;
        harness
            .application
            .enqueue_run_control(
                CommandEnvelope::new(
                    cmd_meta(
                        CommandId::generate(),
                        harness.actor,
                        "steer-third-run",
                        third_steer_now,
                        Some(third_guard),
                    ),
                    EnqueueRunControl {
                        run_id: third_run_id,
                        message_id: MessageId::generate(),
                        participant_id: user_participant,
                        kind: RunControlKind::Steering,
                        content: InputContent::InlineUtf8(
                            InlineInput::new("Include coastal stations too.").expect("inline"),
                        ),
                        attachment_refs: Vec::new(),
                    },
                )
                .expect("third steer envelope"),
            )
            .await
            .expect("enqueue third steering control");
        sqlx::query(
            "UPDATE runtime.loop_controls
                SET status = 2,
                    consumed_at_ms = $3,
                    consumed_attempt_id = $4
              WHERE tenant_id = $1 AND run_id = $2",
        )
        .bind(harness.actor.tenant_id.into_uuid())
        .bind(third_run_id.into_uuid())
        .bind(db_now(&pool).await.unix_millis())
        .bind(third_attempt_2.attempt_id.into_uuid())
        .execute(&pool)
        .await
        .expect("consume third steering control");

        let standard_k1_commit_failure = attempt_commit_with_origin(
            &pool,
            &harness,
            &third_attempt_2,
            third_interaction,
            third_origin,
            "preference.wind_unit",
        )
        .await;
        assert_eq!(
            standard_k1_commit_failure,
            MemoryToolCommitFailure::Authorization
        );

        pool.close().await;
    })
    .await
    .expect("test completed within timeout");
}

#[tokio::test]
async fn experience_publish_consent_refused_consent_tool_result_and_delegated_child_read_only_memory_discovery()
 {
    tokio::time::timeout(Duration::from_secs(120), async {
        let postgres = IsolatedPostgres::start_with_pgvector()
            .await
            .expect("start disposable PostgreSQL");
        let pool = postgres.pool().await.expect("connect PostgreSQL");
        let harness = StandardMemoryHarness::new(pool.clone()).await;

        let (conversation_id, user_participant) =
            harness.create_standard_conversation("conv-k3-k4").await;
        let (_msg_id, run_id) = harness
            .submit_user_message(
                conversation_id,
                user_participant,
                "submit-k3-k4",
                "Publish the verified warehouse catalog procedure and delegate book lookup.",
            )
            .await;

        // 1. K4 (`81fa4918e5`): Refused consent calls (unverified & cross-scope experience.publish@1) return to the model as failed tool results instead of ending the Attempt!
        let unverified_id = seed_experience_candidate(
            &pool,
            &harness,
            run_id,
            harness.agent_id,
            None,
        )
        .await;
        let cross_scope_id = seed_experience_candidate(
            &pool,
            &harness,
            run_id,
            AgentId::generate(),
            Some(true),
        )
        .await;

        let mut active_attempt = harness
            .claim_for_tool(conversation_id, run_id, "worker-k3-1", "refused-unverified")
            .await;
        for (call_id, bad_proposal) in [
            ("refused-unverified", unverified_id),
            ("refused-cross-scope", cross_scope_id),
        ] {
            harness
                .prepare_tools_pending_checkpoint(conversation_id, &active_attempt, call_id)
                .await;
            let outcome = harness
                .executor
                .execute(
                    &active_attempt,
                    planned_call(
                        call_id,
                        "experience.publish@1",
                        serde_json::json!({ "proposal_id": bad_proposal.to_string() }),
                    ),
                )
                .await
                .expect("refused consent call must not abort the Attempt");
            assert!(
                matches!(
                    outcome,
                    ToolExecutionOutcome::Completed {
                        terminal: DurableToolCompletion::Failed { .. },
                        ..
                    }
                ),
                "expected failed tool result for {call_id}, got {outcome:?}"
            );
        }
        let interaction_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM approval.interactions WHERE tenant_id = $1 AND run_id = $2",
        )
        .bind(harness.actor.tenant_id.into_uuid())
        .bind(run_id.into_uuid())
        .fetch_one(&pool)
        .await
        .expect("count interactions");
        assert_eq!(interaction_count, 0);

        // 2. K3: Verified in-scope experience.publish@1 under ServiceManaged requests business consent approval and publishes after user approval!
        let verified_id = seed_experience_candidate(
            &pool,
            &harness,
            run_id,
            harness.agent_id,
            Some(true),
        )
        .await;
        let publish_call = planned_call(
            "publish-verified-call",
            "experience.publish@1",
            serde_json::json!({ "proposal_id": verified_id.to_string() }),
        );
        harness
            .prepare_tools_pending_checkpoint(
                conversation_id,
                &active_attempt,
                "publish-verified-call",
            )
            .await;
        let publish_waiting = harness
            .executor
            .execute(&active_attempt, publish_call.clone())
            .await
            .expect("verified experience.publish@1 requests approval");
        let publish_interaction = match publish_waiting {
            ToolExecutionOutcome::ApprovalRequired { request } => harness
                .executor
                .request_approval(&active_attempt, request)
                .await
                .expect("commit publish approval wait"),
            other => panic!("expected ApprovalRequired for experience.publish@1, got {other:?}"),
        };
        harness
            .approve_interaction(
                conversation_id,
                publish_interaction,
                "approve-experience-publish",
            )
            .await;
        active_attempt = harness
            .claim_for_tool(
                conversation_id,
                run_id,
                "worker-k3-2",
                "publish-verified-call",
            )
            .await;
        let publish_done = harness
            .executor
            .execute(&active_attempt, publish_call)
            .await
            .expect("approved experience.publish@1 succeeds");
        assert!(
            matches!(
                publish_done,
                ToolExecutionOutcome::Completed {
                    terminal: DurableToolCompletion::Succeeded,
                    ..
                }
            ),
            "expected Succeeded for experience.publish@1, got {publish_done:?}"
        );
        let published_experiences = harness
            .memory_store
            .search_published(ExperienceSearch {
                tenant_id: harness.actor.tenant_id,
                principal_id: harness.actor.principal_id,
                agent_ids: BTreeSet::from([harness.agent_id]),
                kinds: BTreeSet::from([ExperienceKind::Procedure]),
                limit: NonZeroU16::new(10).expect("limit"),
            })
            .await
            .expect("search published experiences");
        assert_eq!(published_experiences.len(), 1);

        // 3. K4 (`cf19c4e2cf`): Delegated child Run sees ONLY the 5 read-only memory tools!
        let child_run_id = spawn_child_run(&harness, &active_attempt).await;
        let child_snapshot = harness.load_run_snapshot(child_run_id).await;
        let read_only_keys = [
            "memory.get@1",
            "memory.list@1",
            "memory.search@1",
            "experience.search@1",
            "experience.inspect@1",
        ];
        let write_keys = [
            "user_memory.remember@2",
            "experience.propose@3",
            "experience.publish@1",
        ];
        for key in read_only_keys {
            assert!(
                child_snapshot
                    .tools
                    .iter()
                    .any(|t| t.manifest.key.as_str() == key),
                "delegated child snapshot must retain read-only tool {key}"
            );
            assert!(
                child_snapshot
                    .capabilities
                    .iter()
                    .any(|c| c.key.as_str() == key),
                "delegated child capabilities must retain read-only capability {key}"
            );
        }
        for key in write_keys {
            assert!(
                !child_snapshot
                    .tools
                    .iter()
                    .any(|t| t.manifest.key.as_str() == key),
                "delegated child snapshot must exclude memory write tool {key}"
            );
            assert!(
                !child_snapshot
                    .capabilities
                    .iter()
                    .any(|c| c.key.as_str() == key),
                "delegated child capabilities must exclude memory write capability {key}"
            );
            if let Some(discovery) = &child_snapshot.discovery {
                assert!(
                    !discovery
                        .initial_exposed_tool_keys
                        .iter()
                        .any(|k| k.as_str() == key),
                    "delegated child initial_exposed_tool_keys must exclude {key}"
                );
            }
        }

        // Also verify KernelSnapshotBuilder directly for a delegated child RunContext:
        // excludes memory write tools AND omits user.profile!
        let parent_view = RunApplication::get_run(
            &harness.application,
            GetRun {
                actor: harness.actor,
                run_id,
            },
        )
        .await
        .expect("read parent run");
        let mut child_context = parent_view.run.context;
        child_context.run_id = RunId::generate();
        child_context.runtime_snapshot_id = RuntimeSnapshotId::generate();
        child_context.parent_run_id = Some(run_id);
        child_context.delegation_id = Some(DelegationId::generate());
        child_context.activity_kind = ActivityKind::Delegation;
        let now = db_now(&pool).await;
        let built_child = harness
            .snapshot_builder
            .build_content(&SnapshotResolutionRequest {
                actor: harness.actor,
                command: CommandEnvelope::new(
                    cmd_meta(CommandId::generate(), harness.actor, "child-req", now, None),
                    SubmitMessage {
                        project_task_target: None,
                        message_id: MessageId::generate(),
                        participant_id: user_participant,
                        content: InputContent::InlineUtf8(
                            InlineInput::new("Look up book catalog entries.").expect("inline"),
                        ),
                        attachment_refs: Vec::new(),
                        requested_model_class: ModelClass::new("chat.balanced").expect("class"),
                        requested_features: RequestedFeatures::default(),
                        execution_scope: ExecutionScope::Tenant {
                            tenant_id: harness.actor.tenant_id,
                        },
                    },
                )
                .expect("child submit envelope"),
                run_context: child_context,
                now,
                assistant_identity: harness.agent_identity.clone(),
                execution_grant: signed_memory_grant(harness.actor, child_context.run_id, now)
                    .claims,
                admission_selection: AdmissionSelection::web(BTreeSet::new()),
                prior_discovery: None,
            })
            .await
            .expect("build child snapshot via KernelSnapshotBuilder");
        for key in read_only_keys {
            assert!(
                built_child
                    .tools
                    .iter()
                    .any(|t| t.manifest.key.as_str() == key),
                "KernelSnapshotBuilder child must retain {key}"
            );
        }
        for key in write_keys {
            assert!(
                !built_child
                    .tools
                    .iter()
                    .any(|t| t.manifest.key.as_str() == key),
                "KernelSnapshotBuilder child must exclude {key}"
            );
        }
        assert!(
            !built_child
                .prompt
                .sections
                .iter()
                .any(|s| s.section_key.as_str() == USER_PROFILE_PROMPT_SECTION),
            "delegated child snapshot must omit user.profile"
        );

        // 4. Multi-source Run under ServiceManaged denies user_memory.remember@2 and returns a failed tool result (K1 + K4 `81fa4918e5`).
        let guard = harness.current_guard(conversation_id).await;
        let steer_now = harness.next_now().await;
        let steer_cmd = CommandEnvelope::new(
            cmd_meta(
                CommandId::generate(),
                harness.actor,
                "steer-multi-source",
                steer_now,
                Some(guard),
            ),
            EnqueueRunControl {
                run_id,
                message_id: MessageId::generate(),
                participant_id: user_participant,
                kind: RunControlKind::Steering,
                content: InputContent::InlineUtf8(
                    InlineInput::new("Also filter books published after 2020.").expect("inline"),
                ),
                attachment_refs: Vec::new(),
            },
        )
        .expect("enqueue steering");
        harness
            .application
            .enqueue_run_control(steer_cmd)
            .await
            .expect("enqueue steering control");
        // Mark the steering control consumed (status = 2) so policy_basis.source_records now has 2 user records (multi-source!).
        sqlx::query(
            "UPDATE runtime.loop_controls
                SET status = 2,
                    consumed_at_ms = $3,
                    consumed_attempt_id = $4
              WHERE tenant_id = $1 AND run_id = $2",
        )
        .bind(harness.actor.tenant_id.into_uuid())
        .bind(run_id.into_uuid())
        .bind(db_now(&pool).await.unix_millis())
        .bind(active_attempt.attempt_id.into_uuid())
        .execute(&pool)
        .await
        .expect("consume steering control");

        harness
            .prepare_tools_pending_checkpoint(
                conversation_id,
                &active_attempt,
                "multi-source-remember",
            )
            .await;
        let multi_source_outcome = harness
            .executor
            .execute(
                &active_attempt,
                planned_call(
                    "multi-source-remember",
                    "user_memory.remember@2",
                    serde_json::json!({
                        "fact_key": "preference.book_era",
                        "content": "Prefer books published after 2020."
                    }),
                ),
            )
            .await
            .expect("multi-source denial returns failed tool result, not Attempt error");
        match multi_source_outcome {
            ToolExecutionOutcome::Completed {
                terminal: DurableToolCompletion::Failed { code },
                ..
            } => assert_eq!(code, ErrorCode::PolicyDenied),
            other => panic!("expected Failed(PolicyDenied) on multi-source Run, got {other:?}"),
        }

        pool.close().await;
    })
    .await
    .expect("test completed within timeout");
}

#[tokio::test]
async fn cloud_worker_learning_worker_runs_one_iteration_against_disposable_postgres() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let postgres = IsolatedPostgres::start_with_pgvector()
            .await
            .expect("start disposable PostgreSQL");
        let pool = postgres.pool().await.expect("connect PostgreSQL");
        let harness = StandardMemoryHarness::new(pool.clone()).await;

        let (conversation_id, user_participant) = harness
            .create_standard_conversation("conv-k6-learning")
            .await;
        let (_msg_id, run_id) = harness
            .submit_user_message(
                conversation_id,
                user_participant,
                "submit-k6-run",
                "Summarize warehouse inventory discrepancies.",
            )
            .await;
        let attempt = harness
            .claim_for_tool(conversation_id, run_id, "worker-k6-run", "noop-call")
            .await;
        harness.fail_attempt(&attempt).await;

        let queued_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM evolution.learning_run_queue WHERE tenant_id = $1 AND run_id = $2 AND status = 1",
        )
        .bind(harness.actor.tenant_id.into_uuid())
        .bind(run_id.into_uuid())
        .fetch_one(&pool)
        .await
        .expect("check learning_run_queue");
        assert_eq!(queued_count, 1);

        let mut learning_worker = LearningWorker::new(
            Arc::clone(&harness.memory_store),
            Arc::clone(&harness.content),
            "cloud-worker-learning-1".to_owned(),
            LearningSettings::default(),
        )
        .expect("build LearningWorker");

        let tick_now = UtcTimestamp::from_unix_millis(db_now(&pool).await.unix_millis() + 5_000);
        let summary = learning_worker.tick(tick_now, Instant::now()).await;
        assert!(summary.did_work());
        match &summary.terminal {
            Some(TerminalLearningWorkResult::Completed {
                run_id: extracted_run,
                signal_ids,
            }) => {
                assert_eq!(*extracted_run, run_id);
                assert!(
                    !signal_ids.is_empty(),
                    "failed Run must produce at least one learning signal"
                );
            }
            other => panic!("expected terminal Run extraction Completed, got {other:?}"),
        }
        assert!(
            matches!(
                summary.schedule,
                Some(AutomaticDreamScheduleWorkResult::Scheduled(_))
            ),
            "expected Dream job Scheduled, got {:?}",
            summary.schedule
        );
        match &summary.dream {
            Some(DreamLearningWorkResult::Completed(dream_run)) => {
                assert!(
                    !dream_run.proposal_ids.is_empty(),
                    "Dream induction must produce experience candidate proposals"
                );
            }
            other => panic!("expected Dream induction Completed, got {other:?}"),
        }

        // Next pass with no new terminal Runs is completely idle.
        let idle_now = UtcTimestamp::from_unix_millis(tick_now.unix_millis() + 1_000);
        let idle_summary = learning_worker.tick(idle_now, Instant::now()).await;
        assert!(!idle_summary.did_work());

        pool.close().await;
    })
    .await
    .expect("test completed within timeout");
}

async fn load_message_origin(
    pool: &PgPool,
    tenant_id: TenantId,
    run_id: RunId,
) -> UserAuthoredRunOrigin {
    let row = sqlx::query(
        "SELECT record.record_id, record.record_kind, event.encoded_event
         FROM runtime.runs AS run
         JOIN event_store.ledger_records AS record
           ON record.tenant_id = run.tenant_id
          AND record.conversation_id = run.conversation_id
          AND record.conversation_seq = run.admitted_sequence
         JOIN event_store.domain_events AS event
           ON event.record_id = record.record_id
         WHERE run.tenant_id = $1 AND run.run_id = $2",
    )
    .bind(tenant_id.into_uuid())
    .bind(run_id.into_uuid())
    .fetch_one(pool)
    .await
    .expect("load admission message record");
    let record_id =
        LedgerRecordId::from_uuid(row.try_get("record_id").expect("record_id")).expect("id");
    let encoded: Vec<u8> = row.try_get("encoded_event").expect("encoded_event");
    let decoded = musteragent_projection::LedgerPayloadDecoder::decode(
        &ProtobufLedgerPayloadCodec,
        LedgerRecordKind::DomainEvent,
        &encoded,
    )
    .expect("decode admission event");
    let LedgerPayload::DomainEvent(DomainEvent::Conversation(ConversationEvent::MessageAccepted {
        role: MessageRole::User,
        content_ref,
        ..
    })) = decoded
    else {
        panic!("expected user MessageAccepted");
    };
    UserAuthoredRunOrigin {
        record_id,
        content_ref,
    }
}

async fn attempt_commit_with_origin(
    pool: &PgPool,
    harness: &StandardMemoryHarness,
    attempt: &AttemptContext,
    interaction_id: InteractionId,
    origin: UserAuthoredRunOrigin,
    fact_key: &str,
) -> MemoryToolCommitFailure {
    let inv_row = sqlx::query(
        "SELECT inv.invocation_id, content.content_id, content.media_type,
                content.byte_length::text AS byte_length, content.content_hash
         FROM tool.tool_invocations AS inv
         JOIN artifact.content_refs AS content
           ON content.tenant_id = inv.tenant_id
          AND content.content_id = inv.request_content_id
         WHERE inv.tenant_id = $1 AND inv.run_id = $2 AND inv.interaction_id = $3",
    )
    .bind(harness.actor.tenant_id.into_uuid())
    .bind(attempt.run_id.into_uuid())
    .bind(interaction_id.into_uuid())
    .fetch_one(pool)
    .await
    .expect("load approved invocation");
    let invocation_id =
        InvocationId::from_uuid(inv_row.try_get("invocation_id").expect("valid test fixture")).expect("valid test fixture");
    let request_ref = ContentRef {
        content_id: musteragent_identity::ContentId::from_uuid(
            inv_row.try_get("content_id").expect("valid test fixture"),
        )
        .expect("valid test fixture"),
        media_type: MediaType::new(inv_row.try_get::<String, _>("media_type").expect("valid test fixture")).expect("valid test fixture"),
        byte_length: inv_row
            .try_get::<String, _>("byte_length")
            .expect("valid test fixture")
            .parse()
            .expect("valid test fixture"),
        sha256: Sha256::from_bytes(inv_row.try_get::<Vec<u8>, _>("content_hash").expect("valid test fixture")).expect("valid test fixture"),
    };
    let catalog = BuiltinToolCatalog::load_cloud().expect("cloud catalog");
    let def = catalog
        .definitions()
        .iter()
        .find(|d| d.key.as_str() == "user_memory.remember@2")
        .expect("remember definition");
    let manifest = def.pin(runtime_provider_id());
    let timing = match &manifest.execution_policy {
        musteragent_tool::ToolExecutionPolicy::ActivityV1(policy) => {
            InvocationExecutionTiming::ActivityV1(
                musteragent_runtime_contract::execution_liveness::ActivityExecutionTiming {
                    policy: policy.reference().clone(),
                    business_deadline: None,
                },
            )
        }
        _ => panic!("expected ActivityV1 execution policy"),
    };
    harness
        .tool_journal
        .start(
            attempt,
            invocation_id,
            ToolStartMode::Initial,
            ToolExecutionStart {
                started_at: db_now(pool).await,
                timing,
            },
        )
        .await
        .expect("transition invocation to Running for commit check");

    let run_view = RunApplication::get_run(
        &harness.application,
        GetRun {
            actor: harness.actor,
            run_id: attempt.run_id,
        },
    )
    .await
    .expect("get run");
    let now = db_now(pool).await;
    let fact_bytes = serde_json::to_vec(&serde_json::json!({
        "fact_key": fact_key,
        "content": "Prefer north-east regional warehouse inventory."
    }))
    .expect("serialize fact bytes");
    let fact_ref = harness
        .content
        .put(PutContent {
            tenant_id: harness.actor.tenant_id,
            media_type: MediaType::new("application/json").expect("valid test fixture"),
            bytes: fact_bytes.clone(),
        })
        .await
        .expect("store fact content");
    let memory_id = MemoryId::generate();
    let memory_version_id = MemoryVersionId::generate();
    let record = MemoryRecord {
        memory_id,
        tenant_id: harness.actor.tenant_id,
        scope: MemoryScope::User {
            principal_id: harness.actor.principal_id,
        },
        memory_key: IdempotencyKey::new(format!("user-memory:{fact_key}")).expect("valid test fixture"),
        kind: MemoryKind::Preference,
        lifecycle: MemoryLifecycle::Active,
        current_version_id: memory_version_id,
        created_at: now,
        updated_at: now,
        revoked_at: None,
    };
    let version = MemoryVersion {
        memory_version_id,
        memory_id,
        version: VersionNumber::new(1).expect("valid test fixture"),
        source: MemorySource::UserAuthored,
        content_ref: fact_ref,
        confidence: MemoryConfidenceBps::new(10_000).expect("valid test fixture"),
        data_classification: DataClassification::Confidential,
        source_run_ids: BTreeSet::from([attempt.run_id]),
        evidence_record_ids: BTreeSet::from([origin.record_id]),
        created_at: now,
        valid_until: None,
    };
    let search_document =
        MemorySearchDocument::from_content(&record, &version, &fact_bytes).expect("search doc");
    let result_bytes = br#"{"status":"saved"}"#;
    let result_ref = harness
        .content
        .put(PutContent {
            tenant_id: harness.actor.tenant_id,
            media_type: MediaType::new("application/json").expect("valid test fixture"),
            bytes: result_bytes.to_vec(),
        })
        .await
        .expect("store result content");
    let committer = PostgresFencedMemoryToolCommitter::new(
        pool.clone(),
        Arc::new(ProtobufLedgerPayloadCodec),
        Arc::clone(&harness.keys),
    )
    .with_execution_liveness(Arc::clone(&harness.liveness_clock));
    let err = committer
        .commit(
            attempt,
            CommitPreparedMemoryTool {
                run_context: run_view.run.context,
                invocation_id,
                result: CapabilityResult {
                    result_ref,
                    result_schema: SchemaRef {
                        schema_key: VersionedKey::new("user_memory.remember.output@2").expect("valid test fixture"),
                        schema_hash: Sha256::digest(b"schema"),
                    },
                    result_hash: Sha256::digest(result_bytes),
                    provider_request_ref: None,
                },
                mutation: MemoryToolMutation::Remember(Box::new(RememberUserMemory {
                    expected_current_version_id: None,
                    actor_principal_id: harness.actor.principal_id,
                    authorization: ExplicitRememberAuthorization {
                        approval_interaction_id: interaction_id,
                        invocation_id,
                        request_ref,
                        origin,
                    },
                    record,
                    version,
                    search_document,
                })),
                committed_at: UtcTimestamp::from_unix_millis(now.unix_millis() + 10),
            },
        )
        .await
        .expect_err("unauthorized message origin or Run provenance must be rejected at commit");
    err.failure()
}

async fn seed_experience_candidate(
    pool: &PgPool,
    harness: &StandardMemoryHarness,
    source_run_id: RunId,
    target_agent_id: AgentId,
    evaluated_passed: Option<bool>,
) -> EvolutionProposalId {
    let proposal_id = EvolutionProposalId::generate();
    let claim_bytes = ExperienceClaimDocument::manual(
        "Check warehouse bin locations in ascending aisle order.".to_owned(),
        serde_json::Map::new(),
        "keep warehouse bin scans deterministic".to_owned(),
        "internal".to_owned(),
    )
    .encode()
    .expect("encode experience claim");
    let claim_ref = harness
        .content
        .put(PutContent {
            tenant_id: harness.actor.tenant_id,
            media_type: MediaType::new(EXPERIENCE_CLAIM_MEDIA_TYPE).expect("valid test fixture"),
            bytes: claim_bytes,
        })
        .await
        .expect("store claim bytes");
    let origin = load_message_origin(pool, harness.actor.tenant_id, source_run_id).await;
    let now = db_now(pool).await;
    let candidate = ExperienceCandidate {
        proposal_id,
        tenant_id: harness.actor.tenant_id,
        proposed_by: harness.actor.principal_id,
        origin: ExperienceCandidateOrigin::RuntimeTool,
        source_draft_id: None,
        target_scope: EvolutionScope::Agent {
            agent_id: target_agent_id,
        },
        target_memory_id: None,
        supersedes_proposal_id: None,
        kind: ExperienceKind::Procedure,
        claim_ref,
        source_run_ids: BTreeSet::from([source_run_id]),
        evidence_record_ids: BTreeSet::from([origin.record_id]),
        status: CandidateStatus::Candidate,
        confidence: Some(ConfidenceBps::new(9_000).expect("valid test fixture")),
        created_at: now,
    };
    assert_eq!(
        harness
            .memory_store
            .propose(candidate.clone())
            .await
            .expect("propose candidate"),
        MemoryPersistenceDisposition::Applied
    );
    if let Some(passed) = evaluated_passed {
        let report_ref = harness
            .content
            .put(PutContent {
                tenant_id: harness.actor.tenant_id,
                media_type: MediaType::new("application/json").expect("valid test fixture"),
                bytes: br#"{"passed":true,"suite":"warehouse-procedure"}"#.to_vec(),
            })
            .await
            .expect("store evaluation report");
        let evaluation = EvolutionEvaluation {
            evaluation_id: EvolutionEvaluationId::generate(),
            proposal_id,
            evaluated_by: harness.actor.principal_id,
            passed,
            report_ref,
            evaluated_at: UtcTimestamp::from_unix_millis(now.unix_millis() + 1),
        };
        assert_eq!(
            harness
                .memory_store
                .record_evaluation(RecordEvolutionEvaluation {
                    candidate,
                    evaluation,
                })
                .await
                .expect("record evaluation"),
            MemoryPersistenceDisposition::Applied
        );
    }
    proposal_id
}

async fn spawn_child_run(harness: &StandardMemoryHarness, parent_attempt: &AttemptContext) -> RunId {
    let parent_view = RunApplication::get_run(
        &harness.application,
        GetRun {
            actor: harness.actor,
            run_id: parent_attempt.run_id,
        },
    )
    .await
    .expect("read parent run");
    let now = db_now(&harness.pool).await;
    let request_bytes = serde_json::to_vec(&serde_json::json!({
        "task": "Search the book catalog for meteorology textbooks.",
        "placement": "cloud",
    }))
    .expect("serialize spawn request");
    let request_ref = harness
        .content
        .put(PutContent {
            tenant_id: harness.actor.tenant_id,
            media_type: MediaType::new("application/json").expect("valid test fixture"),
            bytes: request_bytes,
        })
        .await
        .expect("store spawn request");
    let invocation_id = InvocationId::generate();
    let tool_call_id = ToolCallId::new(format!("spawn-{invocation_id}")).expect("valid test fixture");
    let tool_store =
        PostgresToolInvocationStore::new(harness.pool.clone(), Arc::clone(&harness.keys));
    assert_eq!(
        tool_store
            .begin(
                harness.actor.tenant_id,
                parent_view.run.context.conversation_id,
                ToolInvocation {
                    invocation_id,
                    run_id: parent_attempt.run_id,
                    requested_by_attempt_id: parent_attempt.attempt_id,
                    execution_attempt_id: None,
                    tool_call_id: tool_call_id.clone(),
                    tool_key: ToolKey::from_versioned_key(
                        VersionedKey::new("delegation.spawn@5").expect("valid test fixture"),
                    ),
                    capability_provider_id: runtime_provider_id(),
                    status: ToolInvocationStatus::Requested,
                    effect: Effect::WriteReversible,
                    approval: ApprovalRequirement::Never,
                    idempotency_key: IdempotencyKey::new(format!("spawn:{invocation_id}")).expect("valid test fixture"),
                    request_ref: request_ref.clone(),
                    result_ref: None,
                    interaction_id: None,
                    timing: InvocationExecutionTiming::LegacyFixed {
                        deadline: now.checked_add_millis(60_000).expect("valid test fixture"),
                    },
                },
                ToolRetryContract::IdempotentByKey,
            )
            .await
            .expect("begin spawn invocation"),
        ToolPersistenceDisposition::Applied
    );
    tool_store
        .start(
            harness.actor.tenant_id,
            invocation_id,
            parent_attempt.attempt_id,
            now,
        )
        .await
        .expect("start spawn invocation");

    let delegation = PostgresCloudDelegation::new(
        harness.pool.clone(),
        Arc::clone(&harness.content),
        Arc::new(ProtobufLedgerPayloadCodec),
        Arc::clone(&harness.keys),
        Arc::new(SystemLivenessHomeClock::default()),
    );
    let result = delegation
        .invoke(
            parent_attempt,
            DialogueToolInvocation {
                actor: harness.actor,
                agent_id: harness.agent_id,
                run_context: parent_view.run.context,
                invocation_id,
                tool_call_id,
                tool_key: "delegation.spawn@5".to_owned(),
                request_ref,
                result_schema: SchemaRef {
                    schema_key: VersionedKey::new("delegation.spawn.result@5").expect("valid test fixture"),
                    schema_hash: Sha256::digest(br#"{"type":"object"}"#),
                },
                requested_at: now,
            },
        )
        .await
        .expect("invoke delegation.spawn@5");
    let result_bytes = harness
        .content
        .read(harness.actor.tenant_id, &result.result_ref)
        .await
        .expect("read spawn result");
    let json: serde_json::Value = serde_json::from_slice(&result_bytes).expect("valid test fixture");
    json["run_id"]
        .as_str()
        .expect("valid test fixture")
        .parse::<RunId>()
        .expect("parse child RunId")
}

async fn db_now(pool: &PgPool) -> UtcTimestamp {
    let ms: i64 =
        sqlx::query_scalar("SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint")
            .fetch_one(pool)
            .await
            .expect("db clock");
    UtcTimestamp::from_unix_millis(ms)
}

fn cmd_meta(
    command_id: CommandId,
    actor: Actor,
    idempotency_key: &str,
    now: UtcTimestamp,
    guard: Option<ConversationGuard>,
) -> CommandMetadata {
    CommandMetadata {
        schema_version: DottedKey::new("musteragent.runtime.command.v2").expect("schema"),
        command_id,
        actor,
        idempotency_key: IdempotencyKey::new(idempotency_key).expect("idempotency"),
        issued_at: now,
        deadline: now.checked_add_millis(30_000).expect("deadline"),
        correlation_id: CorrelationId::generate(),
        causation_id: None,
        conversation_guard: guard,
        trace_context: TraceContext {
            traceparent: TraceParent::new(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            )
            .expect("traceparent"),
            tracestate: None,
        },
    }
}

fn runtime_provider_id() -> CapabilityProviderId {
    musteragent_tool::BUILTIN_RUST_PROVIDER_ID
        .parse()
        .expect("builtin rust provider id")
}

fn backend_provider_id() -> CapabilityProviderId {
    musteragent_tool::BUILTIN_BACKEND_PROVIDER_ID
        .parse()
        .expect("builtin backend provider id")
}

fn signed_memory_grant(actor: Actor, run_id: RunId, now: UtcTimestamp) -> SignedExecutionGrant {
    const AUTHORIZED_KEYS: &[&str] = &[
        "core.time.read@1",
        "delegation.cancel@2",
        "delegation.inspect@2",
        "delegation.join@4",
        "delegation.list@1",
        "delegation.receive@1",
        "delegation.retry@2",
        "delegation.send@3",
        "delegation.spawn@5",
        "experience.inspect@1",
        "experience.propose@3",
        "experience.publish@1",
        "experience.search@1",
        "interaction.request@2",
        "memory.get@1",
        "memory.list@1",
        "memory.search@1",
        "plan.get@2",
        "plan.update@2",
        "skills.list@2",
        "skills.search@2",
        "skills.view@2",
        "tool.catalog.activate@2",
        "tool.catalog.search@2",
        "user_memory.remember@2",
    ];
    let catalog = BuiltinToolCatalog::load_cloud().expect("cloud catalog");
    let mut entitlements = catalog
        .definitions()
        .iter()
        .filter(|d| AUTHORIZED_KEYS.contains(&d.capability_key.as_str()))
        .map(|d| {
            let (provider_id, location) = match d.target {
                CapabilityExecutionTarget::RustRuntime => {
                    (runtime_provider_id(), CapabilityLocation::Cloud)
                }
                CapabilityExecutionTarget::BackendNamed(_) => {
                    (backend_provider_id(), CapabilityLocation::Backend)
                }
            };
            CapabilityEntitlement {
                key: CapabilityKey::from_versioned_key(d.capability_key.clone()),
                provider_id,
                location,
                effect: d.effect,
                allowed_scopes: d.required_scopes.clone(),
                policy_decision: Decision::Allow,
            }
        })
        .collect::<Vec<_>>();
    entitlements.sort_by(|a, b| a.key.cmp(&b.key));
    entitlements.dedup_by(|a, b| a.key == b.key);

    let primary_route = ModelRoute {
        route_ref: VersionedKey::new("cloud.chat-primary@1").expect("valid test fixture"),
        resolved_model_key: "gpt-runtime-test".into(),
        model_provider_id: "019fa6de-38fd-7000-8000-000000000421".parse().expect("valid test fixture"),
        model_entry_id: "019fa6de-38fd-7000-8000-000000000422".parse().expect("valid test fixture"),
        api_format: ApiFormat::OpenAiResponses,
        adapter_version: VersionedKey::new("openai.responses-adapter@1").expect("valid test fixture"),
        protocol_version: VersionedKey::new("openai.responses@1").expect("valid test fixture"),
        context_window: NonZeroU64::new(32_768).expect("valid test fixture"),
        max_output_tokens: NonZeroU64::new(2_048).expect("valid test fixture"),
        capabilities: BTreeSet::new(),
        parameters: BTreeMap::new(),
        fallback_route_refs: Vec::new(),
        pricing_version_ref: PricingVersionRef::new("catalog:test.price@1").expect("valid test fixture"),
        provider_state_policy: ProviderStatePolicy::OpaqueContinuation,
    };
    let mut compression_route = primary_route.clone();
    compression_route.route_ref = VersionedKey::new("cloud.compression@1").expect("valid test fixture");
    compression_route.resolved_model_key = "gpt-runtime-test-compression".into();
    compression_route.model_entry_id = "019fa6de-38fd-7000-8000-000000000423".parse().expect("valid test fixture");

    SignedExecutionGrant {
        context_transport_annex: Vec::new(),
        key_id: DottedKey::new("test.signing-key").expect("valid test fixture"),
        claims: ExecutionGrant {
            reviewed_application_source_sha256: Vec::new(),
            product_release: Some(musteragent_tool::compiled_product_release(ProductId::KERNEL)),
            schema_version: DottedKey::new(EXECUTION_GRANT_SCHEMA_V10).expect("valid test fixture"),
            grant_ref: CredentialGrantRef::new(format!("grant_{run_id}")).expect("valid test fixture"),
            issuer: DottedKey::new("musteragent.backend").expect("valid test fixture"),
            audience: DottedKey::new("musteragent.runtime.cloud").expect("valid test fixture"),
            tenant_id: actor.tenant_id,
            model_provider_id: primary_route.model_provider_id,
            model_entry_id: primary_route.model_entry_id,
            run_id,
            issued_at: now,
            expires_at: now.checked_add_millis(600_000).expect("valid test fixture"),
            nonce: OpaqueExternalRef::new(format!("nonce_{run_id}")).expect("valid test fixture"),
            requested_model_class: ModelClass::new("chat.balanced").expect("valid test fixture"),
            model_route: primary_route,
            fallback_model_routes: Vec::new(),
            auxiliary_model_routes: vec![GrantedAuxiliaryModelRoute {
                role: AuxiliaryModelRole::Compression,
                route: compression_route,
                credential_grant_ref: CredentialGrantRef::new(format!(
                    "grant_compression_{run_id}"
                ))
                .expect("valid test fixture"),
            }],
            agent_contract: Some(VersionedKey::new("musteragent.runtime-contract@1").expect("valid test fixture")),
            surface: Some(DottedKey::new("web").expect("valid test fixture")),
            capability_entitlements: entitlements,
            identity_binding: Some(ExecutionGrantIdentityBinding {
                principal_id: actor.principal_id,
                authority_scope: ExecutionGrantAuthorityScope::Tenant {
                    tenant_id: actor.tenant_id,
                },
                device_id: None,
                device_workspace_id: None,
            }),
            permission_mode: Some(PermissionMode::ServiceManaged),
            device_direct_provider: None,
            vision_direct_provider: None,
            tool_contract_releases: Vec::new(),
        },
        signature: [0; 64],
    }
}

async fn publish_host_agent(
    pool: &PgPool,
    actor: Actor,
    content: &dyn ContentStore,
) -> (AgentId, musteragent_runtime_session::AgentAdmissionIdentity) {
    let mut definition = musteragent_conformance::fixtures::agent::system_definition();
    definition.kind = musteragent_definition::AgentKind::Custom;
    definition.built_in = false;
    definition.system_slot = None;
    definition.default_for_product = false;
    definition.deletable = true;
    definition.replaceable = true;
    let version = musteragent_conformance::fixtures::agent::system_version(1, "assistant-base@1");
    let material = version.material.as_ref().expect("host material");
    for (reference, bytes) in [
        (
            &version.persona_content_ref,
            b"synthetic persona".as_slice(),
        ),
        (
            &material.policy_content_ref,
            b"synthetic runtime policy".as_slice(),
        ),
        (
            &material.memory_policy_content_ref,
            b"synthetic memory policy".as_slice(),
        ),
        (
            &material.manifest_ref,
            b"synthetic Agent manifest v1".as_slice(),
        ),
    ] {
        let stored = content
            .put_at(
                reference.content_id,
                PutContent {
                    tenant_id: actor.tenant_id,
                    media_type: reference.media_type.clone(),
                    bytes: bytes.to_vec(),
                },
            )
            .await
            .expect("publish fixture content");
        assert_eq!(&stored, reference);
    }
    let registry = PostgresAgentDefinitionStore::new(pool.clone());
    registry
        .insert_definition(definition.clone())
        .await
        .expect("register host Agent");
    registry
        .insert_version(version.clone())
        .await
        .expect("publish host version");
    registry
        .compare_and_swap_published(
            definition.agent_id,
            None,
            PublishedAgentVersionPointer {
                agent_id: definition.agent_id,
                agent_version_id: version.agent_version_id,
                version: 1,
                published_at: version.published_at,
                published_by: actor.principal_id,
            },
        )
        .await
        .expect("publish host pointer");
    let agent_id = definition.agent_id;
    (
        agent_id,
        musteragent_runtime_session::AgentAdmissionIdentity {
            definition,
            version,
        },
    )
}
