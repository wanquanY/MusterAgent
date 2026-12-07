use super::*;
use musteragent_model::{MAX_REQUEST_BODY_BYTES_PARAMETER, ModelParameter};
use musteragent_runtime_contract::{AttachmentRef, DisplayText};

pub(super) struct SeedMediaSpec {
    pub(super) tenant_id: TenantId,
    pub(super) history_turns: Vec<(String, Vec<(ContentRef, String)>)>,
    pub(super) current_turn: (String, Vec<(ContentRef, String)>),
    pub(super) max_body_bytes: i64,
    pub(super) max_images: i64,
    pub(super) with_vision: bool,
    pub(super) with_aux_vision: bool,
}

fn configure_visual_route(
    snapshot: &mut RuntimeSnapshotContent,
    max_body_bytes: i64,
    max_images: i64,
    with_vision: bool,
    with_aux_vision: bool,
) {
    snapshot.model.route.context_window = NonZeroU64::new(1_000_000).expect("window");
    snapshot.context_policy.max_input_tokens = NonZeroU64::new(900_000).expect("max input");
    snapshot.context_policy.compaction_trigger_tokens =
        NonZeroU64::new(800_000).expect("compaction trigger");
    if let Some(resolved) = snapshot.context_policy.resolved_v2.as_mut() {
        resolved.hard_input_budget = snapshot.context_policy.max_input_tokens;
        resolved.trigger_budget = snapshot.context_policy.compaction_trigger_tokens;
    }
    snapshot
        .model
        .route
        .capabilities
        .insert(DottedKey::new("document_input").expect("doc"));
    if with_vision {
        snapshot
            .model
            .route
            .capabilities
            .insert(DottedKey::new("vision").expect("vision"));
    }
    snapshot.model.route.parameters.insert(
        DottedKey::new(MAX_REQUEST_BODY_BYTES_PARAMETER).expect("param"),
        ModelParameter::Int(max_body_bytes),
    );
    if with_vision {
        snapshot.model.route.parameters.insert(
            DottedKey::new("vision.max_images_per_request").expect("param"),
            ModelParameter::Int(max_images),
        );
        snapshot.model.route.parameters.insert(
            DottedKey::new("vision.max_bytes_per_image").expect("param"),
            ModelParameter::Int(5 * 1024 * 1024),
        );
        snapshot.model.route.parameters.insert(
            DottedKey::new("vision.max_total_image_bytes").expect("param"),
            ModelParameter::Int(max_body_bytes),
        );
        let catalog = BuiltinToolCatalog::for_product_release(
            &musteragent_tool::compiled_product_release(musteragent_identity::ProductId::KERNEL),
            musteragent_tool::ProductExecutionTarget::Cloud,
        )
        .expect("builtin Cloud tool catalog");
        if let Some(definition) = catalog
            .definitions()
            .iter()
            .find(|d| d.key.logical_key() == "vision.analyze")
        {
            let provider_id: CapabilityProviderId = musteragent_tool::BUILTIN_RUST_PROVIDER_ID
                .parse()
                .expect("builtin rust provider");
            let cap_key = CapabilityKey::from_versioned_key(definition.capability_key.clone());
            if !snapshot.capabilities.iter().any(|c| c.key == cap_key) {
                snapshot.capabilities.push(CapabilityGrantSnapshot {
                    key: cap_key,
                    provider_id,
                    location: CapabilityLocation::Cloud,
                    effect: definition.effect,
                    allowed_scopes: definition.required_scopes.clone(),
                    policy_decision: Decision::Allow,
                });
                snapshot.capabilities.sort_by(|a, b| a.key.cmp(&b.key));
            }
            let mut manifest = definition.pin(provider_id);
            if snapshot.execution_policy.liveness.is_none() {
                manifest.execution_policy = musteragent_tool::ToolExecutionPolicy::LegacyFixed {
                    timeout: definition.timeout,
                };
            }
            let tool_key = manifest.key.clone();
            snapshot.tools.push(ToolDefinitionSnapshot {
                manifest,
                execution_target: definition.target.clone(),
                concurrency_class: definition.concurrency,
                idempotency: definition.idempotency,
                file_operation: definition.file_operation.clone(),
                title: definition.title.clone(),
                description: definition.description.clone(),
                tags: Vec::new(),
                when_to_use: None,
                input_schema_json: definition.input_schema_json.clone(),
                output_schema_json: definition.output_schema_json.clone(),
            });
            snapshot
                .tools
                .sort_by(|a, b| a.manifest.key.cmp(&b.manifest.key));
            if let Some(discovery) = snapshot.discovery.as_mut()
                && !discovery.initial_exposed_tool_keys.contains(&tool_key)
            {
                discovery.initial_exposed_tool_keys.push(tool_key);
            }
            if snapshot.discovery.is_some() {
                context_snapshot::refresh_catalogs(snapshot);
            }
        }
    }
    snapshot.auxiliary_models.clear();
    if with_aux_vision {
        let mut aux_route = snapshot.model.route.clone();
        aux_route.route_ref = VersionedKey::new("cloud.aux-vision@1").expect("aux ref");
        aux_route
            .capabilities
            .insert(DottedKey::new("vision").expect("vision"));
        aux_route.parameters.insert(
            DottedKey::new("vision.max_images_per_request").expect("param"),
            ModelParameter::Int(10),
        );
        aux_route.parameters.insert(
            DottedKey::new("vision.max_bytes_per_image").expect("param"),
            ModelParameter::Int(5 * 1024 * 1024),
        );
        aux_route.parameters.insert(
            DottedKey::new("vision.max_total_image_bytes").expect("param"),
            ModelParameter::Int(16 * 1024 * 1024),
        );
        snapshot.auxiliary_models.push(PinnedAuxiliaryModelRoute {
            role: AuxiliaryModelRole::Vision,
            model: PinnedModelRoute {
                route: aux_route,
                credential_grant_ref: CredentialGrantRef::new("grant_aux_vision").expect("grant"),
            },
        });
    }
}

pub(super) async fn seed_media_conversation_with_tenant(
    pool: &PgPool,
    content: &Arc<PostgresContentStore>,
    spec: SeedMediaSpec,
) -> RunningContextFixture {
    let SeedMediaSpec {
        tenant_id,
        history_turns,
        current_turn,
        max_body_bytes,
        max_images,
        with_vision,
        with_aux_vision,
    } = spec;
    let conversation_id = ConversationId::generate();
    let activity_id = ActivityId::generate();
    let executor_id = ParticipantId::generate();
    let requester_id = ParticipantId::generate();
    let principal_id = PrincipalId::generate();
    let now = database_now(pool).await;
    let lease_expires_at =
        UtcTimestamp::from_unix_millis(now.unix_millis().saturating_add(120_000));
    musteragent_conformance::fixtures::agent::publish_persona(content.as_ref(), tenant_id).await;

    let policy_ref = content
        .put(PutContent {
            tenant_id,
            media_type: MediaType::new("text/plain;charset=utf-8").expect("mime"),
            bytes: FIXTURE_RUNTIME_POLICY_V1.as_bytes().to_vec(),
        })
        .await
        .expect("policy");

    let mut tx = pool.begin().await.expect("tx");
    sqlx::query(
        "INSERT INTO conversation.conversations (
             conversation_id, tenant_id, kind, title, control_home_kind,
             control_device_id, home_epoch, lifecycle, created_by,
             created_at_ms, updated_at_ms, archived_at_ms,
             execution_owner_participant_id
         ) VALUES ($1, $2, 1, 'MediaBudget test', 1, NULL, 1, 1, $3, $4, $4, NULL, $5)",
    )
    .bind(conversation_id.into_uuid())
    .bind(tenant_id.into_uuid())
    .bind(principal_id.into_uuid())
    .bind(now.unix_millis())
    .bind(executor_id.into_uuid())
    .execute(&mut *tx)
    .await
    .expect("conversation");
    seed_context_participants(
        &mut tx,
        tenant_id,
        conversation_id,
        principal_id,
        requester_id,
        executor_id,
        now,
    )
    .await;
    tx.commit().await.expect("commit participants");

    sqlx::query(
        "INSERT INTO activity.activities (
             activity_id, tenant_id, conversation_id, root_activity_id,
             parent_activity_id, kind, status, policy_snapshot_ref,
             created_at_ms, finished_at_ms
         ) VALUES ($1, $2, $3, $1, NULL, 1, 2, 'musteragent.chat@1', $4, NULL)",
    )
    .bind(activity_id.into_uuid())
    .bind(tenant_id.into_uuid())
    .bind(conversation_id.into_uuid())
    .bind(now.unix_millis())
    .execute(pool)
    .await
    .expect("activity");

    let ledger = PostgresLedgerStore::new(pool.clone());
    let codec = ProtobufLedgerPayloadCodec;
    let mut expected_offset = LedgerOffset::ZERO;

    for (idx, (text, attachments)) in history_turns.into_iter().enumerate() {
        let earlier_run = RunId::generate();
        let body_ref = content
            .put(PutContent {
                tenant_id,
                media_type: MediaType::new("text/plain;charset=utf-8").expect("mime"),
                bytes: text.into_bytes(),
            })
            .await
            .expect("history body");
        let attachment_refs = attachments
            .into_iter()
            .map(|(content_ref, name)| AttachmentRef {
                content_ref,
                display_name: DisplayText::new(name).expect("display name"),
            })
            .collect();
        let bytes = codec.encode(LedgerPayload::DomainEvent(DomainEvent::Conversation(
            ConversationEvent::MessageAccepted {
                project_task_target: None,
                message_id: MessageId::generate(),
                role: MessageRole::User,
                content_ref: body_ref,
                attachment_refs,
                requested_skill_refs: Vec::new(),
            },
        )));
        let appended = ledger
            .append(AppendRequest {
                tenant_id,
                conversation_id,
                expected_home_epoch: HomeEpoch::new(1).expect("epoch"),
                expected_offset,
                idempotency_key: IdempotencyKey::new(format!(
                    "media-budget-history:{conversation_id}:{idx}"
                ))
                .expect("idem"),
                command_fingerprint: Sha256::digest(&bytes),
                records: vec![ProposedRecord {
                    schema_version: DottedKey::new("musteragent.runtime.record.v1")
                        .expect("schema"),
                    record_id: LedgerRecordId::generate(),
                    record_kind: LedgerRecordKind::DomainEvent,
                    activity_id: Some(activity_id),
                    run_id: Some(earlier_run),
                    run_seq: Some(RunSeq::new(1).expect("run seq")),
                    attempt_id: None,
                    participant_id: Some(requester_id),
                    causation_id: None,
                    correlation_id: CorrelationId::generate(),
                    producer: Producer::RuntimeApi,
                    occurred_at: now,
                    payload_hash: Sha256::digest(&bytes),
                    payload: bytes,
                }],
                outbox: Vec::new(),
            })
            .await
            .expect("append history turn");
        expected_offset = LedgerOffset::new(appended.last_sequence.get());
    }

    let run_id = RunId::generate();
    let attempt_id = AttemptId::generate();
    let lease_id = LeaseId::generate();
    let runtime_snapshot_id = RuntimeSnapshotId::generate();
    let mut snap = snapshot_content_for_route(run_id, policy_ref, anthropic_route());
    configure_visual_route(
        &mut snap,
        max_body_bytes,
        max_images,
        with_vision,
        with_aux_vision,
    );
    let snapshot = RuntimeSnapshot::seal(runtime_snapshot_id, snap, now, &ProtobufSnapshotCodec)
        .expect("seal snapshot");
    seed_builtin_skill_instruction_content(pool, &snapshot.content.skills, now).await;

    sqlx::query(
        "WITH body AS (
             INSERT INTO capability.runtime_snapshot_bodies (tenant_id, body_sha256, encoded_snapshot_body, created_at_ms)
             VALUES ($2, $7, $6, $8) ON CONFLICT DO NOTHING
         )
         INSERT INTO capability.runtime_snapshots (
             runtime_snapshot_id, tenant_id, conversation_id, run_id, schema_version,
             body_sha256, encoded_snapshot_envelope, content_hash, created_at_ms
         ) VALUES ($1, $2, $3, $4, $5, $7, ''::bytea, $7, $8)",
    )
    .bind(runtime_snapshot_id.into_uuid())
    .bind(tenant_id.into_uuid())
    .bind(conversation_id.into_uuid())
    .bind(run_id.into_uuid())
    .bind(snapshot.content.schema_version.as_str())
    .bind(&snapshot.encoded_content)
    .bind(snapshot.content_hash.into_bytes().to_vec())
    .bind(now.unix_millis())
    .execute(pool)
    .await
    .expect("seed snapshot");

    let (cur_text, cur_attachments) = current_turn;
    let cur_body_ref = content
        .put(PutContent {
            tenant_id,
            media_type: MediaType::new("text/plain;charset=utf-8").expect("mime"),
            bytes: cur_text.into_bytes(),
        })
        .await
        .expect("current body");
    let cur_attachment_refs = cur_attachments
        .into_iter()
        .map(|(content_ref, name)| AttachmentRef {
            content_ref,
            display_name: DisplayText::new(name).expect("display name"),
        })
        .collect();
    let msg_id = MessageId::generate();
    let msg_bytes = codec.encode(LedgerPayload::DomainEvent(DomainEvent::Conversation(
        ConversationEvent::MessageAccepted {
            project_task_target: None,
            message_id: msg_id,
            role: MessageRole::User,
            content_ref: cur_body_ref,
            attachment_refs: cur_attachment_refs,
            requested_skill_refs: Vec::new(),
        },
    )));
    let appended = ledger
        .append(AppendRequest {
            tenant_id,
            conversation_id,
            expected_home_epoch: HomeEpoch::new(1).expect("epoch"),
            expected_offset,
            idempotency_key: IdempotencyKey::new(format!("media-budget-cur:{run_id}"))
                .expect("idem"),
            command_fingerprint: Sha256::digest(&msg_bytes),
            records: vec![ProposedRecord {
                schema_version: DottedKey::new("musteragent.runtime.record.v1").expect("schema"),
                record_id: LedgerRecordId::generate(),
                record_kind: LedgerRecordKind::DomainEvent,
                activity_id: Some(activity_id),
                run_id: Some(run_id),
                run_seq: Some(RunSeq::new(1).expect("run seq 1")),
                attempt_id: None,
                participant_id: Some(requester_id),
                causation_id: None,
                correlation_id: CorrelationId::generate(),
                producer: Producer::RuntimeApi,
                occurred_at: now,
                payload_hash: Sha256::digest(&msg_bytes),
                payload: msg_bytes,
            }],
            outbox: Vec::new(),
        })
        .await
        .expect("append current run message");
    let admitted_seq = appended.last_sequence.get() as i64;

    sqlx::query(
        "INSERT INTO runtime.runs (
             run_id, tenant_id, conversation_id, activity_id, activity_kind,
             executor_participant_id, requested_by_participant_id, parent_run_id,
             delegation_id, execution_scope_kind, workspace_id, device_id,
             control_home_kind, control_device_id, execution_home_kind,
             execution_device_id, home_epoch, runtime_snapshot_id,
             admitted_sequence, last_run_sequence, next_fencing_token,
             status, wait_reason, wait_interaction_id, wait_invocation_id,
             next_attempt_number, not_before_ms, cancel_requested_at_ms,
             admitted_at_ms, started_at_ms, finished_at_ms, terminal_error, run_version,
             traceparent, tracestate
         ) VALUES (
             $1, $2, $3, $4, 1, $5, $6, NULL, NULL, 1, NULL, NULL,
             1, NULL, 1, NULL, 1, $7, $9, 1, 2,
             2, NULL, NULL, NULL, 2, NULL, NULL, $8, $8, NULL, NULL, 2,
             '00-00000000000000000000000000000001-0000000000000001-00', NULL
         )",
    )
    .bind(run_id.into_uuid())
    .bind(tenant_id.into_uuid())
    .bind(conversation_id.into_uuid())
    .bind(activity_id.into_uuid())
    .bind(executor_id.into_uuid())
    .bind(requester_id.into_uuid())
    .bind(runtime_snapshot_id.into_uuid())
    .bind(now.unix_millis())
    .bind(admitted_seq)
    .execute(pool)
    .await
    .expect("seed Run");
    sqlx::query(
        "INSERT INTO runtime.attempts (
             attempt_id, tenant_id, run_id, attempt_number, trigger, worker_id,
             lease_id, fencing_token, lease_expires_at_ms, status,
             claimed_at_ms, finished_at_ms
         ) VALUES ($1, $2, $3, 1, 1, 'worker-context', $4, 1, $5, 1, $6, NULL)",
    )
    .bind(attempt_id.into_uuid())
    .bind(tenant_id.into_uuid())
    .bind(run_id.into_uuid())
    .bind(lease_id.into_uuid())
    .bind(lease_expires_at.unix_millis())
    .bind(now.unix_millis())
    .execute(pool)
    .await
    .expect("seed Attempt");
    sqlx::query(
        "INSERT INTO runtime.leases (
             run_id, tenant_id, attempt_id, worker_id, lease_id,
             fencing_token, expires_at_ms, renewed_at_ms
         ) VALUES ($1, $2, $3, 'worker-context', $4, 1, $5, $6)",
    )
    .bind(run_id.into_uuid())
    .bind(tenant_id.into_uuid())
    .bind(attempt_id.into_uuid())
    .bind(lease_id.into_uuid())
    .bind(lease_expires_at.unix_millis())
    .bind(now.unix_millis())
    .execute(pool)
    .await
    .expect("seed Lease");

    RunningContextFixture {
        conversation_id,
        activity_id,
        executor_id,
        requester_id,
        runtime_snapshot_id,
        source_message_id: msg_id,
        attempt: AttemptContext {
            attempt_id,
            run_id,
            attempt_number: AttemptNumber::new(1).expect("attempt"),
            worker_id: WorkerId::new("worker-context").expect("worker"),
            lease_id,
            fencing_token: FencingToken::new(1).expect("fence"),
            lease_expires_at,
        },
    }
}
