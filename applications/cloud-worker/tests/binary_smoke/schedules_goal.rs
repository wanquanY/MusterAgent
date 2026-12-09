use super::*;
use musteragent_definition::{AgentDefinitionStore, owned_agent::*};
use musteragent_execution_context::DialogueCursor;
use musteragent_runtime_session::*;
use std::num::NonZeroU64;

#[tokio::test]
async fn schedules_unbind_historical_goal_authority_to_plain_scheduled_run_and_observe_revocation()
-> Result<(), BuildError> {
    let smoke = Smoke::start_for("p10").await?;
    let model = super::recovery::model()?;
    let source = smoke.seed(&model, false).await;
    let actor = Actor {
        tenant_id: source.tenant_id,
        principal_id: source.principal_id,
        principal_kind: PrincipalKind::User,
    };
    let agent = crate::delegation::extensions::publish(&smoke, source, &model).await?;
    let catalog = PostgresAgentDefinitionStore::new(smoke.pool.clone());
    let definition = catalog
        .load_definition(&AgentKey::new("reviewer")?)
        .await?
        .ok_or("reviewer definition")?;
    let pointer = catalog
        .load_published(agent)
        .await?
        .ok_or("reviewer pointer")?;
    let version = catalog
        .load_version(pointer.agent_version_id)
        .await?
        .ok_or("reviewer version")?;
    let now = running_loop::database_now(&smoke.pool).await;
    let space = OwnerSpaceId::generate();
    let dialogue = AgentDialogueId::generate();
    PostgresOwnedAgentStore::new(smoke.pool.clone())
        .activate(OwnedAgentActivation {
            actor,
            command_id: CommandId::generate(),
            space_id: space,
            agent: OwnedAgent {
                agent_id: agent,
                space_id: space,
                dialogue_id: dialogue,
                published_version_id: version.agent_version_id,
                status: OwnedAgentStatus::Active,
                revision: NonZeroU64::MIN,
                created_at: now,
                updated_at: now,
            },
            configuration: OwnedAgentConfiguration::initial(
                agent,
                "Reviewer".into(),
                "".into(),
                None,
                None,
            )?,
            definition: definition.clone(),
            version: version.clone(),
            published_pointer_version: NonZeroU64::MIN,
            make_default: true,
        })
        .await?;
    let goal_id = GoalId::generate();
    let pursuit = GoalPursuitId::generate();
    let cut = PostgresDialogueContextSourceStore::new(smoke.pool.clone())
        .cut(actor, agent, dialogue, DialogueCursor { epoch: 1, seq: 0 })
        .await?;
    let bytes: Vec<u8> =
        musteragent_postgres::runtime_snapshot_store::test_support::encoded_snapshot_by_runtime_snapshot_id(
            &smoke.pool,
            source.runtime_snapshot_id.into_uuid(),
        )
        .await?;
    let mut content = musteragent_wire::ProtobufSnapshotCodec.decode_content(&bytes)?;
    let old = content.agent.persona_content_ref.clone();
    content.agent = AgentVersionSnapshot::from_resolved(&definition, &version)?;
    for section in &mut content.prompt.sections {
        if section.content_ref == old {
            section.content_ref = version.persona_content_ref.clone();
        }
    }
    let goal_source_ref = smoke
        .content
        .put(musteragent_runtime_content::PutContent {
            tenant_id: actor.tenant_id,
            media_type: musteragent_content_ref::MediaType::new("text/plain")?,
            bytes: b"Historical pre-retirement Goal source section".to_vec(),
        })
        .await?;
    content.prompt.sections.push(PromptSectionSnapshot {
        section_key: DottedKey::new("owner.goal-source")?,
        content_ref: goal_source_ref,
    });
    let mut prompt = Vec::new();
    let mut expected_stripped_prompt = Vec::new();
    for section in &content.prompt.sections {
        let section_bytes = smoke
            .content
            .read(actor.tenant_id, &section.content_ref)
            .await?;
        if section.section_key.as_str() != "owner.goal-source" {
            expected_stripped_prompt.extend(&section_bytes);
        }
        prompt.extend(section_bytes);
    }
    content.prompt.assembled_hash = musteragent_content_ref::Sha256::digest(&prompt);
    content.schema_version = DottedKey::new(SNAPSHOT_SCHEMA_VERSION)?;
    content.protocol_versions.snapshot_schema = content.schema_version.clone();
    content.owner_goal_authority = Some(OwnerGoalSnapshotAuthority {
        goal_id,
        pursuit_id: pursuit,
        binding_revision: 1,
        permission_revision: 1,
        manifest_revision: 1,
        instructions_revision: 1,
        context_cut: cut,
    });
    let encoded_snapshot = musteragent_wire::ProtobufSnapshotCodec.encode_content(&content)?;
    let snapshot_hash = musteragent_content_ref::Sha256::digest(&encoded_snapshot);
    sqlx::query("WITH body AS (INSERT INTO capability.runtime_snapshot_bodies (tenant_id, body_sha256, encoded_snapshot_body, created_at_ms) SELECT tenant_id, $4, $3, created_at_ms FROM capability.runtime_snapshots WHERE runtime_snapshot_id=$1 ON CONFLICT DO NOTHING) UPDATE capability.runtime_snapshots SET schema_version=$2,content_hash=$4,body_sha256=$4,encoded_snapshot_envelope=''::bytea WHERE runtime_snapshot_id=$1")
        .bind(source.runtime_snapshot_id.into_uuid())
        .bind(content.schema_version.as_str())
        .bind(encoded_snapshot)
        .bind(snapshot_hash.into_bytes().as_slice())
        .execute(&smoke.pool)
        .await?;
    sqlx::query("UPDATE conversation.participants SET agent_ref=$2 WHERE participant_id=$1")
        .bind(source.executor_id.into_uuid())
        .bind(agent.into_uuid())
        .execute(&smoke.pool)
        .await?;
    let create = super::recovery::command(source, now);
    let service = PostgresScheduleService::new(smoke.pool.clone());
    service.change(create.clone()).await?;
    let dispatcher = PostgresScheduleDispatcher::new(
        smoke.pool.clone(),
        smoke.content.clone(),
        Arc::new(ProtobufLedgerPayloadCodec),
    );
    let run = dispatcher
        .fire(
            create.schedule_id,
            ScheduleTriggerOwner::Cloud,
            1,
            UtcTimestamp::from_unix_millis(now.unix_millis() + 500),
        )
        .await?
        .ok_or("historical goal-bound schedule did not fire")?;
    let bytes: Vec<u8> =
        musteragent_postgres::runtime_snapshot_store::test_support::encoded_snapshot_by_run_id(
            &smoke.pool,
            run.into_uuid(),
        )
        .await?;
    let derived = musteragent_wire::ProtobufSnapshotCodec.decode_content(&bytes)?;
    assert_eq!(derived.owner_goal_authority, None);
    assert!(
        derived
            .prompt
            .sections
            .iter()
            .all(|s| s.section_key.as_str() != "owner.goal-source")
    );
    assert_eq!(
        derived.prompt.assembled_hash,
        musteragent_content_ref::Sha256::digest(&expected_stripped_prompt)
    );
    let provider = ControlledOpenAiChatProvider::start("127.0.0.1:0".parse()?).await?;
    let mut worker = smoke.worker("unbound-goal-schedule", &model, provider.endpoint())?;
    let delivery = tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let payload: Option<Vec<u8>> = sqlx::query_scalar(
                "SELECT payload FROM event_store.outbox WHERE topic='schedule.occurrence.ended' AND conversation_id=$1",
            )
            .bind(source.conversation_id.into_uuid())
            .fetch_optional(&smoke.pool)
            .await?;
            if let Some(payload) = payload {
                return Ok::<serde_json::Value, BuildError>(serde_json::from_slice(&payload)?);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    assert_eq!(delivery["status"], "completed", "{delivery}");
    terminate(&mut worker).await;
    provider.shutdown().await?;
    // OwnedAgent permission revocation is checked at the next admission.
    sqlx::query(
        "UPDATE agent.owned_agent_configurations SET permission_revision=permission_revision+1 WHERE agent_id=$1",
    )
    .bind(agent.into_uuid())
    .execute(&smoke.pool)
    .await?;
    let mut denied = create;
    denied.schedule_id = uuid::Uuid::now_v7();
    denied.command_id = CommandId::generate();
    assert_eq!(
        service.change(denied).await,
        Err(ScheduleServiceError::SourceRevoked)
    );
    std::fs::write(
        smoke.dir.join("goal-schedule-evidence.json"),
        serde_json::to_vec(
            &serde_json::json!({
                "historical_goal": goal_id.to_string(),
                "scheduled_run": run.to_string(),
                "unbound": true,
                "source_revoked": "typed",
            }),
        )?,
    )?;
    Ok(())
}
