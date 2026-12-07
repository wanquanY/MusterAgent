//! Storage contracts use the real isolated PostgreSQL and original v1 Owner.
//! They do not claim to run the model or the new Task execution adapter.
use super::*;
use musteragent_postgres::{PostgresLedgerStore, PostgresPrivacyErasureStore};
use musteragent_runtime_contract::DataRetentionPolicyRef;
use musteragent_runtime_privacy::*;

fn erasure_command(r: &CreateAgentWorkItem) -> RequestWorkItemErasure {
    let at = utc_now();
    RequestWorkItemErasure {
        actor: r.actor,
        space_id: r.scope.space_id,
        agent_id: r.scope.agent_id,
        work_item_id: r.work_item_id(),
        expected_state_revision: 1,
        expected_control_revision: 1,
        reason_code: DottedKey::new("user.erase-task").unwrap(),
        idempotency_key: IdempotencyKey::new(format!("erase:{}", r.work_item_id())).unwrap(),
        requested_at: at,
        complete_by: UtcTimestamp::from_unix_millis(at.unix_millis() + 60_000),
        retention_exceptions: [ErasureDataClass::ObjectHistory, ErasureDataClass::Backup]
            .into_iter()
            .map(|data_class| ErasureRetentionException {
                data_class,
                policy_ref: DataRetentionPolicyRef::new("test.provider-retention@1").unwrap(),
                owner_principal_id: r.actor.principal_id,
                expires_at: UtcTimestamp::from_unix_millis(at.unix_millis() + 3_600_000),
            })
            .collect(),
    }
}

#[tokio::test]
async fn execution_erasure_preserves_v1_admission_and_rejects_cross_scope_payload_erasure() {
    let pg = IsolatedPostgres::start_with_pgvector().await.unwrap();
    let pool = pg.pool().await.unwrap();
    migrate(&pool).await.unwrap();
    let (authority, request) = fixture(&pool).await;
    authority.create(request.clone()).await.unwrap();
    let unrelated = authority
        .create(another(&request, "unrelated"))
        .await
        .unwrap();
    let store = PostgresPrivacyErasureStore::new(pool.clone());
    let admitted = store
        .request_work_item_erasure(erasure_command(&request))
        .await
        .unwrap();
    assert_eq!(
        admitted.job.request.schema_version.as_str(),
        WORK_ITEM_ERASURE_SCHEMA
    );
    assert_eq!(admitted.job.plans.len(), 1);
    assert_eq!(
        store
            .request_work_item_erasure(erasure_command(&request))
            .await
            .unwrap()
            .job,
        admitted.job
    );
    authority
        .content
        .read(request.actor.tenant_id, &unrelated.record.goal_content_ref)
        .await
        .unwrap();

    // A normal, unredacted queue row is still visible. A valid erasure job ID
    // alone is not authority to erase another private/source conversation.
    let message = uuid::Uuid::now_v7();
    let conversation = ConversationId::generate();
    let bytes = b"original queue payload";
    sqlx::query("INSERT INTO event_store.outbox(message_id,tenant_id,conversation_id,topic,payload,payload_hash,committed_at_ms,available_at_ms) VALUES($1,$2,$3,'test.projection',$4,$5,1000,1000)")
        .bind(message).bind(request.actor.tenant_id.into_uuid()).bind(conversation.into_uuid())
        .bind(bytes.as_slice()).bind(Sha256::digest(bytes).into_bytes().as_slice()).execute(&pool).await.unwrap();
    let denied=sqlx::query("UPDATE event_store.outbox SET payload=NULL,erasure_job_id=$2,lease_generation=lease_generation+1 WHERE message_id=$1")
        .bind(message).bind(admitted.lineage.erasure_job_id.into_uuid()).execute(&pool).await.unwrap_err();
    assert_eq!(
        denied.as_database_error().unwrap().code().as_deref(),
        Some("23514")
    );
    let preserved: (Vec<u8>, Option<uuid::Uuid>, Option<i64>) = sqlx::query_as(
        "SELECT payload,erasure_job_id,published_at_ms FROM event_store.outbox WHERE message_id=$1",
    )
    .bind(message)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(preserved, (bytes.to_vec(), None, None));
    assert!(
        PostgresLedgerStore::new(pool.clone())
            .pending_outbox()
            .await
            .unwrap()
            .iter()
            .any(|row| row.message.message_id.into_uuid() == message)
    );
    let job: Option<uuid::Uuid> =
        sqlx::query_scalar("SELECT privacy_erasure.work_item_execution_job($1,$2)")
            .bind(request.actor.tenant_id.into_uuid())
            .bind(conversation.into_uuid())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(job, None);

    let forged=sqlx::query("INSERT INTO event_store.outbox(message_id,tenant_id,conversation_id,topic,payload,payload_hash,committed_at_ms,available_at_ms,erasure_job_id) VALUES($1,$2,$3,'test.projection',NULL,$4,1000,1000,$5)")
        .bind(uuid::Uuid::now_v7()).bind(request.actor.tenant_id.into_uuid()).bind(conversation.into_uuid())
        .bind(Sha256::digest(bytes).into_bytes().as_slice()).bind(admitted.lineage.erasure_job_id.into_uuid())
        .execute(&pool).await.unwrap_err();
    assert_eq!(
        forged.as_database_error().unwrap().code().as_deref(),
        Some("23514")
    );
    let coverage:Option<Vec<u8>>=sqlx::query_scalar("SELECT execution_coverage_hash FROM privacy_erasure.work_item_lineage WHERE erasure_job_id=$1")
        .bind(admitted.lineage.erasure_job_id.into_uuid()).fetch_one(&pool).await.unwrap();
    assert_eq!(coverage, None);
}

fn utc_now() -> UtcTimestamp {
    UtcTimestamp::from_unix_millis(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64,
    )
}

#[tokio::test]
async fn execution_erasure_preserves_original_receipt_on_a_single_connection_pool() {
    let pg = IsolatedPostgres::start_with_pgvector().await.unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(2))
        .connect(pg.connection_url())
        .await
        .unwrap();
    migrate(&pool).await.unwrap();
    let (authority, request) = fixture(&pool).await;
    authority.create(request.clone()).await.unwrap();
    let store = PostgresPrivacyErasureStore::new(pool.clone());
    let command = erasure_command(&request);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let admitted = store
            .request_work_item_erasure(command.clone())
            .await
            .unwrap();
        let claim = store
            .claim_erasure_work(uuid::Uuid::now_v7(), utc_now(), 60_000)
            .await
            .unwrap()
            .unwrap();
        let leased = store.with_erasure_claim(claim);
        let completed = ErasureExecutor::new(&leased, authority.content.as_ref())
            .execute(
                request.actor.tenant_id,
                admitted.lineage.erasure_job_id,
                utc_now(),
            )
            .await
            .unwrap();
        assert_eq!(
            completed.job.status(),
            Some(ErasureJobStatus::CompletedWithRetentionException)
        );
        let replay = store.request_work_item_erasure(command).await.unwrap();
        assert_eq!(replay.job.receipt, completed.job.receipt);
        store.release_erasure_work(claim, utc_now()).await.unwrap();
    })
    .await
    .expect("Owner must reuse the active transaction connection");
}

#[tokio::test]
async fn work_item_erasure_preserves_metering_outbox_rows_while_erasing_private_outbox() {
    let pg = IsolatedPostgres::start_with_pgvector().await.unwrap();
    let pool = pg.pool().await.unwrap();
    migrate(&pool).await.unwrap();
    let (authority, request) = fixture(&pool).await;
    let created = authority.create(request.clone()).await.unwrap();
    let store = PostgresPrivacyErasureStore::new(pool.clone());
    let admitted = store
        .request_work_item_erasure(erasure_command(&request))
        .await
        .unwrap();

    // Seed a covered execution reservation linked to the work item's erasure
    // lineage, with both a pre-existing private outbox row and a pre-existing
    // metering outbox row.
    let tenant_id = request.actor.tenant_id;
    let conversation_id = ConversationId::generate();
    let run_id = musteragent_identity::RunId::generate();
    let coverage = Sha256::digest(b"coverage").into_bytes();

    let existing_private_msg = uuid::Uuid::now_v7();
    let private_bytes = b"private payload";
    sqlx::query(
        "INSERT INTO event_store.outbox (
             message_id, tenant_id, conversation_id, topic, payload, payload_hash,
             committed_at_ms, available_at_ms
         ) VALUES ($1, $2, $3, 'musteragent.private.event.v1', $4, $5, 1000, 1000)",
    )
    .bind(existing_private_msg)
    .bind(tenant_id.into_uuid())
    .bind(conversation_id.into_uuid())
    .bind(private_bytes.as_slice())
    .bind(Sha256::digest(private_bytes).into_bytes().as_slice())
    .execute(&pool)
    .await
    .unwrap();

    let existing_metering_msg = uuid::Uuid::now_v7();
    let metering_bytes = b"content-free metering fact";
    sqlx::query(
        "INSERT INTO event_store.outbox (
             message_id, tenant_id, conversation_id, topic, payload, payload_hash,
             committed_at_ms, available_at_ms
         ) VALUES ($1, $2, $3, 'musteragent.model-usage.v1', $4, $5, 1000, 1000)",
    )
    .bind(existing_metering_msg)
    .bind(tenant_id.into_uuid())
    .bind(conversation_id.into_uuid())
    .bind(metering_bytes.as_slice())
    .bind(Sha256::digest(metering_bytes).into_bytes().as_slice())
    .execute(&pool)
    .await
    .unwrap();

    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL session_replication_role = replica")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO collaboration.work_item_execution_reservations (
             work_item_id, goal_revision, control_revision, assignment_epoch,
             accepted_state_revision, tenant_id, owner_id, space_id,
             requesting_agent_id, executing_agent_id, executing_dialogue_id,
             source_run_id, source_invocation_id, source_snapshot_id,
             context_epoch, context_seq, context_chain_sha256, accepted_at_ms,
             command_id, conversation_id, run_id
         ) VALUES (
             $1, 1, 1, 1, 1, $2, $3, $4, $5, $5, $6,
             $7, $8, $9, 1, 1, $10, 1000, $11, $12, $13
         )",
    )
    .bind(created.record.core.work_item_id.into_uuid())
    .bind(tenant_id.into_uuid())
    .bind(request.actor.principal_id.into_uuid())
    .bind(request.scope.space_id.into_uuid())
    .bind(request.scope.agent_id.into_uuid())
    .bind(uuid::Uuid::now_v7())
    .bind(uuid::Uuid::now_v7())
    .bind(uuid::Uuid::now_v7())
    .bind(uuid::Uuid::now_v7())
    .bind(coverage.as_slice())
    .bind(uuid::Uuid::now_v7())
    .bind(conversation_id.into_uuid())
    .bind(run_id.into_uuid())
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE privacy_erasure.work_item_lineage
         SET execution_coverage_version = 1,
             execution_run_ids = ARRAY[$2::uuid],
             execution_content_refs = ARRAY[$3::bytea],
             execution_coverage_hash = $3,
             execution_covered_at_ms = frozen_at_ms
         WHERE tenant_id = $1 AND erasure_job_id = $4",
    )
    .bind(tenant_id.into_uuid())
    .bind(run_id.into_uuid())
    .bind(coverage.as_slice())
    .bind(admitted.lineage.erasure_job_id.into_uuid())
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE privacy_erasure.requests
         SET schema_version = 'musteragent.privacy.work-item-execution-erasure.v2'
         WHERE tenant_id = $1 AND erasure_job_id = $2",
    )
    .bind(tenant_id.into_uuid())
    .bind(admitted.lineage.erasure_job_id.into_uuid())
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO privacy_erasure.plans (
             tenant_id, erasure_job_id, plan_version, schema_version,
             data_class_count, retention_exception_count, lineage_fingerprint,
             plan_hash, frozen_at_ms
         ) VALUES ($1, $2, 2, $3, 1, 0, $4, $4, 1000)",
    )
    .bind(tenant_id.into_uuid())
    .bind(admitted.lineage.erasure_job_id.into_uuid())
    .bind(WORK_ITEM_ERASURE_SCHEMA)
    .bind(coverage.as_slice())
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let covered_job: Option<uuid::Uuid> =
        sqlx::query_scalar("SELECT privacy_erasure.work_item_execution_job($1, $2)")
            .bind(tenant_id.into_uuid())
            .bind(conversation_id.into_uuid())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        covered_job,
        Some(admitted.lineage.erasure_job_id.into_uuid())
    );

    // Erasing private outbox rows skips metering rows; private rows are wiped.
    let wiped = sqlx::query(
        "UPDATE event_store.outbox
         SET payload = NULL, erasure_job_id = $3, lease_owner = NULL,
             lease_expires_at_ms = NULL, lease_generation = lease_generation + 1
         WHERE tenant_id = $1 AND conversation_id = $2
           AND erasure_job_id IS NULL AND topic <> 'musteragent.model-usage.v1'",
    )
    .bind(tenant_id.into_uuid())
    .bind(conversation_id.into_uuid())
    .bind(admitted.lineage.erasure_job_id.into_uuid())
    .execute(&pool)
    .await
    .expect("private outbox row must erase cleanly");
    assert_eq!(wiped.rows_affected(), 1);

    // Private outbox rows under an active work-item erasure cannot be created,
    // while metering rows (`musteragent.model-usage.v1`) are always permitted
    // and never erased.
    let private_msg = uuid::Uuid::now_v7();
    let denied = sqlx::query(
        "INSERT INTO event_store.outbox (
             message_id, tenant_id, conversation_id, topic, payload, payload_hash,
             committed_at_ms, available_at_ms
         ) VALUES ($1, $2, $3, 'musteragent.private.event.v1', $4, $5, 3000, 3000)",
    )
    .bind(private_msg)
    .bind(tenant_id.into_uuid())
    .bind(conversation_id.into_uuid())
    .bind(private_bytes.as_slice())
    .bind(Sha256::digest(private_bytes).into_bytes().as_slice())
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(
        denied.as_database_error().unwrap().code().as_deref(),
        Some("23514"),
        "private outbox row must be rejected under active work-item erasure"
    );

    let metering_msg = uuid::Uuid::now_v7();
    sqlx::query(
        "INSERT INTO event_store.outbox (
             message_id, tenant_id, conversation_id, topic, payload, payload_hash,
             committed_at_ms, available_at_ms
         ) VALUES ($1, $2, $3, 'musteragent.model-usage.v1', $4, $5, 3000, 3000)",
    )
    .bind(metering_msg)
    .bind(tenant_id.into_uuid())
    .bind(conversation_id.into_uuid())
    .bind(metering_bytes.as_slice())
    .bind(Sha256::digest(metering_bytes).into_bytes().as_slice())
    .execute(&pool)
    .await
    .expect("metering outbox row must be allowed even under active work-item erasure");

    // Delivery updates on both pre-existing and post-erasure metering rows remain permitted.
    for msg in [existing_metering_msg, metering_msg] {
        sqlx::query("UPDATE event_store.outbox SET published_at_ms = 3500 WHERE message_id = $1")
            .bind(msg)
            .execute(&pool)
            .await
            .expect("metering outbox row must remain deliverable");
        let preserved: (Option<Vec<u8>>, Option<uuid::Uuid>, Option<i64>) = sqlx::query_as(
            "SELECT payload, erasure_job_id, published_at_ms
             FROM event_store.outbox WHERE message_id = $1",
        )
        .bind(msg)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(preserved, (Some(metering_bytes.to_vec()), None, Some(3500)));
    }
    let erased_private: (Option<Vec<u8>>, Option<uuid::Uuid>) = sqlx::query_as(
        "SELECT payload, erasure_job_id FROM event_store.outbox WHERE message_id = $1",
    )
    .bind(existing_private_msg)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        erased_private,
        (None, Some(admitted.lineage.erasure_job_id.into_uuid()))
    );
}
