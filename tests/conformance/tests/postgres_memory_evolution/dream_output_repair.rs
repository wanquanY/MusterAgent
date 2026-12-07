//! The completed-output repair of failed Dream Jobs converges: it records an
//! outcome once, and the Dream claim poll never re-checks failed Jobs.
use musteragent_runtime_memory::LearningWorkflowStore;

use super::*;

async fn seed_failed_dream_job(
    pool: &sqlx::PgPool,
    tenant_id: TenantId,
    last_error_code: &str,
) -> DreamJobId {
    let manifest = content_ref(b"{\"manifest\":true}");
    register_content(pool, tenant_id, &manifest).await;
    let dream_job_id = DreamJobId::generate();
    sqlx::query(
        "INSERT INTO evolution.dream_jobs (
             dream_job_id,tenant_id,target_agent_id,agent_version_id,memory_collection_id,
             memory_collection_version,ledger_watermark,input_manifest_content_id,
             input_manifest_media_type,input_manifest_byte_length,input_manifest_hash,
             policy_version_ref,growth_profile_ref,growth_profile_hash,
             manual_request_generation,model_route_ref,model_route_hash,model_timeout_ms,
             budget_input_tokens,budget_output_tokens,
             budget_max_proposals,idempotency_key,status,retry_count,lease_owner,
             lease_expires_at_ms,available_at_ms,last_error_code,created_at_ms,completed_at_ms
         ) VALUES ($1,$2,$3,$4,$5,1,1,$6,$7,$8::numeric,$9,
                   'musteragent.dream.policy@1','musteragent.growth-profile-default@2',$10,0,
                   'musteragent.dream.evidence-manifest@1',$11,300000,
                   4096,2048,4,$12,4,10,NULL,NULL,100,$13,100,NULL)",
    )
    .bind(dream_job_id.into_uuid())
    .bind(tenant_id.into_uuid())
    .bind(AgentId::generate().into_uuid())
    .bind(AgentVersionId::generate().into_uuid())
    .bind(MemoryCollectionId::generate().into_uuid())
    .bind(manifest.content_id.into_uuid())
    .bind(manifest.media_type.as_str())
    .bind(manifest.byte_length.to_string())
    .bind(manifest.sha256.into_bytes().as_slice())
    .bind(
        Sha256::digest(b"musteragent.growth-profile-default@2")
            .into_bytes()
            .as_slice(),
    )
    .bind(
        Sha256::digest(b"musteragent.dream.evidence-manifest@1")
            .into_bytes()
            .as_slice(),
    )
    .bind(
        Sha256::digest(dream_job_id.to_string())
            .into_bytes()
            .as_slice(),
    )
    .bind(last_error_code)
    .execute(pool)
    .await
    .expect("seed failed Dream Job");
    dream_job_id
}

async fn error_code(pool: &sqlx::PgPool, dream_job_id: DreamJobId) -> (i16, String) {
    sqlx::query_as("SELECT status, last_error_code FROM evolution.dream_jobs WHERE dream_job_id=$1")
        .bind(dream_job_id.into_uuid())
        .fetch_one(pool)
        .await
        .expect("read Dream Job")
}

#[tokio::test]
async fn failed_dreams_without_a_completed_output_are_finalized_once() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start isolated PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    musteragent_conformance::migrate(&pool)
        .await
        .expect("apply Runtime migrations");
    let store = PostgresMemoryEvolutionStore::new(pool.clone());
    let tenant_id = TenantId::generate();
    let mut unchecked = Vec::new();
    for _ in 0..40 {
        unchecked.push(
            seed_failed_dream_job(
                &pool,
                tenant_id,
                "musteragent.legacy.dream.contract-invalid@1",
            )
            .await,
        );
    }
    let other =
        seed_failed_dream_job(&pool, tenant_id, "musteragent.dream.contract-invalid@2").await;

    // The claim poll never touches failed Jobs, before or after the repair.
    let now = UtcTimestamp::from_unix_millis(1_000_000);
    let lease = UtcTimestamp::from_unix_millis(1_060_000);
    assert!(
        store
            .claim_dream_job("dream-worker".to_owned(), now, lease)
            .await
            .expect("claim poll")
            .is_none()
    );

    let repair = store
        .repair_completed_dream_outputs()
        .await
        .expect("repair pass");
    assert_eq!(repair.finalized, 40);
    assert_eq!(repair.recoverable, 0);
    for dream_job_id in unchecked {
        assert_eq!(
            error_code(&pool, dream_job_id).await,
            (4, "musteragent.dream.contract-invalid-final@1".to_owned())
        );
    }
    assert_eq!(
        error_code(&pool, other).await,
        (4, "musteragent.dream.contract-invalid@2".to_owned())
    );
    // Converged: the next pass finds nothing to check.
    assert_eq!(
        store
            .repair_completed_dream_outputs()
            .await
            .expect("second repair pass"),
        musteragent_postgres::CompletedOutputRepair::default()
    );
    assert!(
        store
            .claim_dream_job("dream-worker".to_owned(), now, lease)
            .await
            .expect("claim poll after repair")
            .is_none()
    );
    pool.close().await;
}
