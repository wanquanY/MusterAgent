//! Snapshot body and envelope storage: Runs of one Agent version share one body
//! row, each Run reads its own envelope, the decoded value is shared within the
//! process, and a tampered envelope is rejected. Erasure is covered by the
//! work-item erasure suite.
use super::*;
use musteragent_conformance::fixtures::liveness_admission as admission;
use musteragent_identity::RunId;
use musteragent_model::CredentialGrantRef;
use musteragent_postgres::runtime_snapshot_store::{SnapshotEnvelopeRow, insert_runtime_snapshot};
use musteragent_postgres::{SnapshotStoreError, load_sealed_snapshot, sealed_snapshot_ref_of_run};
use musteragent_runtime_snapshot::{RuntimeSnapshotContent, SnapshotCodec as _};
use musteragent_wire::{ProtobufSnapshotCodec, split_runtime_snapshot};

fn rebound(content: &RuntimeSnapshotContent, grant: &str) -> RuntimeSnapshotContent {
    let grant = CredentialGrantRef::new(grant).expect("grant ref");
    let mut content = content.clone();
    content.model.credential_grant_ref = grant.clone();
    for candidate in &mut content.model.fallback_candidates {
        candidate.credential_grant_ref = grant.clone();
    }
    for auxiliary in &mut content.auxiliary_models {
        auxiliary.model.credential_grant_ref = grant.clone();
    }
    content
}

#[tokio::test]
async fn runs_of_one_agent_version_share_one_body_and_read_their_own_envelope() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start PostgreSQL");
    let pool = postgres.pool().await.expect("connect PostgreSQL");
    migrate(&pool).await.expect("migrate");
    let (fixture, owner) = seed_running_loop(&pool).await;
    let content: Arc<dyn ContentStore> = Arc::new(PostgresContentStore::new(
        pool.clone(),
        Arc::new(MemoryBlobs::in_memory()),
        keyring(),
    ));
    let policy = musteragent_runtime_contract::execution_liveness::ExecutionLivenessPolicy::new(
        musteragent_identity::VersionedKey::new("fixture.recovery@1").expect("policy"),
        musteragent_runtime_contract::execution_liveness::ExecutionLivenessWindows::for_idle_window(
            Duration::from_secs(10),
        ),
        [musteragent_runtime_contract::execution_liveness::ActivitySource::Stdout],
    )
    .expect("liveness policy");
    let (sealed, _, _) =
        admission::fixture(content, run_context(fixture), &owner, Arc::new(policy)).await;
    let tenant_id = fixture.tenant_id;
    let runs: Vec<(RunId, RuntimeSnapshotContent)> = ["grant_run_one", "grant_run_two"]
        .into_iter()
        .map(|grant| {
            (
                RunId::from_uuid(uuid::Uuid::now_v7()).expect("run id"),
                rebound(&sealed.content, grant),
            )
        })
        .collect();
    let encoded: Vec<Vec<u8>> = runs
        .iter()
        .map(|(_, content)| {
            ProtobufSnapshotCodec
                .encode_content(content)
                .expect("encode")
        })
        .collect();
    let parts: Vec<_> = encoded
        .iter()
        .map(|bytes| split_runtime_snapshot(bytes).expect("split"))
        .collect();
    assert_eq!(parts[0].body_sha256, parts[1].body_sha256);
    assert_ne!(parts[0].envelope, parts[1].envelope);
    // A third Run claims the second Run's content hash but carries the first
    // Run's envelope: the parts no longer rebuild the sealed content.
    let tampered_run = RunId::from_uuid(uuid::Uuid::now_v7()).expect("run id");
    let mut tampered = parts[1].clone();
    tampered.envelope = parts[0].envelope.clone();
    let mut connection = pool.acquire().await.expect("connection");
    for (run_id, parts) in [
        (runs[0].0, &parts[0]),
        (runs[1].0, &parts[1]),
        (tampered_run, &tampered),
    ] {
        insert_runtime_snapshot(
            &mut connection,
            SnapshotEnvelopeRow {
                runtime_snapshot_id: musteragent_identity::RuntimeSnapshotId::from_uuid(
                    uuid::Uuid::now_v7(),
                )
                .expect("snapshot id"),
                tenant_id,
                conversation_id: fixture.conversation_id.into_uuid(),
                run_id,
                schema_version: sealed.content.schema_version.as_str(),
                created_at_ms: 1,
                parts,
                execution_grant_proof_schema: None,
                execution_grant_proof: None,
                execution_grant_proof_hash: None,
                execution_grant_claims_hash: None,
                requires_model_routing_reader: false,
            },
        )
        .await
        .expect("insert Snapshot");
    }
    let bodies: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM capability.runtime_snapshot_bodies WHERE tenant_id = $1 AND body_sha256 = $2",
    )
    .bind(tenant_id.into_uuid())
    .bind(parts[0].body_sha256.into_bytes().to_vec())
    .fetch_one(&pool)
    .await
    .expect("count bodies");
    assert_eq!(bodies, 1, "Runs of one Agent version share one body");

    for (run_id, expected) in &runs {
        let reference = sealed_snapshot_ref_of_run(&mut connection, tenant_id, *run_id)
            .await
            .expect("reference");
        let loaded = load_sealed_snapshot(&mut connection, &ProtobufSnapshotCodec, reference)
            .await
            .expect("load sealed Snapshot");
        assert_eq!(
            loaded.content(),
            expected,
            "each Run reads its own envelope"
        );
        let again = load_sealed_snapshot(&mut connection, &ProtobufSnapshotCodec, reference)
            .await
            .expect("load again");
        assert!(Arc::ptr_eq(&loaded, &again), "decoded once per process");
    }
    let reference = sealed_snapshot_ref_of_run(&mut connection, tenant_id, tampered_run)
        .await
        .expect("tampered reference");
    assert!(matches!(
        load_sealed_snapshot(&mut connection, &ProtobufSnapshotCodec, reference).await,
        Err(SnapshotStoreError::Corrupt)
    ));
}
