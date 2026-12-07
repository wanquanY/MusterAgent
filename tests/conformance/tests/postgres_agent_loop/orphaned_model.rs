use super::*;
use musteragent_conformance::fixtures::liveness_admission as admission;
use musteragent_execution_liveness::{Closure, ExecutionRecord, Phase};
use musteragent_execution_liveness_io::SystemLivenessHomeClock;
use musteragent_wire::ProtobufSnapshotCodec;

pub(super) async fn scenario(dispatched: bool, cancel: bool) {
    let postgres = IsolatedPostgres::start_with_pgvector().await.unwrap();
    let pool = postgres.pool().await.unwrap();
    migrate(&pool).await.unwrap();
    let (fixture, owner) = seed_running_loop(&pool).await;
    let content: Arc<dyn ContentStore> = Arc::new(PostgresContentStore::new(
        pool.clone(),
        Arc::new(MemoryBlobs::in_memory()),
        keyring(),
    ));
    let windows =
        musteragent_runtime_contract::execution_liveness::ExecutionLivenessWindows::for_idle_window(
            Duration::from_secs(300),
        );
    let policy = musteragent_runtime_contract::execution_liveness::ExecutionLivenessPolicy::new(
        musteragent_identity::VersionedKey::new("fixture.recovery@1").unwrap(),
        windows,
        [musteragent_runtime_contract::execution_liveness::ActivitySource::Stdout],
    )
    .unwrap();
    let (snapshot, _, _) = admission::fixture(
        content.clone(),
        run_context(fixture),
        &owner,
        Arc::new(policy),
    )
    .await;
    sqlx::query("WITH body AS (INSERT INTO capability.runtime_snapshot_bodies (tenant_id, body_sha256, encoded_snapshot_body, created_at_ms) SELECT tenant_id, $2, $3, created_at_ms FROM capability.runtime_snapshots WHERE runtime_snapshot_id=$4 ON CONFLICT DO NOTHING) UPDATE capability.runtime_snapshots SET schema_version = $1, content_hash = $2, body_sha256 = $2, encoded_snapshot_envelope = ''::bytea WHERE runtime_snapshot_id=$4")
        .bind(snapshot.content.schema_version.as_str()).bind(snapshot.content_hash.into_bytes().to_vec())
        .bind(&snapshot.encoded_content).bind(fixture.runtime_snapshot_id.into_uuid()).execute(&pool).await.unwrap();
    let journal = audited_loop_journal(
        &pool,
        content.clone(),
        Arc::new(ProtobufLedgerPayloadCodec),
        keyring(),
        running_loop::recovery_keyring(),
    )
    .with_execution_liveness(
        Arc::new(ProtobufSnapshotCodec),
        Arc::new(SystemLivenessHomeClock::default()),
    );
    let scheduler =
        PostgresDispatchStore::new(pool.clone(), Arc::new(ProtobufSchedulerEventEncoder));
    let request = content
        .put(PutContent {
            tenant_id: fixture.tenant_id,
            media_type: MediaType::new("application/x-musteragent-model-request").unwrap(),
            bytes: b"orphaned model".to_vec(),
        })
        .await
        .unwrap();
    let mut iteration = model_iteration(fixture, owner.clone(), request, 1);
    iteration.request.invocation.timing =
        musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming::ActivityV1(
            musteragent_runtime_contract::execution_liveness::ActivityExecutionTiming {
                policy: snapshot
                    .content
                    .execution_policy
                    .liveness
                    .unwrap()
                    .model_policy()
                    .reference()
                    .clone(),
                business_deadline: None,
            },
        );
    model_liveness::freeze_request(content.as_ref(), &mut iteration).await;
    journal
        .begin_model(&owner, &iteration, ProviderRecoveryCapability::NonResumable)
        .await
        .unwrap();
    if dispatched {
        journal
            .mark_model_dispatched(&owner, iteration.invocation_id)
            .await
            .unwrap();
    }
    // Simulate process loss after durable cancel acceptance. Only the fixture
    // clock/lease is changed; recovery and terminalization use production ports.
    if cancel {
        sqlx::query("UPDATE runtime.runs SET status=4,cancel_requested_at_ms=1 WHERE run_id= $1")
            .bind(owner.run_id.into_uuid())
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("UPDATE runtime.leases SET expires_at_ms=0 WHERE run_id=$1")
        .bind(owner.run_id.into_uuid())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE runtime.attempts SET lease_expires_at_ms=0 WHERE attempt_id= $1")
        .bind(owner.attempt_id.into_uuid())
        .execute(&pool)
        .await
        .unwrap();
    let claimed = if cancel {
        scheduler
            .claim_one_cancellation(
                &WorkerId::new("successor").unwrap(),
                Duration::from_secs(120),
            )
            .await
            .unwrap()
            .expect("recover cancelling Run")
    } else {
        let ClaimOutcome::Claimed(receipt) = scheduler
            .claim_one(
                &WorkerId::new("recovery").unwrap(),
                Duration::from_secs(120),
            )
            .await
            .unwrap()
        else {
            panic!("recover expired Run")
        };
        receipt
    };
    let successor = AttemptContext {
        attempt_id: claimed.fence.attempt_id,
        run_id: claimed.fence.run_id,
        attempt_number: claimed.fence.attempt_number,
        worker_id: claimed.fence.worker_id,
        lease_id: claimed.fence.lease_id,
        fencing_token: claimed.fence.fencing_token,
        lease_expires_at: claimed.lease_expires_at,
    };
    let started = std::time::Instant::now();
    if cancel {
        musteragent_scheduler::AttemptCancellationStore::acknowledge_user_cancellation(
            &journal, &successor,
        )
        .await
        .expect("successor must settle orphaned physical scope and cancellation");
    } else {
        let checkpoint = journal.load_checkpoint(&successor).await.unwrap();
        let recovered = journal
            .recover_checkpoint(
                &successor,
                checkpoint,
                ModelRecoveryConstraints {
                    recovery_policy:
                        musteragent_runtime_snapshot::RecoveryPolicySnapshot::production_default(),
                },
            )
            .await
            .expect("normal restart also reconciles the orphaned Model");
        assert!(!recovered.replacement_attempt_scheduled);
        assert_eq!(recovered.checkpoint.phase, LoopPhase::ReadyForModel);
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "orphaned model takeover (cancel={cancel}) waited {elapsed:?} under production windows"
    );
    let encoded: Vec<u8> = sqlx::query_scalar(
        "SELECT encoded_record FROM runtime.execution_liveness WHERE scope_invocation_id= $1",
    )
    .bind(iteration.invocation_id.into_uuid())
    .fetch_one(&pool)
    .await
    .unwrap();
    let record = musteragent_wire::decode_execution_liveness_record(&encoded).unwrap();
    assert!(
        matches!(record, ExecutionRecord::Checkpoint(c) if if dispatched {
        matches!(c.state().phase(), Phase::Closed(Closure::StopUnconfirmed(_)))
    } else { c.state().phase() == Phase::Closed(Closure::TerminalObserved) })
    );
    let finished: Option<i64> =
        sqlx::query_scalar("SELECT finished_at_ms FROM runtime.runs WHERE run_id= $1")
            .bind(owner.run_id.into_uuid())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        !cancel || finished.is_some(),
        "cancellation has a durable terminal receipt"
    );
    assert!(
        journal
            .mark_model_dispatched(&owner, iteration.invocation_id)
            .await
            .is_err()
    );
    assert!(
        scheduler
            .claim_one_cancellation(&WorkerId::new("another").unwrap(), Duration::from_secs(120))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn postgres_third_orphan_closure_ends_run_with_internal_invariant_violated() {
    use musteragent_runtime_contract::execution_liveness::{
        ActivityExecutionTiming, ActivitySource, ExecutionLivenessPolicy, ExecutionLivenessWindows,
        InvocationExecutionTiming,
    };

    let postgres = IsolatedPostgres::start_with_pgvector().await.unwrap();
    let pool = postgres.pool().await.unwrap();
    migrate(&pool).await.unwrap();
    let (fixture, mut current_attempt) = seed_running_loop(&pool).await;
    let content: Arc<dyn ContentStore> = Arc::new(PostgresContentStore::new(
        pool.clone(),
        Arc::new(MemoryBlobs::in_memory()),
        keyring(),
    ));
    let windows = ExecutionLivenessWindows::for_idle_window(Duration::from_secs(300));
    let policy = ExecutionLivenessPolicy::new(
        VersionedKey::new("fixture.orphan-bound@1").unwrap(),
        windows,
        [ActivitySource::Stdout],
    )
    .unwrap();
    let (snapshot, _, _) = admission::fixture(
        content.clone(),
        run_context(fixture),
        &current_attempt,
        Arc::new(policy),
    )
    .await;
    sqlx::query(
        "WITH body AS (INSERT INTO capability.runtime_snapshot_bodies (tenant_id, body_sha256, encoded_snapshot_body, created_at_ms) SELECT tenant_id, $2, $3, created_at_ms FROM capability.runtime_snapshots WHERE runtime_snapshot_id = $4 ON CONFLICT DO NOTHING) UPDATE capability.runtime_snapshots SET schema_version = $1, content_hash = $2, body_sha256 = $2, encoded_snapshot_envelope = ''::bytea WHERE runtime_snapshot_id = $4",
    )
    .bind(snapshot.content.schema_version.as_str())
    .bind(snapshot.content_hash.into_bytes().to_vec())
    .bind(&snapshot.encoded_content)
    .bind(fixture.runtime_snapshot_id.into_uuid())
    .execute(&pool)
    .await
    .unwrap();

    let clock = Arc::new(SystemLivenessHomeClock::default());
    let journal = audited_loop_journal(
        &pool,
        content.clone(),
        Arc::new(ProtobufLedgerPayloadCodec),
        keyring(),
        running_loop::recovery_keyring(),
    )
    .with_execution_liveness(Arc::new(ProtobufSnapshotCodec), clock.clone());
    let scheduler =
        PostgresDispatchStore::new(pool.clone(), Arc::new(ProtobufSchedulerEventEncoder));
    let policy_ref = snapshot
        .content
        .execution_policy
        .liveness
        .unwrap()
        .model_policy()
        .reference()
        .clone();

    let liveness = musteragent_postgres::PostgresFencedExecutionLivenessJournal::new(
        pool.clone(),
        Arc::new(ProtobufSnapshotCodec),
        Arc::new(ProtobufLedgerPayloadCodec),
        Arc::new(ProtobufLedgerPayloadCodec),
        clock,
    );
    // A graceful stop first: the owner stops its call on the way out, which is
    // not a crash. Then MAX crashes in a row end the Run.
    let mut crashes = 0_u32;
    let rounds = std::iter::once(true).chain(std::iter::repeat_n(
        false,
        musteragent_loop::MAX_ORPHAN_CLOSURES_PER_RUN as usize,
    ));
    for (index, graceful) in rounds.enumerate() {
        let round = u32::try_from(index).unwrap() + 1;
        crashes += u32::from(!graceful);
        let request = content
            .put(PutContent {
                tenant_id: fixture.tenant_id,
                media_type: MediaType::new("application/x-musteragent-model-request").unwrap(),
                bytes: format!("orphaned model round {round}").into_bytes(),
            })
            .await
            .unwrap();
        let mut iteration = model_iteration(fixture, current_attempt.clone(), request, round);
        iteration.request.invocation.timing =
            InvocationExecutionTiming::ActivityV1(ActivityExecutionTiming {
                policy: policy_ref.clone(),
                business_deadline: None,
            });
        model_liveness::freeze_request(content.as_ref(), &mut iteration).await;
        journal
            .begin_model(
                &current_attempt,
                &iteration,
                ProviderRecoveryCapability::NonResumable,
            )
            .await
            .unwrap();
        journal
            .mark_model_dispatched(&current_attempt, iteration.invocation_id)
            .await
            .unwrap();
        if graceful {
            use musteragent_execution_liveness::{
                ControlStop, Event, FencedExecutionLivenessJournal, RecordMutation,
            };
            let scope =
                musteragent_runtime_contract::execution_liveness::ExecutionScope::Invocation(
                    iteration.invocation_id,
                );
            let record = liveness
                .load(&current_attempt, scope)
                .await
                .unwrap()
                .unwrap();
            let stopping = liveness
                .mutate(
                    &current_attempt,
                    scope,
                    record.revision(),
                    RecordMutation::Event(Event::Stop(ControlStop::SystemShutdown)),
                )
                .await
                .unwrap()
                .next;
            liveness
                .mutate(
                    &current_attempt,
                    scope,
                    stopping.revision(),
                    RecordMutation::Event(Event::StopConfirmed),
                )
                .await
                .unwrap();
        }

        sqlx::query("UPDATE runtime.leases SET expires_at_ms = 0 WHERE run_id = $1")
            .bind(current_attempt.run_id.into_uuid())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE runtime.attempts SET lease_expires_at_ms = 0 WHERE attempt_id = $1")
            .bind(current_attempt.attempt_id.into_uuid())
            .execute(&pool)
            .await
            .unwrap();
        let ClaimOutcome::Claimed(receipt) = scheduler
            .claim_one(
                &WorkerId::new(format!("recovery-{round}")).unwrap(),
                Duration::from_secs(120),
            )
            .await
            .unwrap()
        else {
            panic!("round {round}: expected recovery claim");
        };
        let successor = AttemptContext {
            attempt_id: receipt.fence.attempt_id,
            run_id: receipt.fence.run_id,
            attempt_number: receipt.fence.attempt_number,
            worker_id: receipt.fence.worker_id,
            lease_id: receipt.fence.lease_id,
            fencing_token: receipt.fence.fencing_token,
            lease_expires_at: receipt.lease_expires_at,
        };
        let checkpoint = journal.load_checkpoint(&successor).await.unwrap();
        let started = std::time::Instant::now();
        let recovered = journal
            .recover_checkpoint(
                &successor,
                checkpoint,
                ModelRecoveryConstraints {
                    recovery_policy:
                        musteragent_runtime_snapshot::RecoveryPolicySnapshot::production_default(),
                },
            )
            .await
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "round {round} orphan recovery waited {:?}",
            started.elapsed()
        );
        assert!(!recovered.replacement_attempt_scheduled);

        let orphan_closures: i32 = sqlx::query_scalar(
            "SELECT orphan_closures FROM runtime.loop_checkpoints WHERE run_id = $1",
        )
        .bind(fixture.run_id.into_uuid())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            orphan_closures, crashes as i32,
            "round {round}: only crashes count (graceful={graceful})"
        );

        let invocation_status: i16 = sqlx::query_scalar(
            "SELECT status FROM runtime.model_invocations WHERE invocation_id = $1",
        )
        .bind(iteration.invocation_id.into_uuid())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(invocation_status, 4, "orphan closes as Cancelled");

        if crashes < musteragent_loop::MAX_ORPHAN_CLOSURES_PER_RUN {
            assert_eq!(recovered.checkpoint.phase, LoopPhase::ReadyForModel);
            let budget = journal.recovery_budget(&successor).await.unwrap();
            assert_eq!(
                budget.provider_failures, 0,
                "orphan closure must not spend provider retry budget"
            );
            current_attempt = successor;
        } else {
            assert_eq!(recovered.checkpoint.phase, LoopPhase::Failed);
            let (run_status, finished_at_ms): (i16, Option<i64>) =
                sqlx::query_as("SELECT status, finished_at_ms FROM runtime.runs WHERE run_id = $1")
                    .bind(fixture.run_id.into_uuid())
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(run_status, 6, "3rd orphan closure must fail the Run");
            assert!(finished_at_ms.is_some());

            let encoded_events: Vec<Vec<u8>> = sqlx::query_scalar(
                "SELECT event.encoded_event
                 FROM event_store.ledger_records AS record
                 JOIN event_store.domain_events AS event ON event.record_id = record.record_id
                 WHERE record.run_id = $1
                 ORDER BY record.run_seq",
            )
            .bind(fixture.run_id.into_uuid())
            .fetch_all(&pool)
            .await
            .unwrap();
            let mut failed_error = None;
            for encoded in encoded_events {
                let LedgerPayload::DomainEvent(event) = ProtobufLedgerPayloadCodec
                    .decode(LedgerRecordKind::DomainEvent, &encoded)
                    .unwrap()
                else {
                    continue;
                };
                if let DomainEvent::Run(RunEvent::Failed { error, .. }) = event {
                    failed_error = Some(error);
                }
            }
            let error = failed_error.expect("RunEvent::Failed must be recorded on 3rd orphan");
            assert_eq!(error.code, ErrorCode::InternalInvariantViolated);
            assert!(!error.retryable);
        }
    }
}
