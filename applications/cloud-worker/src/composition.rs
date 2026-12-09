//! Process composition. PostgreSQL owns all claims, fences and recovery facts.
use crate::PersistedContextCompactor;
use musteragent_context::DurableContextPlanner;
use musteragent_identity::UtcTimestamp;
use musteragent_loop::AgentLoopClock;
use musteragent_postgres::*;
use musteragent_runtime_capability::RuntimeClock;
use musteragent_runtime_content::ContentStore;
use musteragent_runtime_model::{MeteringPublicationEncoder, ModelProvider};
use musteragent_runtime_worker::{RuntimeWorkerRunner, WorkerRunnerPolicy};
use musteragent_scheduler::{
    AttemptRegistry, ClaimedAttempts, DesignatedClaims, DesignationPolicy, DurableScheduler,
    SchedulerPolicy, execution_capacity,
};
use musteragent_storage_protection::{OpaqueRefKeyring, ProtectedContentKeyring};
use musteragent_wire::{
    CanonicalJsonContextCodec, ProtobufLedgerPayloadCodec, ProtobufSchedulerEventEncoder,
    ProtobufSnapshotCodec,
};
use std::{
    num::NonZeroUsize,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio_util::sync::CancellationToken;

/// Composition failures retain their original typed source.
pub type BuildError = Box<dyn std::error::Error + Send + Sync>;

/// Shared wall clock. Lease authority always comes from PostgreSQL.
pub struct SystemRuntimeClock;
impl RuntimeClock for SystemRuntimeClock {
    fn now(&self) -> UtcTimestamp {
        now()
    }
}
impl AgentLoopClock for SystemRuntimeClock {
    fn now(&self) -> UtcTimestamp {
        now()
    }
}
fn now() -> UtcTimestamp {
    let value = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("UTC clock before epoch");
    UtcTimestamp::from_unix_millis(i64::try_from(value.as_millis()).expect("UTC clock overflow"))
}

/// Required host services. No credentials or commercial policy are inferred.
pub struct WorkerHost {
    pub database: PostgresDatabaseRuntime,
    pub content: Arc<dyn ContentStore>,
    pub model: Arc<dyn ModelProvider>,
    pub metering: Arc<dyn MeteringPublicationEncoder>,
    pub reference_keys: Arc<OpaqueRefKeyring>,
    pub recovery_keys: Arc<ProtectedContentKeyring>,
    pub dispatcher: Arc<dyn crate::CapabilityDispatcher>,
    pub extensions: crate::WorkerExtensionConfig,
    pub observer: Option<Arc<dyn musteragent_runtime_worker::WorkerRunnerObserver>>,
    pub liveness_clock: Arc<dyn musteragent_execution_liveness::LivenessHomeClock>,
    pub image_renditions: Option<Arc<dyn musteragent_runtime_content::ModelImageRenditions>>,
}

/// Validated execution limits shared by scheduler and runner.
#[derive(Clone)]
pub struct WorkerPolicy {
    pub worker_id: musteragent_run::WorkerId,
    pub concurrency: NonZeroUsize,
    pub lease: Duration,
    pub heartbeat: Duration,
    pub drain: Duration,
}

/// Scheduler and executor are stopped and joined together; no detached attempts.
pub struct CloudWorkerComposition {
    scheduler: DurableScheduler,
    runner: RuntimeWorkerRunner,
    dispatch: ClaimedAttempts,
    database: PostgresDatabaseRuntime,
    wake: Arc<PostgresDispatchSignal>,
    schedules: PostgresScheduleDispatcher,
    delegation: PostgresCloudDelegation,
    evolution: Arc<PostgresMemoryEvolutionStore>,
    content: Arc<dyn ContentStore>,
    worker_id: String,
    learning: Option<crate::LearningWorker>,
    device_lineages: Option<PostgresWorkItemDeviceLineageSweep>,
    extensions: Arc<musteragent_extension::ExtensionHost>,
    extension_workspace: std::path::PathBuf,
    image_rendition_backfill: Option<(
        Arc<dyn musteragent_runtime_content::ModelImageRenditions>,
        musteragent_runtime_content::ModelImageRenditionBackfillWorker,
    )>,
    liveness: Arc<PostgresFencedExecutionLivenessJournal>,
    liveness_clock: Arc<dyn musteragent_execution_liveness::LivenessHomeClock>,
    cleanup_tasks: musteragent_loop::CleanupTasks,
}
impl CloudWorkerComposition {
    /// Verify the kernel schema and compose all durable owners before starting claims.
    pub async fn build(host: WorkerHost, policy: WorkerPolicy) -> Result<Self, BuildError> {
        verify_migrations(host.database.pool()).await?;
        let codec = Arc::new(ProtobufLedgerPayloadCodec);
        let schedules = PostgresScheduleDispatcher::new(
            host.database.clone(),
            host.content.clone(),
            codec.clone(),
        );
        let clock = Arc::new(SystemRuntimeClock);
        let live_clock = host.liveness_clock;
        let delegation = PostgresCloudDelegation::new(
            host.database.clone(),
            host.content.clone(),
            codec.clone(),
            host.reference_keys.clone(),
            live_clock.clone(),
        );
        let journal = Arc::new(
            PostgresAgentLoopJournal::new(
                host.database.clone(),
                host.content.clone(),
                codec.clone(),
                codec.clone(),
                host.metering.clone(),
                host.reference_keys.clone(),
                host.recovery_keys,
            )
            .with_execution_liveness(Arc::new(ProtobufSnapshotCodec), live_clock.clone()),
        );
        let cleanup_tasks = musteragent_loop::CleanupTasks::new();
        let supervision = journal
            .execution_supervision(Arc::new(
                musteragent_execution_liveness_io::HomeExecutionActivityFactory,
            ))
            .ok_or("execution supervision unavailable")?
            .with_cleanup_tasks(cleanup_tasks.clone());
        let tool_journal = Arc::new(
            PostgresFencedToolInvocationJournal::new(
                host.database.clone(),
                codec.clone(),
                codec.clone(),
                host.reference_keys.clone(),
            )
            .with_execution_liveness(Arc::new(ProtobufSnapshotCodec), live_clock.clone()),
        );
        let compaction_liveness = Arc::new(PostgresFencedExecutionLivenessJournal::new(
            host.database.clone(),
            Arc::new(ProtobufSnapshotCodec),
            codec.clone(),
            codec.clone(),
            live_clock.clone(),
        ));
        let liveness = compaction_liveness.clone();
        let compactor = Arc::new(
            PersistedContextCompactor::new(
                host.model.clone(),
                PostgresContextCompactionSlotStore::new(
                    host.database.clone(),
                    host.reference_keys.clone(),
                )
                .with_execution_liveness(compaction_liveness),
                host.content.clone(),
                host.metering,
                clock.clone(),
            )
            .with_execution_supervision(supervision.clone()),
        );
        let mut material_source = PostgresContextMaterialSource::new(
            host.database.clone(),
            host.content.clone(),
            Arc::new(ProtobufSnapshotCodec),
            codec.clone(),
        );
        let image_rendition_backfill = if let Some(renditions) = host.image_renditions {
            let (tx, rx) = musteragent_runtime_content::model_image_rendition_backfill_queue();
            material_source = material_source
                .with_image_renditions(Arc::clone(&renditions))
                .with_image_rendition_backfill(tx);
            Some((renditions, rx))
        } else {
            None
        };
        let material = Arc::new(material_source);
        let context = Arc::new(DurableContextPlanner::new(
            material.clone(),
            host.content.clone(),
            Arc::new(
                PostgresContextPlanStore::new(host.database.clone(), codec.clone())
                    .with_delivery_repair_sources(host.content.clone(), codec.clone()),
            ),
            Arc::new(CanonicalJsonContextCodec),
            compactor,
            Arc::new(
                musteragent_model_providers::ProviderEncodedRequestSizer::new(Arc::new(
                    crate::RuntimeModelContentResolver::new(host.content.clone()),
                )),
            ),
        ));
        let execution = Arc::new(PostgresExecutionPolicySource::new(
            host.database.pool().clone(),
            Arc::new(ProtobufSnapshotCodec),
            codec.clone(),
        ));
        let controls = Arc::new(PostgresLoopControlQueue::new(
            host.database.clone(),
            codec.clone(),
        ));
        let extensions = musteragent_extension::ExtensionHost::new(
            host.extensions.registry,
            Arc::new(PostgresExtensionJournal::new(host.database.clone())),
            musteragent_extension::RuntimePorts {
                content: host.content.clone(),
                history: Arc::new(PostgresExtensionToolHistory::new(host.database.clone())),
                state_root: host.extensions.state_root,
                subagents: Some(delegation.restricted_spawner(host.extensions.subagent_agents)),
            },
        )?;
        let maintenance = Arc::new(PostgresEvolutionMaintenanceStore::new(
            host.database.clone(),
            host.content.clone(),
            journal.clone(),
            host.reference_keys.clone(),
        ));
        let worker_content = host.content.clone();
        let worker_id_str = policy.worker_id.as_str().to_owned();
        let extension_workspace = host.extensions.workspace_root.clone();
        let agent = Arc::new(crate::extensions::ExtendedWorkerExecutor {
            extensions: extensions.clone(),
            workspace_root: host.extensions.workspace_root,
            material,
            database: host.database.clone(),
            content: host.content,
            codec: codec.clone(),
            tool_journal,
            dispatcher: host.dispatcher,
            clock,
            execution,
            context,
            controls,
            model: host.model,
            maintenance,
            journal: journal.clone(),
            supervision,
            concurrency: policy.concurrency,
        });
        let database = host.database.clone();
        let wake = Arc::new(PostgresDispatchSignal::new());
        let store = Arc::new(PostgresDispatchStore::with_interaction_expiry(
            host.database,
            Arc::new(ProtobufSchedulerEventEncoder),
            codec,
            host.reference_keys,
        ));
        let (capacity, dispatch) = execution_capacity(policy.concurrency)?;
        let member_id = musteragent_run::WorkerId::new(format!(
            "{}:{}",
            policy.worker_id.as_str(),
            uuid::Uuid::now_v7()
        ))?;
        let attempts = AttemptRegistry::new();
        let scheduler = DurableScheduler::new(
            SchedulerPolicy {
                claim_batch_size: policy.concurrency.get(),
                lease_duration: policy.lease,
                idle_wakeup_ceiling: Duration::from_secs(1),
            },
            policy.worker_id,
            store.clone(),
            wake.clone(),
            capacity,
        )?
        .with_designated_claims(DesignatedClaims {
            member_id,
            claims: store.clone(),
            membership: Arc::new(PostgresWorkerMembership::new(database.clone())),
            policy: DesignationPolicy::DEFAULT,
            attempts: attempts.clone(),
        })
        .with_cancellation_recovery(journal.clone());
        let mut runner = RuntimeWorkerRunner::new(
            WorkerRunnerPolicy {
                lease_duration: policy.lease,
                heartbeat_interval: policy.heartbeat,
                shutdown_drain_timeout: policy.drain,
            },
            store.clone(),
            journal,
            agent,
        )?
        .with_stop_routing(attempts, store);
        if let Some(observer) = host.observer {
            runner = runner.with_observer(observer);
        }
        let evolution = Arc::new(PostgresMemoryEvolutionStore::new(database.clone()));
        Ok(Self {
            scheduler,
            runner,
            dispatch,
            database,
            wake,
            schedules,
            evolution,
            content: worker_content,
            worker_id: worker_id_str,
            learning: None,
            device_lineages: None,
            delegation,
            extensions,
            extension_workspace,
            image_rendition_backfill,
            liveness,
            liveness_clock: live_clock,
            cleanup_tasks,
        })
    }

    /// Enable the optional evolution learning loops (terminal-Run extraction,
    /// automatic Dream scheduling, and Dream induction).
    pub fn with_learning(mut self, settings: crate::LearningSettings) -> Result<Self, BuildError> {
        self.learning = Some(crate::LearningWorker::new(
            self.evolution.clone(),
            self.content.clone(),
            self.worker_id.clone(),
            settings,
        )?);
        Ok(self)
    }

    /// Enable or leave disabled the optional evolution learning loops.
    pub fn with_optional_learning(
        self,
        settings: Option<crate::LearningSettings>,
    ) -> Result<Self, BuildError> {
        match settings {
            Some(settings) => self.with_learning(settings),
            None => Ok(self),
        }
    }

    /// Enable background settlement using the same trusted membership owner as device pickup.
    #[must_use]
    pub fn with_device_membership_authority(
        mut self,
        targets: Arc<dyn musteragent_runtime_session::WorkItemDeviceTargetAuthority>,
    ) -> Self {
        let admission =
            PostgresAdmissionStore::new(self.database.clone(), Arc::new(ProtobufSnapshotCodec));
        self.device_lineages = Some(PostgresWorkItemDeviceLineageSweep::new(
            PostgresWorkItemExecutionStore::new(admission),
            targets,
        ));
        self
    }

    /// A sibling failure cancels the whole generation and waits for runner cleanup.
    pub async fn run(self, stop: CancellationToken) -> Result<(), BuildError> {
        let generation = stop.child_token();
        let scheduler_stop = generation.clone();
        let runner_stop = generation.clone();
        let scheduler = async {
            let result = self.scheduler.run(scheduler_stop).await;
            generation.cancel();
            result
        };
        let runner = async {
            let result = self.runner.run(self.dispatch, runner_stop).await;
            generation.cancel();
            result
        };
        let listener = async {
            let result = self
                .wake
                .run(self.database.pool(), generation.clone())
                .await;
            generation.cancel();
            result
        };
        let occurrences = async {
            let mut interval = tokio::time::interval(Duration::from_millis(250));
            loop {
                tokio::select! {
                    _=generation.cancelled()=>return Ok::<(),BuildError>(()),
                    _=interval.tick()=>{
                        if let Err(error)=self.delegation.dispatch_lifecycle(&self.extensions,&self.extension_workspace,now()).await {
                            tracing::error!(%error,"delegation lifecycle hook delivery remains pending");
                        }
                        if let Err(error)=self.delegation.tick(now()).await {
                            tracing::error!(%error,"delegation reconciliation failed; durable child remains recoverable");
                        }
                        if let Err(error)=self.schedules.tick(now()).await {
                            tracing::error!(%error,"schedule dispatch failed; durable occurrence remains recoverable");
                        }
                    }
                }
            }
        };
        let lineages = async {
            if let Some(sweep) = self.device_lineages {
                let owner = uuid::Uuid::now_v7();
                loop {
                    let delay = match sweep.sweep_once(owner, 64).await {
                        Ok(report) if !report.wrapped => Duration::from_secs(1),
                        Ok(_) => Duration::from_secs(300),
                        Err(error) => {
                            tracing::warn!(?error, "Device membership sweep deferred");
                            Duration::from_secs(30)
                        }
                    };
                    tokio::time::sleep(delay).await;
                }
            }
        };
        let dream_repair = async {
            let result = crate::dream_output_repair::run(self.evolution, generation.clone()).await;
            generation.cancel();
            result
        };
        let learning_loop = async {
            if let Some(worker) = self.learning {
                let result = worker.run(now, generation.clone()).await;
                generation.cancel();
                result
            } else {
                generation.cancelled().await;
                Ok(())
            }
        };
        let rendition_backfill = async {
            if let Some((renditions, worker)) = self.image_rendition_backfill {
                worker.run_until(renditions, generation.cancelled()).await;
            }
        };
        let liveness_due_cleanup = async {
            let limit = std::num::NonZeroU16::new(64).expect("non-zero cleanup page");
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            loop {
                tokio::select! {
                    _ = generation.cancelled() => return,
                    _ = interval.tick() => {
                        match musteragent_loop::close_due_after_terminal(
                            self.liveness.as_ref(),
                            self.liveness_clock.as_ref(),
                            limit,
                        )
                        .await
                        {
                            Ok(pass) => {
                                for (record, error) in &pass.left {
                                    tracing::warn!(
                                        run_id = %record.binding().run_id,
                                        error_code = ?error.code,
                                        "a Stopping record of a terminal Run is left for a later pass"
                                    );
                                }
                            }
                            Err(musteragent_loop::DueCleanupError::Clock(error)) => {
                                tracing::warn!(?error, "the liveness due pass has no Home clock sample");
                            }
                            Err(musteragent_loop::DueCleanupError::Due(error)) => {
                                tracing::warn!(
                                    error_code = ?error.code,
                                    "the liveness due pass could not read Stopping records of terminal Runs"
                                );
                            }
                        }
                    }
                }
            }
        };
        let (scheduled, executed, listened, occurred, repaired, learned, (), (), ()) = tokio::join!(
            scheduler,
            runner,
            listener,
            occurrences,
            dream_repair,
            learning_loop,
            async {
                tokio::select! { _ = generation.cancelled() => {}, _ = lineages => {} }
            },
            rendition_backfill,
            liveness_due_cleanup,
        );
        self.cleanup_tasks.join().await;
        scheduled?;
        executed?;
        listened?;
        occurred?;
        repaired?;
        learned?;
        Ok(())
    }
}
