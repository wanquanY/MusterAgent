//! Optional background driver for terminal-Run signal extraction, automatic
//! Dream job scheduling, and Dream induction with per-stage retry/backoff.

use std::sync::Arc;
use std::time::{Duration, Instant};

use musteragent_identity::{PrincipalId, UtcTimestamp, VersionedKey};
use musteragent_postgres::PostgresMemoryEvolutionStore;
use musteragent_runtime_content::ContentStore;
use musteragent_runtime_memory::{
    AUTOMATIC_DREAM_MAX_SIGNALS_PER_JOB, AutomaticDreamScheduleSettings,
    AutomaticDreamScheduleWorkResult, DreamLearningWorkResult, EvidenceManifestDreamInducer,
    EvolutionLearningService, LearningWorkerRetryState, ResolvedAutomaticDreamPolicy,
    RuleBasedLearningSignalExtractor, StaticAutomaticDreamPolicyResolver,
    TerminalLearningWorkResult, bounded_dream_policy_recheck_delay,
};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::composition::BuildError;

fn default_poll_interval_ms() -> u64 {
    1_000
}
fn default_terminal_lease_ms() -> u64 {
    30_000
}
fn default_terminal_retry_delay_ms() -> u64 {
    5_000
}
fn default_model_timeout_ms() -> u64 {
    300_000
}
fn default_dream_lease_ms() -> u64 {
    360_000
}
const fn default_max_signals_per_job() -> u16 {
    AUTOMATIC_DREAM_MAX_SIGNALS_PER_JOB
}
fn default_extractor_version_ref() -> String {
    "musteragent.learning.rule-extractor@1".to_owned()
}
fn default_policy_version_ref() -> String {
    "musteragent.dream.policy@2".to_owned()
}

/// Optional `[learning]` section in `CloudWorkerSettings`. When omitted from the
/// worker TOML file, the evolution learning loops are disabled.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LearningSettings {
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    #[serde(default = "default_terminal_lease_ms")]
    pub terminal_lease_ms: u64,
    #[serde(default = "default_terminal_retry_delay_ms")]
    pub terminal_retry_delay_ms: u64,
    #[serde(default = "default_model_timeout_ms")]
    pub model_timeout_ms: u64,
    #[serde(default = "default_dream_lease_ms")]
    pub dream_lease_ms: u64,
    #[serde(default = "default_max_signals_per_job")]
    pub max_signals_per_job: u16,
    #[serde(default)]
    pub proposer_principal_id: Option<String>,
    #[serde(default = "default_extractor_version_ref")]
    pub extractor_version_ref: String,
    #[serde(default = "default_policy_version_ref")]
    pub policy_version_ref: String,
}

impl Default for LearningSettings {
    fn default() -> Self {
        Self {
            poll_interval_ms: default_poll_interval_ms(),
            terminal_lease_ms: default_terminal_lease_ms(),
            terminal_retry_delay_ms: default_terminal_retry_delay_ms(),
            model_timeout_ms: default_model_timeout_ms(),
            dream_lease_ms: default_dream_lease_ms(),
            max_signals_per_job: default_max_signals_per_job(),
            proposer_principal_id: None,
            extractor_version_ref: default_extractor_version_ref(),
            policy_version_ref: default_policy_version_ref(),
        }
    }
}

impl LearningSettings {
    pub fn validate(&self) -> Result<(), BuildError> {
        if !(100..=300_000).contains(&self.poll_interval_ms) {
            return Err("learning.poll_interval_ms must be within 100..=300000".into());
        }
        if !(1_000..=3_600_000).contains(&self.terminal_lease_ms) {
            return Err("learning.terminal_lease_ms must be within 1000..=3600000".into());
        }
        if !(1_000..=3_600_000).contains(&self.terminal_retry_delay_ms) {
            return Err("learning.terminal_retry_delay_ms must be within 1000..=3600000".into());
        }
        if !(1_000..=3_600_000).contains(&self.model_timeout_ms) {
            return Err("learning.model_timeout_ms must be within 1000..=3600000".into());
        }
        if self.dream_lease_ms < self.model_timeout_ms || self.dream_lease_ms > 7_200_000 {
            return Err(
                "learning.dream_lease_ms must be >= learning.model_timeout_ms and <= 7200000"
                    .into(),
            );
        }
        AutomaticDreamScheduleSettings {
            max_signals_per_job: self.max_signals_per_job,
        }
        .validate()
        .map_err(|_| "learning.max_signals_per_job must be within 1..=24")?;
        let _ = self.proposer_principal()?;
        let _ = VersionedKey::new(&self.extractor_version_ref)
            .map_err(|_| "learning.extractor_version_ref must be a valid VersionedKey")?;
        let _ = VersionedKey::new(&self.policy_version_ref)
            .map_err(|_| "learning.policy_version_ref must be a valid VersionedKey")?;
        Ok(())
    }

    pub fn proposer_principal(&self) -> Result<PrincipalId, BuildError> {
        match &self.proposer_principal_id {
            Some(raw) => raw
                .parse::<PrincipalId>()
                .map_err(|_| "learning.proposer_principal_id must be a non-nil UUID".into()),
            None => PrincipalId::from_uuid(Uuid::new_v5(
                &Uuid::NAMESPACE_OID,
                b"musteragent.cloud-worker.dream-inducer@1",
            ))
            .map_err(|_| "failed to derive default dream proposer principal".into()),
        }
    }
}

/// Outcome of one bounded pass across the three evolution learning stages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LearningTickSummary {
    pub terminal: Option<TerminalLearningWorkResult>,
    pub schedule: Option<AutomaticDreamScheduleWorkResult>,
    pub dream: Option<DreamLearningWorkResult>,
}

impl LearningTickSummary {
    #[must_use]
    pub fn did_work(&self) -> bool {
        let terminal_worked = matches!(
            self.terminal,
            Some(
                TerminalLearningWorkResult::Completed { .. }
                    | TerminalLearningWorkResult::RetryScheduled { .. }
                    | TerminalLearningWorkResult::Failed { .. }
            )
        );
        let schedule_worked = matches!(
            self.schedule,
            Some(AutomaticDreamScheduleWorkResult::Scheduled(_))
        );
        let dream_worked = matches!(
            self.dream,
            Some(
                DreamLearningWorkResult::Completed(_)
                    | DreamLearningWorkResult::Suspended { .. }
                    | DreamLearningWorkResult::RetryScheduled { .. }
                    | DreamLearningWorkResult::Failed { .. }
            )
        );
        terminal_worked || schedule_worked || dream_worked
    }
}

/// Drives `EvolutionLearningService` (terminal-Run extraction, Dream scheduling,
/// and Dream execution) with independent `LearningWorkerRetryState` backoff per stage.
pub struct LearningWorker {
    service: EvolutionLearningService<PostgresMemoryEvolutionStore, PostgresMemoryEvolutionStore>,
    policy_resolver: StaticAutomaticDreamPolicyResolver,
    inducer: EvidenceManifestDreamInducer,
    schedule_settings: AutomaticDreamScheduleSettings,
    worker_id: String,
    poll_interval: Duration,
    terminal_lease_ms: i64,
    terminal_retry_delay_ms: i64,
    dream_lease: Duration,
    terminal_retry: LearningWorkerRetryState,
    schedule_retry: LearningWorkerRetryState,
    schedule_deferred_until: Option<Instant>,
    dream_retry: LearningWorkerRetryState,
}

impl LearningWorker {
    pub fn new(
        store: Arc<PostgresMemoryEvolutionStore>,
        content: Arc<dyn ContentStore>,
        worker_id: String,
        settings: LearningSettings,
    ) -> Result<Self, BuildError> {
        settings.validate()?;
        if worker_id.is_empty() {
            return Err("learning worker_id must not be empty".into());
        }
        let extractor = RuleBasedLearningSignalExtractor::new(
            VersionedKey::new(&settings.extractor_version_ref)?,
            VersionedKey::new(&settings.policy_version_ref)?,
        );
        let mut dream_policy = ResolvedAutomaticDreamPolicy::evidence_manifest_default()?;
        dream_policy.policy_version_ref = VersionedKey::new(&settings.policy_version_ref)?;
        dream_policy.model_timeout_ms = settings.model_timeout_ms;
        dream_policy.validate()?;

        let service = EvolutionLearningService::new(store.clone(), store, content, extractor);
        let terminal_retry =
            LearningWorkerRetryState::new(format!("{worker_id}:learning-terminal").as_bytes());
        let schedule_retry =
            LearningWorkerRetryState::new(format!("{worker_id}:learning-schedule").as_bytes());
        let dream_retry =
            LearningWorkerRetryState::new(format!("{worker_id}:learning-dream").as_bytes());

        Ok(Self {
            service,
            policy_resolver: StaticAutomaticDreamPolicyResolver::new(dream_policy),
            inducer: EvidenceManifestDreamInducer::new(settings.proposer_principal()?),
            schedule_settings: AutomaticDreamScheduleSettings {
                max_signals_per_job: settings.max_signals_per_job,
            },
            worker_id,
            poll_interval: Duration::from_millis(settings.poll_interval_ms),
            terminal_lease_ms: i64::try_from(settings.terminal_lease_ms)?,
            terminal_retry_delay_ms: i64::try_from(settings.terminal_retry_delay_ms)?,
            dream_lease: Duration::from_millis(settings.dream_lease_ms),
            terminal_retry,
            schedule_retry,
            schedule_deferred_until: None,
            dream_retry,
        })
    }

    /// Executes one bounded iteration across terminal-Run signal extraction,
    /// automatic Dream scheduling, and Dream induction at a fixed wall-clock instant.
    pub async fn tick(&mut self, now: UtcTimestamp, instant: Instant) -> LearningTickSummary {
        self.tick_with_clock(&|| now, instant).await
    }

    /// Executes one bounded iteration using `clock` for fresh timestamps across
    /// Dream induction and lease boundaries.
    pub async fn tick_with_clock(
        &mut self,
        clock: &(impl Fn() -> UtcTimestamp + Sync),
        instant: Instant,
    ) -> LearningTickSummary {
        let terminal = if self.terminal_retry.is_ready(instant) {
            let now = clock();
            let lease_expires_at = now
                .checked_add_millis(self.terminal_lease_ms)
                .unwrap_or(now);
            let retry_at = now
                .checked_add_millis(self.terminal_retry_delay_ms)
                .unwrap_or(now);
            match self
                .service
                .process_next_terminal_run(self.worker_id.clone(), now, lease_expires_at, retry_at)
                .await
            {
                Ok(result) => {
                    if let Some(recovery) = self.terminal_retry.recovery() {
                        tracing::info!(
                            stage = "terminal_extraction",
                            previous_failures = recovery.consecutive_failures,
                            "evolution learning terminal extraction recovered"
                        );
                    }
                    self.terminal_retry.record_success();
                    Some(result)
                }
                Err(error) => {
                    let directive = self
                        .terminal_retry
                        .record_failure(error.worker_failure_class(), instant);
                    if directive.should_report {
                        tracing::warn!(
                            stage = "terminal_extraction",
                            failure_class = ?directive.class,
                            consecutive_failures = directive.consecutive_failures,
                            backoff_ms = directive.delay.as_millis(),
                            "evolution learning terminal extraction backed off"
                        );
                    }
                    None
                }
            }
        } else {
            None
        };

        let schedule_ready = self.schedule_retry.is_ready(instant)
            && self
                .schedule_deferred_until
                .is_none_or(|deadline| instant >= deadline);
        let schedule = if schedule_ready {
            self.schedule_deferred_until = None;
            let now = clock();
            match self
                .service
                .schedule_next_pending_dream(self.schedule_settings, &self.policy_resolver, now)
                .await
            {
                Ok(result) => {
                    if let Some(recovery) = self.schedule_retry.recovery() {
                        tracing::info!(
                            stage = "dream_schedule",
                            previous_failures = recovery.consecutive_failures,
                            "evolution Dream scheduler recovered"
                        );
                    }
                    self.schedule_retry.record_success();
                    if let AutomaticDreamScheduleWorkResult::Deferred { not_before, .. } = &result {
                        let delay = bounded_dream_policy_recheck_delay(now, *not_before);
                        self.schedule_deferred_until = instant.checked_add(delay);
                    }
                    Some(result)
                }
                Err(error) => {
                    let directive = self
                        .schedule_retry
                        .record_failure(error.worker_failure_class(), instant);
                    if directive.should_report {
                        tracing::warn!(
                            stage = "dream_schedule",
                            failure_class = ?directive.class,
                            consecutive_failures = directive.consecutive_failures,
                            backoff_ms = directive.delay.as_millis(),
                            "evolution Dream scheduler backed off"
                        );
                    }
                    None
                }
            }
        } else {
            None
        };

        let dream = if self.dream_retry.is_ready(instant) {
            match self
                .service
                .process_next_dream_job(
                    self.worker_id.clone(),
                    clock,
                    self.dream_lease,
                    &self.inducer,
                )
                .await
            {
                Ok(result) => {
                    if let Some(recovery) = self.dream_retry.recovery() {
                        tracing::info!(
                            stage = "dream_execution",
                            previous_failures = recovery.consecutive_failures,
                            "evolution Dream execution recovered"
                        );
                    }
                    self.dream_retry.record_success();
                    Some(result)
                }
                Err(error) => {
                    let directive = self
                        .dream_retry
                        .record_failure(error.worker_failure_class(), instant);
                    if directive.should_report {
                        tracing::warn!(
                            stage = "dream_execution",
                            failure_class = ?directive.class,
                            consecutive_failures = directive.consecutive_failures,
                            backoff_ms = directive.delay.as_millis(),
                            "evolution Dream execution backed off"
                        );
                    }
                    None
                }
            }
        } else {
            None
        };

        LearningTickSummary {
            terminal,
            schedule,
            dream,
        }
    }

    pub(crate) async fn run(
        mut self,
        clock: impl Fn() -> UtcTimestamp + Sync,
        cancellation: CancellationToken,
    ) -> Result<(), BuildError> {
        loop {
            if cancellation.is_cancelled() {
                return Ok(());
            }
            let summary = self.tick_with_clock(&clock, Instant::now()).await;
            if summary.did_work() {
                tokio::task::yield_now().await;
                continue;
            }
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return Ok(()),
                () = tokio::time::sleep(self.poll_interval) => {}
            }
        }
    }
}
