//! Repair of Dream Jobs that failed contract validation after their
//! Maintenance Run had already produced an accepted submission.
//!
//! Such a Job can be reclaimed once to finish validation and publication
//! without another Provider request. The repair records its outcome so it
//! converges: a Job whose output exists becomes recoverable (the claim picks
//! it up), a Job whose Run settled without one becomes final, and only a Job
//! whose Run is still open is checked again. It runs at Worker start and on a
//! slow timer, never on the Dream claim path.
use musteragent_identity::DreamJobId;
use musteragent_runtime_memory::dream_maintenance_run_id;
use uuid::Uuid;

use super::PostgresLearningError;
use crate::PostgresMemoryEvolutionStore;

/// Failed contract validation before the repair existed.
pub(super) const UNCHECKED: &str = "musteragent.legacy.dream.contract-invalid@1";
/// The Maintenance Run completed with an accepted submission.
pub(super) const RECOVERABLE: &str = "musteragent.dream.completed-output-recoverable@1";
/// The Maintenance Run settled without an accepted submission, or never ran.
pub(super) const FINAL: &str = "musteragent.dream.contract-invalid-final@1";
const DREAM_SUBMISSION_WIRE_NAME: &str = "submit_experience_candidates";
const REPAIR_BATCH: i64 = 256;

/// What one repair pass recorded.
#[derive(Debug, Copy, Clone, Default, Eq, PartialEq)]
pub struct CompletedOutputRepair {
    pub recoverable: u64,
    pub finalized: u64,
}

impl PostgresMemoryEvolutionStore {
    /// Classifies every unchecked failed Dream Job with one set-based check
    /// per batch.
    pub async fn repair_completed_dream_outputs(
        &self,
    ) -> Result<CompletedOutputRepair, PostgresLearningError> {
        let mut repaired = CompletedOutputRepair::default();
        let mut after = Uuid::nil();
        loop {
            let mut tx = self
                .database
                .write_unit_of_work(musteragent_telemetry::DbCommitKind::Learning)
                .await?;
            let jobs: Vec<Uuid> = sqlx::query_scalar(
                "SELECT dream_job_id FROM evolution.dream_jobs
                 WHERE status = 4
                   AND last_error_code = 'musteragent.legacy.dream.contract-invalid@1'
                   AND dream_job_id > $1
                 ORDER BY dream_job_id
                 FOR UPDATE SKIP LOCKED
                 LIMIT $2",
            )
            .bind(after)
            .bind(REPAIR_BATCH)
            .fetch_all(&mut *tx)
            .await?;
            let Some(last) = jobs.last().copied() else {
                tx.rollback().await?;
                return Ok(repaired);
            };
            let runs = jobs
                .iter()
                .map(|job| {
                    let job =
                        DreamJobId::from_uuid(*job).map_err(|_| PostgresLearningError::Corrupt)?;
                    dream_maintenance_run_id(job)
                        .map(|run| run.into_uuid())
                        .map_err(|_| PostgresLearningError::Corrupt)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let outcomes: Vec<bool> = sqlx::query_scalar(
                "WITH checked AS (
                     SELECT checked.dream_job_id,
                            EXISTS (
                                SELECT 1
                                FROM runtime.runs AS run
                                JOIN runtime.pending_tool_calls AS pending
                                  ON pending.run_id = run.run_id
                                WHERE run.run_id = checked.run_id
                                  AND run.activity_kind = 5 AND run.status = 5
                                  AND pending.completed_at_ms IS NOT NULL
                                  AND pending.wire_name = $3
                                  AND pending.result_content_id IS NOT NULL
                            ) AS has_output,
                            NOT EXISTS (
                                SELECT 1 FROM runtime.runs AS run
                                WHERE run.run_id = checked.run_id
                                  AND run.status IN (1, 2, 3, 4)
                            ) AS settled
                     FROM unnest($1::uuid[], $2::uuid[]) AS checked(dream_job_id, run_id)
                 )
                 UPDATE evolution.dream_jobs AS job
                 SET last_error_code = CASE WHEN checked.has_output THEN $4 ELSE $5 END
                 FROM checked
                 WHERE job.dream_job_id = checked.dream_job_id
                   AND job.status = 4
                   AND job.last_error_code = $6
                   AND (checked.has_output OR checked.settled)
                 RETURNING checked.has_output",
            )
            .bind(&jobs)
            .bind(&runs)
            .bind(DREAM_SUBMISSION_WIRE_NAME)
            .bind(RECOVERABLE)
            .bind(FINAL)
            .bind(UNCHECKED)
            .fetch_all(&mut *tx)
            .await?;
            tx.commit().await?;
            for has_output in outcomes {
                if has_output {
                    repaired.recoverable += 1;
                } else {
                    repaired.finalized += 1;
                }
            }
            if i64::try_from(jobs.len()).unwrap_or(i64::MAX) < REPAIR_BATCH {
                return Ok(repaired);
            }
            after = last;
        }
    }
}
