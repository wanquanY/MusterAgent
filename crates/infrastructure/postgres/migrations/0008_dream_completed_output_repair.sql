-- Converging repair of failed Dream Jobs with a completed output. Expand-only.
--
-- A Job that failed contract validation
-- ('musteragent.legacy.dream.contract-invalid@1') used to be re-locked and
-- re-checked on every Dream claim poll, forever. A set-based repair at Worker
-- start and on a slow timer now records the outcome once:
--   'musteragent.dream.completed-output-recoverable@1'  output exists; the
--                                                       claim reclaims the Job once
--   'musteragent.dream.contract-invalid-final@1'        settled without output
-- Both indexes are empty once the repair converged, so neither the claim poll
-- nor the repair scans the table.

CREATE INDEX dream_jobs_unchecked_contract_failure_idx
    ON evolution.dream_jobs (dream_job_id)
    WHERE status = 4 AND last_error_code = 'musteragent.legacy.dream.contract-invalid@1';

CREATE INDEX dream_jobs_recoverable_output_idx
    ON evolution.dream_jobs (available_at_ms, dream_job_id)
    WHERE status = 4 AND last_error_code = 'musteragent.dream.completed-output-recoverable@1';
