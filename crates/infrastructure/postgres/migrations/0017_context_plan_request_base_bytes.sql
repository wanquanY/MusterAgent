-- no-transaction
-- Record the exact wire-encoded HTTP request body length with all inline binary
-- media parts removed alongside effective_max_body_bytes on
-- runtime.context_plans, so vision_analyze native mount checks can budget
-- against (effective_max_body_bytes * 0.95 - request_base_bytes) without
-- reading or storing the request body.
--
-- Expand-only: existing rows and older Workers leave this column NULL; new
-- Workers write it on plan insert and fall back cleanly when reading a plan
-- written by an older Worker during a rolling release.
--
-- Non-blocking and idempotent: metadata-only ADD COLUMN / NOT VALID constraint
-- commits immediately to release ACCESS EXCLUSIVE, and VALIDATE runs in its own
-- transaction under SHARE UPDATE EXCLUSIVE.

DO $migration$
BEGIN
    ALTER TABLE runtime.context_plans
        ADD COLUMN IF NOT EXISTS request_base_bytes BIGINT;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'runtime.context_plans'::regclass
          AND conname = 'context_plan_request_base_bytes_positive'
    ) THEN
        ALTER TABLE runtime.context_plans
            ADD CONSTRAINT context_plan_request_base_bytes_positive
            CHECK (request_base_bytes IS NULL OR request_base_bytes > 0)
            NOT VALID;
    END IF;
    COMMENT ON COLUMN runtime.context_plans.request_base_bytes IS
        'Exact wire-encoded HTTP request body length with all inline binary media parts removed, computed by MediaBudget for this plan. NULL for plans written by older Workers.';
    COMMIT;

    ALTER TABLE runtime.context_plans
        VALIDATE CONSTRAINT context_plan_request_base_bytes_positive;
    COMMIT;
END
$migration$;
