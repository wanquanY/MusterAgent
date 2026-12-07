-- no-transaction
-- Record the exact serialized wire body bytes rejected by a Model Provider
-- (HTTP 413 request_too_large or explicit context-window overflow) alongside
-- the existing canonical request_byte_length, plus the effective wire-encoded
-- body limit enforced by runtime.context_plans.
--
-- Expand-only: existing rows and older Workers leave these columns NULL; new
-- Workers write them on failure/plan insert and fall back to canonical
-- request_byte_length when reading a failure written by an older Worker during
-- a rolling release.
--
-- Non-blocking and idempotent: metadata-only ADD COLUMN / NOT VALID constraints
-- commit immediately to release ACCESS EXCLUSIVE, and VALIDATE runs in its own
-- transaction under SHARE UPDATE EXCLUSIVE.

DO $migration$
BEGIN
    ALTER TABLE runtime.model_invocations
        ADD COLUMN IF NOT EXISTS rejected_encoded_body_bytes BIGINT;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'runtime.model_invocations'::regclass
          AND conname = 'model_invocation_rejected_encoded_body_bytes_positive'
    ) THEN
        ALTER TABLE runtime.model_invocations
            ADD CONSTRAINT model_invocation_rejected_encoded_body_bytes_positive
            CHECK (rejected_encoded_body_bytes IS NULL OR rejected_encoded_body_bytes > 0)
            NOT VALID;
    END IF;
    COMMENT ON COLUMN runtime.model_invocations.rejected_encoded_body_bytes IS
        'Exact wire-encoded HTTP request body length rejected by the Model Provider on body-too-large or context-capacity failure. NULL for completed invocations or older Workers.';
    COMMIT;

    ALTER TABLE runtime.model_invocations
        VALIDATE CONSTRAINT model_invocation_rejected_encoded_body_bytes_positive;
    COMMIT;

    ALTER TABLE runtime.context_plans
        ADD COLUMN IF NOT EXISTS effective_max_body_bytes BIGINT;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'runtime.context_plans'::regclass
          AND conname = 'context_plan_effective_max_body_bytes_positive'
    ) THEN
        ALTER TABLE runtime.context_plans
            ADD CONSTRAINT context_plan_effective_max_body_bytes_positive
            CHECK (effective_max_body_bytes IS NULL OR effective_max_body_bytes > 0)
            NOT VALID;
    END IF;
    COMMENT ON COLUMN runtime.context_plans.effective_max_body_bytes IS
        'Effective wire-encoded HTTP request body limit enforced when planning this iteration (min(route limit, floor(0.70 * prior 413 rejected_encoded_body_bytes))). NULL for plans written by older Workers.';
    COMMIT;

    ALTER TABLE runtime.context_plans
        VALIDATE CONSTRAINT context_plan_effective_max_body_bytes_positive;
    COMMIT;
END
$migration$;
