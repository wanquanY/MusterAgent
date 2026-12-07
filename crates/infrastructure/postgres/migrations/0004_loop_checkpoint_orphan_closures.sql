-- NO-WAIT: bound consecutive crash loops per Run when takeover closes an
-- orphaned model call and continues on the same Attempt.
--
-- Counted atomically in the commit that closes each crashed orphaned model call
-- (reset to 0 when a model invocation completes). On the 3rd consecutive orphan
-- closure the Run ends with `ErrorCode::InternalInvariantViolated`.

ALTER TABLE runtime.loop_checkpoints
    ADD COLUMN orphan_closures INTEGER NOT NULL DEFAULT 0
        CHECK (orphan_closures >= 0);
