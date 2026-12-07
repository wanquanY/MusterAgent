-- The resource a supervised operation's local work holds: the workspace (or a
-- device's private state) its process or sandbox runs in, fixed at admission
-- from the Run's execution scope.
--
-- held_resource is the resource's key (HeldResource::key), NULL for an
-- operation that holds none (model calls, Tools without long local work, a
-- tenant-wide Run, and every record admitted before this migration).
-- holds_stopping is TRUE exactly while a record that holds a resource is
-- Stopping: a Tool start that would occupy the same resource refuses while
-- one exists. Records written before this migration hold no resource, so
-- FALSE is exact for every existing row.

ALTER TABLE runtime.execution_liveness
    ADD COLUMN held_resource BYTEA
        CHECK (held_resource IS NULL OR octet_length(held_resource) = 32),
    ADD COLUMN holds_stopping BOOLEAN NOT NULL DEFAULT FALSE,
    ADD CONSTRAINT execution_liveness_stopping_holds_resource
        CHECK (NOT holds_stopping OR (held_resource IS NOT NULL AND NOT closed));

CREATE INDEX execution_liveness_stopping_resource
    ON runtime.execution_liveness (tenant_id, held_resource)
    WHERE holds_stopping;

-- The resource is fixed at admission, like the record's other identity columns.
CREATE FUNCTION runtime.reject_liveness_held_resource_change() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'A liveness record keeps the resource it was admitted with';
END $$;

CREATE TRIGGER execution_liveness_held_resource_fixed
    BEFORE UPDATE OF held_resource ON runtime.execution_liveness
    FOR EACH ROW WHEN (NEW.held_resource IS DISTINCT FROM OLD.held_resource)
    EXECUTE FUNCTION runtime.reject_liveness_held_resource_change();
