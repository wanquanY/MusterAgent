-- Planner request records: the planner no longer stores its canonical model
-- request. Nothing reads historical request bytes: a dispatched request is
-- never re-sent, recovery closes the in-flight call and re-plans, and the only
-- readers re-read the request they had just written. A ContextPlan row records
-- what begin_model compares:
--   request_content_hash / request_content_bytes  digest and length of the
--                                                  exact canonical bytes
--   request_codec                                  N of ...-request.vN
--   request_logical_sha256                         fingerprint without the
--                                                  physical Attempt; a
--                                                  takeover must reproduce it
-- The snapshot keeps a deterministic, non-resolvable model_request_ref
-- (UUIDv5 of invocation and hash); no artifact.content_refs row backs it, so
-- request_content_id is NULL for planner plans and the model invocations
-- begun from them. Maintenance and capability invocations keep their
-- resolvable, FK-retained request content.
--
-- Expand-only: nothing is renamed or dropped. Historical planner request
-- copies are released here (their ids nulled, their contents made GC
-- candidates). Plans written before this migration carry no fingerprint; one
-- taken over before its model call began fails closed at begin.

ALTER TABLE runtime.context_plans
    ALTER COLUMN request_content_id DROP NOT NULL,
    ADD COLUMN request_codec SMALLINT,
    ADD COLUMN request_logical_sha256 BYTEA,
    ADD CONSTRAINT context_plan_request_record_shape CHECK (
        (request_codec IS NULL) = (request_logical_sha256 IS NULL)
        AND (request_codec IS NULL OR request_codec BETWEEN 2 AND 9)
        AND (request_logical_sha256 IS NULL OR octet_length(request_logical_sha256) = 32)
        AND (request_codec IS NULL OR request_content_id IS NULL)
    );

COMMENT ON COLUMN runtime.context_plans.request_content_id IS
    'Historical only: planner request bytes are not stored. NULL for every plan written or released since 0013.';
COMMENT ON COLUMN runtime.context_plans.request_content_hash IS
    'SHA-256 of the exact canonical model request bytes; begin_model compares it within the same Attempt.';
COMMENT ON COLUMN runtime.context_plans.request_content_bytes IS
    'Byte length of the exact canonical model request.';
COMMENT ON COLUMN runtime.context_plans.request_codec IS
    'Canonical model request schema version N (musteragent.canonical-model-request.vN). NULL before 0013.';
COMMENT ON COLUMN runtime.context_plans.request_logical_sha256 IS
    'Fingerprint of the request without its physical Attempt; a takeover re-plan must reproduce it. NULL before 0013.';

ALTER TABLE runtime.model_invocations
    ALTER COLUMN request_content_id DROP NOT NULL,
    ADD COLUMN request_byte_length BIGINT
        CONSTRAINT model_invocation_request_byte_length_nonnegative
        CHECK (request_byte_length IS NULL OR request_byte_length >= 0);

COMMENT ON COLUMN runtime.model_invocations.request_content_id IS
    'Resolvable request content of maintenance and capability invocations. NULL for planner invocations: their request is identified by request_hash and request_byte_length.';
COMMENT ON COLUMN runtime.model_invocations.request_byte_length IS
    'Byte length of the exact request this invocation began with. Written by the agent-loop begin and the model invocation store since 0013; backfilled for released planner invocations.';

CREATE OR REPLACE FUNCTION runtime.guard_context_plan_lineage() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE prior runtime.context_plans%ROWTYPE;
DECLARE legacy_count bigint;
DECLARE released runtime.context_plans%ROWTYPE;
BEGIN
  IF TG_OP='UPDATE' THEN
    -- The only permitted change to a forward plan: releasing a historical
    -- planner request copy (0013). Every other column stays as written.
    released := OLD;
    released.request_content_id := NULL;
    IF OLD.lineage_generation IS NOT NULL AND NEW IS DISTINCT FROM OLD
       AND NEW IS DISTINCT FROM released THEN
      RAISE EXCEPTION 'Forward Context plan is immutable' USING ERRCODE='23514';
    END IF;
    IF ROW(OLD.lineage_generation,OLD.predecessor_snapshot_id,OLD.predecessor_generation,
           OLD.predecessor_checksum,OLD.control_record_id,OLD.control_sequence,OLD.control_kind)
       IS DISTINCT FROM
       ROW(NEW.lineage_generation,NEW.predecessor_snapshot_id,NEW.predecessor_generation,
           NEW.predecessor_checksum,NEW.control_record_id,NEW.control_sequence,NEW.control_kind) THEN
      RAISE EXCEPTION 'Context plan lineage is immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
  END IF;
  -- Defense in depth for non-application inserts. Production uses the original
  -- Conversation commit lane before reaching this Owner transaction.
  PERFORM 1 FROM runtime.runs WHERE tenant_id=NEW.tenant_id AND run_id=NEW.run_id FOR UPDATE;
  IF NEW.lineage_generation IS NULL THEN
    IF EXISTS(SELECT 1 FROM runtime.context_plans WHERE tenant_id=NEW.tenant_id
       AND run_id=NEW.run_id AND iteration=NEW.iteration AND lineage_generation IS NOT NULL) THEN
      RAISE EXCEPTION 'Legacy plan cannot overwrite a forward lineage' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
  END IF;
  SELECT count(*) INTO legacy_count FROM runtime.context_plans
    WHERE tenant_id=NEW.tenant_id AND run_id=NEW.run_id AND iteration=NEW.iteration
      AND lineage_generation IS NULL;
  IF legacy_count>1 THEN
    RAISE EXCEPTION 'Ambiguous legacy Context plan slot' USING ERRCODE='23514';
  END IF;
  SELECT * INTO prior FROM runtime.context_plans
    WHERE tenant_id=NEW.tenant_id AND run_id=NEW.run_id AND iteration=NEW.iteration
    ORDER BY COALESCE(lineage_generation,1) DESC LIMIT 1;
  IF NOT FOUND THEN
    IF NEW.lineage_generation<>1 THEN
      RAISE EXCEPTION 'Context plan lineage has no initial generation' USING ERRCODE='23514';
    END IF;
  ELSE
    IF NEW.lineage_generation<>COALESCE(prior.lineage_generation,1)+1
       OR NEW.predecessor_snapshot_id IS DISTINCT FROM prior.snapshot_id
       OR NEW.predecessor_generation IS DISTINCT FROM COALESCE(prior.lineage_generation,1)
       OR NEW.predecessor_checksum IS DISTINCT FROM prior.checksum
       OR NEW.control_sequence IS NULL OR NEW.control_sequence<=prior.committed_sequence
       OR EXISTS(SELECT 1 FROM runtime.context_plans p JOIN runtime.model_invocations i
          ON i.tenant_id=p.tenant_id AND i.run_id=p.run_id AND i.invocation_id=p.invocation_id
          WHERE p.tenant_id=NEW.tenant_id AND p.run_id=NEW.run_id AND p.iteration=NEW.iteration) THEN
      RAISE EXCEPTION 'Context plan predecessor is not supersedable' USING ERRCODE='23514';
    END IF;
  END IF;
  IF NEW.control_record_id IS NOT NULL AND NOT EXISTS(
    SELECT 1 FROM event_store.ledger_records r JOIN event_store.domain_events e USING(record_id)
    WHERE r.record_id=NEW.control_record_id AND r.tenant_id=NEW.tenant_id
      AND r.run_id=NEW.run_id AND r.conversation_id=NEW.conversation_id
      AND r.conversation_seq=NEW.control_sequence AND r.record_kind=1
      AND r.idempotency_key LIKE 'loop:control-consume:%') THEN
    RAISE EXCEPTION 'Context plan control proof has wrong source' USING ERRCODE='23514';
  END IF;
  RETURN NEW;
END $$;

WITH released AS (
    SELECT tenant_id, request_content_id AS content_id
      FROM runtime.context_plans
     WHERE request_content_id IS NOT NULL
    UNION
    SELECT invocation.tenant_id, invocation.request_content_id
      FROM runtime.model_invocations AS invocation
      JOIN runtime.context_plans AS plan
        ON plan.tenant_id = invocation.tenant_id
       AND plan.invocation_id = invocation.invocation_id
     WHERE invocation.request_content_id IS NOT NULL
), released_plans AS (
    UPDATE runtime.context_plans
       SET request_content_id = NULL
     WHERE request_content_id IS NOT NULL
), released_invocations AS (
    UPDATE runtime.model_invocations AS invocation
       SET request_content_id = NULL,
           request_byte_length = content.byte_length::bigint
      FROM runtime.context_plans AS plan, artifact.content_refs AS content
     WHERE plan.tenant_id = invocation.tenant_id
       AND plan.invocation_id = invocation.invocation_id
       AND content.tenant_id = invocation.tenant_id
       AND content.content_id = invocation.request_content_id
       AND content.content_hash = invocation.request_hash
       AND invocation.request_content_id IS NOT NULL
)
UPDATE artifact.content_refs AS content
   SET gc_eligible_at_ms = LEAST(
           COALESCE(content.gc_eligible_at_ms, released_at.now_ms),
           released_at.now_ms)
  FROM released,
       (SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint AS now_ms) AS released_at
 WHERE content.tenant_id = released.tenant_id
   AND content.content_id = released.content_id;

DO $verify$
BEGIN
    IF EXISTS(SELECT 1 FROM runtime.context_plans WHERE request_content_id IS NOT NULL)
       OR EXISTS(SELECT 1 FROM runtime.model_invocations AS invocation
                   JOIN runtime.context_plans AS plan
                     ON plan.tenant_id = invocation.tenant_id
                    AND plan.invocation_id = invocation.invocation_id
                  WHERE invocation.request_content_id IS NOT NULL
                     OR invocation.request_byte_length IS NULL) THEN
        RAISE EXCEPTION 'historical planner request content was not released';
    END IF;
END $verify$;
