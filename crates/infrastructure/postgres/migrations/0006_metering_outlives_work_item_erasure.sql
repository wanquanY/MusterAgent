-- A work-item erasure keeps the metering facts of its Runs.
--
-- A metering message carries no private content (ids, route, model keys,
-- pricing, token counts), so work-item erasure preserves it and the guard
-- permits it to be written and delivered even after erasure completes.

CREATE OR REPLACE FUNCTION privacy_erasure.guard_work_item_private_payload() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE tenant UUID; conversation UUID; expected_job UUID; allowed TEXT[];
BEGIN
    -- A metering message is a content-free usage record (ids, route, model
    -- keys, token counts): a work-item erasure never erases it, and it may
    -- be written and delivered after one. A message erased before this rule
    -- stays immutable.
    -- (Nested: PL/pgSQL evaluates every operand, and only an outbox row has
    -- a topic, only an UPDATE an OLD row.)
    IF TG_TABLE_NAME = 'outbox' THEN
        IF NEW.topic = 'musteragent.model-usage.v1' AND NEW.erasure_job_id IS NULL THEN
            IF TG_OP = 'INSERT' THEN
                RETURN NEW;
            END IF;
            IF OLD.erasure_job_id IS NULL THEN
                RETURN NEW;
            END IF;
        END IF;
    END IF;
    IF TG_TABLE_NAME IN ('domain_events','output_frames') THEN
        SELECT r.tenant_id,r.conversation_id INTO STRICT tenant,conversation
        FROM event_store.ledger_records r WHERE r.record_id=NEW.record_id;
    ELSE
        tenant:=NEW.tenant_id; conversation:=NEW.conversation_id;
    END IF;
    expected_job:=privacy_erasure.work_item_execution_job(tenant,conversation);
    IF NEW.erasure_job_id IS NOT NULL AND TG_OP='INSERT' THEN
        RAISE EXCEPTION 'erasure cannot fabricate private payload rows' USING ERRCODE='23514';
    END IF;
    IF TG_TABLE_SCHEMA='capability' AND NEW.erasure_job_id IS NOT NULL THEN
        IF NOT EXISTS(SELECT 1 FROM runtime.runs r JOIN privacy_erasure.work_item_lineage l
            ON r.run_id=ANY(l.execution_run_ids) AND l.erasure_job_id=expected_job
            WHERE r.tenant_id=tenant AND r.conversation_id=conversation AND r.run_id=NEW.run_id) THEN
            RAISE EXCEPTION 'snapshot must belong to the exact covered Run' USING ERRCODE='23514';
        END IF;
    END IF;
    IF NEW.erasure_job_id IS NOT NULL AND NEW.erasure_job_id IS DISTINCT FROM expected_job THEN
        RAISE EXCEPTION 'private payload erasure requires its original Task coverage' USING ERRCODE='23514';
    END IF;
    IF expected_job IS NOT NULL AND NEW.erasure_job_id IS NULL THEN
        RAISE EXCEPTION 'erased private payload cannot be recreated' USING ERRCODE='23514';
    END IF;
    IF TG_OP='UPDATE' AND OLD.erasure_job_id IS NULL AND NEW.erasure_job_id IS NOT NULL THEN
        allowed:=CASE TG_TABLE_NAME
            WHEN 'runtime_snapshots' THEN ARRAY['encoded_snapshot','execution_grant_proof_schema',
                'execution_grant_proof','execution_grant_proof_hash','execution_grant_claims_hash','erasure_job_id']
            WHEN 'domain_events' THEN ARRAY['encoded_event','erasure_job_id']
            WHEN 'output_frames' THEN ARRAY['encoded_frame','erasure_job_id']
            WHEN 'snapshots' THEN ARRAY['encoded_snapshot','erasure_job_id']
            WHEN 'outbox' THEN ARRAY['payload','erasure_job_id','lease_owner','lease_expires_at_ms','lease_generation']
            ELSE ARRAY[]::TEXT[] END;
        IF (to_jsonb(NEW)-allowed) IS DISTINCT FROM (to_jsonb(OLD)-allowed) THEN
            RAISE EXCEPTION 'erasure must preserve private payload identities and hashes' USING ERRCODE='23514';
        END IF;
        IF TG_TABLE_NAME='outbox' THEN
            IF NEW.lease_generation<>OLD.lease_generation+1 THEN
                RAISE EXCEPTION 'erasure must fence the original outbox lease generation' USING ERRCODE='23514';
            END IF;
        END IF;
    END IF;
    IF TG_OP='UPDATE' AND OLD.erasure_job_id IS NOT NULL AND NEW IS DISTINCT FROM OLD THEN
        RAISE EXCEPTION 'erased private payload is immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
