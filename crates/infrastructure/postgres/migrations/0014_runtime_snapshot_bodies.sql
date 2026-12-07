-- no-transaction
-- Runtime Snapshot body and envelope.
--
-- A sealed Snapshot is stored as two parts. The body holds every top-level
-- field that does not depend on the Run and is addressed by its SHA-256 within
-- the tenant (capability.runtime_snapshot_bodies), so Runs of the same Agent
-- version and inputs share one row; the content the body names is retained by
-- the body (capability.runtime_snapshot_body_content_references), not per Run:
-- existing per-Snapshot references move there and the old table stays empty
-- until an approved contraction drops it.
-- The envelope, on the per-Run Snapshot row, holds the Run's own fields (the
-- model routes bound to the Run's credential grant refs). Merging the two
-- parts by field number rebuilds the canonical encoding, so content_hash keeps
-- its meaning (the digest of the whole canonical content) for every row.
--
-- Expand-only. Existing rows are copied in bounded batches, one short
-- transaction per batch: their body is the whole historical encoding (body
-- digest = content_hash) and their envelope is empty. encoded_snapshot stays
-- (new rows leave it NULL) until an approved contraction drops it.
-- The file is one DO statement so each batch can COMMIT; every step is
-- idempotent, and a rerun after an interruption resumes where it stopped.
DO $migration$
DECLARE
    last_id UUID := '00000000-0000-0000-0000-000000000000';
    next_id UUID;
BEGIN
    CREATE TABLE IF NOT EXISTS capability.runtime_snapshot_bodies (
        tenant_id UUID NOT NULL,
        body_sha256 BYTEA NOT NULL,
        encoded_snapshot_body BYTEA NOT NULL,
        created_at_ms BIGINT NOT NULL,
        PRIMARY KEY (tenant_id, body_sha256),
        CONSTRAINT runtime_snapshot_body_sha256 CHECK (octet_length(body_sha256) = 32),
        CONSTRAINT runtime_snapshot_body_nonempty CHECK (octet_length(encoded_snapshot_body) > 0)
    );
    CREATE TABLE IF NOT EXISTS capability.runtime_snapshot_body_content_references (
        tenant_id UUID NOT NULL,
        body_sha256 BYTEA NOT NULL,
        content_id UUID NOT NULL,
        PRIMARY KEY (tenant_id, body_sha256, content_id),
        FOREIGN KEY (tenant_id, body_sha256)
            REFERENCES capability.runtime_snapshot_bodies (tenant_id, body_sha256)
            ON DELETE CASCADE,
        FOREIGN KEY (tenant_id, content_id)
            REFERENCES artifact.content_refs (tenant_id, content_id)
    );
    CREATE INDEX IF NOT EXISTS runtime_snapshot_body_content_references_retention_idx
        ON capability.runtime_snapshot_body_content_references (tenant_id, content_id);
    ALTER TABLE capability.runtime_snapshots
        ADD COLUMN IF NOT EXISTS body_sha256 BYTEA,
        ADD COLUMN IF NOT EXISTS encoded_snapshot_envelope BYTEA;

    -- While rows move, the work-item erasure guard accepts exactly one more
    -- shape: a row not erased whose absent body reference is filled with its
    -- own content hash and an empty envelope, identity and hashes unchanged.
    -- Every other write to a guarded row is refused until the final guard
    -- below is installed (the Runtime writers are stopped meanwhile).
    CREATE OR REPLACE FUNCTION privacy_erasure.guard_work_item_private_payload() RETURNS trigger
    LANGUAGE plpgsql AS $guard$
    BEGIN
        IF TG_TABLE_NAME = 'runtime_snapshots' AND TG_OP = 'UPDATE'
           AND OLD.erasure_job_id IS NULL AND NEW.erasure_job_id IS NULL
           AND OLD.body_sha256 IS NULL AND NEW.body_sha256 = OLD.content_hash
           AND NEW.encoded_snapshot_envelope = '\x'::bytea
           AND (NEW.runtime_snapshot_id, NEW.tenant_id, NEW.conversation_id, NEW.run_id,
                NEW.schema_version, NEW.content_hash, NEW.created_at_ms,
                NEW.execution_grant_proof_hash, NEW.execution_grant_claims_hash)
               IS NOT DISTINCT FROM
               (OLD.runtime_snapshot_id, OLD.tenant_id, OLD.conversation_id, OLD.run_id,
                OLD.schema_version, OLD.content_hash, OLD.created_at_ms,
                OLD.execution_grant_proof_hash, OLD.execution_grant_claims_hash) THEN
            RETURN NEW;
        END IF;
        RAISE EXCEPTION 'private payload rows are immutable while Snapshot storage moves'
            USING ERRCODE = '23514';
    END $guard$;
    COMMIT;

    -- Keyset batches over the primary key; each batch is its own transaction.
    LOOP
        SELECT page.runtime_snapshot_id INTO next_id
        FROM (
            SELECT runtime_snapshot_id FROM capability.runtime_snapshots
            WHERE runtime_snapshot_id > last_id
            ORDER BY runtime_snapshot_id
            LIMIT 256
        ) AS page
        ORDER BY page.runtime_snapshot_id DESC
        LIMIT 1;
        EXIT WHEN next_id IS NULL;
        WITH batch AS (
            SELECT runtime_snapshot_id, tenant_id, content_hash, encoded_snapshot, created_at_ms
            FROM capability.runtime_snapshots
            WHERE runtime_snapshot_id > last_id AND runtime_snapshot_id <= next_id
              AND body_sha256 IS NULL AND erasure_job_id IS NULL
            FOR UPDATE
        ), stored AS (
            INSERT INTO capability.runtime_snapshot_bodies (
                tenant_id, body_sha256, encoded_snapshot_body, created_at_ms
            )
            SELECT tenant_id, content_hash, encoded_snapshot, created_at_ms FROM batch
            ON CONFLICT (tenant_id, body_sha256) DO NOTHING
        )
        UPDATE capability.runtime_snapshots AS snapshot
        SET body_sha256 = batch.content_hash, encoded_snapshot_envelope = '\x'::bytea
        FROM batch
        WHERE snapshot.runtime_snapshot_id = batch.runtime_snapshot_id;
        -- The content a Snapshot names is retained by its body.
        WITH moved AS (
            DELETE FROM capability.runtime_snapshot_content_references AS reference
            USING capability.runtime_snapshots AS snapshot
            WHERE reference.runtime_snapshot_id = snapshot.runtime_snapshot_id
              AND snapshot.runtime_snapshot_id > last_id
              AND snapshot.runtime_snapshot_id <= next_id
              AND snapshot.body_sha256 IS NOT NULL
            RETURNING reference.tenant_id, snapshot.body_sha256, reference.content_id
        )
        INSERT INTO capability.runtime_snapshot_body_content_references (
            tenant_id, body_sha256, content_id
        )
        SELECT tenant_id, body_sha256, content_id FROM moved
        ON CONFLICT DO NOTHING;
        last_id := next_id;
        COMMIT;
    END LOOP;

    IF EXISTS (SELECT 1 FROM capability.runtime_snapshot_content_references) THEN
        RAISE EXCEPTION 'Runtime Snapshot content references remain on Snapshots without a body';
    END IF;

    IF EXISTS (
        SELECT 1 FROM capability.runtime_snapshots
        WHERE erasure_job_id IS NULL AND body_sha256 IS NULL
    ) THEN
        RAISE EXCEPTION 'Runtime Snapshot rows remain without a body after the backfill';
    END IF;

    -- The old shape required encoded_snapshot on every live row; new rows
    -- carry their payload in the body and envelope instead.
    ALTER TABLE capability.runtime_snapshots
        DROP CONSTRAINT IF EXISTS runtime_snapshot_erasure_shape;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'capability.runtime_snapshots'::regclass
          AND conname = 'runtime_snapshot_parts_shape'
    ) THEN
        ALTER TABLE capability.runtime_snapshots
            ADD CONSTRAINT runtime_snapshot_parts_shape CHECK (
                (erasure_job_id IS NULL AND body_sha256 IS NOT NULL
                    AND octet_length(body_sha256) = 32
                    AND encoded_snapshot_envelope IS NOT NULL)
                OR (erasure_job_id IS NOT NULL AND body_sha256 IS NULL
                    AND encoded_snapshot_envelope IS NULL AND encoded_snapshot IS NULL
                    AND execution_grant_proof_schema IS NULL AND execution_grant_proof IS NULL
                    AND execution_grant_proof_hash IS NULL AND execution_grant_claims_hash IS NULL)
            ) NOT VALID;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'capability.runtime_snapshots'::regclass
          AND conname = 'runtime_snapshot_body_fk'
    ) THEN
        ALTER TABLE capability.runtime_snapshots
            ADD CONSTRAINT runtime_snapshot_body_fk FOREIGN KEY (tenant_id, body_sha256)
                REFERENCES capability.runtime_snapshot_bodies (tenant_id, body_sha256) NOT VALID;
    END IF;
    COMMIT;
    ALTER TABLE capability.runtime_snapshots VALIDATE CONSTRAINT runtime_snapshot_parts_shape;
    ALTER TABLE capability.runtime_snapshots VALIDATE CONSTRAINT runtime_snapshot_body_fk;
    -- Body references of a tenant: erasure deletes a body once no Snapshot
    -- names it, and the foreign key above checks deletes through this index.
    CREATE INDEX IF NOT EXISTS runtime_snapshots_body_idx
        ON capability.runtime_snapshots (tenant_id, body_sha256)
        WHERE body_sha256 IS NOT NULL;
    COMMIT;

    -- Snapshot content references now live under the Snapshot body rather than
    -- per Snapshot row.
    CREATE OR REPLACE FUNCTION privacy_erasure.work_item_source_model_covered(invocation uuid, job uuid) RETURNS boolean
    LANGUAGE sql STABLE
    AS $covered$
     SELECT EXISTS(SELECT 1 FROM runtime.model_invocations m
     JOIN privacy_erasure.work_item_lineage l ON l.tenant_id=m.tenant_id AND l.erasure_job_id=job AND l.execution_coverage_hash IS NOT NULL
     JOIN tool.tool_invocations i ON i.tenant_id=m.tenant_id AND i.run_id=m.run_id
     JOIN runtime.pending_tool_calls call ON call.run_id=i.run_id AND call.tool_call_id=i.tool_call_id
     JOIN runtime.model_invocations producer ON producer.invocation_id=call.invocation_id
     WHERE m.invocation_id=invocation AND m.status<>1 AND m.started_at_ms<=l.execution_covered_at_ms
     AND (m.started_conversation_seq>=producer.started_conversation_seq
          OR EXISTS(SELECT 1 FROM runtime.context_compaction_slots slot WHERE slot.invocation_id=m.invocation_id
            AND slot.tenant_id=m.tenant_id AND slot.run_id=m.run_id AND slot.source_sequence_to>producer.started_conversation_seq))
     AND privacy_erasure.work_item_source_command_job(i.invocation_id)=job)
     OR EXISTS(SELECT 1 FROM runtime.model_invocations m
     JOIN privacy_erasure.work_item_lineage l ON l.tenant_id=m.tenant_id AND l.erasure_job_id=job AND l.execution_coverage_hash IS NOT NULL
     WHERE m.invocation_id=invocation AND m.status<>1 AND m.started_at_ms<=l.execution_covered_at_ms AND (
       EXISTS(SELECT 1 FROM runtime.dialogue_context_bindings b WHERE b.tenant_id=m.tenant_id AND b.run_id=m.run_id AND b.erasure_job_id=job)
       OR EXISTS(SELECT 1 FROM agent.dialogue_context_checkpoints c WHERE c.tenant_id=m.tenant_id AND c.generator_invocation_id=m.invocation_id AND c.erasure_job_id=job)))
     OR EXISTS(SELECT 1 FROM runtime.model_invocations m
     JOIN privacy_erasure.work_item_lineage l ON l.tenant_id=m.tenant_id AND l.erasure_job_id=job AND l.execution_coverage_hash IS NOT NULL
     JOIN privacy_erasure.plans plan ON plan.tenant_id=l.tenant_id AND plan.erasure_job_id=l.erasure_job_id
       AND plan.plan_version=2 AND plan.lineage_fingerprint=l.execution_coverage_hash
     JOIN runtime.runs r ON r.run_id=m.run_id AND r.tenant_id=m.tenant_id
     JOIN capability.runtime_snapshots snap ON snap.run_id=r.run_id AND snap.tenant_id=r.tenant_id
     JOIN capability.runtime_snapshot_body_content_references refs
       ON refs.tenant_id=snap.tenant_id AND refs.body_sha256=snap.body_sha256
     JOIN collaboration.work_item_execution_reports report ON report.tenant_id=l.tenant_id AND report.work_item_id=l.work_item_id
       AND report.owner_id=l.owner_id AND report.report_content_id=refs.content_id
     WHERE m.invocation_id=invocation AND m.status<>1 AND m.started_at_ms<=l.execution_covered_at_ms
       AND r.status IN (5,6,7) AND NOT EXISTS(SELECT 1 FROM runtime.leases lease WHERE lease.run_id=r.run_id))
    $covered$;
    COMMIT;

    -- Final guard: preserves the metering outbox exemption from 0006, and
    -- records that a Runtime Snapshot's private payload is now its body
    -- reference and envelope (plus encoded_snapshot while that column exists).
    CREATE OR REPLACE FUNCTION privacy_erasure.guard_work_item_private_payload() RETURNS trigger
    LANGUAGE plpgsql AS $guard$
    DECLARE tenant UUID; conversation UUID; expected_job UUID; allowed TEXT[];
    BEGIN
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
                WHEN 'runtime_snapshots' THEN ARRAY['encoded_snapshot','body_sha256',
                    'encoded_snapshot_envelope','execution_grant_proof_schema','execution_grant_proof',
                    'execution_grant_proof_hash','execution_grant_claims_hash','erasure_job_id']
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
    END $guard$;
END
$migration$;
