-- Process content caches key bytes by the exact ContentRef and the row
-- versions (xmin) of the reference and inline rows that the read's own
-- metadata statement authorized. A deletion therefore needs no cluster-wide
-- revision to stay correct, and the singleton revision with its row triggers,
-- which emptied every process's whole cache (public release material
-- included) for each deleted row, is removed.
--
-- Erasure only has to free memory. Each statement that deletes a tenant's
-- reference or inline rows, or takes a tenant's reference out of READY,
-- notifies every distinct affected tenant once on `musteragent_content_erased`
-- with the tenant id as payload; processes drop that tenant's entries only.
-- Rows owned by the Runtime release (tenant_id NULL) are public material and
-- notify nothing.

DROP TRIGGER content_cache_ref_delete ON artifact.content_refs;
DROP TRIGGER content_cache_ref_update ON artifact.content_refs;
DROP TRIGGER content_cache_inline_delete ON artifact.inline_content_blobs;
DROP TRIGGER content_cache_inline_update ON artifact.inline_content_blobs;
DROP FUNCTION artifact.invalidate_content_cache();
DROP TABLE artifact.content_cache_revision;

CREATE FUNCTION artifact.notify_content_erased() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    erased_tenant uuid;
BEGIN
    FOR erased_tenant IN
        SELECT DISTINCT erased_rows.tenant_id
        FROM erased_rows
        WHERE erased_rows.tenant_id IS NOT NULL
    LOOP
        PERFORM pg_notify('musteragent_content_erased', erased_tenant::text);
    END LOOP;
    RETURN NULL;
END;
$$;

CREATE FUNCTION artifact.notify_content_retired() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    erased_tenant uuid;
BEGIN
    FOR erased_tenant IN
        SELECT DISTINCT previous_rows.tenant_id
        FROM previous_rows
        WHERE previous_rows.tenant_id IS NOT NULL
          AND previous_rows.state = 2
          AND NOT EXISTS (
              SELECT 1 FROM current_rows
              WHERE current_rows.content_id = previous_rows.content_id
                AND current_rows.tenant_id = previous_rows.tenant_id
                AND current_rows.state = 2
          )
    LOOP
        PERFORM pg_notify('musteragent_content_erased', erased_tenant::text);
    END LOOP;
    RETURN NULL;
END;
$$;

CREATE TRIGGER content_erased_ref_delete
AFTER DELETE ON artifact.content_refs
REFERENCING OLD TABLE AS erased_rows
FOR EACH STATEMENT EXECUTE FUNCTION artifact.notify_content_erased();

CREATE TRIGGER content_erased_inline_delete
AFTER DELETE ON artifact.inline_content_blobs
REFERENCING OLD TABLE AS erased_rows
FOR EACH STATEMENT EXECUTE FUNCTION artifact.notify_content_erased();

CREATE TRIGGER content_erased_ref_retire
AFTER UPDATE ON artifact.content_refs
REFERENCING OLD TABLE AS previous_rows NEW TABLE AS current_rows
FOR EACH STATEMENT EXECUTE FUNCTION artifact.notify_content_retired();

-- Deployment migrations may run as a dedicated administrator while the
-- content store runs as the artifact owner. The invoker-security
-- notification functions stay in the content owner's authority boundary.
DO $$
DECLARE
    content_owner name;
BEGIN
    SELECT role.rolname INTO STRICT content_owner
    FROM pg_class AS content
    JOIN pg_roles AS role ON role.oid = content.relowner
    WHERE content.oid = 'artifact.content_refs'::regclass;

    EXECUTE format('ALTER FUNCTION artifact.notify_content_erased() OWNER TO %I', content_owner);
    EXECUTE format('ALTER FUNCTION artifact.notify_content_retired() OWNER TO %I', content_owner);
END;
$$;
