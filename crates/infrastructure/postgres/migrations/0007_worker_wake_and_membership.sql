-- Worker wake, designated claims and capacity. Expand-only.
--
-- 1. runtime.worker_members: one row per live Worker process, rewritten every
--    few seconds with its free execution permits. Schedulers designate the
--    claimer of a notified Run by rendezvous of its id over the live members
--    with a free permit. The row is a placement hint only; the claim
--    transaction stays the authority.
-- 2. Dispatch hints carry what their receiver needs, in one closed format:
--      '<run_id>:<status>'  a Run became claimable (1 queued, 3 wait deadline
--                           installed: claimed by id once due), is stopping
--                           (4: routed to the Worker that owns its Attempt,
--                           never a scan) or was interrupted (8)
--      'scan'               only a scan observes the change
--    The Run trigger no longer notifies on status 2 (Running): a claim's own
--    transition woke every Scheduler for a full scan of nothing.
-- 3. A surrendered lease is recoverable at once, so its surrender asks for a
--    scan instead of waiting for the Scheduler's idle ceiling.

CREATE TABLE runtime.worker_members (
    member_id TEXT PRIMARY KEY,
    heartbeat_at_ms BIGINT NOT NULL,
    free_permits INTEGER NOT NULL,
    CONSTRAINT worker_member_id_bounds CHECK (char_length(member_id) BETWEEN 1 AND 128),
    CONSTRAINT worker_member_free_permits_nonnegative CHECK (free_permits >= 0)
);

CREATE FUNCTION runtime.notify_dispatch(run_id UUID, status SMALLINT)
RETURNS void
LANGUAGE sql
AS $$
    SELECT pg_notify('musteragent_runtime_dispatch', run_id::text || ':' || status::text);
$$;

CREATE FUNCTION runtime.notify_dispatch_scan()
RETURNS void
LANGUAGE sql
AS $$
    SELECT pg_notify('musteragent_runtime_dispatch', 'scan');
$$;

CREATE OR REPLACE FUNCTION runtime.notify_dispatch_change()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.status IN (1, 4, 8)
       OR (
           NEW.status = 3
           AND NEW.wait_reason IN (4, 7)
           AND NEW.not_before_ms IS NOT NULL
       ) THEN
        PERFORM runtime.notify_dispatch(NEW.run_id, NEW.status);
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION runtime.notify_lease_surrender()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM runtime.notify_dispatch_scan();
    RETURN NEW;
END;
$$;

CREATE TRIGGER lease_surrender_notify
AFTER UPDATE OF surrender_reason ON runtime.leases
FOR EACH ROW
WHEN (NEW.surrender_reason IS NOT NULL
      AND NEW.surrender_reason IS DISTINCT FROM OLD.surrender_reason)
EXECUTE FUNCTION runtime.notify_lease_surrender();
