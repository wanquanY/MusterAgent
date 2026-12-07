-- no-transaction
-- Built concurrently so content writes continue while PostgreSQL scans
-- artifact.content_refs; the index itself starts empty (every existing row has
-- a NULL semantic_identity). This file must stay a single statement: a
-- concurrent build cannot run inside a transaction block, which a
-- multi-statement script would open. If the build fails it leaves an INVALID
-- index of this name and the migration stays unapplied; drop that index
-- (DROP INDEX CONCURRENTLY) and run the migrator again.
CREATE UNIQUE INDEX CONCURRENTLY content_refs_semantic_identity_unique
    ON artifact.content_refs (semantic_identity)
    WHERE semantic_identity IS NOT NULL AND state IN (1, 2);
