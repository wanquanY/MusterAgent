-- An ordinary content put reuses any READY row of the same owner, media type,
-- length and digest. Concurrent puts of the same new bytes were kept apart by
-- an advisory lock held across a multi-statement transaction; inline content
-- is now written by one statement, so the database itself refuses the second
-- row instead: rows written by an ordinary put carry their semantic identity,
-- which migration 0012 makes unique among staged and READY rows. Rows written
-- at a caller's exact identity keep NULL, since two exact identities may hold
-- identical bytes. Existing rows keep NULL; puts find them by the semantic
-- lookup index as before.
ALTER TABLE artifact.content_refs
    ADD COLUMN semantic_identity BYTEA,
    ADD CONSTRAINT content_ref_semantic_identity_digest
        CHECK (semantic_identity IS NULL OR octet_length(semantic_identity) = 32) NOT VALID;

ALTER TABLE artifact.content_refs
    VALIDATE CONSTRAINT content_ref_semantic_identity_digest;

COMMENT ON COLUMN artifact.content_refs.semantic_identity IS
    'SHA-256 of owner, digest, length and media type for rows written by an ordinary put; unique among staged and READY rows (0012). NULL for exact-identity rows and rows written before 0011.';
