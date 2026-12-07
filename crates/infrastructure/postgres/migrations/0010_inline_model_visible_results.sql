-- Every Tool result a model request includes stays in PostgreSQL: the inline
-- tier must hold bodies up to the largest result a request carries inline
-- (1,000,000 bytes), not only the 256 KiB up to which ordinary writes choose
-- it. Readers accept such rows from this release on; the Tool-result writer
-- can store them inline up to this bound.
ALTER TABLE artifact.inline_content_blobs
    DROP CONSTRAINT inline_content_blob_length_bounded,
    ADD CONSTRAINT inline_content_blob_length_bounded CHECK (
        byte_length >= 0
        AND byte_length <= 1000000
        AND octet_length(content_bytes) = byte_length
    ) NOT VALID;

ALTER TABLE artifact.inline_content_blobs
    VALIDATE CONSTRAINT inline_content_blob_length_bounded;

COMMENT ON TABLE artifact.inline_content_blobs IS
    'Inline BlobStore tier: ordinary payloads up to 256 KiB and model-visible Tool results up to 1,000,000 bytes; larger bytes live in the private object tier. Rows may exist before ContentRef publication during admission; lifecycle cleanup is owned by the content store.';
