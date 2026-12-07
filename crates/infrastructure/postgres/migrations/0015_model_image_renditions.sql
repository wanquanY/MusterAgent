-- Derived model-facing renditions of images, indexed by
-- (tenant_id, source_content_id, profile).
--
-- status = 1 (Ready): active rendition; rendition_content_id, width, height
--   are populated; rendition_content_id equals source_content_id when the
--   source already satisfies the profile (SameAsSource, no copy).
-- status = 2 (Unsupported): active marker that the source cannot be decoded or
--   exceeds decode limits; rendition_content_id, width, height are NULL.
-- status = 3 (Quarantined): retained audit record of a corrupt derived
--   rendition, excluded from lookups via the active partial unique index.
--   rendition_content_id is cleared (allowing GC to reclaim the corrupt blob
--   without cascading the audit row) and its former ContentId is preserved in
--   quarantined_rendition_content_id alongside quarantine_reason and
--   quarantined_at_ms.
--
-- Deleting a source row from artifact.content_refs cascades all active and
-- quarantined entries so GC never retains orphaned derived renditions once
-- their source is gone; while the source lives, content GC retains distinct
-- active (status = 1) rendition_content_id rows via this index.

CREATE TABLE artifact.model_image_renditions (
    rendition_entry_id               UUID        PRIMARY KEY,
    tenant_id                        UUID        NOT NULL,
    source_content_id                UUID        NOT NULL REFERENCES artifact.content_refs(content_id) ON DELETE CASCADE,
    profile                          TEXT        NOT NULL,
    status                           SMALLINT    NOT NULL,
    rendition_content_id             UUID        REFERENCES artifact.content_refs(content_id) ON DELETE CASCADE,
    quarantined_rendition_content_id UUID,
    width                            INTEGER,
    height                           INTEGER,
    created_at_ms                    BIGINT      NOT NULL,
    quarantine_reason                TEXT,
    quarantined_at_ms                BIGINT,
    CONSTRAINT model_image_renditions_profile_non_empty
        CHECK (length(profile) > 0 AND length(profile) <= 64),
    CONSTRAINT model_image_renditions_status_check
        CHECK (
            (
                status = 1
                AND rendition_content_id IS NOT NULL
                AND quarantined_rendition_content_id IS NULL
                AND width > 0
                AND height > 0
                AND quarantine_reason IS NULL
                AND quarantined_at_ms IS NULL
            )
            OR (
                status = 2
                AND rendition_content_id IS NULL
                AND quarantined_rendition_content_id IS NULL
                AND width IS NULL
                AND height IS NULL
                AND quarantine_reason IS NULL
                AND quarantined_at_ms IS NULL
            )
            OR (
                status = 3
                AND rendition_content_id IS NULL
                AND quarantine_reason IS NOT NULL
                AND length(quarantine_reason) > 0
                AND quarantined_at_ms IS NOT NULL
            )
        )
);

CREATE UNIQUE INDEX model_image_renditions_active_uniq
    ON artifact.model_image_renditions (tenant_id, source_content_id, profile)
    WHERE status IN (1, 2);

CREATE INDEX model_image_renditions_source_fk_idx
    ON artifact.model_image_renditions (source_content_id);

CREATE INDEX model_image_renditions_rendition_fk_idx
    ON artifact.model_image_renditions (rendition_content_id, tenant_id)
    WHERE rendition_content_id IS NOT NULL;
