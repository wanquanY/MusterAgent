-- A committed Skill version retains its instructions and manifest exactly as
-- it retains its sealed package. Skill imports stage all three as reclaimable
-- prewrites and rely on these foreign keys to keep the committed ones; the
-- baseline migration declared only the package key, so unreferenced-content GC
-- could reclaim the instructions and manifest of an imported version once its
-- initial grace period ended, causing subsequent readers to fail closed on the
-- dangling references.
--
-- NOT VALID: references the GC already reclaimed are corruption, never
-- deleted or fabricated here. Reclaimed projections are restored at their
-- recorded ContentId from the version's retained sealed package only when the
-- recovered bytes match the recorded length and digest. The constraints still
-- refuse every later deletion of a referenced row and every new dangling
-- version from the moment this migration commits.

CREATE INDEX skill_versions_instructions_retention_idx
    ON skill.skill_versions (instructions_content_id);
CREATE INDEX skill_versions_manifest_retention_idx
    ON skill.skill_versions (manifest_content_id);

ALTER TABLE skill.skill_versions
    ADD CONSTRAINT skill_versions_instructions_retention_fk
    FOREIGN KEY (instructions_content_id) REFERENCES artifact.content_refs(content_id)
    ON DELETE RESTRICT NOT VALID;

ALTER TABLE skill.skill_versions
    ADD CONSTRAINT skill_versions_manifest_retention_fk
    FOREIGN KEY (manifest_content_id) REFERENCES artifact.content_refs(content_id)
    ON DELETE RESTRICT NOT VALID;
