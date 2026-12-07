//! Committed tenant Skill versions whose instructions or manifest row
//! unreferenced-content GC reclaimed before migration 0003 retained them.
use std::num::NonZeroU16;

use musteragent_identity::SkillVersionId;
use musteragent_runtime_contract::ApplicationFuture;
use musteragent_runtime_skill::{
    ReclaimedSkillVersion, ReclaimedSkillVersionSource, SkillProductStoreError,
};
use sqlx::Row as _;

use super::{PostgresSkillLifecycleStore, SkillLifecycleAdapterError, content_ref, id};

/// Runtime Release versions (no tenant) own Runtime-owned content the GC never
/// scans, so only tenant versions can carry a reclaimed projection.
const RECLAIMED_VERSIONS: &str = "
SELECT definition.tenant_id, version.skill_version_id,
       version.package_content_id, version.package_media_type,
       version.package_byte_length::text AS package_byte_length, version.package_hash,
       version.instructions_content_id, version.instructions_media_type,
       version.instructions_byte_length::text AS instructions_byte_length,
       version.instructions_hash,
       version.manifest_content_id, version.manifest_media_type,
       version.manifest_byte_length::text AS manifest_byte_length, version.manifest_hash,
       instructions.content_id IS NULL AS instructions_reclaimed,
       manifest.content_id IS NULL AS manifest_reclaimed
FROM skill.skill_versions AS version
JOIN skill.skills AS definition USING (skill_id)
LEFT JOIN artifact.content_refs AS instructions
  ON instructions.content_id = version.instructions_content_id
LEFT JOIN artifact.content_refs AS manifest
  ON manifest.content_id = version.manifest_content_id
WHERE definition.tenant_id IS NOT NULL
  AND version.skill_version_id > $1
  AND (instructions.content_id IS NULL OR manifest.content_id IS NULL)
ORDER BY version.skill_version_id
LIMIT $2";

impl ReclaimedSkillVersionSource for PostgresSkillLifecycleStore {
    fn reclaimed_versions(
        &self,
        after: Option<SkillVersionId>,
        limit: NonZeroU16,
    ) -> ApplicationFuture<'_, Result<Vec<ReclaimedSkillVersion>, SkillProductStoreError>> {
        Box::pin(async move {
            self.reclaimed_versions_inner(after, limit)
                .await
                .map_err(SkillLifecycleAdapterError::product_port)
        })
    }
}

impl PostgresSkillLifecycleStore {
    async fn reclaimed_versions_inner(
        &self,
        after: Option<SkillVersionId>,
        limit: NonZeroU16,
    ) -> Result<Vec<ReclaimedSkillVersion>, SkillLifecycleAdapterError> {
        // The nil id precedes every version id, so the first page binds it.
        let rows = sqlx::query(RECLAIMED_VERSIONS)
            .bind(after.map_or(uuid::Uuid::nil(), SkillVersionId::into_uuid))
            .bind(i64::from(limit.get()))
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                let reclaimed = |prefix: &str| {
                    row.try_get::<bool, _>(format!("{prefix}_reclaimed").as_str())
                        .map_err(SkillLifecycleAdapterError::from)
                        .and_then(|reclaimed| {
                            reclaimed.then(|| content_ref(row, prefix)).transpose()
                        })
                };
                Ok(ReclaimedSkillVersion {
                    tenant_id: id(row.try_get("tenant_id")?)?,
                    skill_version_id: id(row.try_get("skill_version_id")?)?,
                    package: content_ref(row, "package")?,
                    instructions: reclaimed("instructions")?,
                    manifest: reclaimed("manifest")?,
                })
            })
            .collect()
    }
}
