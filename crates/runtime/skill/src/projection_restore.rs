//! Restores the instructions and manifest of committed Skill versions that
//! unreferenced-content GC reclaimed before Postgres migration 0003 made
//! `skill.skill_versions` retain them.
//!
//! Skill imports stage instructions, manifest and sealed package as
//! reclaimable prewrites. Previously only the package had a retaining foreign
//! key, so GC could collect the other two once their grace period ended. The
//! retained package still carries both byte-exact: `payload/SKILL.md` is the
//! instructions and the sealed manifest member is the manifest. A projection
//! is written back at its recorded ContentId only when the recovered bytes
//! match the recorded length and digest. Nothing is fabricated: a version whose
//! package cannot prove the bytes stays dangling, and every reader keeps
//! failing closed on it.
use std::io::{Cursor, Read as _};
use std::num::NonZeroU16;

use musteragent_content_ref::ContentRef;
use musteragent_identity::{SkillVersionId, TenantId};
use musteragent_runtime_content::{ContentStore, ContentStoreError, PutContent, verify_content};
use musteragent_runtime_contract::ApplicationFuture;
use musteragent_skill::SKILL_PACKAGE_ENTRYPOINT;
use thiserror::Error;
use zip::ZipArchive;

use crate::SkillProductStoreError;
use crate::package::SEALED_MANIFEST_MEMBER;

/// A committed tenant Skill version with at least one reclaimed projection.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ReclaimedSkillVersion {
    pub tenant_id: TenantId,
    pub skill_version_id: SkillVersionId,
    /// The retained sealed package that carries both projections.
    pub package: ContentRef,
    /// The recorded instructions reference, present only when its row is gone.
    pub instructions: Option<ContentRef>,
    /// The recorded manifest reference, present only when its row is gone.
    pub manifest: Option<ContentRef>,
}

/// Finds committed versions whose recorded projection rows no longer exist.
pub trait ReclaimedSkillVersionSource: Send + Sync {
    /// Versions ordered by id, strictly after `after`, at most `limit`.
    fn reclaimed_versions(
        &self,
        after: Option<SkillVersionId>,
        limit: NonZeroU16,
    ) -> ApplicationFuture<'_, Result<Vec<ReclaimedSkillVersion>, SkillProductStoreError>>;
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct SkillProjectionRestoreReport {
    /// Projections written back at their recorded ContentId.
    pub restored: u64,
    /// Versions whose sealed package could not prove a projection's bytes.
    pub unrecoverable: Vec<SkillVersionId>,
}

#[derive(Debug, Error, Copy, Clone, Eq, PartialEq)]
pub enum SkillProjectionRestoreError {
    #[error(transparent)]
    Store(#[from] SkillProductStoreError),
    #[error("content storage is unavailable; the restore resumes on a later pass")]
    ContentUnavailable,
}

/// Restores every reclaimed projection that its sealed package proves. A
/// complete pass is idempotent; rerunning it after an interruption resumes.
pub async fn restore_reclaimed_skill_projections(
    source: &dyn ReclaimedSkillVersionSource,
    content: &dyn ContentStore,
    page_size: NonZeroU16,
) -> Result<SkillProjectionRestoreReport, SkillProjectionRestoreError> {
    let mut report = SkillProjectionRestoreReport::default();
    let mut after = None;
    loop {
        let page = source.reclaimed_versions(after, page_size).await?;
        for version in &page {
            match restore_version(content, version).await {
                Ok(restored) => report.restored += restored,
                Err(Restore::Unavailable) => {
                    return Err(SkillProjectionRestoreError::ContentUnavailable);
                }
                Err(Restore::Unrecoverable) => {
                    report.unrecoverable.push(version.skill_version_id);
                }
            }
        }
        match page.last() {
            Some(last) if page.len() == usize::from(page_size.get()) => {
                after = Some(last.skill_version_id);
            }
            _ => return Ok(report),
        }
    }
}

enum Restore {
    Unavailable,
    Unrecoverable,
}

impl From<ContentStoreError> for Restore {
    fn from(error: ContentStoreError) -> Self {
        // Only an unavailable store can heal by retrying; every other content
        // failure means the retained package cannot prove these bytes.
        if error == ContentStoreError::Unavailable {
            Self::Unavailable
        } else {
            Self::Unrecoverable
        }
    }
}

async fn restore_version(
    content: &dyn ContentStore,
    version: &ReclaimedSkillVersion,
) -> Result<u64, Restore> {
    let package = content.read(version.tenant_id, &version.package).await?;
    verify_content(&version.package, &package)?;
    let instructions_member = format!("payload/{SKILL_PACKAGE_ENTRYPOINT}");
    let mut restored = 0;
    for (member, expected) in [
        (instructions_member.as_str(), &version.instructions),
        (SEALED_MANIFEST_MEMBER, &version.manifest),
    ] {
        let Some(expected) = expected else {
            continue;
        };
        let bytes = sealed_member(&package, member, expected).ok_or(Restore::Unrecoverable)?;
        let written = content
            .put_at(
                expected.content_id,
                PutContent {
                    tenant_id: version.tenant_id,
                    media_type: expected.media_type.clone(),
                    bytes,
                },
            )
            .await?;
        if &written != expected {
            return Err(Restore::Unrecoverable);
        }
        restored += 1;
    }
    Ok(restored)
}

/// One member of a sealed package, only when it is exactly `expected`.
fn sealed_member(package: &[u8], member: &str, expected: &ContentRef) -> Option<Vec<u8>> {
    let mut archive = ZipArchive::new(Cursor::new(package)).ok()?;
    let entry = archive.by_name(member).ok()?;
    if entry.is_dir() || entry.size() != expected.byte_length {
        return None;
    }
    let mut bytes = Vec::new();
    entry
        .take(expected.byte_length)
        .read_to_end(&mut bytes)
        .ok()?;
    verify_content(expected, &bytes).ok()?;
    Some(bytes)
}
