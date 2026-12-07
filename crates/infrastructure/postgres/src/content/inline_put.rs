//! Inline content in one statement.
//!
//! Content small enough for the inline tier needs no staging protocol: its
//! reference row is created READY together with its bytes, so there is never
//! a READY row without bytes and never an occupied identity without its row.
//! An [`InlineContentRow`] is prepared in memory (identity, digest, sealed
//! locator, semantic identity) and renders that write as CTE parts. The parts
//! run alone as one statement ([`InlineContentRow::write`]), or as part of a
//! caller's composed statement inside its transaction
//! ([`InlineContentRow::push_ctes`]). Duplicates are refused by the database:
//! the primary key for an exact identity, the partial unique index on
//! `semantic_identity` for an ordinary put (migrations 0011 and 0012).
use super::{
    CONTENT_OWNED_BY_RUNTIME_RELEASE, CONTENT_OWNED_BY_TENANT, CONTENT_READY, CONTENT_STAGED,
    CONTENT_TOMBSTONED, PostgresContentError, PostgresContentStore, protection_context,
    runtime_release_storage_tenant_id,
};
use musteragent_content_ref::{ContentRef, MediaType, Sha256};
use musteragent_identity::{ContentId, InvocationId, TenantId};
use musteragent_runtime_content::{
    BlobIdentity, ContentStoreError, ContentVersion, PutBlob, verify_content,
};
use sqlx::{PgConnection, Postgres, QueryBuilder, Row as _};

/// Which existing row a write of the same bytes reuses.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub(crate) enum InlineIdentity {
    /// A caller-derived identity (crash recovery, invocation outputs): the
    /// row at exactly this id, which must hold exactly these bytes.
    Exact(ContentId),
    /// An ordinary put: any READY row of the owner with the same media type,
    /// length and digest, else a new row.
    Semantic,
}

/// What the caller asks to store inline.
pub(crate) struct InlineContent {
    pub(crate) identity: InlineIdentity,
    /// `None`: Runtime release material, readable by every tenant.
    pub(crate) owner: Option<TenantId>,
    /// A prewrite the GC may reclaim if nothing ever references it.
    pub(crate) reclaimable: bool,
    /// The invocation that reserved an exact identity, if any.
    pub(crate) invocation: Option<InvocationId>,
    pub(crate) media_type: MediaType,
    pub(crate) bytes: Vec<u8>,
}

/// One content reference and its inline bytes, ready to be written by one
/// statement.
pub(crate) struct InlineContentRow {
    reference: ContentRef,
    exact: bool,
    owner: Option<TenantId>,
    storage_tenant: TenantId,
    ownership_kind: i16,
    gc_delay_ms: Option<i64>,
    byte_length: i64,
    bytes: Vec<u8>,
    protected_locator: Vec<u8>,
    semantic_identity: Option<Vec<u8>>,
    invocation: Option<uuid::Uuid>,
}

/// The result columns of `{name}_result`, one row per write:
/// `written_version` (the new reference row's xmin, or NULL), `inline_version`
/// (xmin of the inline row holding the bytes, or NULL in the object tier),
/// the `existing_*` columns of a row the write found instead, and
/// `reservation_matches` / `inline_slot_conflicts` explaining a write that
/// neither wrote nor found a row.
pub(crate) enum InlineWrite {
    Written(ContentVersion),
    Present(ContentRef, ContentVersion),
    /// A legacy staged row at the identity, written before inline writes
    /// became one statement.
    Staged(ContentRef),
    /// A concurrent write of the same identity committed first.
    Raced,
}

impl InlineContentRow {
    #[must_use]
    pub(crate) fn reference(&self) -> &ContentRef {
        &self.reference
    }

    /// Writes the row alone, in one statement on `connection` (which may be
    /// inside the caller's transaction).
    pub(crate) async fn write(
        &self,
        connection: &mut PgConnection,
    ) -> Result<InlineWrite, PostgresContentError> {
        let mut query = QueryBuilder::new("WITH ");
        self.push_ctes(&mut query, "content");
        query.push(" SELECT * FROM content_result");
        let row = query.build().fetch_one(connection).await?;
        self.classify(&row)
    }

    /// Appends this write's CTEs, all prefixed by `name`, separated by commas
    /// and without a leading `WITH` or trailing comma. `{name}_result` yields
    /// the columns documented on [`InlineWrite`].
    pub(crate) fn push_ctes<'a>(&'a self, query: &mut QueryBuilder<'a, Postgres>, name: &str) {
        query.push(format!("{name}_input AS (SELECT "));
        query.push_bind(self.reference.content_id.into_uuid());
        query.push("::uuid AS content_id, ");
        query.push_bind(self.owner.map(TenantId::into_uuid));
        query.push("::uuid AS tenant_id, ");
        query.push_bind(self.storage_tenant.into_uuid());
        query.push("::uuid AS storage_tenant_id, ");
        query.push_bind(self.reference.media_type.as_str());
        query.push("::varchar AS media_type, ");
        query.push_bind(self.byte_length);
        query.push("::bigint AS byte_length, ");
        query.push_bind(self.reference.sha256.into_bytes().to_vec());
        query.push("::bytea AS content_hash, ");
        query.push_bind(self.bytes.as_slice());
        query.push("::bytea AS content_bytes, ");
        query.push_bind(self.protected_locator.as_slice());
        query.push("::bytea AS storage_ref_protected, ");
        query.push_bind(self.ownership_kind);
        query.push("::smallint AS ownership_kind, ");
        query.push_bind(self.gc_delay_ms);
        query.push("::bigint AS gc_delay_ms, ");
        query.push_bind(self.semantic_identity.as_deref());
        query.push("::bytea AS semantic_identity, ");
        query.push_bind(self.invocation);
        query.push("::uuid AS invocation_id), ");
        query.push(format!(
            "{name}_clock AS (SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint AS ms), "
        ));
        let owner = if self.owner.is_some() {
            "c.tenant_id = i.tenant_id"
        } else {
            "c.tenant_id IS NULL"
        };
        // A semantic put reuses a READY row; a staged one of a crashed
        // object-tier write is completed instead of blocking the identity.
        let existing = if self.exact {
            "c.content_id = i.content_id".to_owned()
        } else {
            format!(
                "{owner} AND c.content_hash = i.content_hash AND c.byte_length = i.byte_length
                 AND c.media_type = i.media_type AND c.state IN (1, 2)
                 ORDER BY c.state DESC, c.content_id LIMIT 1"
            )
        };
        query.push(format!(
            "{name}_existing AS (
                 SELECT c.content_id, c.tenant_id, c.media_type, c.byte_length::text AS byte_length,
                        c.content_hash, c.state, c.xmin::text AS reference_version, c.blob_content_id
                 FROM artifact.content_refs c, {name}_input i
                 WHERE {existing}), "
        ));
        // Same-tenant physical deduplication: borrow a READY row's object. The
        // share lock keeps the donor from being erased before this commits.
        if self.owner.is_some() {
            query.push(format!(
                "{name}_donor AS (
                     SELECT c.content_id, c.blob_content_id, c.storage_ref_protected
                     FROM artifact.content_refs c, {name}_input i
                     WHERE c.tenant_id = i.storage_tenant_id AND c.content_hash = i.content_hash
                       AND c.byte_length = i.byte_length AND c.state = 2
                       AND c.storage_ref IS NULL AND c.storage_ref_protected IS NOT NULL
                     ORDER BY c.blob_content_id IS NOT NULL, c.created_at_ms, c.content_id
                     LIMIT 1 FOR SHARE OF c SKIP LOCKED), "
            ));
        } else {
            query.push(format!(
                "{name}_donor AS (
                     SELECT NULL::uuid AS content_id, NULL::uuid AS blob_content_id,
                            NULL::bytea AS storage_ref_protected
                     WHERE false), "
            ));
        }
        query.push(format!(
            "{name}_reservation AS (
                 SELECT (SELECT o.invocation_id FROM artifact.invocation_content_outputs o
                         WHERE o.content_id = i.content_id)
                        IS NOT DISTINCT FROM i.invocation_id AS matches,
                        EXISTS (SELECT 1 FROM artifact.inline_content_blobs b
                                WHERE b.tenant_id = i.storage_tenant_id AND b.content_id = i.content_id
                                  AND (b.byte_length <> i.byte_length
                                       OR b.content_hash <> i.content_hash)) AS slot_conflicts
                 FROM {name}_input i), "
        ));
        query.push(format!(
            "{name}_reference AS (
                 INSERT INTO artifact.content_refs (
                     content_id, tenant_id, media_type, byte_length, content_hash, storage_ref,
                     storage_ref_protected, state, ownership_kind, created_at_ms, updated_at_ms,
                     gc_eligible_at_ms, blob_content_id, semantic_identity
                 )
                 SELECT i.content_id, i.tenant_id, i.media_type, i.byte_length, i.content_hash, NULL,
                        COALESCE(d.storage_ref_protected, i.storage_ref_protected), 2,
                        i.ownership_kind, clock.ms, clock.ms, clock.ms + i.gc_delay_ms,
                        COALESCE(d.blob_content_id, d.content_id), i.semantic_identity
                 FROM {name}_input i
                 CROSS JOIN {name}_clock clock
                 CROSS JOIN {name}_reservation reservation
                 LEFT JOIN {name}_donor d ON true
                 WHERE NOT EXISTS (SELECT 1 FROM {name}_existing)
                   AND reservation.matches AND NOT reservation.slot_conflicts
                 ON CONFLICT DO NOTHING
                 RETURNING content_id, xmin::text AS reference_version, blob_content_id), "
        ));
        query.push(format!(
            "{name}_blob AS (
                 INSERT INTO artifact.inline_content_blobs (
                     tenant_id, content_id, byte_length, content_hash, content_bytes
                 )
                 SELECT i.storage_tenant_id, r.content_id, i.byte_length, i.content_hash,
                        i.content_bytes
                 FROM {name}_reference r, {name}_input i
                 WHERE r.blob_content_id IS NULL
                 ON CONFLICT (tenant_id, content_id) DO NOTHING
                 RETURNING xmin::text AS inline_version), "
        ));
        // A reclaimable prewrite found READY again is not reclaimed for
        // another grace period.
        query.push(format!(
            "{name}_extended AS (
                 UPDATE artifact.content_refs c
                 SET gc_eligible_at_ms = GREATEST(COALESCE(c.gc_eligible_at_ms, 0),
                                                  clock.ms + i.gc_delay_ms)
                 FROM {name}_existing e, {name}_input i, {name}_clock clock
                 WHERE c.content_id = e.content_id AND c.state = 2
                   AND c.tenant_id = i.tenant_id AND i.gc_delay_ms IS NOT NULL
                 RETURNING c.xmin::text AS reference_version), "
        ));
        query.push(format!(
            "{name}_result AS (
                 SELECT r.reference_version AS written_version,
                        COALESCE(
                            (SELECT inline_version FROM {name}_blob),
                            (SELECT b.xmin::text FROM artifact.inline_content_blobs b, {name}_input i
                             WHERE b.tenant_id = i.storage_tenant_id
                               AND b.content_id = COALESCE(r.blob_content_id, r.content_id,
                                                           e.blob_content_id, e.content_id))
                        ) AS inline_version,
                        e.content_id AS existing_content_id, e.tenant_id AS existing_tenant_id,
                        e.media_type AS existing_media_type,
                        e.byte_length AS existing_byte_length,
                        e.content_hash AS existing_content_hash, e.state AS existing_state,
                        COALESCE((SELECT reference_version FROM {name}_extended),
                                 e.reference_version) AS existing_version,
                        reservation.matches AS reservation_matches,
                        reservation.slot_conflicts AS inline_slot_conflicts
                 FROM {name}_reservation reservation
                 LEFT JOIN {name}_reference r ON true
                 LEFT JOIN {name}_existing e ON true)"
        ));
    }

    fn classify(&self, row: &sqlx::postgres::PgRow) -> Result<InlineWrite, PostgresContentError> {
        let inline_version: Option<String> = row.try_get("inline_version")?;
        if let Some(written) = row.try_get::<Option<String>, _>("written_version")? {
            return Ok(InlineWrite::Written(super::read::content_version(
                &written,
                inline_version.as_deref(),
            )));
        }
        if let Some(id) = row.try_get::<Option<uuid::Uuid>, _>("existing_content_id")? {
            let content_id = ContentId::from_uuid(id).map_err(|_| PostgresContentError::Corrupt)?;
            let persisted = ContentRef {
                content_id,
                media_type: MediaType::new(row.try_get::<String, _>("existing_media_type")?)
                    .map_err(|_| PostgresContentError::Corrupt)?,
                byte_length: row
                    .try_get::<String, _>("existing_byte_length")?
                    .parse()
                    .map_err(|_| PostgresContentError::Corrupt)?,
                sha256: Sha256::from_bytes(row.try_get::<Vec<u8>, _>("existing_content_hash")?)
                    .map_err(|_| PostgresContentError::Corrupt)?,
            };
            let expected = ContentRef {
                content_id,
                ..self.reference.clone()
            };
            if row.try_get::<Option<uuid::Uuid>, _>("existing_tenant_id")?
                != self.owner.map(TenantId::into_uuid)
                || persisted != expected
            {
                return Err(if self.exact {
                    ContentStoreError::IdentityConflict.into()
                } else {
                    ContentStoreError::Invariant.into()
                });
            }
            return match row.try_get::<i16, _>("existing_state")? {
                CONTENT_READY => {
                    let version: String = row.try_get("existing_version")?;
                    Ok(InlineWrite::Present(
                        persisted,
                        super::read::content_version(&version, inline_version.as_deref()),
                    ))
                }
                CONTENT_STAGED => Ok(InlineWrite::Staged(persisted)),
                CONTENT_TOMBSTONED => Err(ContentStoreError::Invariant.into()),
                _ => Err(PostgresContentError::Corrupt),
            };
        }
        if !row.try_get::<bool, _>("reservation_matches")? {
            return Err(ContentStoreError::Unauthorized.into());
        }
        if row.try_get::<bool, _>("inline_slot_conflicts")? {
            return Err(ContentStoreError::IdentityConflict.into());
        }
        Ok(InlineWrite::Raced)
    }
}

impl PostgresContentStore {
    /// Prepares `content` for the inline tier. The locator is derived from
    /// the identity and sealed here; nothing is written yet.
    pub(crate) fn inline_row(
        &self,
        content: InlineContent,
    ) -> Result<InlineContentRow, PostgresContentError> {
        if content.bytes.len() > crate::INLINE_CONTENT_MAX_BYTES {
            return Err(ContentStoreError::TooLarge.into());
        }
        let sha256 = Sha256::digest(&content.bytes);
        let byte_length =
            i64::try_from(content.bytes.len()).map_err(|_| ContentStoreError::TooLarge)?;
        let (content_id, exact) = match content.identity {
            InlineIdentity::Exact(content_id) => (content_id, true),
            InlineIdentity::Semantic => (ContentId::generate(), false),
        };
        let (storage_tenant, ownership_kind) = match content.owner {
            Some(owner) => (owner, CONTENT_OWNED_BY_TENANT),
            None => (
                runtime_release_storage_tenant_id()?,
                CONTENT_OWNED_BY_RUNTIME_RELEASE,
            ),
        };
        let reference = ContentRef {
            content_id,
            media_type: content.media_type,
            byte_length: u64::try_from(byte_length).map_err(|_| PostgresContentError::Corrupt)?,
            sha256,
        };
        let identity = BlobIdentity {
            tenant_id: storage_tenant,
            content_id,
        };
        let locator = self.blobs.derive_locator(identity)?;
        let protected_locator = self
            .reference_keys
            .seal(&protection_context(identity), locator.as_str())?
            .as_bytes()
            .to_vec();
        let semantic_identity = (!exact).then(|| {
            semantic_identity(content.owner, &reference)
                .into_bytes()
                .to_vec()
        });
        Ok(InlineContentRow {
            exact,
            owner: content.owner,
            storage_tenant,
            ownership_kind,
            gc_delay_ms: content
                .reclaimable
                .then_some(super::CONTENT_GC_INITIAL_GRACE_MS),
            byte_length,
            bytes: content.bytes,
            protected_locator,
            semantic_identity,
            invocation: content.invocation.map(InvocationId::into_uuid),
            reference,
        })
    }

    /// Stores `content` inline in one statement and keeps its bytes in the
    /// cache under the versions the statement wrote or found.
    pub(crate) async fn put_inline(
        &self,
        cache_tenant: TenantId,
        content: InlineContent,
    ) -> Result<ContentRef, PostgresContentError> {
        let token = self.content_cache.begin_read(cache_tenant).ok();
        let row = self.inline_row(content)?;
        let mut connection = self.pool.acquire().await?;
        // A concurrent identical write commits first at most once: the second
        // statement then finds its row.
        let mut outcome = row.write(&mut connection).await?;
        if matches!(outcome, InlineWrite::Raced) {
            outcome = row.write(&mut connection).await?;
        }
        drop(connection);
        let (reference, version) = match outcome {
            InlineWrite::Written(version) => (row.reference().clone(), Some(version)),
            InlineWrite::Present(reference, version) => (reference, Some(version)),
            InlineWrite::Staged(reference) => {
                self.complete_staged_inline(&row, &reference).await?;
                (reference, None)
            }
            InlineWrite::Raced => return Err(ContentStoreError::Unavailable.into()),
        };
        if let (Some(token), Some(version)) = (token, version) {
            // Write-through: the bytes are verified against the reference.
            let _ = self.content_cache.publish_after_authorization(
                &token,
                &reference,
                &version,
                row.bytes.clone(),
            );
        }
        Ok(reference)
    }

    /// Completes a staged row left by a crashed write of these bytes: the
    /// bytes go inline at the row's own identity, then the row turns READY.
    async fn complete_staged_inline(
        &self,
        row: &InlineContentRow,
        staged: &ContentRef,
    ) -> Result<(), PostgresContentError> {
        verify_content(staged, &row.bytes)?;
        let identity = BlobIdentity {
            tenant_id: row.storage_tenant,
            content_id: staged.content_id,
        };
        let mut connection = self.pool.acquire().await?;
        crate::content_blob::insert_inline(
            &mut connection,
            &PutBlob {
                identity,
                sha256: staged.sha256,
                bytes: row.bytes.clone(),
            },
        )
        .await?;
        drop(connection);
        let locator = self.blobs.derive_locator(identity)?;
        self.finalize_staged(staged, row.owner, row.storage_tenant, &locator)
            .await
    }
}

/// The identity of an ordinary put: owner, digest, length and media type.
/// Rows of ordinary puts carry it, and the partial unique index on it lets the
/// database, not a lock, refuse a concurrent duplicate.
pub(crate) fn semantic_identity(owner: Option<TenantId>, reference: &ContentRef) -> Sha256 {
    let mut bytes = b"musteragent.content-semantic-identity.v1\0".to_vec();
    match owner {
        Some(owner) => {
            bytes.push(1);
            bytes.extend_from_slice(owner.into_uuid().as_bytes());
        }
        None => bytes.push(0),
    }
    bytes.extend_from_slice(&reference.sha256.into_bytes());
    bytes.extend_from_slice(&reference.byte_length.to_be_bytes());
    bytes.extend_from_slice(reference.media_type.as_str().as_bytes());
    Sha256::digest(bytes)
}

#[cfg(test)]
mod tests;
