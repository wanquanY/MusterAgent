//! PostgreSQL-backed index and persistence for `model-image@1` renditions.

use std::collections::BTreeMap;
use std::sync::Arc;

use musteragent_content_ref::{ContentRef, MediaType, Sha256};
use musteragent_identity::{ContentId, TenantId};
use musteragent_runtime_content::{
    ApplicationFuture, ContentStore, ContentStoreError, ModelImageEncodePriority,
    ModelImageEncoded, ModelImageEncoder, ModelImageRendition, ModelImageRenditionEntry,
    ModelImageRenditionError, ModelImageRenditionIntegrityReason, ModelImageRenditionProfile,
    ModelImageRenditions, PutContent, RenditionFlightCoordinator,
};
use musteragent_telemetry::DbCommitKind;
use sqlx::Row as _;

use crate::{PostgresContentStore, PostgresDatabaseRuntime};

const RENDITION_STATUS_READY: i16 = 1;
const RENDITION_STATUS_UNSUPPORTED: i16 = 2;
const RENDITION_STATUS_QUARANTINED: i16 = 3;
const CONTENT_STATE_READY: i16 = 2;
const MAX_DERIVED_REDERIVE_ATTEMPTS: u32 = 3;

/// Cloud implementation of [`ModelImageRenditions`].
///
/// Derived rendition bytes are stored in the same content store with
/// `ContentStoragePreference::ObjectStoreOnly` and `reclaimable_if_unreferenced`,
/// never inline in PostgreSQL.
#[derive(Clone)]
pub struct PostgresModelImageRenditions {
    database: PostgresDatabaseRuntime,
    content: PostgresContentStore,
    encoder: Arc<dyn ModelImageEncoder>,
    flights: Arc<RenditionFlightCoordinator>,
}

impl PostgresModelImageRenditions {
    #[must_use]
    pub fn new(
        database: impl Into<PostgresDatabaseRuntime>,
        content: PostgresContentStore,
        encoder: Arc<dyn ModelImageEncoder>,
    ) -> Self {
        Self {
            database: database.into(),
            content,
            encoder,
            flights: RenditionFlightCoordinator::new(),
        }
    }

    #[must_use]
    pub fn with_default_encoder(
        database: impl Into<PostgresDatabaseRuntime>,
        content: PostgresContentStore,
    ) -> Self {
        Self::new(
            database,
            content,
            Arc::new(musteragent_raster_image::ModelImageV1Encoder),
        )
    }

    /// Rebinds this index to another governed pool of the same process (for
    /// example the Worker's maintenance pool) while sharing the content store's
    /// object tier, cache, encoder, and single-flight coordinator.
    #[must_use]
    pub fn on_database(&self, database: impl Into<PostgresDatabaseRuntime>) -> Self {
        let database = database.into();
        Self {
            content: self.content.on_database(database.clone()),
            database,
            encoder: Arc::clone(&self.encoder),
            flights: Arc::clone(&self.flights),
        }
    }

    async fn quarantine_entry_by_id(
        &self,
        tenant_id: TenantId,
        source_content_id: ContentId,
        entry_id: uuid::Uuid,
        rendition_content_id: Option<ContentId>,
        reason: ModelImageRenditionIntegrityReason,
    ) -> Result<bool, ModelImageRenditionError> {
        let mut tx = self
            .database
            .write_unit_of_work(DbCommitKind::Content)
            .await
            .map_err(|_| ModelImageRenditionError::Unavailable)?;
        let result = sqlx::query(
            "UPDATE artifact.model_image_renditions
             SET status = $3,
                 quarantined_rendition_content_id = rendition_content_id,
                 rendition_content_id = NULL,
                 quarantine_reason = $4,
                 quarantined_at_ms = floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
             WHERE rendition_entry_id = $1
               AND tenant_id = $2
               AND status IN ($5, $6)",
        )
        .bind(entry_id)
        .bind(tenant_id.into_uuid())
        .bind(RENDITION_STATUS_QUARANTINED)
        .bind(reason.as_str())
        .bind(RENDITION_STATUS_READY)
        .bind(RENDITION_STATUS_UNSUPPORTED)
        .execute(&mut *tx)
        .await
        .map_err(|_| ModelImageRenditionError::Unavailable)?;
        tx.commit()
            .await
            .map_err(|_| ModelImageRenditionError::Unavailable)?;
        let quarantined = result.rows_affected() > 0;
        if quarantined {
            emit_integrity_violation(
                tenant_id,
                source_content_id,
                Some(entry_id),
                rendition_content_id,
                reason,
            );
        }
        Ok(quarantined)
    }

    async fn quarantine_active(
        &self,
        tenant_id: TenantId,
        source_content_id: ContentId,
        profile: ModelImageRenditionProfile,
        reason: ModelImageRenditionIntegrityReason,
    ) -> Result<bool, ModelImageRenditionError> {
        let mut tx = self
            .database
            .write_unit_of_work(DbCommitKind::Content)
            .await
            .map_err(|_| ModelImageRenditionError::Unavailable)?;
        let row = sqlx::query(
            "UPDATE artifact.model_image_renditions
             SET status = $4,
                 quarantined_rendition_content_id = rendition_content_id,
                 rendition_content_id = NULL,
                 quarantine_reason = $5,
                 quarantined_at_ms = floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
             WHERE tenant_id = $1
               AND source_content_id = $2
               AND profile = $3
               AND status IN ($6, $7)
             RETURNING rendition_entry_id, quarantined_rendition_content_id",
        )
        .bind(tenant_id.into_uuid())
        .bind(source_content_id.into_uuid())
        .bind(profile.as_str())
        .bind(RENDITION_STATUS_QUARANTINED)
        .bind(reason.as_str())
        .bind(RENDITION_STATUS_READY)
        .bind(RENDITION_STATUS_UNSUPPORTED)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|_| ModelImageRenditionError::Unavailable)?;
        tx.commit()
            .await
            .map_err(|_| ModelImageRenditionError::Unavailable)?;
        if let Some(row) = row {
            let entry_id: Option<uuid::Uuid> = row.try_get("rendition_entry_id").ok();
            let quarantined_rendition: Option<ContentId> = row
                .try_get::<Option<uuid::Uuid>, _>("quarantined_rendition_content_id")
                .ok()
                .flatten()
                .and_then(|id| ContentId::from_uuid(id).ok());
            emit_integrity_violation(
                tenant_id,
                source_content_id,
                entry_id,
                quarantined_rendition,
                reason,
            );
            return Ok(true);
        }
        Ok(false)
    }

    async fn record_quarantined_put_collision(
        &self,
        tenant_id: TenantId,
        source_content_id: ContentId,
        profile: ModelImageRenditionProfile,
        rendition_content_id: ContentId,
        reason: ModelImageRenditionIntegrityReason,
    ) {
        let entry_id = uuid::Uuid::now_v7();
        if let Ok(mut tx) = self
            .database
            .write_unit_of_work(DbCommitKind::Content)
            .await
        {
            let inserted = sqlx::query(
                "INSERT INTO artifact.model_image_renditions (
                     rendition_entry_id,
                     tenant_id,
                     source_content_id,
                     profile,
                     status,
                     rendition_content_id,
                     quarantined_rendition_content_id,
                     width,
                     height,
                     created_at_ms,
                     quarantine_reason,
                     quarantined_at_ms
                 )
                 SELECT
                     $1, $2, $3, $4, $5, NULL, $6, NULL, NULL,
                     floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint,
                     $7,
                     floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
                 WHERE EXISTS (
                     SELECT 1 FROM artifact.content_refs
                     WHERE tenant_id = $2 AND content_id = $3 AND state = $8
                 )",
            )
            .bind(entry_id)
            .bind(tenant_id.into_uuid())
            .bind(source_content_id.into_uuid())
            .bind(profile.as_str())
            .bind(RENDITION_STATUS_QUARANTINED)
            .bind(rendition_content_id.into_uuid())
            .bind(reason.as_str())
            .bind(CONTENT_STATE_READY)
            .execute(&mut *tx)
            .await;
            if inserted.is_ok() {
                let _ = tx.commit().await;
            }
        }
        emit_integrity_violation(
            tenant_id,
            source_content_id,
            Some(entry_id),
            Some(rendition_content_id),
            reason,
        );
    }

    async fn quarantined_count(
        &self,
        tenant_id: TenantId,
        source_content_id: ContentId,
        profile: ModelImageRenditionProfile,
    ) -> Result<u32, ModelImageRenditionError> {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*)
             FROM artifact.model_image_renditions
             WHERE tenant_id = $1
               AND source_content_id = $2
               AND profile = $3
               AND status = $4",
        )
        .bind(tenant_id.into_uuid())
        .bind(source_content_id.into_uuid())
        .bind(profile.as_str())
        .bind(RENDITION_STATUS_QUARANTINED)
        .fetch_one(self.database.pool())
        .await
        .map_err(|_| ModelImageRenditionError::Unavailable)?;
        Ok(u32::try_from(count.max(0)).unwrap_or(u32::MAX))
    }

    async fn handle_corrupt_lookup_row(
        &self,
        tenant_id: TenantId,
        source_content_id: ContentId,
        row: &sqlx::postgres::PgRow,
        reason: ModelImageRenditionIntegrityReason,
    ) {
        let entry_id: Option<uuid::Uuid> = row.try_get("rendition_entry_id").ok();
        let rendition_id: Option<ContentId> = row
            .try_get::<Option<uuid::Uuid>, _>("rendition_content_id")
            .ok()
            .flatten()
            .and_then(|id| ContentId::from_uuid(id).ok());
        if let Some(entry_id) = entry_id {
            match self
                .quarantine_entry_by_id(
                    tenant_id,
                    source_content_id,
                    entry_id,
                    rendition_id,
                    reason,
                )
                .await
            {
                Ok(true) => {}
                Ok(false) | Err(_) => {
                    emit_integrity_violation(
                        tenant_id,
                        source_content_id,
                        Some(entry_id),
                        rendition_id,
                        reason,
                    );
                }
            }
        } else {
            emit_integrity_violation(tenant_id, source_content_id, None, rendition_id, reason);
        }
    }

    async fn lookup_inner(
        &self,
        tenant_id: TenantId,
        source_content_id: ContentId,
        profile: ModelImageRenditionProfile,
    ) -> Result<Option<ModelImageRenditionEntry>, ModelImageRenditionError> {
        let row = sqlx::query(
            "SELECT r.rendition_entry_id,
                    r.status,
                    r.rendition_content_id,
                    r.width,
                    r.height,
                    rend.media_type,
                    rend.byte_length::text AS byte_length,
                    rend.content_hash
             FROM artifact.model_image_renditions AS r
             JOIN artifact.content_refs AS src
               ON src.content_id = r.source_content_id
              AND src.tenant_id = r.tenant_id
              AND src.state = $4
             LEFT JOIN artifact.content_refs AS rend
               ON rend.content_id = r.rendition_content_id
              AND rend.tenant_id = r.tenant_id
              AND rend.state = $4
             WHERE r.tenant_id = $1
               AND r.source_content_id = $2
               AND r.profile = $3
               AND r.status IN ($5, $6)",
        )
        .bind(tenant_id.into_uuid())
        .bind(source_content_id.into_uuid())
        .bind(profile.as_str())
        .bind(CONTENT_STATE_READY)
        .bind(RENDITION_STATUS_READY)
        .bind(RENDITION_STATUS_UNSUPPORTED)
        .fetch_optional(self.database.pool())
        .await
        .map_err(|_| ModelImageRenditionError::Unavailable)?;

        let Some(row) = row else {
            return Ok(None);
        };
        match decode_row(&row) {
            Ok(entry) => Ok(Some(entry)),
            Err(reason) => {
                self.handle_corrupt_lookup_row(tenant_id, source_content_id, &row, reason)
                    .await;
                Ok(None)
            }
        }
    }

    async fn lookup_batch_inner(
        &self,
        tenant_id: TenantId,
        source_content_ids: &[ContentId],
        profile: ModelImageRenditionProfile,
    ) -> Result<BTreeMap<ContentId, ModelImageRenditionEntry>, ModelImageRenditionError> {
        if source_content_ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let ids: Vec<uuid::Uuid> = source_content_ids.iter().map(|id| id.into_uuid()).collect();
        let rows = sqlx::query(
            "SELECT r.rendition_entry_id,
                    r.source_content_id,
                    r.status,
                    r.rendition_content_id,
                    r.width,
                    r.height,
                    rend.media_type,
                    rend.byte_length::text AS byte_length,
                    rend.content_hash
             FROM artifact.model_image_renditions AS r
             JOIN artifact.content_refs AS src
               ON src.content_id = r.source_content_id
              AND src.tenant_id = r.tenant_id
              AND src.state = $4
             LEFT JOIN artifact.content_refs AS rend
               ON rend.content_id = r.rendition_content_id
              AND rend.tenant_id = r.tenant_id
              AND rend.state = $4
             WHERE r.tenant_id = $1
               AND r.source_content_id = ANY($2::uuid[])
               AND r.profile = $3
               AND r.status IN ($5, $6)",
        )
        .bind(tenant_id.into_uuid())
        .bind(&ids)
        .bind(profile.as_str())
        .bind(CONTENT_STATE_READY)
        .bind(RENDITION_STATUS_READY)
        .bind(RENDITION_STATUS_UNSUPPORTED)
        .fetch_all(self.database.pool())
        .await
        .map_err(|_| ModelImageRenditionError::Unavailable)?;

        let mut out = BTreeMap::new();
        for row in &rows {
            let Ok(source_uuid) = row.try_get::<uuid::Uuid, _>("source_content_id") else {
                tracing::error!(
                    tenant_id = %tenant_id,
                    media.rendition.integrity_violation = 1u64,
                    reason = ModelImageRenditionIntegrityReason::CorruptRow.as_str(),
                    "corrupt source_content_id in model_image_renditions lookup batch"
                );
                continue;
            };
            let Ok(source_id) = ContentId::from_uuid(source_uuid) else {
                tracing::error!(
                    tenant_id = %tenant_id,
                    media.rendition.integrity_violation = 1u64,
                    reason = ModelImageRenditionIntegrityReason::CorruptRow.as_str(),
                    "invalid source_content_id UUID in model_image_renditions lookup batch"
                );
                continue;
            };
            match decode_row(row) {
                Ok(entry) => {
                    out.insert(source_id, entry);
                }
                Err(reason) => {
                    self.handle_corrupt_lookup_row(tenant_id, source_id, row, reason)
                        .await;
                }
            }
        }
        Ok(out)
    }

    async fn lookup_and_verify_existing(
        &self,
        tenant_id: TenantId,
        source: &ContentRef,
        profile: ModelImageRenditionProfile,
    ) -> Result<Option<ModelImageRenditionEntry>, ModelImageRenditionError> {
        let Some(existing) = self
            .lookup_inner(tenant_id, source.content_id, profile)
            .await?
        else {
            return Ok(None);
        };
        if let ModelImageRenditionEntry::Ready(ref rendition) = existing
            && rendition.content_ref.content_id != source.content_id
        {
            match self.content.read(tenant_id, &rendition.content_ref).await {
                Ok(_) => return Ok(Some(existing)),
                Err(err) => {
                    let content_err: ContentStoreError = err;
                    if let Some(reason) =
                        ModelImageRenditionIntegrityReason::from_rendition_content_error(
                            content_err,
                        )
                    {
                        let _ = self
                            .quarantine_active(tenant_id, source.content_id, profile, reason)
                            .await?;
                        return Ok(None);
                    }
                    return Err(ModelImageRenditionError::from_rendition_content_error(
                        content_err,
                    ));
                }
            }
        }
        Ok(Some(existing))
    }

    async fn ensure_inner(
        &self,
        tenant_id: TenantId,
        source: &ContentRef,
        profile: ModelImageRenditionProfile,
        priority: ModelImageEncodePriority,
    ) -> Result<ModelImageRenditionEntry, ModelImageRenditionError> {
        if let Some(existing) = self
            .lookup_and_verify_existing(tenant_id, source, profile)
            .await?
        {
            return Ok(existing);
        }

        self.flights
            .run(tenant_id, source.content_id, profile, || async {
                self.ensure_single_flight(tenant_id, source, profile, priority)
                    .await
            })
            .await
    }

    async fn ensure_single_flight(
        &self,
        tenant_id: TenantId,
        source: &ContentRef,
        profile: ModelImageRenditionProfile,
        priority: ModelImageEncodePriority,
    ) -> Result<ModelImageRenditionEntry, ModelImageRenditionError> {
        if let Some(existing) = self
            .lookup_and_verify_existing(tenant_id, source, profile)
            .await?
        {
            return Ok(existing);
        }

        let content = self.content.clone();
        let source_for_read = source.clone();
        let encoded = self
            .encoder
            .encode(
                profile,
                source,
                priority,
                Box::new(move || {
                    Box::pin(async move {
                        content
                            .read(tenant_id, &source_for_read)
                            .await
                            .map_err(ModelImageRenditionError::from_source_content_error)
                    })
                }),
            )
            .await?;

        let (status, rendition_id, width, height, stored_new_rendition) = match encoded {
            ModelImageEncoded::SameAsSource { width, height } => (
                RENDITION_STATUS_READY,
                Some(source.content_id),
                Some(i32::try_from(width).map_err(|_| ModelImageRenditionError::Corrupt)?),
                Some(i32::try_from(height).map_err(|_| ModelImageRenditionError::Corrupt)?),
                None,
            ),
            ModelImageEncoded::Encoded {
                media_type,
                bytes,
                width,
                height,
            } => {
                let sha256 = Sha256::digest(&bytes);
                let base_generation = self
                    .quarantined_count(tenant_id, source.content_id, profile)
                    .await?;
                let mut stored = None;
                for offset in 0..MAX_DERIVED_REDERIVE_ATTEMPTS {
                    let generation = base_generation.saturating_add(offset);
                    let rendition_id = derive_rendition_content_id(
                        tenant_id,
                        source.content_id,
                        profile,
                        &media_type,
                        sha256,
                        generation,
                    )?;
                    match self
                        .content
                        .put_reclaimable_object_store_only(
                            rendition_id,
                            PutContent {
                                tenant_id,
                                media_type: media_type.clone(),
                                bytes: bytes.clone(),
                            },
                        )
                        .await
                    {
                        Ok(content_ref) => {
                            stored = Some(content_ref);
                            break;
                        }
                        Err(error) => {
                            let content_err: ContentStoreError = error.into();
                            if let Some(reason) =
                                ModelImageRenditionIntegrityReason::from_rendition_content_error(
                                    content_err,
                                )
                            {
                                self.record_quarantined_put_collision(
                                    tenant_id,
                                    source.content_id,
                                    profile,
                                    rendition_id,
                                    reason,
                                )
                                .await;
                                continue;
                            }
                            return Err(ModelImageRenditionError::from_rendition_content_error(
                                content_err,
                            ));
                        }
                    }
                }
                let stored = stored.ok_or(ModelImageRenditionError::Corrupt)?;
                let stored_id = stored.content_id;
                (
                    RENDITION_STATUS_READY,
                    Some(stored_id),
                    Some(i32::try_from(width).map_err(|_| ModelImageRenditionError::Corrupt)?),
                    Some(i32::try_from(height).map_err(|_| ModelImageRenditionError::Corrupt)?),
                    Some(stored),
                )
            }
            ModelImageEncoded::Unsupported => {
                (RENDITION_STATUS_UNSUPPORTED, None, None, None, None)
            }
        };

        let mut tx = self
            .database
            .write_unit_of_work(DbCommitKind::Content)
            .await
            .map_err(|_| ModelImageRenditionError::Unavailable)?;

        // Lock the source content row in share mode so this insert strictly
        // serializes with `ContentStore::delete` and `tombstone_in_transaction`
        // (both take `FOR UPDATE` on the same row). If the source was deleted
        // or tombstoned while we were encoding, refuse to index and delete the
        // just-stored rendition bytes.
        let source_state: Option<i16> = sqlx::query_scalar(
            "SELECT state
             FROM artifact.content_refs
             WHERE tenant_id = $1 AND content_id = $2
             FOR SHARE",
        )
        .bind(tenant_id.into_uuid())
        .bind(source.content_id.into_uuid())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|_| ModelImageRenditionError::Unavailable)?;

        if source_state != Some(CONTENT_STATE_READY) {
            let _ = tx.rollback().await;
            if let Some(ref stored) = stored_new_rendition {
                let _ = self.content.delete(tenant_id, stored).await;
            }
            return Err(ModelImageRenditionError::NotFound);
        }

        let entry_id = uuid::Uuid::now_v7();
        let insert = sqlx::query(
            "INSERT INTO artifact.model_image_renditions (
                 rendition_entry_id,
                 tenant_id,
                 source_content_id,
                 profile,
                 status,
                 rendition_content_id,
                 width,
                 height,
                 created_at_ms
             )
             SELECT
                 $1, $2, $3, $4, $5, $6, $7, $8,
                 floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
             WHERE EXISTS (
                 SELECT 1 FROM artifact.content_refs
                 WHERE tenant_id = $2 AND content_id = $3 AND state = $9
             )
             ON CONFLICT (tenant_id, source_content_id, profile)
             WHERE status IN (1, 2)
             DO NOTHING",
        )
        .bind(entry_id)
        .bind(tenant_id.into_uuid())
        .bind(source.content_id.into_uuid())
        .bind(profile.as_str())
        .bind(status)
        .bind(rendition_id.map(ContentId::into_uuid))
        .bind(width)
        .bind(height)
        .bind(CONTENT_STATE_READY)
        .execute(&mut *tx)
        .await;

        match insert {
            Ok(_) => {
                tx.commit()
                    .await
                    .map_err(|_| ModelImageRenditionError::Unavailable)?;
            }
            Err(error) if is_foreign_key_violation(&error) => {
                let _ = tx.rollback().await;
                if let Some(ref stored) = stored_new_rendition {
                    let _ = self.content.delete(tenant_id, stored).await;
                }
                return Err(ModelImageRenditionError::NotFound);
            }
            Err(_) => {
                let _ = tx.rollback().await;
                if let Some(ref stored) = stored_new_rendition {
                    let _ = self.content.delete(tenant_id, stored).await;
                }
                return Err(ModelImageRenditionError::Unavailable);
            }
        }

        match self
            .lookup_inner(tenant_id, source.content_id, profile)
            .await?
        {
            Some(entry) => {
                if let Some(ref stored) = stored_new_rendition {
                    let winner_matches = matches!(
                        &entry,
                        ModelImageRenditionEntry::Ready(r)
                            if r.content_ref.content_id == stored.content_id
                    );
                    if !winner_matches {
                        let _ = self.content.delete(tenant_id, stored).await;
                    }
                }
                Ok(entry)
            }
            None => {
                if let Some(ref stored) = stored_new_rendition {
                    let _ = self.content.delete(tenant_id, stored).await;
                }
                Err(ModelImageRenditionError::NotFound)
            }
        }
    }
}

impl ModelImageRenditions for PostgresModelImageRenditions {
    fn ensure_with_priority<'a>(
        &'a self,
        tenant_id: TenantId,
        source: &'a ContentRef,
        profile: ModelImageRenditionProfile,
        priority: ModelImageEncodePriority,
    ) -> ApplicationFuture<'a, Result<ModelImageRenditionEntry, ModelImageRenditionError>> {
        Box::pin(self.ensure_inner(tenant_id, source, profile, priority))
    }

    fn lookup<'a>(
        &'a self,
        tenant_id: TenantId,
        source_content_id: ContentId,
        profile: ModelImageRenditionProfile,
    ) -> ApplicationFuture<'a, Result<Option<ModelImageRenditionEntry>, ModelImageRenditionError>>
    {
        Box::pin(self.lookup_inner(tenant_id, source_content_id, profile))
    }

    fn lookup_batch<'a>(
        &'a self,
        tenant_id: TenantId,
        source_content_ids: &'a [ContentId],
        profile: ModelImageRenditionProfile,
    ) -> ApplicationFuture<
        'a,
        Result<BTreeMap<ContentId, ModelImageRenditionEntry>, ModelImageRenditionError>,
    > {
        Box::pin(self.lookup_batch_inner(tenant_id, source_content_ids, profile))
    }

    fn quarantine<'a>(
        &'a self,
        tenant_id: TenantId,
        source_content_id: ContentId,
        profile: ModelImageRenditionProfile,
        reason: ModelImageRenditionIntegrityReason,
    ) -> ApplicationFuture<'a, Result<bool, ModelImageRenditionError>> {
        Box::pin(self.quarantine_active(tenant_id, source_content_id, profile, reason))
    }
}

fn emit_integrity_violation(
    tenant_id: TenantId,
    source_content_id: ContentId,
    rendition_entry_id: Option<uuid::Uuid>,
    rendition_content_id: Option<ContentId>,
    reason: ModelImageRenditionIntegrityReason,
) {
    tracing::error!(
        tenant_id = %tenant_id,
        source_content_id = %source_content_id,
        rendition_entry_id = ?rendition_entry_id,
        rendition_content_id = ?rendition_content_id,
        media.rendition.integrity_violation = 1u64,
        reason = reason.as_str(),
        "quarantined corrupt derived model image rendition"
    );
}

fn decode_row(
    row: &sqlx::postgres::PgRow,
) -> Result<ModelImageRenditionEntry, ModelImageRenditionIntegrityReason> {
    let status: i16 = row
        .try_get("status")
        .map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?;
    match status {
        RENDITION_STATUS_UNSUPPORTED => Ok(ModelImageRenditionEntry::Unsupported),
        RENDITION_STATUS_READY => {
            let rendition_uuid: Option<uuid::Uuid> = row
                .try_get("rendition_content_id")
                .map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?;
            let media_type: Option<String> = row
                .try_get("media_type")
                .map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?;
            let byte_length: Option<String> = row
                .try_get("byte_length")
                .map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?;
            let content_hash: Option<Vec<u8>> = row
                .try_get("content_hash")
                .map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?;
            let width: Option<i32> = row
                .try_get("width")
                .map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?;
            let height: Option<i32> = row
                .try_get("height")
                .map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?;

            let (Some(rendition_uuid), Some(width), Some(height)) = (rendition_uuid, width, height)
            else {
                return Err(ModelImageRenditionIntegrityReason::CorruptRow);
            };
            let (Some(media_type), Some(byte_length), Some(content_hash)) =
                (media_type, byte_length, content_hash)
            else {
                return Err(ModelImageRenditionIntegrityReason::MissingRenditionContent);
            };

            let content_ref = ContentRef {
                content_id: ContentId::from_uuid(rendition_uuid)
                    .map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?,
                media_type: MediaType::new(media_type)
                    .map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?,
                byte_length: byte_length
                    .parse()
                    .map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?,
                sha256: Sha256::from_bytes(&content_hash)
                    .map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?,
            };
            let width =
                u32::try_from(width).map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?;
            let height = u32::try_from(height)
                .map_err(|_| ModelImageRenditionIntegrityReason::CorruptRow)?;
            if width == 0 || height == 0 {
                return Err(ModelImageRenditionIntegrityReason::CorruptRow);
            }
            Ok(ModelImageRenditionEntry::Ready(ModelImageRendition {
                content_ref,
                width,
                height,
            }))
        }
        _ => Err(ModelImageRenditionIntegrityReason::CorruptRow),
    }
}

fn derive_rendition_content_id(
    tenant_id: TenantId,
    source_content_id: ContentId,
    profile: ModelImageRenditionProfile,
    media_type: &MediaType,
    sha256: Sha256,
    generation: u32,
) -> Result<ContentId, ModelImageRenditionError> {
    let name = if generation == 0 {
        format!(
            "model-image-rendition/1:{source_content_id}:{}:{}:{sha256}",
            profile.as_str(),
            media_type.as_str()
        )
    } else {
        format!(
            "model-image-rendition/1:{source_content_id}:{}:{}:{sha256}:g{generation}",
            profile.as_str(),
            media_type.as_str()
        )
    };
    ContentId::from_uuid(uuid::Uuid::new_v5(&tenant_id.into_uuid(), name.as_bytes()))
        .map_err(|_| ModelImageRenditionError::Corrupt)
}

fn is_foreign_key_violation(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(sqlx::error::DatabaseError::code)
        .is_some_and(|code| code == "23503")
}
