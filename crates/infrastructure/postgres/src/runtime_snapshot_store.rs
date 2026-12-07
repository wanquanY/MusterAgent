//! The Runtime Snapshot store.
//!
//! This module is the only reader and writer of encoded Snapshot parts. A Run's
//! Snapshot is a content-addressed body shared by every Run of the same Agent
//! version and inputs (`capability.runtime_snapshot_bodies`) plus the Run's own
//! envelope on its `capability.runtime_snapshots` row. A reader selects the
//! Snapshot's identity (`runtime_snapshot_id`, `content_hash`) under its own
//! fence and calls [`load_sealed_snapshot`] once per Attempt; the decoded value
//! is passed to every port as `Arc<SealedRunSnapshot>`. Process memory holds
//! verified body bytes by body digest and decoded Snapshots by row identity
//! ([`SnapshotCaches`]), both immutable, so a later Run of a warm worker reads
//! only its small envelope and a repeated read of one Run reads nothing.

use std::sync::Arc;

use musteragent_content_ref::Sha256;
use musteragent_context::RuntimeSnapshotDecoder;
use musteragent_identity::{RunId, RuntimeSnapshotId, TenantId};
use musteragent_persistence_codec::{SnapshotOpenError, open_snapshot_bytes};
use musteragent_runtime_snapshot::{
    EncodedSnapshotParts, SealedRunSnapshot, SealedSnapshotRef, SnapshotBodyKey, SnapshotCaches,
};
use sqlx::{PgConnection, Row};

#[derive(Debug, thiserror::Error)]
pub enum SnapshotStoreError {
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error("Runtime Snapshot row is absent")]
    Missing,
    #[error("Runtime Snapshot payload was erased")]
    Erased,
    #[error("Runtime Snapshot parts are corrupt")]
    Corrupt,
    #[error("Runtime Snapshot content violates the sealed contract")]
    Contract,
}

impl SnapshotStoreError {
    /// Only a database failure can succeed on retry; everything else is a
    /// fact about the stored Snapshot.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Database(_))
    }

    /// The Runtime error a port reports for this failure.
    #[must_use]
    pub const fn error_code(&self) -> musteragent_runtime_contract::ErrorCode {
        match self {
            Self::Database(_) => musteragent_runtime_contract::ErrorCode::DependencyUnavailable,
            Self::Missing | Self::Erased | Self::Corrupt | Self::Contract => {
                musteragent_runtime_contract::ErrorCode::InternalInvariantViolated
            }
        }
    }
}

impl From<SnapshotOpenError> for SnapshotStoreError {
    fn from(error: SnapshotOpenError) -> Self {
        match error {
            SnapshotOpenError::Parts(_) | SnapshotOpenError::Digest => Self::Corrupt,
        }
    }
}

impl From<SnapshotStoreError> for sqlx::Error {
    fn from(error: SnapshotStoreError) -> Self {
        match error {
            SnapshotStoreError::Database(error) => error,
            other => sqlx::Error::Decode(Box::new(other)),
        }
    }
}

/// A Run's decoded, sealed Snapshot named by a fenced row the caller selected.
/// The Snapshot is decoded at most once per process; every later call for the
/// same row returns the same value without a statement.
pub async fn load_sealed_snapshot(
    connection: &mut PgConnection,
    decoder: &dyn RuntimeSnapshotDecoder,
    reference: SealedSnapshotRef,
) -> Result<Arc<SealedRunSnapshot>, SnapshotStoreError> {
    let caches = SnapshotCaches::global();
    if let Some(sealed) = caches.sealed(&reference) {
        return Ok(sealed);
    }
    let (body, envelope) = load_parts(connection, reference).await?;
    let canonical = open_snapshot_bytes(reference.content_hash, &body, &envelope)?;
    let content = decoder
        .decode_runtime_snapshot(&canonical)
        .map_err(|_| SnapshotStoreError::Corrupt)?;
    let sealed =
        SealedRunSnapshot::new(reference, content).map_err(|_| SnapshotStoreError::Contract)?;
    Ok(caches.keep_sealed(sealed, canonical.len()))
}

/// A Snapshot an Attempt already loaded, named by its reference: served from
/// process memory, and read through a pooled connection only when the value
/// was evicted since.
pub async fn sealed_snapshot(
    pool: &sqlx::PgPool,
    decoder: &dyn RuntimeSnapshotDecoder,
    reference: SealedSnapshotRef,
) -> Result<Arc<SealedRunSnapshot>, SnapshotStoreError> {
    if let Some(sealed) = SnapshotCaches::global().sealed(&reference) {
        return Ok(sealed);
    }
    let mut connection = pool.acquire().await?;
    load_sealed_snapshot(&mut connection, decoder, reference).await
}

/// The verified canonical encoding of a Snapshot that is not an interactive
/// Runtime Snapshot (such as maintenance Snapshots that have their own codec)
/// or that a replay audit inspects byte for byte.
pub async fn load_snapshot_bytes(
    connection: &mut PgConnection,
    reference: SealedSnapshotRef,
) -> Result<Vec<u8>, SnapshotStoreError> {
    let (body, envelope) = load_parts(connection, reference).await?;
    Ok(open_snapshot_bytes(
        reference.content_hash,
        &body,
        &envelope,
    )?)
}

/// The identity of a Run's Snapshot, without a fence. Readers that hold a
/// fence select these columns in their fenced statement instead.
pub async fn sealed_snapshot_ref_of_run(
    connection: &mut PgConnection,
    tenant_id: TenantId,
    run_id: RunId,
) -> Result<SealedSnapshotRef, SnapshotStoreError> {
    let row = sqlx::query(
        "SELECT runtime_snapshot_id, content_hash, body_sha256
         FROM capability.runtime_snapshots
         WHERE tenant_id = $1 AND run_id = $2",
    )
    .bind(tenant_id.into_uuid())
    .bind(run_id.into_uuid())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(SnapshotStoreError::Missing)?;
    sealed_snapshot_ref(tenant_id, &row, SnapshotColumns::PLAIN)
}

/// Names of the Snapshot identity columns in a reader's fenced statement.
///
/// The body column is part of the identity on purpose: a row whose body
/// reference is NULL was erased, and the reader gets [`SnapshotStoreError::Erased`]
/// from its own statement before any process memory is consulted.
#[derive(Debug, Copy, Clone)]
pub struct SnapshotColumns {
    pub id: &'static str,
    pub hash: &'static str,
    pub body: &'static str,
}

impl SnapshotColumns {
    /// `runtime_snapshot_id`, `content_hash`, `body_sha256`.
    pub const PLAIN: Self = Self {
        id: "runtime_snapshot_id",
        hash: "content_hash",
        body: "body_sha256",
    };
}

/// Reads a Snapshot identity a caller selected under its own fence.
pub fn sealed_snapshot_ref(
    tenant_id: TenantId,
    row: &sqlx::postgres::PgRow,
    columns: SnapshotColumns,
) -> Result<SealedSnapshotRef, SnapshotStoreError> {
    if row.try_get::<Option<Vec<u8>>, _>(columns.body)?.is_none() {
        return Err(SnapshotStoreError::Erased);
    }
    let runtime_snapshot_id = RuntimeSnapshotId::from_uuid(row.try_get(columns.id)?)
        .map_err(|_| SnapshotStoreError::Corrupt)?;
    let content_hash = Sha256::from_bytes(row.try_get::<Vec<u8>, _>(columns.hash)?)
        .map_err(|_| SnapshotStoreError::Corrupt)?;
    Ok(SealedSnapshotRef {
        tenant_id,
        runtime_snapshot_id,
        content_hash,
    })
}

/// The per-Run row that names its shared body. Every column of the envelope
/// row except the parts is the caller's (admission writes the grant proof
/// columns beside it).
pub struct SnapshotEnvelopeRow<'a> {
    pub runtime_snapshot_id: RuntimeSnapshotId,
    pub tenant_id: TenantId,
    pub conversation_id: uuid::Uuid,
    pub run_id: RunId,
    pub schema_version: &'a str,
    pub created_at_ms: i64,
    pub parts: &'a EncodedSnapshotParts,
    pub execution_grant_proof_schema: Option<&'a str>,
    pub execution_grant_proof: Option<&'a [u8]>,
    pub execution_grant_proof_hash: Option<Vec<u8>>,
    pub execution_grant_claims_hash: Option<Vec<u8>>,
    pub requires_model_routing_reader: bool,
}

/// Writes a Run's Snapshot: its body if no Run of the tenant stored it yet,
/// and its envelope row, in one statement.
pub async fn insert_runtime_snapshot(
    connection: &mut PgConnection,
    row: SnapshotEnvelopeRow<'_>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "WITH body AS (
             INSERT INTO capability.runtime_snapshot_bodies (
                 tenant_id, body_sha256, encoded_snapshot_body, created_at_ms
             ) VALUES ($2, $14, $15, $8)
             ON CONFLICT (tenant_id, body_sha256) DO NOTHING
         )
         INSERT INTO capability.runtime_snapshots (
             runtime_snapshot_id, tenant_id, conversation_id, run_id,
             schema_version, content_hash, body_sha256, encoded_snapshot_envelope,
             created_at_ms, execution_grant_proof_schema, execution_grant_proof,
             execution_grant_proof_hash, execution_grant_claims_hash,
             requires_model_routing_reader
         ) VALUES ($1, $2, $3, $4, $5, $6, $14, $7, $8, $9, $10, $11, $12, $13)",
    )
    .bind(row.runtime_snapshot_id.into_uuid())
    .bind(row.tenant_id.into_uuid())
    .bind(row.conversation_id)
    .bind(row.run_id.into_uuid())
    .bind(row.schema_version)
    .bind(row.parts.content_hash.into_bytes().to_vec())
    .bind(row.parts.envelope.as_slice())
    .bind(row.created_at_ms)
    .bind(row.execution_grant_proof_schema)
    .bind(row.execution_grant_proof)
    .bind(row.execution_grant_proof_hash)
    .bind(row.execution_grant_claims_hash)
    .bind(row.requires_model_routing_reader)
    .bind(row.parts.body_sha256.into_bytes().to_vec())
    .bind(row.parts.body.as_slice())
    .execute(&mut *connection)
    .await?;
    Ok(())
}

/// Retains the tenant-owned content a Snapshot's body names (its prompt
/// sections) under that body, once for every Run that shares it. The caller
/// has locked the content rows ready in the same transaction.
pub async fn retain_body_sources(
    connection: &mut PgConnection,
    tenant_id: TenantId,
    runtime_snapshot_id: RuntimeSnapshotId,
    content_ids: &[uuid::Uuid],
) -> Result<(), SnapshotStoreError> {
    let body: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT body_sha256 FROM capability.runtime_snapshots
         WHERE runtime_snapshot_id = $1 AND tenant_id = $2",
    )
    .bind(runtime_snapshot_id.into_uuid())
    .bind(tenant_id.into_uuid())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(SnapshotStoreError::Missing)?;
    let body = body.ok_or(SnapshotStoreError::Erased)?;
    sqlx::query(
        "INSERT INTO capability.runtime_snapshot_body_content_references (
             tenant_id, body_sha256, content_id
         )
         SELECT $1, $2, content_id FROM unnest($3::uuid[]) AS source(content_id)
         ON CONFLICT DO NOTHING",
    )
    .bind(tenant_id.into_uuid())
    .bind(body)
    .bind(content_ids)
    .execute(&mut *connection)
    .await?;
    Ok(())
}

/// Erases the private payload of covered Runs' Snapshots (the work-item
/// privacy erasure) and deletes the bodies no Snapshot of the tenant names any
/// longer, in the caller's erasure transaction.
pub async fn erase_run_snapshots(
    connection: &mut PgConnection,
    tenant_id: uuid::Uuid,
    run_ids: &[uuid::Uuid],
    erasure_job_id: uuid::Uuid,
) -> Result<(), sqlx::Error> {
    let bodies: Vec<Vec<u8>> = sqlx::query_scalar(
        "WITH covered AS (
             SELECT runtime_snapshot_id, body_sha256 FROM capability.runtime_snapshots
             WHERE tenant_id = $1 AND run_id = ANY($2) AND erasure_job_id IS NULL
             FOR UPDATE
         ), erased AS (
             UPDATE capability.runtime_snapshots AS snapshot
             SET encoded_snapshot = NULL, body_sha256 = NULL, encoded_snapshot_envelope = NULL,
                 execution_grant_proof_schema = NULL, execution_grant_proof = NULL,
                 execution_grant_proof_hash = NULL, execution_grant_claims_hash = NULL,
                 erasure_job_id = $3
             FROM covered
             WHERE snapshot.runtime_snapshot_id = covered.runtime_snapshot_id
             RETURNING snapshot.runtime_snapshot_id
         )
         SELECT DISTINCT covered.body_sha256 FROM covered
         JOIN erased USING (runtime_snapshot_id)",
    )
    .bind(tenant_id)
    .bind(run_ids)
    .bind(erasure_job_id)
    .fetch_all(&mut *connection)
    .await?;
    if !bodies.is_empty() {
        sqlx::query(
            "DELETE FROM capability.runtime_snapshot_bodies AS body
             WHERE body.tenant_id = $1 AND body.body_sha256 = ANY($2)
               AND NOT EXISTS (
                   SELECT 1 FROM capability.runtime_snapshots AS snapshot
                   WHERE snapshot.tenant_id = body.tenant_id
                     AND snapshot.body_sha256 = body.body_sha256
               )",
        )
        .bind(tenant_id)
        .bind(&bodies)
        .execute(&mut *connection)
        .await?;
    }
    if let Ok(tenant) = TenantId::from_uuid(tenant_id) {
        SnapshotCaches::global().forget_tenant(tenant);
    }
    Ok(())
}

async fn load_parts(
    connection: &mut PgConnection,
    reference: SealedSnapshotRef,
) -> Result<(Arc<Vec<u8>>, Vec<u8>), SnapshotStoreError> {
    let row = sqlx::query(
        "SELECT body_sha256, encoded_snapshot_envelope
         FROM capability.runtime_snapshots
         WHERE runtime_snapshot_id = $1 AND tenant_id = $2 AND content_hash = $3",
    )
    .bind(reference.runtime_snapshot_id.into_uuid())
    .bind(reference.tenant_id.into_uuid())
    .bind(reference.content_hash.into_bytes().to_vec())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(SnapshotStoreError::Missing)?;
    let Some(body_sha256) = row.try_get::<Option<Vec<u8>>, _>("body_sha256")? else {
        return Err(SnapshotStoreError::Erased);
    };
    let envelope: Vec<u8> = row
        .try_get::<Option<Vec<u8>>, _>("encoded_snapshot_envelope")?
        .ok_or(SnapshotStoreError::Erased)?;
    let key = SnapshotBodyKey {
        tenant_id: reference.tenant_id,
        body_sha256: Sha256::from_bytes(body_sha256).map_err(|_| SnapshotStoreError::Corrupt)?,
    };
    let caches = SnapshotCaches::global();
    if let Some(body) = caches.body(&key) {
        return Ok((body, envelope));
    }
    let body: Vec<u8> = sqlx::query_scalar(
        "SELECT encoded_snapshot_body FROM capability.runtime_snapshot_bodies
         WHERE tenant_id = $1 AND body_sha256 = $2",
    )
    .bind(key.tenant_id.into_uuid())
    .bind(key.body_sha256.into_bytes().to_vec())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(SnapshotStoreError::Corrupt)?;
    if Sha256::digest(&body) != key.body_sha256 {
        return Err(SnapshotStoreError::Corrupt);
    }
    Ok((caches.keep_body(key, body), envelope))
}

/// Fixture access for tests that inspect or rewrite a stored Snapshot. Not
/// compiled into production builds.
#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    use sqlx::PgPool;
    use uuid::Uuid;

    /// The canonical encoding of a Run's stored Snapshot, rebuilt from its
    /// body and envelope without verification (a test may have forged it).
    pub async fn encoded_snapshot_by_run_id(
        pool: &PgPool,
        run_id: Uuid,
    ) -> Result<Vec<u8>, sqlx::Error> {
        encoded(pool, "snapshot.run_id = $1", run_id).await
    }

    pub async fn encoded_snapshot_by_runtime_snapshot_id(
        pool: &PgPool,
        runtime_snapshot_id: Uuid,
    ) -> Result<Vec<u8>, sqlx::Error> {
        encoded(
            pool,
            "snapshot.runtime_snapshot_id = $1",
            runtime_snapshot_id,
        )
        .await
    }

    async fn encoded(pool: &PgPool, predicate: &str, id: Uuid) -> Result<Vec<u8>, sqlx::Error> {
        let (body, envelope): (Vec<u8>, Vec<u8>) = sqlx::query_as(&format!(
            "SELECT body.encoded_snapshot_body, snapshot.encoded_snapshot_envelope
             FROM capability.runtime_snapshots AS snapshot
             JOIN capability.runtime_snapshot_bodies AS body
               ON body.tenant_id = snapshot.tenant_id AND body.body_sha256 = snapshot.body_sha256
             WHERE {predicate}"
        ))
        .bind(id)
        .fetch_one(pool)
        .await?;
        musteragent_persistence_codec::assemble_snapshot_parts(&body, &envelope)
            .map_err(|error| sqlx::Error::Decode(Box::new(error)))
    }
}
