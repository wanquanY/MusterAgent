//! What a ContextPlan records about its canonical model request.
//!
//! Planner request bytes are never stored: a dispatched request is never
//! re-sent, recovery closes the in-flight call and re-plans, and every reader
//! of the old stored copy only re-read the request it had just written. The
//! plan row keeps exactly what `begin_model` compares: the digest and length of
//! the exact bytes (same Attempt) and the logical fingerprint (a takeover's
//! re-plan of the same request under a new Attempt).
use std::sync::Arc;

use musteragent_content_ref::{ContentRef, MediaType, Sha256};
use musteragent_identity::{ContentId, InvocationId};
use musteragent_runtime_model::{CanonicalModelRequest, MODEL_REQUEST_MEDIA_TYPE};

use crate::{ContextCodec, ContextPlanError};

/// Identity of one encoded canonical model request.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct ModelRequestRecord {
    /// SHA-256 of the exact `CanonicalJsonContextCodec` bytes.
    pub sha256: Sha256,
    pub byte_length: u64,
    /// `N` of the `musteragent.canonical-model-request.vN` schema that produced
    /// the bytes (2..=9).
    pub codec_version: u8,
    /// SHA-256 of the request without its physical Attempt fields (and the
    /// legacy per-Attempt deadline). A takeover re-plans the same logical
    /// request under a new Attempt and must reproduce this value.
    pub logical_sha256: Sha256,
}

impl ModelRequestRecord {
    /// Derives the record from the exact canonical bytes the planner encoded.
    pub fn from_canonical_bytes(
        codec: &dyn ContextCodec,
        bytes: &[u8],
    ) -> Result<Self, ContextPlanError> {
        let (codec_version, logical_sha256) =
            crate::plan_checksum::logical_request_fingerprint(codec, bytes)?;
        Ok(Self {
            sha256: Sha256::digest(bytes),
            byte_length: u64::try_from(bytes.len()).map_err(|_| ContextPlanError::invariant())?,
            codec_version,
            logical_sha256,
        })
    }

    /// The deterministic, non-resolvable `ContentRef` naming this request in
    /// the ContextSnapshot, the ModelIteration and the Ledger. No Content
    /// Store row exists for it: it identifies the request, it grants no read.
    /// The derivation is the one maintenance requests already use.
    pub fn content_ref(&self, invocation_id: InvocationId) -> Result<ContentRef, ContextPlanError> {
        Ok(ContentRef {
            content_id: ContentId::from_uuid(uuid::Uuid::new_v5(
                &invocation_id.into_uuid(),
                &self.sha256.into_bytes(),
            ))
            .map_err(|_| ContextPlanError::invariant())?,
            media_type: MediaType::new(MODEL_REQUEST_MEDIA_TYPE)
                .map_err(|_| ContextPlanError::invariant())?,
            byte_length: self.byte_length,
            sha256: self.sha256,
        })
    }

    /// True when `reference` is this record's non-resolvable identity.
    #[must_use]
    pub fn names(&self, invocation_id: InvocationId, reference: &ContentRef) -> bool {
        self.content_ref(invocation_id)
            .is_ok_and(|expected| &expected == reference)
    }
}

/// The in-memory request a ContextPlan seals, carried to the plan store so no
/// commit or begin reads a stored copy back.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedModelRequest {
    pub request: Arc<CanonicalModelRequest>,
    pub record: ModelRequestRecord,
}

impl PlannedModelRequest {
    /// Encodes `request` once; returns the planned request and its bytes.
    pub fn encode(
        codec: &dyn ContextCodec,
        request: Arc<CanonicalModelRequest>,
    ) -> Result<(Self, Vec<u8>), ContextPlanError> {
        let bytes = codec.encode_model_request(&request)?;
        let record = ModelRequestRecord::from_canonical_bytes(codec, &bytes)?;
        Ok((Self { request, record }, bytes))
    }
}
