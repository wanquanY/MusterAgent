//! Body and envelope of a sealed Runtime Snapshot at the wire level.
//!
//! A canonical Snapshot encoding is a sequence of top-level protobuf fields in
//! ascending field-number order. The envelope takes the fields that hold a
//! Run's own values; the body takes every other field. Because the two sets are
//! disjoint and each part keeps ascending order, merging the parts by field
//! number rebuilds the canonical encoding byte for byte, so the Run's
//! `content_hash` (the digest of that encoding) is unchanged by storage and no
//! re-encoding is needed to verify it.

use musteragent_content_ref::Sha256;
use musteragent_runtime_snapshot::EncodedSnapshotParts;
use thiserror::Error;

/// Top-level `RuntimeSnapshotContent` fields that hold a Run's own values: the
/// primary route with its fallback candidates (4) and the auxiliary routes
/// (15), each bound to the Run's credential grant refs.
pub const RUNTIME_SNAPSHOT_ENVELOPE_FIELDS: [u32; 2] = [4, 15];

#[derive(Debug, Copy, Clone, Eq, PartialEq, Error)]
pub enum SnapshotPartsError {
    #[error("Snapshot encoding is not well-formed protobuf")]
    Malformed,
    #[error("Snapshot encoding is not in canonical field order")]
    NotCanonical,
    #[error("Snapshot body and envelope share a field")]
    Overlap,
    #[error("Snapshot body is empty")]
    EmptyBody,
}

#[derive(Debug, Error)]
pub enum SnapshotOpenError {
    #[error(transparent)]
    Parts(#[from] SnapshotPartsError),
    #[error("Snapshot parts do not rebuild the sealed content hash")]
    Digest,
}

/// Splits an interactive Runtime Snapshot into its shared body and per-Run
/// envelope.
pub fn split_runtime_snapshot(
    canonical: &[u8],
) -> Result<EncodedSnapshotParts, SnapshotPartsError> {
    split_snapshot_parts(canonical, &RUNTIME_SNAPSHOT_ENVELOPE_FIELDS)
}

/// Stores a Snapshot whose whole content is per Run (such as maintenance
/// Snapshots): the body is the canonical encoding, the envelope is empty.
pub fn whole_snapshot_parts(canonical: &[u8]) -> Result<EncodedSnapshotParts, SnapshotPartsError> {
    split_snapshot_parts(canonical, &[])
}

pub fn split_snapshot_parts(
    canonical: &[u8],
    envelope_fields: &[u32],
) -> Result<EncodedSnapshotParts, SnapshotPartsError> {
    let mut body = Vec::with_capacity(canonical.len());
    let mut envelope = Vec::new();
    let mut previous = 0_u32;
    for field in fields(canonical) {
        let (number, range) = field?;
        if number < previous {
            return Err(SnapshotPartsError::NotCanonical);
        }
        previous = number;
        let target = if envelope_fields.contains(&number) {
            &mut envelope
        } else {
            &mut body
        };
        target.extend_from_slice(&canonical[range]);
    }
    if body.is_empty() {
        return Err(SnapshotPartsError::EmptyBody);
    }
    Ok(EncodedSnapshotParts {
        content_hash: Sha256::digest(canonical),
        body_sha256: Sha256::digest(&body),
        body,
        envelope,
    })
}

/// Rebuilds the canonical encoding from a body and an envelope. A Snapshot
/// stored whole (empty envelope) is its body.
pub fn assemble_snapshot_parts(
    body: &[u8],
    envelope: &[u8],
) -> Result<Vec<u8>, SnapshotPartsError> {
    if envelope.is_empty() {
        return Ok(body.to_vec());
    }
    let body_fields = ordered(body)?;
    let envelope_fields = ordered(envelope)?;
    let mut canonical = Vec::with_capacity(body.len() + envelope.len());
    let (mut b, mut e) = (0, 0);
    while b < body_fields.len() || e < envelope_fields.len() {
        let take_body = match (body_fields.get(b), envelope_fields.get(e)) {
            (Some((body_number, _)), Some((envelope_number, _))) => {
                if body_number == envelope_number {
                    return Err(SnapshotPartsError::Overlap);
                }
                body_number < envelope_number
            }
            (Some(_), None) => true,
            (None, _) => false,
        };
        if take_body {
            canonical.extend_from_slice(&body[body_fields[b].1.clone()]);
            b += 1;
        } else {
            canonical.extend_from_slice(&envelope[envelope_fields[e].1.clone()]);
            e += 1;
        }
    }
    Ok(canonical)
}

/// Rebuilds the canonical encoding and proves it hashes to `content_hash`.
pub fn open_snapshot_bytes(
    content_hash: Sha256,
    body: &[u8],
    envelope: &[u8],
) -> Result<Vec<u8>, SnapshotOpenError> {
    let canonical = assemble_snapshot_parts(body, envelope)?;
    if Sha256::digest(&canonical) != content_hash {
        return Err(SnapshotOpenError::Digest);
    }
    Ok(canonical)
}

type Field = (u32, std::ops::Range<usize>);

fn ordered(bytes: &[u8]) -> Result<Vec<Field>, SnapshotPartsError> {
    let mut previous = 0_u32;
    fields(bytes)
        .map(|field| {
            let field = field?;
            if field.0 < previous {
                return Err(SnapshotPartsError::NotCanonical);
            }
            previous = field.0;
            Ok(field)
        })
        .collect()
}

/// Top-level fields of a protobuf message: field number and byte range of the
/// whole record (key and value).
fn fields(bytes: &[u8]) -> impl Iterator<Item = Result<Field, SnapshotPartsError>> + '_ {
    let mut offset = 0_usize;
    std::iter::from_fn(move || {
        if offset >= bytes.len() {
            return None;
        }
        let start = offset;
        let result = (|| {
            let key = varint(bytes, &mut offset)?;
            let number = u32::try_from(key >> 3).map_err(|_| SnapshotPartsError::Malformed)?;
            if number == 0 {
                return Err(SnapshotPartsError::Malformed);
            }
            let length = match key & 7 {
                0 => {
                    varint(bytes, &mut offset)?;
                    0
                }
                1 => 8,
                2 => usize::try_from(varint(bytes, &mut offset)?)
                    .map_err(|_| SnapshotPartsError::Malformed)?,
                5 => 4,
                _ => return Err(SnapshotPartsError::Malformed),
            };
            offset = offset
                .checked_add(length)
                .filter(|end| *end <= bytes.len())
                .ok_or(SnapshotPartsError::Malformed)?;
            Ok((number, start..offset))
        })();
        if result.is_err() {
            offset = bytes.len();
        }
        Some(result)
    })
}

fn varint(bytes: &[u8], offset: &mut usize) -> Result<u64, SnapshotPartsError> {
    let mut value = 0_u64;
    for shift in (0..64).step_by(7) {
        let byte = *bytes.get(*offset).ok_or(SnapshotPartsError::Malformed)?;
        *offset += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(SnapshotPartsError::Malformed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{
        ModelRouteSnapshot, PinnedAuxiliaryModelRoute, PinnedModelRoute, RuntimeSnapshotContent,
        SkillDefinitionSnapshot,
    };
    use prost::Message;

    fn content(grant: &str) -> RuntimeSnapshotContent {
        RuntimeSnapshotContent {
            schema_version: "musteragent.runtime.snapshot.v17".into(),
            model: Some(ModelRouteSnapshot {
                credential_grant_ref: grant.into(),
                fallback_candidates: vec![PinnedModelRoute {
                    credential_grant_ref: grant.into(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            skills: vec![
                SkillDefinitionSnapshot {
                    title: "one".into(),
                    ..Default::default()
                },
                SkillDefinitionSnapshot {
                    title: "two".into(),
                    ..Default::default()
                },
            ],
            auxiliary_models: vec![
                PinnedAuxiliaryModelRoute {
                    role: 1,
                    ..Default::default()
                },
                PinnedAuxiliaryModelRoute {
                    role: 2,
                    ..Default::default()
                },
            ],
            ..Default::default()
        }
    }

    #[test]
    fn runs_of_one_body_differ_only_in_their_envelope() {
        let first = content("grant_first").encode_to_vec();
        let second = content("grant_second").encode_to_vec();
        let a = split_runtime_snapshot(&first).expect("split first");
        let b = split_runtime_snapshot(&second).expect("split second");
        assert_eq!(a.body, b.body);
        assert_eq!(a.body_sha256, b.body_sha256);
        assert_ne!(a.envelope, b.envelope);
        assert_eq!(a.content_hash, Sha256::digest(&first));
        assert_eq!(
            assemble_snapshot_parts(&a.body, &a.envelope).expect("assemble first"),
            first
        );
        assert_eq!(
            assemble_snapshot_parts(&b.body, &b.envelope).expect("assemble second"),
            second
        );
        assert_eq!(
            RuntimeSnapshotContent::decode(a.envelope.as_slice())
                .expect("decode envelope")
                .skills
                .len(),
            0
        );
    }

    #[test]
    fn whole_snapshots_keep_an_empty_envelope() {
        let canonical = content("grant_whole").encode_to_vec();
        let parts = whole_snapshot_parts(&canonical).expect("whole parts");
        assert!(parts.envelope.is_empty());
        assert_eq!(parts.body, canonical);
        assert_eq!(parts.body_sha256, parts.content_hash);
        assert_eq!(
            assemble_snapshot_parts(&parts.body, &[]).expect("assemble whole"),
            canonical
        );
    }

    #[test]
    fn older_and_current_schema_snapshots_round_trip_through_parts() {
        let legacy = RuntimeSnapshotContent {
            schema_version: "musteragent.runtime.snapshot.v1".into(),
            model: Some(ModelRouteSnapshot {
                credential_grant_ref: "grant_legacy".into(),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec();
        let current = content("grant_current").encode_to_vec();
        for encoded in [legacy.as_slice(), current.as_slice()] {
            let parts = split_runtime_snapshot(encoded).expect("split snapshot");
            assert_eq!(
                assemble_snapshot_parts(&parts.body, &parts.envelope).expect("assemble snapshot"),
                encoded
            );
            assert_eq!(
                open_snapshot_bytes(parts.content_hash, &parts.body, &parts.envelope)
                    .expect("open snapshot"),
                encoded
            );
        }
    }

    #[test]
    fn tampered_or_overlapping_parts_are_rejected() {
        let canonical = content("grant_first").encode_to_vec();
        let parts = split_runtime_snapshot(&canonical).expect("split canonical");
        assert_eq!(
            assemble_snapshot_parts(&parts.body, &parts.body),
            Err(SnapshotPartsError::Overlap)
        );
        let mut truncated = parts.envelope.clone();
        truncated.pop();
        assert_eq!(
            assemble_snapshot_parts(&parts.body, &truncated),
            Err(SnapshotPartsError::Malformed)
        );
        let other =
            split_runtime_snapshot(&content("grant_other").encode_to_vec()).expect("split other");
        assert!(matches!(
            open_snapshot_bytes(parts.content_hash, &parts.body, &other.envelope),
            Err(SnapshotOpenError::Digest)
        ));
        let mut reversed = parts.envelope.clone();
        reversed.extend_from_slice(&parts.body);
        assert_eq!(
            split_runtime_snapshot(&reversed),
            Err(SnapshotPartsError::NotCanonical)
        );
    }
}
