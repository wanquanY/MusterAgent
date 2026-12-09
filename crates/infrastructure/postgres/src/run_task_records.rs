//! Canonical Run task-provenance reconstruction shared by Tool material
//! loading and commit-time user-invocation verification.

use std::collections::BTreeSet;

use musteragent_activity::{ActivityEvent, ActivityKind};
use musteragent_artifact::ArtifactEvent;
use musteragent_content_ref::{ContentRef, Sha256};
use musteragent_conversation::{ConversationEvent, MessageRole};
use musteragent_event_envelope::LedgerRecordKind;
use musteragent_identity::{
    ActivityId, ConversationId, LedgerRecordId, MessageId, ParticipantId, PrincipalId, RunId,
    TenantId,
};
use musteragent_ledger::{DomainEvent, LedgerPayload};
use musteragent_persistence_codec::wire;
use musteragent_projection::LedgerPayloadDecoder;
use musteragent_run::RunEvent;
use musteragent_runtime_capability::{TaskProvenanceRecord, TaskProvenanceSourceKind};
use musteragent_runtime_session::DialogueStoreError;
use prost::Message as _;
use sqlx::{PgConnection, Row};

use crate::dialogue_input_provenance::DialogueRunInput;
use crate::run_ledger::CanonicalRunDomainEvent;

const DOMAIN_EVENT_RECORD_KIND: i16 = 1;

pub(crate) struct RunTaskProvenance {
    pub(crate) source_records: Vec<TaskProvenanceRecord>,
    pub(crate) attachments: Vec<ContentRef>,
    pub(crate) run_events: Vec<CanonicalRunDomainEvent>,
}

#[derive(Debug)]
pub(crate) enum RunTaskRecordsError {
    NotFound,
    DialogueSource(DialogueStoreError),
    Corrupt,
    Database(sqlx::Error),
}

impl From<sqlx::Error> for RunTaskRecordsError {
    fn from(value: sqlx::Error) -> Self {
        Self::Database(value)
    }
}

impl RunTaskRecordsError {
    pub(crate) fn into_dialogue_error(self) -> DialogueStoreError {
        match self {
            Self::NotFound => DialogueStoreError::Unavailable,
            Self::DialogueSource(error) => error,
            Self::Corrupt => DialogueStoreError::Corrupt,
            Self::Database(_) => DialogueStoreError::Infrastructure,
        }
    }
}

struct DecodedTaskLedgerEvent {
    record_id: LedgerRecordId,
    event: DomainEvent,
    is_withheld_message: bool,
}

pub(crate) async fn load_run_task_provenance(
    conn: &mut PgConnection,
    decoder: &dyn LedgerPayloadDecoder,
    tenant_id: TenantId,
    run_id: RunId,
    dialogue_input: Option<&DialogueRunInput>,
) -> Result<RunTaskProvenance, RunTaskRecordsError> {
    let run_row = sqlx::query(
        "SELECT run.conversation_id, run.activity_id, run.activity_kind,
                run.delegation_id, run.requested_by_participant_id,
                participant.kind AS participant_kind,
                participant.principal_ref AS participant_principal_ref
         FROM runtime.runs AS run
         LEFT JOIN conversation.participants AS participant
           ON participant.tenant_id = run.tenant_id
          AND participant.conversation_id = run.conversation_id
          AND participant.participant_id = run.requested_by_participant_id
          AND participant.left_at_ms IS NULL
         WHERE run.tenant_id = $1 AND run.run_id = $2",
    )
    .bind(tenant_id.into_uuid())
    .bind(run_id.into_uuid())
    .fetch_optional(&mut *conn)
    .await?
    .ok_or(RunTaskRecordsError::NotFound)?;

    let conversation_id = ConversationId::from_uuid(run_row.try_get("conversation_id")?)
        .map_err(|_| RunTaskRecordsError::Corrupt)?;
    let activity_id = ActivityId::from_uuid(run_row.try_get("activity_id")?)
        .map_err(|_| RunTaskRecordsError::Corrupt)?;
    let activity_kind = decode_activity_kind(run_row.try_get("activity_kind")?)?;
    let delegated = run_row
        .try_get::<Option<uuid::Uuid>, _>("delegation_id")?
        .is_some();
    let requested_by_participant_id =
        ParticipantId::from_uuid(run_row.try_get("requested_by_participant_id")?)
            .map_err(|_| RunTaskRecordsError::Corrupt)?;

    let initial_events =
        load_initial_activity_events(conn, decoder, tenant_id, conversation_id, activity_id)
            .await?;
    let run_decoded = load_run_scoped_events(conn, decoder, tenant_id, run_id).await?;

    let mut retry_source_message_id: Option<MessageId> = None;
    for item in &run_decoded {
        if let DomainEvent::Run(RunEvent::Admitted {
            retry_source_message_id: Some(message_id),
            ..
        }) = item.event
        {
            retry_source_message_id = Some(message_id);
        }
    }

    let retry_source_event = if let Some(message_id) = retry_source_message_id {
        load_retry_source_message_event(
            conn,
            decoder,
            tenant_id,
            conversation_id,
            run_id,
            requested_by_participant_id,
            message_id,
        )
        .await?
    } else {
        None
    };

    let mut attachments = Vec::new();
    let mut seen_attachments = BTreeSet::new();
    let mut source_records = Vec::new();
    let mut seen_task_records = BTreeSet::new();

    for item in initial_events {
        fold_event(
            item.record_id,
            &item.event,
            item.is_withheld_message,
            true,
            activity_kind,
            delegated,
            dialogue_input,
            &mut source_records,
            &mut seen_task_records,
            &mut attachments,
            &mut seen_attachments,
        )?;
    }

    if let (Some(expected_message_id), Some((retry_record_id, retry_event))) =
        (retry_source_message_id, retry_source_event)
    {
        match &retry_event {
            DomainEvent::Conversation(ConversationEvent::MessageAccepted {
                message_id,
                role: MessageRole::User,
                ..
            })
            | DomainEvent::Conversation(ConversationEvent::MessageImported {
                message_id,
                role: MessageRole::User,
                ..
            }) if *message_id == expected_message_id => {
                fold_event(
                    retry_record_id,
                    &retry_event,
                    false,
                    false,
                    activity_kind,
                    delegated,
                    dialogue_input,
                    &mut source_records,
                    &mut seen_task_records,
                    &mut attachments,
                    &mut seen_attachments,
                )?;
            }
            _ => return Err(RunTaskRecordsError::Corrupt),
        }
    }

    let mut run_events = Vec::with_capacity(run_decoded.len());
    for item in run_decoded {
        fold_event(
            item.record_id,
            &item.event,
            item.is_withheld_message,
            false,
            activity_kind,
            delegated,
            dialogue_input,
            &mut source_records,
            &mut seen_task_records,
            &mut attachments,
            &mut seen_attachments,
        )?;
        run_events.push(CanonicalRunDomainEvent {
            record_id: item.record_id,
            event: item.event,
        });
    }

    Ok(RunTaskProvenance {
        source_records,
        attachments,
        run_events,
    })
}

#[allow(clippy::too_many_arguments)]
fn fold_event(
    record_id: LedgerRecordId,
    event: &DomainEvent,
    is_withheld_message: bool,
    include_initial_artifacts: bool,
    activity_kind: ActivityKind,
    delegated: bool,
    dialogue_input: Option<&DialogueRunInput>,
    source_records: &mut Vec<TaskProvenanceRecord>,
    seen_task_records: &mut BTreeSet<LedgerRecordId>,
    attachments: &mut Vec<ContentRef>,
    seen_attachments: &mut BTreeSet<musteragent_identity::ContentId>,
) -> Result<(), RunTaskRecordsError> {
    match event {
        DomainEvent::Conversation(ConversationEvent::MessageAccepted {
            role: MessageRole::User,
            content_ref,
            ..
        }) if !is_withheld_message => {
            if seen_task_records.insert(record_id) {
                let source_kind = accepted_message_source_kind(
                    activity_kind,
                    delegated,
                    dialogue_input,
                    content_ref,
                )?;
                source_records.push(TaskProvenanceRecord {
                    record_id,
                    source_kind,
                    content_ref: content_ref.clone(),
                });
            }
        }
        DomainEvent::Conversation(ConversationEvent::MessageImported {
            role: MessageRole::User,
            content_ref,
            ..
        }) if !is_withheld_message => {
            if seen_task_records.insert(record_id) {
                source_records.push(TaskProvenanceRecord {
                    record_id,
                    source_kind: TaskProvenanceSourceKind::ImportedUserMessage,
                    content_ref: content_ref.clone(),
                });
            }
        }
        DomainEvent::Activity(ActivityEvent::DelegationContextProjected {
            objective_ref, ..
        }) => {
            if seen_task_records.insert(record_id) {
                source_records.push(TaskProvenanceRecord {
                    record_id,
                    source_kind: TaskProvenanceSourceKind::DelegatedObjective,
                    content_ref: objective_ref.clone(),
                });
            }
        }
        DomainEvent::Activity(ActivityEvent::StandingGoalContextProjected {
            objective_ref,
            input_refs,
            ..
        }) => {
            if seen_task_records.insert(record_id) {
                source_records.push(TaskProvenanceRecord {
                    record_id,
                    source_kind: TaskProvenanceSourceKind::StandingGoalObjective,
                    content_ref: objective_ref.clone(),
                });
            }
            for reference in input_refs {
                if seen_attachments.insert(reference.content_id) {
                    attachments.push(reference.clone());
                }
            }
        }
        DomainEvent::Artifact(ArtifactEvent::VersionCommitted {
            content_ref,
            dependency_refs,
            ..
        }) if include_initial_artifacts => {
            for reference in std::iter::once(content_ref).chain(dependency_refs.iter()) {
                if seen_attachments.insert(reference.content_id) {
                    attachments.push(reference.clone());
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn accepted_message_source_kind(
    activity_kind: ActivityKind,
    delegated: bool,
    dialogue_input: Option<&DialogueRunInput>,
    content_ref: &ContentRef,
) -> Result<TaskProvenanceSourceKind, RunTaskRecordsError> {
    if let Some(input) = dialogue_input {
        return input
            .accepted_kind(content_ref)
            .map_err(RunTaskRecordsError::DialogueSource);
    }
    Ok(if delegated || activity_kind == ActivityKind::Delegation {
        TaskProvenanceSourceKind::DelegatedObjective
    } else if activity_kind == ActivityKind::Automation {
        TaskProvenanceSourceKind::ScheduledInput
    } else {
        TaskProvenanceSourceKind::UserMessage
    })
}

async fn load_initial_activity_events(
    conn: &mut PgConnection,
    decoder: &dyn LedgerPayloadDecoder,
    tenant_id: TenantId,
    conversation_id: ConversationId,
    activity_id: ActivityId,
) -> Result<Vec<DecodedTaskLedgerEvent>, RunTaskRecordsError> {
    let rows = sqlx::query(
        "SELECT record.record_id, record.record_kind,
                record.payload_hash AS record_payload_hash,
                event.payload_hash AS event_payload_hash,
                event.encoded_event,
                (EXISTS (
                     SELECT 1
                     FROM runtime.loop_controls AS unapplied_control
                     WHERE unapplied_control.tenant_id = record.tenant_id
                       AND unapplied_control.conversation_id = record.conversation_id
                       AND unapplied_control.source_record_id = record.record_id
                       AND unapplied_control.status <> 2
                 ) OR EXISTS (
                     SELECT 1
                     FROM conversation.messages AS retracted_message
                     WHERE retracted_message.tenant_id = record.tenant_id
                       AND retracted_message.conversation_id = record.conversation_id
                       AND retracted_message.committed_sequence = record.conversation_seq
                       AND retracted_message.lifecycle <> 1
                 )) AS is_withheld_message
         FROM event_store.ledger_records AS record
         LEFT JOIN event_store.domain_events AS event
           ON event.record_id = record.record_id
         WHERE record.tenant_id = $1
           AND record.activity_id = $2
           AND record.run_id IS NULL
           AND record.record_kind = $3
           AND record.conversation_id = $4
         ORDER BY record.conversation_seq",
    )
    .bind(tenant_id.into_uuid())
    .bind(activity_id.into_uuid())
    .bind(DOMAIN_EVENT_RECORD_KIND)
    .bind(conversation_id.into_uuid())
    .fetch_all(&mut *conn)
    .await?;

    rows.into_iter()
        .map(|row| decode_verified_event_row(decoder, row))
        .collect()
}

async fn load_run_scoped_events(
    conn: &mut PgConnection,
    decoder: &dyn LedgerPayloadDecoder,
    tenant_id: TenantId,
    run_id: RunId,
) -> Result<Vec<DecodedTaskLedgerEvent>, RunTaskRecordsError> {
    let rows = sqlx::query(
        "SELECT record.record_id, record.record_kind,
                record.payload_hash AS record_payload_hash,
                event.payload_hash AS event_payload_hash,
                event.encoded_event,
                (EXISTS (
                     SELECT 1
                     FROM runtime.loop_controls AS unapplied_control
                     WHERE unapplied_control.tenant_id = record.tenant_id
                       AND unapplied_control.conversation_id = record.conversation_id
                       AND unapplied_control.source_record_id = record.record_id
                       AND unapplied_control.status <> 2
                 ) OR EXISTS (
                     SELECT 1
                     FROM conversation.messages AS retracted_message
                     WHERE retracted_message.tenant_id = record.tenant_id
                       AND retracted_message.conversation_id = record.conversation_id
                       AND retracted_message.committed_sequence = record.conversation_seq
                       AND retracted_message.lifecycle <> 1
                 )) AS is_withheld_message
         FROM event_store.ledger_records AS record
         LEFT JOIN event_store.domain_events AS event
           ON event.record_id = record.record_id
         WHERE record.tenant_id = $1
           AND record.run_id = $2
           AND record.record_kind = $3
         ORDER BY record.conversation_seq",
    )
    .bind(tenant_id.into_uuid())
    .bind(run_id.into_uuid())
    .bind(DOMAIN_EVENT_RECORD_KIND)
    .fetch_all(&mut *conn)
    .await?;

    rows.into_iter()
        .map(|row| decode_verified_event_row(decoder, row))
        .collect()
}

async fn load_retry_source_message_event(
    conn: &mut PgConnection,
    decoder: &dyn LedgerPayloadDecoder,
    tenant_id: TenantId,
    conversation_id: ConversationId,
    run_id: RunId,
    requested_by_participant_id: ParticipantId,
    retry_message_id: MessageId,
) -> Result<Option<(LedgerRecordId, DomainEvent)>, RunTaskRecordsError> {
    let row = sqlx::query(
        "WITH RECURSIVE retry_lineage(run_id, parent_run_id, activity_kind, delegation_id) AS (
             SELECT run.run_id, run.parent_run_id, run.activity_kind, run.delegation_id
             FROM runtime.runs AS run
             WHERE run.tenant_id = $1 AND run.conversation_id = $2 AND run.run_id = $3
             UNION
             SELECT parent.run_id, parent.parent_run_id, parent.activity_kind, parent.delegation_id
             FROM runtime.runs AS parent
             JOIN retry_lineage AS child ON parent.run_id = child.parent_run_id
             WHERE parent.tenant_id = $1
               AND parent.conversation_id = $2
               AND child.activity_kind = 1
               AND child.delegation_id IS NULL
               AND parent.activity_kind = 1
               AND parent.delegation_id IS NULL
         )
         SELECT record.record_id, record.record_kind,
                record.payload_hash AS record_payload_hash,
                event.payload_hash AS event_payload_hash,
                event.encoded_event,
                false AS is_withheld_message
         FROM retry_lineage AS lineage
         JOIN conversation.messages AS message
           ON message.tenant_id = $1
          AND message.conversation_id = $2
          AND message.run_id = lineage.run_id
         JOIN event_store.ledger_records AS record
           ON record.tenant_id = message.tenant_id
          AND record.conversation_id = message.conversation_id
          AND record.conversation_seq = message.committed_sequence
         LEFT JOIN event_store.domain_events AS event
           ON event.record_id = record.record_id
         WHERE lineage.activity_kind = 1
           AND lineage.delegation_id IS NULL
           AND message.message_id = $4
           AND message.participant_id = $5
           AND message.role = 1
           AND message.lifecycle = 1
           AND record.record_kind = $6
           AND NOT EXISTS (
               SELECT 1
               FROM runtime.loop_controls AS unapplied_control
               WHERE unapplied_control.tenant_id = record.tenant_id
                 AND unapplied_control.conversation_id = record.conversation_id
                 AND unapplied_control.source_record_id = record.record_id
                 AND unapplied_control.status <> 2
           )
         LIMIT 1",
    )
    .bind(tenant_id.into_uuid())
    .bind(conversation_id.into_uuid())
    .bind(run_id.into_uuid())
    .bind(retry_message_id.into_uuid())
    .bind(requested_by_participant_id.into_uuid())
    .bind(DOMAIN_EVENT_RECORD_KIND)
    .fetch_optional(&mut *conn)
    .await?;

    let Some(row) = row else {
        return Ok(None);
    };
    let decoded = decode_verified_event_row(decoder, row)?;
    Ok(Some((decoded.record_id, decoded.event)))
}

fn decode_verified_event_row(
    decoder: &dyn LedgerPayloadDecoder,
    row: sqlx::postgres::PgRow,
) -> Result<DecodedTaskLedgerEvent, RunTaskRecordsError> {
    if row.try_get::<i16, _>("record_kind")? != DOMAIN_EVENT_RECORD_KIND {
        return Err(RunTaskRecordsError::Corrupt);
    }
    let encoded = row
        .try_get::<Option<Vec<u8>>, _>("encoded_event")?
        .ok_or(RunTaskRecordsError::Corrupt)?;
    let record_hash = Sha256::from_bytes(row.try_get::<Vec<u8>, _>("record_payload_hash")?)
        .map_err(|_| RunTaskRecordsError::Corrupt)?;
    let event_hash = Sha256::from_bytes(
        row.try_get::<Option<Vec<u8>>, _>("event_payload_hash")?
            .ok_or(RunTaskRecordsError::Corrupt)?,
    )
    .map_err(|_| RunTaskRecordsError::Corrupt)?;
    if record_hash != event_hash || Sha256::digest(&encoded) != record_hash {
        return Err(RunTaskRecordsError::Corrupt);
    }
    let event = match decoder
        .decode(LedgerRecordKind::DomainEvent, &encoded)
        .map_err(|_| RunTaskRecordsError::Corrupt)?
    {
        LedgerPayload::DomainEvent(event) => event,
        LedgerPayload::OutputFrame(_) => return Err(RunTaskRecordsError::Corrupt),
    };
    let record_id = LedgerRecordId::from_uuid(row.try_get("record_id")?)
        .map_err(|_| RunTaskRecordsError::Corrupt)?;
    let is_withheld_message: bool = row.try_get("is_withheld_message")?;
    Ok(DecodedTaskLedgerEvent {
        record_id,
        event,
        is_withheld_message,
    })
}

fn decode_activity_kind(value: i16) -> Result<ActivityKind, RunTaskRecordsError> {
    match value {
        1 => Ok(ActivityKind::Chat),
        2 => Ok(ActivityKind::Coordination),
        3 => Ok(ActivityKind::Automation),
        4 => Ok(ActivityKind::Delegation),
        5 => Ok(ActivityKind::Maintenance),
        6 => Ok(ActivityKind::Evaluation),
        _ => Err(RunTaskRecordsError::Corrupt),
    }
}

pub(crate) struct WireRunTaskProvenance {
    pub(crate) activity_kind: ActivityKind,
    pub(crate) delegated: bool,
    pub(crate) requested_by_principal: Option<PrincipalId>,
    pub(crate) source_records: Vec<TaskProvenanceRecord>,
}

struct WireTaskRow {
    record_id: LedgerRecordId,
    event: wire::DomainEvent,
    is_withheld_message: bool,
}

/// Reconstructs the same canonical `source_records` directly from hash-verified
/// protobuf Ledger payloads when a caller does not hold a `LedgerPayloadDecoder`.
pub(crate) async fn load_run_task_provenance_wire(
    conn: &mut PgConnection,
    tenant_id: TenantId,
    run_id: RunId,
    dialogue_input: Option<&DialogueRunInput>,
) -> Result<WireRunTaskProvenance, RunTaskRecordsError> {
    let run_row = sqlx::query(
        "SELECT run.conversation_id, run.activity_id, run.activity_kind,
                run.delegation_id, run.requested_by_participant_id,
                participant.kind AS participant_kind,
                participant.principal_ref AS participant_principal_ref
         FROM runtime.runs AS run
         LEFT JOIN conversation.participants AS participant
           ON participant.tenant_id = run.tenant_id
          AND participant.conversation_id = run.conversation_id
          AND participant.participant_id = run.requested_by_participant_id
          AND participant.left_at_ms IS NULL
         WHERE run.tenant_id = $1 AND run.run_id = $2",
    )
    .bind(tenant_id.into_uuid())
    .bind(run_id.into_uuid())
    .fetch_optional(&mut *conn)
    .await?
    .ok_or(RunTaskRecordsError::NotFound)?;

    let conversation_id = ConversationId::from_uuid(run_row.try_get("conversation_id")?)
        .map_err(|_| RunTaskRecordsError::Corrupt)?;
    let activity_id = ActivityId::from_uuid(run_row.try_get("activity_id")?)
        .map_err(|_| RunTaskRecordsError::Corrupt)?;
    let activity_kind = decode_activity_kind(run_row.try_get("activity_kind")?)?;
    let delegated = run_row
        .try_get::<Option<uuid::Uuid>, _>("delegation_id")?
        .is_some();
    let requested_by_participant_id =
        ParticipantId::from_uuid(run_row.try_get("requested_by_participant_id")?)
            .map_err(|_| RunTaskRecordsError::Corrupt)?;
    let participant_kind: Option<i16> = run_row.try_get("participant_kind")?;
    let requested_by_principal = if participant_kind == Some(1) {
        run_row
            .try_get::<Option<uuid::Uuid>, _>("participant_principal_ref")?
            .map(PrincipalId::from_uuid)
            .transpose()
            .map_err(|_| RunTaskRecordsError::Corrupt)?
    } else {
        None
    };

    let initial_rows =
        load_initial_activity_wire_rows(conn, tenant_id, conversation_id, activity_id).await?;
    let run_rows = load_run_scoped_wire_rows(conn, tenant_id, run_id).await?;

    let mut retry_source_message_id: Option<MessageId> = None;
    for item in &run_rows {
        if let Some(wire::domain_event::Event::RunAdmitted(admitted)) = &item.event.event
            && let Some(raw) = &admitted.retry_source_message_id
            && !raw.value.is_empty()
        {
            retry_source_message_id = Some(
                raw.value
                    .parse::<MessageId>()
                    .map_err(|_| RunTaskRecordsError::Corrupt)?,
            );
        }
    }

    let retry_row = if let Some(message_id) = retry_source_message_id {
        load_retry_source_wire_row(
            conn,
            tenant_id,
            conversation_id,
            run_id,
            requested_by_participant_id,
            message_id,
        )
        .await?
    } else {
        None
    };

    let mut source_records = Vec::new();
    let mut seen_task_records = BTreeSet::new();

    for item in initial_rows {
        fold_wire_event(
            item.record_id,
            &item.event,
            item.is_withheld_message,
            activity_kind,
            delegated,
            dialogue_input,
            &mut source_records,
            &mut seen_task_records,
        )?;
    }

    if let (Some(expected_message_id), Some(retry_item)) = (retry_source_message_id, retry_row) {
        let valid_retry_msg = match &retry_item.event.event {
            Some(wire::domain_event::Event::MessageAccepted(msg)) => {
                wire::MessageRole::try_from(msg.role) == Ok(wire::MessageRole::User)
                    && parse_wire_message_id(msg.message_id.as_ref())? == expected_message_id
            }
            Some(wire::domain_event::Event::MessageImported(msg)) => {
                wire::MessageRole::try_from(msg.role) == Ok(wire::MessageRole::User)
                    && parse_wire_message_id(msg.message_id.as_ref())? == expected_message_id
            }
            _ => false,
        };
        if !valid_retry_msg {
            return Err(RunTaskRecordsError::Corrupt);
        }
        fold_wire_event(
            retry_item.record_id,
            &retry_item.event,
            false,
            activity_kind,
            delegated,
            dialogue_input,
            &mut source_records,
            &mut seen_task_records,
        )?;
    }

    for item in run_rows {
        fold_wire_event(
            item.record_id,
            &item.event,
            item.is_withheld_message,
            activity_kind,
            delegated,
            dialogue_input,
            &mut source_records,
            &mut seen_task_records,
        )?;
    }

    Ok(WireRunTaskProvenance {
        activity_kind,
        delegated,
        requested_by_principal,
        source_records,
    })
}

fn parse_wire_message_id(
    value: Option<&wire::MessageId>,
) -> Result<MessageId, RunTaskRecordsError> {
    value
        .ok_or(RunTaskRecordsError::Corrupt)?
        .value
        .parse::<MessageId>()
        .map_err(|_| RunTaskRecordsError::Corrupt)
}

#[allow(clippy::too_many_arguments)]
fn fold_wire_event(
    record_id: LedgerRecordId,
    event: &wire::DomainEvent,
    is_withheld_message: bool,
    activity_kind: ActivityKind,
    delegated: bool,
    dialogue_input: Option<&DialogueRunInput>,
    source_records: &mut Vec<TaskProvenanceRecord>,
    seen_task_records: &mut BTreeSet<LedgerRecordId>,
) -> Result<(), RunTaskRecordsError> {
    let Some(payload) = &event.event else {
        return Err(RunTaskRecordsError::Corrupt);
    };
    match payload {
        wire::domain_event::Event::MessageAccepted(msg) if !is_withheld_message => {
            if wire::MessageRole::try_from(msg.role) == Ok(wire::MessageRole::User)
                && seen_task_records.insert(record_id)
            {
                let content_ref = decode_wire_content_ref(msg.content_ref.clone())?;
                let source_kind = accepted_message_source_kind(
                    activity_kind,
                    delegated,
                    dialogue_input,
                    &content_ref,
                )?;
                source_records.push(TaskProvenanceRecord {
                    record_id,
                    source_kind,
                    content_ref,
                });
            }
        }
        wire::domain_event::Event::MessageImported(msg) if !is_withheld_message => {
            if wire::MessageRole::try_from(msg.role) == Ok(wire::MessageRole::User)
                && seen_task_records.insert(record_id)
            {
                let content_ref = decode_wire_content_ref(msg.content_ref.clone())?;
                source_records.push(TaskProvenanceRecord {
                    record_id,
                    source_kind: TaskProvenanceSourceKind::ImportedUserMessage,
                    content_ref,
                });
            }
        }
        wire::domain_event::Event::DelegationContextProjected(projected) => {
            if seen_task_records.insert(record_id) {
                let content_ref = decode_wire_content_ref(projected.objective_ref.clone())?;
                source_records.push(TaskProvenanceRecord {
                    record_id,
                    source_kind: TaskProvenanceSourceKind::DelegatedObjective,
                    content_ref,
                });
            }
        }
        wire::domain_event::Event::StandingGoalContextProjected(projected) => {
            if seen_task_records.insert(record_id) {
                let content_ref = decode_wire_content_ref(projected.objective_ref.clone())?;
                source_records.push(TaskProvenanceRecord {
                    record_id,
                    source_kind: TaskProvenanceSourceKind::StandingGoalObjective,
                    content_ref,
                });
            }
        }
        _ => {}
    }
    Ok(())
}

fn decode_wire_content_ref(
    value: Option<wire::ContentRef>,
) -> Result<ContentRef, RunTaskRecordsError> {
    musteragent_persistence_codec::decode_content_ref(value, "content_ref")
        .map_err(|_| RunTaskRecordsError::Corrupt)
}

async fn load_initial_activity_wire_rows(
    conn: &mut PgConnection,
    tenant_id: TenantId,
    conversation_id: ConversationId,
    activity_id: ActivityId,
) -> Result<Vec<WireTaskRow>, RunTaskRecordsError> {
    let rows = sqlx::query(
        "SELECT record.record_id, record.record_kind,
                record.payload_hash AS record_payload_hash,
                event.payload_hash AS event_payload_hash,
                event.encoded_event,
                (EXISTS (
                     SELECT 1
                     FROM runtime.loop_controls AS unapplied_control
                     WHERE unapplied_control.tenant_id = record.tenant_id
                       AND unapplied_control.conversation_id = record.conversation_id
                       AND unapplied_control.source_record_id = record.record_id
                       AND unapplied_control.status <> 2
                 ) OR EXISTS (
                     SELECT 1
                     FROM conversation.messages AS retracted_message
                     WHERE retracted_message.tenant_id = record.tenant_id
                       AND retracted_message.conversation_id = record.conversation_id
                       AND retracted_message.committed_sequence = record.conversation_seq
                       AND retracted_message.lifecycle <> 1
                 )) AS is_withheld_message
         FROM event_store.ledger_records AS record
         LEFT JOIN event_store.domain_events AS event
           ON event.record_id = record.record_id
         WHERE record.tenant_id = $1
           AND record.activity_id = $2
           AND record.run_id IS NULL
           AND record.record_kind = $3
           AND record.conversation_id = $4
         ORDER BY record.conversation_seq",
    )
    .bind(tenant_id.into_uuid())
    .bind(activity_id.into_uuid())
    .bind(DOMAIN_EVENT_RECORD_KIND)
    .bind(conversation_id.into_uuid())
    .fetch_all(&mut *conn)
    .await?;

    rows.into_iter().map(decode_verified_wire_row).collect()
}

async fn load_run_scoped_wire_rows(
    conn: &mut PgConnection,
    tenant_id: TenantId,
    run_id: RunId,
) -> Result<Vec<WireTaskRow>, RunTaskRecordsError> {
    let rows = sqlx::query(
        "SELECT record.record_id, record.record_kind,
                record.payload_hash AS record_payload_hash,
                event.payload_hash AS event_payload_hash,
                event.encoded_event,
                (EXISTS (
                     SELECT 1
                     FROM runtime.loop_controls AS unapplied_control
                     WHERE unapplied_control.tenant_id = record.tenant_id
                       AND unapplied_control.conversation_id = record.conversation_id
                       AND unapplied_control.source_record_id = record.record_id
                       AND unapplied_control.status <> 2
                 ) OR EXISTS (
                     SELECT 1
                     FROM conversation.messages AS retracted_message
                     WHERE retracted_message.tenant_id = record.tenant_id
                       AND retracted_message.conversation_id = record.conversation_id
                       AND retracted_message.committed_sequence = record.conversation_seq
                       AND retracted_message.lifecycle <> 1
                 )) AS is_withheld_message
         FROM event_store.ledger_records AS record
         LEFT JOIN event_store.domain_events AS event
           ON event.record_id = record.record_id
         WHERE record.tenant_id = $1
           AND record.run_id = $2
           AND record.record_kind = $3
         ORDER BY record.conversation_seq",
    )
    .bind(tenant_id.into_uuid())
    .bind(run_id.into_uuid())
    .bind(DOMAIN_EVENT_RECORD_KIND)
    .fetch_all(&mut *conn)
    .await?;

    rows.into_iter().map(decode_verified_wire_row).collect()
}

async fn load_retry_source_wire_row(
    conn: &mut PgConnection,
    tenant_id: TenantId,
    conversation_id: ConversationId,
    run_id: RunId,
    requested_by_participant_id: ParticipantId,
    retry_message_id: MessageId,
) -> Result<Option<WireTaskRow>, RunTaskRecordsError> {
    let row = sqlx::query(
        "WITH RECURSIVE retry_lineage(run_id, parent_run_id, activity_kind, delegation_id) AS (
             SELECT run.run_id, run.parent_run_id, run.activity_kind, run.delegation_id
             FROM runtime.runs AS run
             WHERE run.tenant_id = $1 AND run.conversation_id = $2 AND run.run_id = $3
             UNION
             SELECT parent.run_id, parent.parent_run_id, parent.activity_kind, parent.delegation_id
             FROM runtime.runs AS parent
             JOIN retry_lineage AS child ON parent.run_id = child.parent_run_id
             WHERE parent.tenant_id = $1
               AND parent.conversation_id = $2
               AND child.activity_kind = 1
               AND child.delegation_id IS NULL
               AND parent.activity_kind = 1
               AND parent.delegation_id IS NULL
         )
         SELECT record.record_id, record.record_kind,
                record.payload_hash AS record_payload_hash,
                event.payload_hash AS event_payload_hash,
                event.encoded_event,
                false AS is_withheld_message
         FROM retry_lineage AS lineage
         JOIN conversation.messages AS message
           ON message.tenant_id = $1
          AND message.conversation_id = $2
          AND message.run_id = lineage.run_id
         JOIN event_store.ledger_records AS record
           ON record.tenant_id = message.tenant_id
          AND record.conversation_id = message.conversation_id
          AND record.conversation_seq = message.committed_sequence
         LEFT JOIN event_store.domain_events AS event
           ON event.record_id = record.record_id
         WHERE lineage.activity_kind = 1
           AND lineage.delegation_id IS NULL
           AND message.message_id = $4
           AND message.participant_id = $5
           AND message.role = 1
           AND message.lifecycle = 1
           AND record.record_kind = $6
           AND NOT EXISTS (
               SELECT 1
               FROM runtime.loop_controls AS unapplied_control
               WHERE unapplied_control.tenant_id = record.tenant_id
                 AND unapplied_control.conversation_id = record.conversation_id
                 AND unapplied_control.source_record_id = record.record_id
                 AND unapplied_control.status <> 2
           )
         LIMIT 1",
    )
    .bind(tenant_id.into_uuid())
    .bind(conversation_id.into_uuid())
    .bind(run_id.into_uuid())
    .bind(retry_message_id.into_uuid())
    .bind(requested_by_participant_id.into_uuid())
    .bind(DOMAIN_EVENT_RECORD_KIND)
    .fetch_optional(&mut *conn)
    .await?;

    row.map(decode_verified_wire_row).transpose()
}

fn decode_verified_wire_row(row: sqlx::postgres::PgRow) -> Result<WireTaskRow, RunTaskRecordsError> {
    if row.try_get::<i16, _>("record_kind")? != DOMAIN_EVENT_RECORD_KIND {
        return Err(RunTaskRecordsError::Corrupt);
    }
    let encoded = row
        .try_get::<Option<Vec<u8>>, _>("encoded_event")?
        .ok_or(RunTaskRecordsError::Corrupt)?;
    let record_hash = Sha256::from_bytes(row.try_get::<Vec<u8>, _>("record_payload_hash")?)
        .map_err(|_| RunTaskRecordsError::Corrupt)?;
    let event_hash = Sha256::from_bytes(
        row.try_get::<Option<Vec<u8>>, _>("event_payload_hash")?
            .ok_or(RunTaskRecordsError::Corrupt)?,
    )
    .map_err(|_| RunTaskRecordsError::Corrupt)?;
    if record_hash != event_hash || Sha256::digest(&encoded) != record_hash {
        return Err(RunTaskRecordsError::Corrupt);
    }
    let event = wire::DomainEvent::decode(encoded.as_slice())
        .map_err(|_| RunTaskRecordsError::Corrupt)?;
    let record_id = LedgerRecordId::from_uuid(row.try_get("record_id")?)
        .map_err(|_| RunTaskRecordsError::Corrupt)?;
    let is_withheld_message: bool = row.try_get("is_withheld_message")?;
    Ok(WireTaskRow {
        record_id,
        event,
        is_withheld_message,
    })
}
