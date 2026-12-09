//! Neutral source commitments use the real baseline.
use super::*;
use musteragent_persistence_codec::ProtobufSnapshotCodec;
use musteragent_postgres::{PostgresAdmissionStore, PostgresDialogueExecutionStore};
use std::sync::Arc;

#[tokio::test]
async fn accepted_execution_source_hash_binds_original_input_and_configuration() {
    let pg = IsolatedPostgres::start_with_pgvector().await.unwrap();
    let pool = pg.pool().await.unwrap();
    migrate(&pool).await.unwrap();
    let owner = actor();
    let ready = PostgresOwnedAgentStore::new(pool.clone())
        .activate(prepared(&pool, owner, true).await)
        .await
        .unwrap();
    let command = input(owner, ready.agent.dialogue_id);
    register_content(&pool, owner, &command.content_ref).await;
    let accepted = PostgresAgentDialogueStore::new(pool.clone())
        .accept(command)
        .await
        .unwrap();
    let store = PostgresDialogueExecutionStore::new(PostgresAdmissionStore::new(
        pool.clone(),
        Arc::new(ProtobufSnapshotCodec),
    ));
    let source = store
        .prepare(owner, accepted.intent.intent_id)
        .await
        .unwrap();
    let hash = dialogue_execution_source_hash(&source).unwrap();
    assert_eq!(
        hash,
        dialogue_execution_source_hash(
            &store
                .prepare(owner, accepted.intent.intent_id)
                .await
                .unwrap()
        )
        .unwrap()
    );
    for change in [
        (|s: &mut DialogueExecutionPreparation| s.intent.command_id = CommandId::generate())
            as fn(&mut DialogueExecutionPreparation),
        |s| s.intent.observed_cursor.seq += 1,
        |s| {
            s.intent.accepted_at =
                UtcTimestamp::from_unix_millis(s.intent.accepted_at.unix_millis() + 1)
        },
        |s| s.intent.reply_to_intent_id = Some(UserIntentId::generate()),
        |s| s.agent.revision = NonZeroU64::new(s.agent.revision.get() + 1).unwrap(),
        |s| s.agent.space_id = OwnerSpaceId::generate(),
        |s| s.configuration.profile.display_name.push('x'),
        |s| s.intent.content_ref.sha256 = Sha256::digest(b"changed accepted content"),
    ] {
        let mut changed = source.clone();
        change(&mut changed);
        assert_ne!(hash, dialogue_execution_source_hash(&changed).unwrap());
    }
    let mut invalid = source.clone();
    invalid.intent.owner_id = PrincipalId::generate();
    assert!(dialogue_execution_source_hash(&invalid).is_err());
    assert!(
        store
            .prepare(actor(), accepted.intent.intent_id)
            .await
            .is_err()
    );
    pool.close().await;
}
