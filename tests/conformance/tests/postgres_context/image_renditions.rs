use super::*;
use musteragent_postgres::PostgresModelImageRenditions;
use musteragent_runtime_content::ModelImageRenditionEntry;

fn minimal_png_with_text_metadata() -> Vec<u8> {
    fn crc32(bytes: &[u8]) -> u32 {
        let mut crc = 0xFFFF_FFFFu32;
        for &byte in bytes {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
            }
        }
        !crc
    }
    fn write_chunk(out: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
        out.extend_from_slice(&(data.len() as u32).to_be_bytes());
        let start = out.len();
        out.extend_from_slice(kind);
        out.extend_from_slice(data);
        out.extend_from_slice(&crc32(&out[start..]).to_be_bytes());
    }
    let mut out = Vec::new();
    out.extend_from_slice(b"\x89PNG\r\n\x1a\n");
    write_chunk(&mut out, b"IHDR", &[0, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0]);
    let mut enc = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut enc, &[0, 0x80, 0x40, 0x20]).expect("zlib");
    let compressed = enc.finish().expect("zlib finish");
    write_chunk(&mut out, b"IDAT", &compressed);
    write_chunk(&mut out, b"tEXt", b"Comment\0strip-me");
    write_chunk(&mut out, b"IEND", &[]);
    out
}

#[tokio::test]
async fn postgres_context_material_loads_and_caches_image_renditions_for_attachments() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start postgres");
    let pool = postgres.pool().await.expect("connect postgres");
    musteragent_conformance::migrate(&pool)
        .await
        .expect("migrate");
    let key_id = DottedKey::new("test.context.rendition").expect("key");
    let keys =
        Arc::new(OpaqueRefKeyring::new(key_id.clone(), [(key_id, [47; 32])]).expect("keyring"));
    let pg_content = PostgresContentStore::new(
        pool.clone(),
        Arc::new(ObjectStoreBlobStore::in_memory()),
        keys,
    );
    let content: Arc<dyn ContentStore> = Arc::new(pg_content.clone());
    let tenant = TenantId::generate();
    let run = RunId::generate();
    let policy = put_text(&content, tenant, FIXTURE_RUNTIME_POLICY_V1).await;
    let user_text = put_text(&content, tenant, "see attached screenshot").await;
    let image_ref = content
        .put(PutContent {
            tenant_id: tenant,
            media_type: MediaType::new("image/png").expect("media"),
            bytes: minimal_png_with_text_metadata(),
        })
        .await
        .expect("put image");

    let fixture = seed_running_context(&pool, tenant, run, &policy, &user_text, None, false).await;

    // Append a user message carrying the image attachment into the Run's ledger.
    let followup_text = put_text(&content, tenant, "with image").await;
    let codec = ProtobufLedgerPayloadCodec;
    let payload = codec.encode(LedgerPayload::DomainEvent(DomainEvent::Conversation(
        ConversationEvent::MessageAccepted {
            project_task_target: None,
            message_id: MessageId::generate(),
            role: MessageRole::User,
            content_ref: followup_text,
            attachment_refs: vec![musteragent_runtime_contract::AttachmentRef {
                content_ref: image_ref.clone(),
                display_name: musteragent_runtime_contract::DisplayText::new("screenshot.png")
                    .expect("name"),
            }],
            requested_skill_refs: Vec::new(),
        },
    )));
    let now = UtcTimestamp::from_unix_millis(1_700_000_000_000);
    PostgresLedgerStore::new(pool.clone())
        .append(AppendRequest {
            tenant_id: tenant,
            conversation_id: fixture.conversation_id,
            expected_home_epoch: HomeEpoch::new(1).expect("epoch"),
            expected_offset: LedgerOffset::new(1),
            idempotency_key: IdempotencyKey::new(format!("img-rend-msg:{run}")).expect("key"),
            command_fingerprint: Sha256::digest(&payload),
            records: vec![ProposedRecord {
                schema_version: DottedKey::new("musteragent.runtime.record.v1").expect("schema"),
                record_id: LedgerRecordId::generate(),
                record_kind: LedgerRecordKind::DomainEvent,
                activity_id: Some(fixture.activity_id),
                run_id: Some(run),
                run_seq: Some(RunSeq::new(2).expect("run seq")),
                attempt_id: None,
                participant_id: Some(fixture.requester_id),
                producer: Producer::RuntimeApi,
                occurred_at: now,
                causation_id: None,
                correlation_id: CorrelationId::generate(),
                payload_hash: Sha256::digest(&payload),
                payload,
            }],
            outbox: Vec::new(),
        })
        .await
        .expect("append image message");

    let renditions = Arc::new(PostgresModelImageRenditions::with_default_encoder(
        pool.clone(),
        pg_content,
    ));
    let source = PostgresContextMaterialSource::new(
        pool.clone(),
        content.clone(),
        Arc::new(ProtobufSnapshotCodec),
        Arc::new(ProtobufLedgerPayloadCodec),
    )
    .with_image_renditions(renditions);

    let input = ContextPlanInput {
        mode: musteragent_context::ContextPlanMode::ToolCapable,
        active_model_route_ordinal: 0,
        attempt: fixture.attempt.clone(),
        next_iteration: 1,
        invocation_timing:
            musteragent_runtime_contract::execution_liveness::InvocationExecutionTiming::LegacyFixed {
                deadline: UtcTimestamp::from_unix_millis(i64::MAX),
            },
        continuation_ref: None,
        continuation_source_invocation_id: None,
        consecutive_empty_responses: 0,
    };

    // First load: generates rendition synchronously and populates image_renditions + source_content_refs.
    let first = source.load(&input).await.expect("first load");
    let ModelImageRenditionEntry::Ready(ref derived) = *first
        .image_renditions
        .get(&image_ref.content_id)
        .expect("image rendition present")
    else {
        panic!("expected Ready rendition");
    };
    assert_ne!(derived.content_ref.content_id, image_ref.content_id);
    assert_eq!((derived.width, derived.height), (1, 1));
    assert!(first.source_content_refs.contains(&image_ref));
    assert!(first.source_content_refs.contains(&derived.content_ref));

    // Second load: hits the persisted index and returns the identical rendition.
    let second = source.load(&input).await.expect("second load");
    assert_eq!(second.image_renditions, first.image_renditions);
    pool.close().await;
}

#[tokio::test]
async fn first_run_after_upgrade_defers_historical_images_without_ttft_regression() {
    use musteragent_context::{
        ContextEntry, ContextPresentationOrder, RenditionLoadMode, load_context_image_renditions,
    };
    use musteragent_raster_image::ModelImageV1Encoder;
    use musteragent_runtime_content::{
        ModelImageEncodePriority, ModelImageRenditions, model_image_rendition_backfill_queue,
    };
    use musteragent_runtime_model::{CanonicalContentPart, CanonicalMessage, CanonicalRole};
    use std::time::Instant;

    fn png_2560x1920(seed: u8) -> Vec<u8> {
        fn crc32(bytes: &[u8]) -> u32 {
            let mut crc = 0xFFFF_FFFFu32;
            for &byte in bytes {
                crc ^= u32::from(byte);
                for _ in 0..8 {
                    let mask = (crc & 1).wrapping_neg();
                    crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
                }
            }
            !crc
        }
        fn write_chunk(out: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
            out.extend_from_slice(&(data.len() as u32).to_be_bytes());
            let start = out.len();
            out.extend_from_slice(kind);
            out.extend_from_slice(data);
            out.extend_from_slice(&crc32(&out[start..]).to_be_bytes());
        }
        let (w, h) = (2560u32, 1920u32);
        let mut ihdr = Vec::with_capacity(13);
        ihdr.extend_from_slice(&w.to_be_bytes());
        ihdr.extend_from_slice(&h.to_be_bytes());
        ihdr.extend_from_slice(&[8, 2, 0, 0, 0]);
        let mut row = Vec::with_capacity(1 + (w as usize) * 3);
        row.push(0);
        for x in 0..w {
            row.push(((x.wrapping_mul(3) + u32::from(seed) * 29) % 256) as u8);
            row.push(((x.wrapping_mul(7) + u32::from(seed) * 17) % 256) as u8);
            row.push(((x ^ (u32::from(seed) * 41)) % 256) as u8);
        }
        let mut enc = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
        for _ in 0..h {
            std::io::Write::write_all(&mut enc, &row).expect("zlib row");
        }
        let compressed = enc.finish().expect("zlib finish");
        let mut out = Vec::new();
        out.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        write_chunk(&mut out, b"IHDR", &ihdr);
        write_chunk(&mut out, b"IDAT", &compressed);
        write_chunk(&mut out, b"IEND", &[]);
        out
    }

    let raw_images: Vec<Vec<u8>> = (0u8..10).map(png_2560x1920).collect();

    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("start postgres");
    let pool = postgres.pool().await.expect("connect postgres");
    musteragent_conformance::migrate(&pool)
        .await
        .expect("migrate");
    let key_id = DottedKey::new("test.context.rendition.ttft").expect("key");
    let keys =
        Arc::new(OpaqueRefKeyring::new(key_id.clone(), [(key_id, [51; 32])]).expect("keyring"));
    let store = PostgresContentStore::new(
        pool.clone(),
        Arc::new(ObjectStoreBlobStore::in_memory()),
        keys,
    );
    let renditions = Arc::new(PostgresModelImageRenditions::new(
        pool.clone(),
        store.clone(),
        Arc::new(ModelImageV1Encoder),
    ));

    let seed_tenant = |images: &[Vec<u8>]| {
        let store = store.clone();
        let images = images.to_vec();
        async move {
            let tenant = TenantId::generate();
            let prev_run = RunId::generate();
            let cur_run = RunId::generate();
            let mut entries = Vec::with_capacity(images.len() + 1);
            for (idx, bytes) in images.into_iter().enumerate() {
                let reference = store
                    .put(PutContent {
                        tenant_id: tenant,
                        media_type: MediaType::new("image/png").expect("media"),
                        bytes,
                    })
                    .await
                    .expect("put historical png");
                let seq = ConversationSeq::new((idx + 1) as u64).expect("seq");
                entries.push(ContextEntry {
                    history_page: None,
                    runtime_events: Vec::new(),
                    source_sequence: seq,
                    presentation_order: ContextPresentationOrder::ledger(seq),
                    source_record_ids: vec![LedgerRecordId::generate()],
                    source_run_id: Some(prev_run),
                    assistant_origin: None,
                    message: CanonicalMessage {
                        role: CanonicalRole::User,
                        content: vec![CanonicalContentPart::Image(reference)],
                        tool_calls: Vec::new(),
                        tool_call_id: None,
                        tool_name: None,
                        reasoning: None,
                    },
                    continuation_delta_for: None,
                });
            }
            let cur_seq = ConversationSeq::new((entries.len() + 1) as u64).expect("cur seq");
            entries.push(ContextEntry {
                history_page: None,
                runtime_events: Vec::new(),
                source_sequence: cur_seq,
                presentation_order: ContextPresentationOrder::ledger(cur_seq),
                source_record_ids: vec![LedgerRecordId::generate()],
                source_run_id: Some(cur_run),
                assistant_origin: None,
                message: CanonicalMessage {
                    role: CanonicalRole::User,
                    content: vec![CanonicalContentPart::Text(
                        musteragent_runtime_model::ModelText::new("summarize our photos")
                            .expect("text"),
                    )],
                    tool_calls: Vec::new(),
                    tool_call_id: None,
                    tool_name: None,
                    reasoning: None,
                },
                continuation_delta_for: None,
            });
            (tenant, cur_run, cur_seq, entries)
        }
    };

    // BEFORE (inline EnsureMissing over all 10 historical images before first model call):
    let (tenant_before, _cur_run_b, _cur_seq_b, entries_before) = seed_tenant(&raw_images).await;
    let t0 = Instant::now();
    let before_out = load_context_image_renditions(
        renditions.as_ref(),
        tenant_before,
        &entries_before,
        RenditionLoadMode::BackgroundBounded { max_ensures: 10 },
        None,
    )
    .await
    .expect("before inline load");
    let before_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(before_out.summary.sync_ready, 10);

    // AFTER (CurrentRunOnly on foreground Run + bounded background backfill):
    let (tenant_after, cur_run_a, cur_seq_a, entries_after) = seed_tenant(&raw_images).await;
    let (backfill_tx, backfill_rx) = model_image_rendition_backfill_queue();
    let t1 = Instant::now();
    let after_out = load_context_image_renditions(
        renditions.as_ref(),
        tenant_after,
        &entries_after,
        RenditionLoadMode::CurrentRunOnly {
            run_id: cur_run_a,
            admitted_sequence: cur_seq_a,
        },
        Some(&backfill_tx),
    )
    .await
    .expect("after foreground load");
    let after_ms = t1.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(after_out.summary.sync_ready, 0);
    assert_eq!(after_out.summary.miss, 10);
    assert_eq!(after_out.summary.backfill_enqueued, 10);

    // Drain background backfill and measure warm second Run (100% cache hit):
    drop(backfill_tx);
    backfill_rx
        .run_until(
            renditions.clone() as Arc<dyn ModelImageRenditions>,
            std::future::pending(),
        )
        .await;
    let t2 = Instant::now();
    let warm_out = load_context_image_renditions(
        renditions.as_ref(),
        tenant_after,
        &entries_after,
        RenditionLoadMode::CurrentRunOnly {
            run_id: cur_run_a,
            admitted_sequence: cur_seq_a,
        },
        None,
    )
    .await
    .expect("warm second run load");
    let warm_ms = t2.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(warm_out.summary.hit_ready, 10);
    assert_eq!(warm_out.summary.sync_ready, 0);
    assert_eq!(warm_out.summary.miss, 0);

    // Single-flight check: concurrent Background upload + Foreground Run share one encode.
    let single_src = store
        .put(PutContent {
            tenant_id: tenant_after,
            media_type: MediaType::new("image/png").expect("media"),
            bytes: raw_images[0].clone(),
        })
        .await
        .expect("put single-flight source");
    let (bg_res, fg_res) = tokio::join!(
        renditions.ensure_with_priority(
            tenant_after,
            &single_src,
            musteragent_runtime_content::ModelImageRenditionProfile::ModelImageV1,
            ModelImageEncodePriority::Background,
        ),
        renditions.ensure_with_priority(
            tenant_after,
            &single_src,
            musteragent_runtime_content::ModelImageRenditionProfile::ModelImageV1,
            ModelImageEncodePriority::Foreground,
        ),
    );
    assert_eq!(bg_res.expect("bg"), fg_res.expect("fg"));

    eprintln!(
        "TTFT_BENCHMARK_10x2560x1920_PNG: before_inline_ms={before_ms:.2} after_first_run_ms={after_ms:.2} after_warm_second_run_ms={warm_ms:.2}"
    );
    assert!(
        after_ms < before_ms / 10.0,
        "first Run after upgrade ({after_ms:.2} ms) must be >10x faster than inline history encoding ({before_ms:.2} ms)"
    );
    pool.close().await;
}
