#[allow(dead_code)]
#[path = "support/fixtures.rs"]
mod fixtures;

use std::sync::Barrier;

use open_archive::config::OracleConfig;
use open_archive::error::StorageError;
use open_archive::storage::{
    ArchiveLinkType, ArtifactExtractionResult, DerivedObjectEmbeddingStore,
    DerivedObjectSearchStore, DerivedObjectType, EnrichmentJobLifecycleStore, EnrichmentStateStore,
    EnrichmentTier, JobStatus, JobType, NewArchiveLink, NewDerivedObjectEmbedding,
    NewEnrichmentBatch, NewEnrichmentJob, NewReviewDecision, ObjectSearchFilters, ObjectStatus,
    OperatorStore, OracleDerivedMetadataStore, OracleDerivedObjectEmbeddingStore,
    OracleEnrichmentJobStore, OracleOperatorStore, OracleRetrievalReadStore, OracleReviewStore,
    OracleWritebackStore, ReconciliationDecision, ReconciliationDecisionKind, ResolvedAgentEntity,
    ResolvedAgentMemory, ReviewDecisionStatus, ReviewItemKind, ReviewQueueFilters, ReviewReadStore,
    ReviewWriteStore, ScopeType, UpdateObjectStatus, WritebackAction, WritebackOptions,
    WritebackStore,
};
use open_archive::{db, migrations, SourceTimestamp};
use oracledb::{Connection, ToDbValue, Vector, VectorData};

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn oracle_phase2_store_contracts() {
    assert_eq!(
        std::env::var("OA_ORACLE_INTEGRATION_TESTS").as_deref(),
        Ok("1")
    );
    assert_eq!(std::env::var("OA_ALLOW_SCHEMA_RESET").as_deref(), Ok("1"));
    let _guard = fixtures::lock_live_test();
    let mut config = OracleConfig::from_env().expect("Oracle integration configuration");
    if let Ok(value) = std::env::var("OA_TEST_ORACLE_USERNAME") {
        config.username = value;
    }
    if let Ok(value) = std::env::var("OA_TEST_ORACLE_PASSWORD") {
        config.password = value;
    }
    if let Ok(value) = std::env::var("OA_TEST_ORACLE_CONNECT_STRING") {
        config.connect_string = value;
    }
    migrations::oracle::reset(&config).unwrap();
    migrations::oracle::migrate(&config).unwrap();
    let conn = db::connect(&config).unwrap();
    seed_imported_artifacts(&conn);

    let writeback = OracleWritebackStore::new(config.clone());
    let embedding = OracleDerivedObjectEmbeddingStore::new(config.clone());
    let review = OracleReviewStore::new(config.clone());
    let metadata = OracleDerivedMetadataStore::new(config.clone());
    let job_store = OracleEnrichmentJobStore::new(config.clone());
    let operator = OracleOperatorStore::new(config.clone());
    let retrieval = OracleRetrievalReadStore::new(config);
    let jobs = WritebackOptions {
        enqueue_embed: true,
        enqueue_reconcile: true,
    };

    let mut memory = new_memory("memory-one", "one", "shared");
    memory.artifact_id = Some("imported-a".into());
    memory.valid_from =
        Some(SourceTimestamp::parse_rfc3339("2025-03-04T12:30:55.123456789-06:00").unwrap());
    let added = writeback.store_agent_memory(&memory, jobs).unwrap();
    assert_eq!(added.action, WritebackAction::Added);
    for (id, priority) in [
        (added.queued_embed_job_id.unwrap(), 50),
        (added.queued_reconcile_job_id.unwrap(), 60),
    ] {
        assert_eq!(
            scalar::<i32>(
                &conn,
                "SELECT priority_no FROM oa_enrichment_job WHERE job_id = :1",
                &[&id]
            ),
            priority
        );
    }

    memory.derived_object_id = "unused-memory-id".into();
    memory.artifact_id = None;
    memory.valid_from =
        Some(SourceTimestamp::parse_rfc3339("2025-03-04T18:30:55.123456789Z").unwrap());
    let duplicate = writeback.store_agent_memory(&memory, jobs).unwrap();
    assert_eq!(duplicate.action, WritebackAction::Noop);
    assert_eq!(duplicate.derived_object_id, "memory-one");
    assert_eq!(
        scalar::<i64>(
            &conn,
            "SELECT COUNT(*) FROM oa_artifact WHERE source_type = 'mcp_live'",
            &[]
        ),
        0
    );

    memory.artifact_id = Some("imported-b".into());
    assert_eq!(
        writeback.store_agent_memory(&memory, jobs).unwrap().action,
        WritebackAction::Noop
    );
    assert_eq!(scalar::<i64>(&conn, "SELECT COUNT(*) FROM oa_object_support WHERE derived_object_id = 'memory-one' AND artifact_id = 'imported-b'", &[]), 1);

    memory.artifact_id = None;
    memory.valid_from = None;
    memory.caller_candidate_key = Some("shared".into());
    memory.content_fingerprint = "updated".into();
    memory.body_text = "updated body".into();
    let updated = writeback.store_agent_memory(&memory, jobs).unwrap();
    assert_eq!(updated.action, WritebackAction::Updated);
    assert_eq!(updated.derived_object_id, "memory-one");
    assert_eq!(scalar::<i64>(&conn, "SELECT COUNT(*) FROM oa_derived_object WHERE derived_object_id = 'memory-one' AND valid_from IS NOT NULL", &[]), 1);
    assert_eq!(
        scalar::<i64>(
            &conn,
            "SELECT COUNT(*) FROM oa_artifact WHERE source_type = 'mcp_live'",
            &[]
        ),
        0
    );

    let mut second = new_memory("memory-two", "two", "shared");
    second.artifact_id = Some("imported-b".into());
    writeback
        .store_agent_memory(&second, WritebackOptions::default())
        .unwrap();
    conn.execute("UPDATE oa_derived_object SET origin_kind = 'inferred', confidence_score = 0.45 WHERE derived_object_id = 'memory-two'", &[]).unwrap();
    conn.commit().unwrap();

    let candidates = review
        .list_review_candidates(&ReviewQueueFilters::default(), 1)
        .unwrap();
    assert_eq!(
        candidates
            .iter()
            .map(|candidate| candidate.kind)
            .collect::<Vec<_>>(),
        [
            ReviewItemKind::ArtifactNeedsAttention,
            ReviewItemKind::ArtifactMissingSummary,
            ReviewItemKind::ObjectLowConfidence,
            ReviewItemKind::CandidateKeyCollision
        ]
    );
    assert_eq!(candidates[2].confidence_score, Some(0.45));
    assert_eq!(candidates[2].body_text.as_deref(), Some("Memory body"));
    assert_eq!(candidates[3].related_artifact_count, Some(2));

    let confidence_filter = ReviewQueueFilters {
        kinds: Some(vec![ReviewItemKind::ObjectLowConfidence]),
    };
    let mut decision = NewReviewDecision {
        review_decision_id: "decision".into(),
        item_id: "review:object_low_confidence:memory-two".into(),
        item_kind: ReviewItemKind::ObjectLowConfidence,
        artifact_id: "imported-b".into(),
        derived_object_id: Some("memory-two".into()),
        decision_status: ReviewDecisionStatus::Noted,
        note_text: Some("Investigating".repeat(5000)),
        decided_by: None,
    };
    review.record_review_decision(&decision).unwrap();
    assert_eq!(
        review
            .list_review_candidates(&confidence_filter, 5)
            .unwrap()
            .len(),
        1
    );
    decision.decision_status = ReviewDecisionStatus::Dismissed;
    review.record_review_decision(&decision).unwrap();
    assert!(review
        .list_review_candidates(&confidence_filter, 5)
        .unwrap()
        .is_empty());
    assert_eq!(
        scalar::<i64>(&conn, "SELECT COUNT(*) FROM oa_review_decision", &[]),
        1
    );

    assert_invalid(review.retry_artifact_enrichment("missing"));
    assert_invalid(review.retry_artifact_enrichment("imported-a"));
    let retry_id = review.retry_artifact_enrichment("imported-b").unwrap();
    assert_eq!(
        scalar::<String>(
            &conn,
            "SELECT job_type FROM oa_enrichment_job WHERE job_id = :1",
            &[&retry_id]
        ),
        "artifact_extract"
    );
    assert_invalid(review.retry_artifact_enrichment("imported-b"));

    let mut entity = ResolvedAgentEntity {
        derived_object_id: "entity".into(),
        support_artifact_id: Some("imported-a".into()),
        title: "Archive".into(),
        body_text: "A local archive".into(),
        entity_type: "project".into(),
        candidate_key: format!("project:{}", "é".repeat(500)),
        content_fingerprint: "entity-content".into(),
        contributed_by: Some("test".into()),
    };
    assert_eq!(
        writeback.store_agent_entity(&entity, jobs).unwrap().action,
        WritebackAction::Added
    );
    entity.derived_object_id = "unused-entity-id".into();
    entity.support_artifact_id = Some("imported-b".into());
    entity.title = " ARCHIVE ".into();
    assert_eq!(
        writeback.store_agent_entity(&entity, jobs).unwrap().action,
        WritebackAction::Noop
    );
    entity.body_text = "Updated description".into();
    let updated = writeback.store_agent_entity(&entity, jobs).unwrap();
    assert_eq!(updated.action, WritebackAction::Updated);
    assert_eq!(updated.derived_object_id, "entity");
    assert!(updated.queued_embed_job_id.is_some());
    assert!(updated.queued_reconcile_job_id.is_none());
    assert_eq!(
        scalar::<i64>(
            &conn,
            "SELECT COUNT(*) FROM oa_object_support WHERE derived_object_id = 'entity'",
            &[]
        ),
        2
    );

    let initial_embedding = NewDerivedObjectEmbedding {
        derived_object_id: "entity".into(),
        artifact_id: None,
        scope_type: ScopeType::Global,
        derived_object_type: DerivedObjectType::Entity,
        provider_name: "oracle-test".into(),
        model_name: "test".into(),
        content_text_hash: "one".into(),
        embedding: [1.0, -2.0, 3.125].repeat(512),
    };
    embedding
        .upsert_embeddings(std::slice::from_ref(&initial_embedding))
        .unwrap();
    let mut revised_embedding = initial_embedding.clone();
    revised_embedding.content_text_hash = "two".into();
    revised_embedding.embedding = [-0.125, 4.0, 5.0].repeat(512);
    embedding
        .upsert_embeddings(std::slice::from_ref(&revised_embedding))
        .unwrap();
    let row = conn.query_row(
        "SELECT embedding, artifact_id, content_text_hash FROM oa_derived_object_embedding WHERE derived_object_id = 'entity'", &[],
    ).unwrap();
    assert_eq!(
        row.get::<Vector>(0).unwrap(),
        Vector::Dense(VectorData::Float32(revised_embedding.embedding))
    );
    assert_eq!(row.get::<Option<String>>(1).unwrap(), None);
    assert_eq!(row.get::<String>(2).unwrap(), "two");
    let mut invalid_embedding = initial_embedding.clone();
    invalid_embedding.derived_object_id = "unknown-object".into();
    assert!(embedding
        .upsert_embeddings(&[initial_embedding, invalid_embedding])
        .is_err());
    assert_eq!(scalar::<String>(&conn, "SELECT content_text_hash FROM oa_derived_object_embedding WHERE derived_object_id = 'entity'", &[]), "two");

    let mut link = NewArchiveLink {
        archive_link_id: "link-one".into(),
        source_object_id: "memory-one".into(),
        target_object_id: "memory-two".into(),
        link_type: ArchiveLinkType::Contradicts,
        predicate: None,
        confidence_score: Some(0.9),
        rationale: Some("Conflicting claims".repeat(3000)),
        contributed_by: None,
        valid_from: None,
        valid_to: None,
    };
    assert_eq!(writeback.store_archive_link(&link).unwrap(), "link-one");
    link.archive_link_id = "link-two".into();
    link.rationale = None;
    assert_eq!(writeback.store_archive_link(&link).unwrap(), "link-one");
    assert_eq!(scalar::<String>(&conn, "SELECT target_artifact_id FROM oa_artifact_link WHERE source_artifact_id = 'imported-a' AND link_type = 'reconciled_object'", &[]), "imported-b");
    writeback.invalidate_archive_link("link-one").unwrap();
    assert_invalid(writeback.invalidate_archive_link("link-one"));
    assert_eq!(writeback.store_archive_link(&link).unwrap(), "link-two");

    second.derived_object_id = "memory-three".into();
    second.content_fingerprint = "three".into();
    second.caller_candidate_key = Some("shared".into());
    second.artifact_id = None;
    assert_eq!(
        writeback
            .store_agent_memory(&second, jobs)
            .unwrap()
            .derived_object_id,
        "memory-three"
    );
    assert_eq!(
        scalar::<String>(
            &conn,
            "SELECT object_status FROM oa_derived_object WHERE derived_object_id = 'memory-two'",
            &[]
        ),
        "superseded"
    );

    let mut replacement = new_memory("memory-four", "four", "replacement");
    replacement.supersedes_object_id = Some("entity".into());
    assert_invalid(writeback.store_agent_memory(&replacement, jobs));
    replacement.supersedes_object_id = Some("memory-three".into());
    let superseded = writeback.store_agent_memory(&replacement, jobs).unwrap();
    assert_eq!(superseded.action, WritebackAction::Superseded);
    assert_invalid(review.retry_artifact_enrichment(superseded.artifact_id.as_deref().unwrap()));

    let revision_id = scalar::<String>(&conn, "SELECT archive_link_id FROM oa_archive_link WHERE source_object_id = 'memory-four' AND link_type = 'supersedes'", &[]);
    assert_invalid(writeback.invalidate_archive_link(&revision_id));
    writeback
        .update_object_status(&UpdateObjectStatus {
            derived_object_id: "memory-one".into(),
            new_status: ObjectStatus::Superseded,
            replacement_object_id: Some("memory-four".into()),
            contributed_by: None,
        })
        .unwrap();
    assert_eq!(
        scalar::<String>(
            &conn,
            "SELECT object_status FROM oa_derived_object WHERE derived_object_id = 'memory-one'",
            &[]
        ),
        "superseded"
    );
    assert_invalid(writeback.store_archive_link(&link));

    let [left, right] = concurrently(|id| {
        writeback
            .store_agent_memory(
                &new_memory(id, "concurrent-fingerprint", "race"),
                WritebackOptions::default(),
            )
            .unwrap()
    });
    assert_eq!(left.derived_object_id, right.derived_object_id);
    assert!(matches!(
        (left.action, right.action),
        (WritebackAction::Added, WritebackAction::Noop)
            | (WritebackAction::Noop, WritebackAction::Added)
    ));

    let [left, right] = concurrently(|id| {
        let mut memory = new_memory(&format!("live-{id}"), id, id);
        memory.session_key = "concurrent-live-session".into();
        writeback
            .store_agent_memory(&memory, WritebackOptions::default())
            .unwrap()
    });
    assert_eq!(left.artifact_id, right.artifact_id);
    assert_eq!(
        (left.action, right.action),
        (WritebackAction::Added, WritebackAction::Added)
    );

    let [left, right] = concurrently(|id| {
        let mut candidate = entity.clone();
        candidate.candidate_key = "concurrent-entity".into();
        candidate.derived_object_id = format!("entity-{id}");
        candidate.support_artifact_id = Some(
            if id == "race-left" {
                "imported-a"
            } else {
                "imported-b"
            }
            .into(),
        );
        writeback
            .store_agent_entity(&candidate, WritebackOptions::default())
            .unwrap()
    });
    assert_eq!(left.derived_object_id, right.derived_object_id);
    assert_eq!(
        scalar::<i64>(
            &conn,
            "SELECT COUNT(*) FROM oa_object_support WHERE derived_object_id = :1",
            &[&left.derived_object_id]
        ),
        2
    );

    link.archive_link_id = "link-supersedes".into();
    link.link_type = ArchiveLinkType::Supersedes;
    link.source_object_id = "memory-four".into();
    link.target_object_id = left.derived_object_id;
    assert_invalid(writeback.store_archive_link(&link));
    link.target_object_id = "live-race-left".into();
    assert_eq!(
        writeback.store_archive_link(&link).unwrap(),
        "link-supersedes"
    );
    std::mem::swap(&mut link.source_object_id, &mut link.target_object_id);
    assert_invalid(writeback.store_archive_link(&link));

    // Gate-review regression checks:
    // 1. >4 KB CLOB payloads in EnrichmentStateStore (extraction + reconciliation + empty rationale)
    //    and EnrichmentJobLifecycleStore::fail_batch_record.
    let large_clob_job_id = "job-large-clob".to_string();
    job_store
        .enqueue_jobs(&[NewEnrichmentJob {
            job_id: large_clob_job_id.clone(),
            artifact_id: Some("imported-a".into()),
            job_type: JobType::ArtifactExtract,
            enrichment_tier: EnrichmentTier::Default,
            spawned_by_job_id: None,
            job_status: JobStatus::Pending,
            max_attempts: 3,
            priority_no: 100,
            required_capabilities: vec!["text".into()],
            payload_json: "{}".into(),
        }])
        .unwrap();
    let large_body = "x".repeat(6000);
    let extraction = ArtifactExtractionResult {
        extraction_result_id: "ext-large-1".into(),
        artifact_id: "imported-a".into(),
        job_id: large_clob_job_id.clone(),
        pipeline_name: "test".into(),
        pipeline_version: "v2".into(),
        summary_title: Some("Large summary".into()),
        summary_body_text: large_body.clone(),
        classifications: Vec::new(),
        memories: Vec::new(),
        entities: Vec::new(),
        relationships: Vec::new(),
        status: "completed".into(),
        error_message: None,
    };
    metadata.save_extraction_result(&extraction).unwrap();
    metadata.save_extraction_result(&extraction).unwrap();
    assert_eq!(
        metadata
            .load_extraction_result("ext-large-1")
            .unwrap()
            .expect("large extraction result should round-trip")
            .summary_body_text
            .len(),
        6000
    );
    assert!(metadata
        .load_extraction_result("missing-ext")
        .unwrap()
        .is_none());
    let decisions = vec![
        ReconciliationDecision {
            reconciliation_decision_id: "dec-large-1".into(),
            artifact_id: "imported-a".into(),
            job_id: large_clob_job_id.clone(),
            extraction_result_id: "ext-large-1".into(),
            pipeline_name: "test".into(),
            pipeline_version: "v2".into(),
            decision_kind: ReconciliationDecisionKind::CreateNew,
            target_kind: "memory".into(),
            target_key: "large-key".into(),
            matched_object_id: None,
            rationale: large_body.clone(),
            status: "completed".into(),
            error_message: None,
        },
        ReconciliationDecision {
            reconciliation_decision_id: "dec-empty-rationale".into(),
            artifact_id: "imported-a".into(),
            job_id: large_clob_job_id.clone(),
            extraction_result_id: "ext-large-1".into(),
            pipeline_name: "test".into(),
            pipeline_version: "v2".into(),
            decision_kind: ReconciliationDecisionKind::CreateNew,
            target_kind: "memory".into(),
            target_key: "empty-rationale-key".into(),
            matched_object_id: None,
            rationale: String::new(),
            status: "completed".into(),
            error_message: None,
        },
    ];
    metadata.save_reconciliation_decisions(&decisions).unwrap();
    let loaded_decisions = metadata
        .load_reconciliation_decisions("ext-large-1")
        .unwrap();
    assert_eq!(loaded_decisions.len(), 2);
    assert!(metadata
        .load_reconciliation_decisions("missing-ext")
        .unwrap()
        .is_empty());

    let batch = NewEnrichmentBatch {
        provider_batch_id: "batch-large-err".into(),
        provider_name: "test".into(),
        stage_name: "extract".into(),
        phase_name: "extract".into(),
        owner_worker_id: "worker-1".into(),
        context_json: None,
    };
    job_store.record_batch_submission(&batch, &[]).unwrap();
    job_store
        .fail_batch_record("batch-large-err", &"batch failure detail ".repeat(400))
        .unwrap();

    // 2. Operator status snapshot works cleanly across repeated pooled calls.
    let status = operator.load_archive_status().unwrap();
    assert!(status.artifact_count >= 2);

    // 3. Opposite cosine vector similarity clamps to >= 0.0 and punctuation-only
    //    search_objects returns empty rather than all active objects.
    let opp_query: Vec<f32> = [0.125, -4.0, -5.0].repeat(512);
    let opp_hits = retrieval
        .search_objects_by_embedding(&ObjectSearchFilters::default(), &opp_query, 5)
        .unwrap();
    assert!(!opp_hits.is_empty());
    assert!(opp_hits
        .iter()
        .all(|hit| hit.similarity_score.unwrap_or(-1.0) >= 0.0));

    let punct_hits = retrieval
        .search_objects(
            &ObjectSearchFilters {
                query: Some("---".into()),
                ..ObjectSearchFilters::default()
            },
            10,
        )
        .unwrap();
    assert!(punct_hits.is_empty());
}

fn concurrently<T: Send>(write: impl Fn(&str) -> T + Sync) -> [T; 2] {
    let gate = Barrier::new(2);
    std::thread::scope(|scope| {
        ["race-left", "race-right"]
            .map(|id| {
                let gate = &gate;
                let write = &write;
                scope.spawn(move || {
                    gate.wait();
                    write(id)
                })
            })
            .map(|thread| thread.join().unwrap())
    })
}

fn new_memory(id: &str, fingerprint: &str, key: &str) -> ResolvedAgentMemory {
    ResolvedAgentMemory {
        derived_object_id: id.into(),
        artifact_id: None,
        session_key: "integration-session".into(),
        session_title: "Session".into(),
        title: "Memory".into(),
        body_text: "Memory body".into(),
        memory_type: "fact".into(),
        caller_candidate_key: None,
        candidate_key: key.into(),
        content_fingerprint: fingerprint.into(),
        supersedes_object_id: None,
        valid_from: None,
        valid_to: None,
        contributed_by: Some("test".into()),
    }
}

fn scalar<T: for<'a> oracledb::FromDbValue<'a>>(
    conn: &Connection,
    sql: &str,
    binds: &[&dyn ToDbValue],
) -> T {
    conn.query_row(sql, binds).unwrap().get(0).unwrap()
}

fn assert_invalid<T: std::fmt::Debug>(result: Result<T, StorageError>) {
    assert!(
        matches!(result, Err(StorageError::InvalidDerivationWrite { .. })),
        "{result:?}"
    );
}

fn seed_imported_artifacts(conn: &Connection) {
    conn.execute(
        "INSERT INTO oa_object_ref
         (object_id, object_kind, storage_provider, storage_key, mime_type, size_bytes, sha256)
         VALUES ('payload', 'import_payload', 'test', 'payload', 'text/plain', 0, 'payload-hash')",
        &[],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO oa_import (import_id, source_type, import_status, payload_object_id, source_content_hash)
         VALUES ('import', 'text_file', 'completed', 'payload', 'import-hash')", &[],
    ).unwrap();
    for (id, status) in [("imported-a", "failed"), ("imported-b", "partial")] {
        conn.execute_named(
            "INSERT INTO oa_artifact
             (artifact_id, import_id, artifact_class, source_type, artifact_status,
              enrichment_status, source_conversation_hash, content_hash_version,
              content_facets_json, normalization_version)
             VALUES (:id, 'import', 'document', 'text_file', 'normalized',
                     :status, :id, 'test', '[]', 'test')",
            &[("id", &id), ("status", &status)],
        )
        .unwrap();
    }
    conn.commit().unwrap();
}
