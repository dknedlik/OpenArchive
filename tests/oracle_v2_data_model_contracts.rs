#![deny(warnings)]

#[allow(dead_code)]
#[path = "support/fixtures.rs"]
mod fixtures;

use std::sync::{Arc, MutexGuard};
use std::time::Duration;

use open_archive::app::context_pack::{ContextPackRequest, ContextPackService};
use open_archive::app::search::{ArchiveSearchRequest, ArchiveSearchService, SearchMatchKind};
use open_archive::app::writeback::WritebackService;
use open_archive::config::{
    BatchPipelineModeConfig, DirectPipelineModeConfig, EnrichmentPipelineConfig,
    ExtractionChunkingConfig, InferenceExecutionMode, OracleConfig, StageConfig,
};
use open_archive::enrichment_worker::{start_enrichment_pipeline, EnrichmentPipelineResources};
use open_archive::migrations;
use open_archive::object_store::StoredObject;
use open_archive::processor::StubProcessorFactory;
use open_archive::shutdown::ShutdownToken;
use open_archive::storage::{
    ArchiveLinkType, ArtifactClass, ArtifactDetailReadStore, ArtifactExtractPayload,
    ArtifactStatus, ClassificationTag, CrossArtifactReadStore, DerivationRunStatus,
    DerivationRunType, DerivedMetadataWriteStore, DerivedObjectEmbeddingStore,
    DerivedObjectLookupStore, DerivedObjectPayload, DerivedObjectSearchStore, DerivedObjectType,
    EnrichmentJobLifecycleStore, EnrichmentStatus, EntityObjectJson, ImportStatus,
    ImportWriteStore, InputScopeType, JobStatus, JobType, LinkDirection, NewAgentEntity,
    NewAgentMemory, NewArchiveLink, NewArtifact, NewDerivationRun, NewDerivedObject,
    NewDerivedObjectEmbedding, NewEnrichmentJob, NewImport, NewImportObjectRef, NewObjectSupport,
    NewSegment, ObjectSearchFilters, ObjectStatus, OracleArtifactReadStore,
    OracleDerivedMetadataStore, OracleDerivedObjectEmbeddingStore, OracleEnrichmentJobStore,
    OracleImportWriteStore, OracleRetrievalReadStore, OracleReviewStore, OracleWritebackStore,
    OriginKind, PayloadFormat, ReviewWriteStore, ScopeType, SegmentType, SourceType,
    SummaryObjectJson, VisibilityStatus, WriteArtifactSet, WriteDerivationAttempt,
    WriteDerivedObject, WriteImportSet, WritebackAction, WritebackOptions,
};

struct OracleContractDb {
    config: OracleConfig,
    _guard: MutexGuard<'static, ()>,
}

impl OracleContractDb {
    fn reset() -> Self {
        assert_eq!(
            std::env::var("OA_ORACLE_INTEGRATION_TESTS").as_deref(),
            Ok("1")
        );
        assert_eq!(std::env::var("OA_ALLOW_SCHEMA_RESET").as_deref(), Ok("1"));
        let guard = fixtures::lock_live_test();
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
        migrations::oracle::reset(&config).expect("reset disposable Oracle schema");
        migrations::oracle::migrate(&config).expect("migrate Oracle schema");
        Self {
            config,
            _guard: guard,
        }
    }
}

fn seed_imported_artifact(config: &OracleConfig, suffix: &str) -> String {
    let payload_id = format!("payload-{suffix}");
    let import_id = format!("import-{suffix}");
    let artifact_id = format!("artifact-{suffix}");
    let segment_id = format!("seg-{suffix}-0");
    let job_id = format!("job-{suffix}");
    let store = OracleImportWriteStore::new(config.clone());
    store
        .write_import(WriteImportSet {
            payload_object: NewImportObjectRef {
                object_id: payload_id.clone(),
                payload_format: PayloadFormat::ChatGptExportJson,
                mime_type: "application/json".to_string(),
                size_bytes: 16,
                sha256: format!("sha-{suffix}"),
                stored_object: StoredObject {
                    object_id: payload_id.clone(),
                    provider: "test".to_string(),
                    storage_key: format!("test/{payload_id}"),
                    mime_type: "application/json".to_string(),
                    size_bytes: 16,
                    sha256: format!("sha-{suffix}"),
                },
            },
            import: NewImport {
                import_id: import_id.clone(),
                source_type: SourceType::ChatGptExport,
                import_status: ImportStatus::Pending,
                payload_object_id: payload_id,
                source_filename: Some(format!("{suffix}.json")),
                source_content_hash: format!("hash-{suffix}"),
                conversation_count_detected: 1,
            },
            artifact_sets: vec![WriteArtifactSet {
                artifact: NewArtifact {
                    artifact_id: artifact_id.clone(),
                    import_id: import_id.clone(),
                    artifact_class: ArtifactClass::Conversation,
                    source_type: SourceType::ChatGptExport,
                    artifact_status: ArtifactStatus::Captured,
                    enrichment_status: EnrichmentStatus::Completed,
                    source_conversation_key: Some(format!("conv-{suffix}")),
                    source_conversation_hash: format!("art-hash-{suffix}"),
                    title: Some(format!("Artifact {suffix}")),
                    created_at_source: None,
                    started_at: None,
                    ended_at: None,
                    primary_language: Some("en".to_string()),
                    content_hash_version: "v1".to_string(),
                    content_facets_json: r#"["text"]"#.to_string(),
                    normalization_version: "1.0.0".to_string(),
                },
                participants: Vec::new(),
                segments: vec![NewSegment {
                    segment_id,
                    artifact_id: artifact_id.clone(),
                    participant_id: None,
                    segment_type: SegmentType::ContentBlock,
                    source_segment_key: Some("s0".to_string()),
                    parent_segment_id: None,
                    sequence_no: 0,
                    created_at_source: None,
                    text_content: format!("Content for {suffix}"),
                    text_content_hash: format!("seg-hash-{suffix}"),
                    locator_json: None,
                    visibility_status: VisibilityStatus::Visible,
                    unsupported_content_json: None,
                }],
                imported_note_metadata: Default::default(),
                job: NewEnrichmentJob {
                    job_id,
                    artifact_id: Some(artifact_id.clone()),
                    job_type: JobType::ArtifactExtract,
                    enrichment_tier: open_archive::storage::EnrichmentTier::Default,
                    spawned_by_job_id: None,
                    job_status: JobStatus::Completed,
                    max_attempts: 3,
                    priority_no: 100,
                    required_capabilities: vec!["text".to_string()],
                    payload_json: ArtifactExtractPayload::new_v1(
                        &artifact_id,
                        &import_id,
                        SourceType::ChatGptExport,
                        None,
                        Vec::new(),
                        Vec::new(),
                    )
                    .to_json(),
                },
            }],
        })
        .expect("seed import should succeed");
    artifact_id
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn canonical_entity_keeps_stable_id_and_inbound_edges_across_updates() {
    let db = OracleContractDb::reset();
    let art_id = seed_imported_artifact(&db.config, "ent-art");

    let wb_store = Arc::new(OracleWritebackStore::new(db.config.clone()));
    let wb = WritebackService::with_options(
        wb_store,
        WritebackOptions {
            enqueue_embed: true,
            enqueue_reconcile: true,
        },
    );
    let read_store = OracleRetrievalReadStore::new(db.config.clone());

    // Store entity attached to artifact BEFORE any summary exists (uses oa_object_support).
    let created = wb
        .store_entity(NewAgentEntity {
            derived_object_id: "ent-oa-1".to_string(),
            artifact_id: Some(art_id.clone()),
            title: "OpenArchive".to_string(),
            body_text: "Local-first personal memory archive.".to_string(),
            entity_type: "service".to_string(), // synonym -> canonical "system"
            candidate_key: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("initial entity write should succeed");
    assert_eq!(created.action, WritebackAction::Added);
    assert_eq!(created.derived_object_id, "ent-oa-1");
    assert!(created.queued_embed_job_id.is_some());
    assert!(created.queued_reconcile_job_id.is_some());

    // Store a memory and link it -> entity via About.
    let mem = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-about-oa".to_string(),
            artifact_id: Some(art_id.clone()),
            session_key: None,
            title: "OpenArchive storage choice".to_string(),
            body_text: "OpenArchive uses SQLite locally.".to_string(),
            memory_type: "decision".to_string(),
            candidate_key: None,
            supersedes_object_id: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("memory write should succeed");
    wb.store_link(NewArchiveLink {
        archive_link_id: "alink-about-1".to_string(),
        source_object_id: mem.derived_object_id.clone(),
        target_object_id: created.derived_object_id.clone(),
        link_type: ArchiveLinkType::About,
        predicate: None,
        confidence_score: Some(1.0),
        rationale: Some("Memory is about OpenArchive".to_string()),
        contributed_by: Some("claude".to_string()),
        valid_from: None,
        valid_to: None,
    })
    .expect("about link should succeed");

    // Identical writeback is a NOOP returning the same stable ID.
    let noop = wb
        .store_entity(NewAgentEntity {
            derived_object_id: "ent-oa-duplicate".to_string(),
            artifact_id: None,
            title: "OpenArchive".to_string(),
            body_text: "Local-first personal memory archive.".to_string(),
            entity_type: "software".to_string(),
            candidate_key: None,
            contributed_by: Some("gemini".to_string()),
        })
        .expect("noop entity write should succeed");
    assert_eq!(noop.action, WritebackAction::Noop);
    assert_eq!(noop.derived_object_id, "ent-oa-1");
    assert!(noop.queued_embed_job_id.is_none());

    // Description update modifies in place with the SAME stable ID so inbound edges stay intact.
    let updated = wb
        .store_entity(NewAgentEntity {
            derived_object_id: "ent-oa-v2".to_string(),
            artifact_id: None,
            title: "OpenArchive".to_string(),
            body_text: "Local-first multi-LLM personal archive and memory graph.".to_string(),
            entity_type: "software".to_string(),
            candidate_key: None,
            contributed_by: Some("gemini".to_string()),
        })
        .expect("updated entity write should succeed");
    assert_eq!(updated.action, WritebackAction::Updated);
    assert_eq!(updated.derived_object_id, "ent-oa-1");
    assert!(updated.queued_embed_job_id.is_some());

    // Inbound About edge from mem-about-oa is still attached to ent-oa-1.
    let related = read_store
        .get_related_objects("ent-oa-1", false, 20)
        .expect("related query");
    assert_eq!(related.len(), 1);
    assert_eq!(related[0].derived_object_id, "mem-about-oa");
    assert_eq!(related[0].direction, Some(LinkDirection::Incoming));
    assert_eq!(related[0].link_type, Some(ArchiveLinkType::About));

    // Artifact detail surfaces the canonical global entity via oa_object_support.
    let detail = read_store
        .load_artifact_detail(&art_id, false)
        .expect("load detail")
        .expect("artifact exists");
    assert_eq!(detail.segment_count, 1);
    assert!(detail.segments.is_empty());
    let entity_entry = detail
        .derived_objects
        .iter()
        .find(|o| o.derived_object_id == "ent-oa-1")
        .expect("canonical entity should surface via oa_object_support");
    assert_eq!(entity_entry.scope_type, ScopeType::Global);
    assert_eq!(
        entity_entry.body_text.as_deref(),
        Some("Local-first multi-LLM personal archive and memory graph.")
    );
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn atomic_live_memory_writeback_gating_and_job_enqueue() {
    let db = OracleContractDb::reset();
    let wb_store = Arc::new(OracleWritebackStore::new(db.config.clone()));
    let wb = WritebackService::with_options(
        wb_store,
        WritebackOptions {
            enqueue_embed: true,
            enqueue_reconcile: true,
        },
    );
    let read_store = OracleRetrievalReadStore::new(db.config.clone());

    // 1. Standalone live memory creates synthetic mcp_live session artifact + enqueues jobs.
    let added = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-live-1".to_string(),
            artifact_id: None,
            session_key: Some("live:claude:2026-11-25".to_string()),
            title: "Preferred editor".to_string(),
            body_text: "David prefers Neovim for quick edits.".to_string(),
            memory_type: "preference".to_string(),
            candidate_key: Some("pref:editor".to_string()),
            supersedes_object_id: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("live memory add");
    assert_eq!(added.action, WritebackAction::Added);
    assert_eq!(added.derived_object_id, "mem-live-1");
    let live_art_id = added
        .artifact_id
        .clone()
        .expect("synthetic mcp_live artifact should be returned");
    assert!(added.queued_embed_job_id.is_some());
    assert!(added.queued_reconcile_job_id.is_some());

    // Synthetic mcp_live artifact has import_id = NULL so retry_artifact_enrichment rejects it cleanly.
    assert!(OracleReviewStore::new(db.config.clone())
        .retry_artifact_enrichment(&live_art_id)
        .is_err());

    // 2. Identical content -> NOOP (even with a different derived_object_id).
    let noop = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-live-dup".to_string(),
            artifact_id: None,
            session_key: Some("live:claude:2026-11-25".to_string()),
            title: "Preferred editor".to_string(),
            body_text: "David prefers Neovim for quick edits.".to_string(),
            memory_type: "preference".to_string(),
            candidate_key: Some("pref:editor".to_string()),
            supersedes_object_id: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("duplicate live memory should noop");
    assert_eq!(noop.action, WritebackAction::Noop);
    assert_eq!(noop.derived_object_id, "mem-live-1");
    assert!(noop.queued_embed_job_id.is_none());

    // 3. Same caller candidate_key with new body -> UPDATE in place.
    let updated = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-live-upd".to_string(),
            artifact_id: None,
            session_key: Some("live:claude:2026-11-25".to_string()),
            title: "Preferred editor".to_string(),
            body_text: "David uses Neovim and Zed depending on the repo.".to_string(),
            memory_type: "preference".to_string(),
            candidate_key: Some("pref:editor".to_string()),
            supersedes_object_id: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("same candidate_key should update");
    assert_eq!(updated.action, WritebackAction::Updated);
    assert_eq!(updated.derived_object_id, "mem-live-1");
    assert_eq!(updated.artifact_id.as_deref(), Some(live_art_id.as_str()));
    assert!(updated.queued_embed_job_id.is_some());

    // 4. Explicit supersedes_object_id -> SUPERSEDE (new active row + old superseded + Supersedes edge).
    let superseded = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-live-v2".to_string(),
            artifact_id: None,
            session_key: Some("live:claude:2026-11-25".to_string()),
            title: "Preferred editor (2026)".to_string(),
            body_text: "David switched fully to Helix.".to_string(),
            memory_type: "preference".to_string(),
            candidate_key: Some("pref:editor".to_string()),
            supersedes_object_id: Some("mem-live-1".to_string()),
            valid_from: None,
            valid_to: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("explicit supersession should succeed");
    assert_eq!(superseded.action, WritebackAction::Superseded);
    assert_eq!(superseded.derived_object_id, "mem-live-v2");
    assert_eq!(
        superseded.artifact_id.as_deref(),
        Some(live_art_id.as_str())
    );

    // Active search returns only mem-live-v2; include_inactive traversal exposes mem-live-1.
    let active_related = read_store
        .get_related_objects("mem-live-v2", false, 20)
        .expect("active related");
    assert!(active_related.is_empty());

    let history = read_store
        .get_related_objects("mem-live-v2", true, 20)
        .expect("inactive history related");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].derived_object_id, "mem-live-1");
    assert_eq!(history[0].object_status, ObjectStatus::Superseded);
    assert_eq!(history[0].direction, Some(LinkDirection::Outgoing));
    assert_eq!(history[0].link_type, Some(ArchiveLinkType::Supersedes));
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn reenrichment_preserves_live_mcp_memories_and_other_artifact_support() {
    let db = OracleContractDb::reset();
    let art_a = seed_imported_artifact(&db.config, "art-a");
    let art_b = seed_imported_artifact(&db.config, "art-b");

    let derived_store = OracleDerivedMetadataStore::new(db.config.clone());
    let wb = WritebackService::new(Arc::new(OracleWritebackStore::new(db.config.clone())));
    let read_store = OracleRetrievalReadStore::new(db.config.clone());

    // Agent writes a live memory attached to art_a.
    let live_mem = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-agent-keep".to_string(),
            artifact_id: Some(art_a.clone()),
            session_key: None,
            title: "Human curated insight".to_string(),
            body_text: "Must survive artifact re-enrichment.".to_string(),
            memory_type: "project_fact".to_string(),
            candidate_key: None,
            supersedes_object_id: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("agent memory write");
    assert_eq!(live_mem.action, WritebackAction::Added);

    let now = open_archive::SourceTimestamp::from(chrono::Utc::now());

    // Derivation run 1 on art_a: creates Summary, inferred Memory, and global canonical Entity.
    derived_store
        .write_derivation_attempt(WriteDerivationAttempt {
            run: NewDerivationRun {
                derivation_run_id: "run-a-1".to_string(),
                artifact_id: Some(art_a.clone()),
                job_id: None,
                run_type: DerivationRunType::ArtifactReconciliation,
                pipeline_name: "test".to_string(),
                pipeline_version: "v2".to_string(),
                provider_name: Some("stub".to_string()),
                model_name: None,
                prompt_version: None,
                run_status: DerivationRunStatus::Completed,
                input_scope_type: InputScopeType::Artifact,
                input_scope_json: "{}".to_string(),
                started_at: now.clone(),
                completed_at: Some(now.clone()),
                error_message: None,
            },
            objects: vec![
                WriteDerivedObject {
                    object: NewDerivedObject {
                        derived_object_id: "sum-a-1".to_string(),
                        artifact_id: Some(art_a.clone()),
                        derivation_run_id: "run-a-1".to_string(),
                        origin_kind: OriginKind::Inferred,
                        object_status: ObjectStatus::Active,
                        confidence_score: Some(0.9),
                        confidence_label: None,
                        scope_type: ScopeType::Artifact,
                        scope_id: art_a.clone(),
                        valid_from: None,
                        valid_to: None,
                        payload: DerivedObjectPayload::Summary {
                            title: Some("Summary A v1".to_string()),
                            body_text: "First summary".to_string(),
                            object_json: Some(SummaryObjectJson {
                                dossier: None,
                                summary_kind: Some("artifact".to_string()),
                                summary_version: Some("v2".to_string()),
                                classifications: Vec::new(),
                            }),
                        },
                    },
                },
                WriteDerivedObject {
                    object: NewDerivedObject {
                        derived_object_id: "ent-shared".to_string(),
                        artifact_id: None,
                        derivation_run_id: "run-a-1".to_string(),
                        origin_kind: OriginKind::Inferred,
                        object_status: ObjectStatus::Active,
                        confidence_score: None,
                        confidence_label: None,
                        scope_type: ScopeType::Global,
                        scope_id: "entity:qdrant:software".to_string(),
                        valid_from: None,
                        valid_to: None,
                        payload: DerivedObjectPayload::Entity {
                            title: Some("Qdrant".to_string()),
                            body_text: "Vector database".to_string(),
                            object_json: EntityObjectJson {
                                entity_type: "software".to_string(),
                                candidate_key: "entity:qdrant:software".to_string(),
                            },
                        },
                    },
                },
            ],
            supports: vec![NewObjectSupport {
                support_id: "sup-a-ent".to_string(),
                derived_object_id: "ent-shared".to_string(),
                artifact_id: art_a.clone(),
                derivation_run_id: "run-a-1".to_string(),
                segment_id: None,
                origin_kind: OriginKind::Inferred,
            }],
            archive_links: Vec::new(),
            superseded_object_ids: Vec::new(),
            embed_job: None,
        })
        .expect("run-a-1 write");

    // Derivation run on art_b attaches support for the same canonical entity ent-shared.
    derived_store
        .write_derivation_attempt(WriteDerivationAttempt {
            run: NewDerivationRun {
                derivation_run_id: "run-b-1".to_string(),
                artifact_id: Some(art_b.clone()),
                job_id: None,
                run_type: DerivationRunType::ArtifactReconciliation,
                pipeline_name: "test".to_string(),
                pipeline_version: "v2".to_string(),
                provider_name: Some("stub".to_string()),
                model_name: None,
                prompt_version: None,
                run_status: DerivationRunStatus::Completed,
                input_scope_type: InputScopeType::Artifact,
                input_scope_json: "{}".to_string(),
                started_at: now.clone(),
                completed_at: Some(now.clone()),
                error_message: None,
            },
            objects: Vec::new(),
            supports: vec![NewObjectSupport {
                support_id: "sup-b-ent".to_string(),
                derived_object_id: "ent-shared".to_string(),
                artifact_id: art_b.clone(),
                derivation_run_id: "run-b-1".to_string(),
                segment_id: None,
                origin_kind: OriginKind::Inferred,
            }],
            archive_links: Vec::new(),
            superseded_object_ids: Vec::new(),
            embed_job: None,
        })
        .expect("run-b-1 write");

    // Re-enrich art_a (run 2) WITHOUT mentioning ent-shared.
    derived_store
        .write_derivation_attempt(WriteDerivationAttempt {
            run: NewDerivationRun {
                derivation_run_id: "run-a-2".to_string(),
                artifact_id: Some(art_a.clone()),
                job_id: None,
                run_type: DerivationRunType::ArtifactReconciliation,
                pipeline_name: "test".to_string(),
                pipeline_version: "v2".to_string(),
                provider_name: Some("stub".to_string()),
                model_name: None,
                prompt_version: None,
                run_status: DerivationRunStatus::Completed,
                input_scope_type: InputScopeType::Artifact,
                input_scope_json: "{}".to_string(),
                started_at: now.clone(),
                completed_at: Some(now),
                error_message: None,
            },
            objects: vec![WriteDerivedObject {
                object: NewDerivedObject {
                    derived_object_id: "sum-a-2".to_string(),
                    artifact_id: Some(art_a.clone()),
                    derivation_run_id: "run-a-2".to_string(),
                    origin_kind: OriginKind::Inferred,
                    object_status: ObjectStatus::Active,
                    confidence_score: Some(0.95),
                    confidence_label: None,
                    scope_type: ScopeType::Artifact,
                    scope_id: art_a.clone(),
                    valid_from: None,
                    valid_to: None,
                    payload: DerivedObjectPayload::Summary {
                        title: Some("Summary A v2".to_string()),
                        body_text: "Refreshed summary".to_string(),
                        object_json: Some(SummaryObjectJson {
                            dossier: None,
                            summary_kind: Some("artifact".to_string()),
                            summary_version: Some("v2".to_string()),
                            classifications: Vec::new(),
                        }),
                    },
                },
            }],
            supports: Vec::new(),
            archive_links: Vec::new(),
            superseded_object_ids: Vec::new(),
            embed_job: None,
        })
        .expect("run-a-2 write");

    // Verify art_a: sum-a-1 superseded, sum-a-2 active, AND mem-agent-keep STILL active!
    let detail_a = read_store
        .load_artifact_detail(&art_a, false)
        .expect("detail a")
        .expect("exists");
    let ids_a: Vec<&str> = detail_a
        .derived_objects
        .iter()
        .map(|o| o.derived_object_id.as_str())
        .collect();
    assert!(ids_a.contains(&"sum-a-2"));
    assert!(ids_a.contains(&"mem-agent-keep"));
    assert!(!ids_a.contains(&"sum-a-1"));
    assert!(
        !ids_a.contains(&"ent-shared"),
        "art_a inferred support for ent-shared should be replaced"
    );

    // Verify art_b: ent-shared is STILL active and supported by art_b!
    let detail_b = read_store
        .load_artifact_detail(&art_b, false)
        .expect("detail b")
        .expect("exists");
    assert!(detail_b
        .derived_objects
        .iter()
        .any(|o| o.derived_object_id == "ent-shared"));
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn directed_multi_edge_graph_and_link_invalidation_reestablishment() {
    let db = OracleContractDb::reset();
    let wb = WritebackService::new(Arc::new(OracleWritebackStore::new(db.config.clone())));
    let read_store = OracleRetrievalReadStore::new(db.config.clone());

    let ent_a = wb
        .store_entity(NewAgentEntity {
            derived_object_id: "ent-a".to_string(),
            artifact_id: None,
            title: "OpenArchive".to_string(),
            body_text: "Personal archive".to_string(),
            entity_type: "project".to_string(),
            candidate_key: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("ent a");
    let ent_b = wb
        .store_entity(NewAgentEntity {
            derived_object_id: "ent-b".to_string(),
            artifact_id: None,
            title: "SQLite".to_string(),
            body_text: "Embedded database".to_string(),
            entity_type: "software".to_string(),
            candidate_key: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("ent b");

    // Create TWO distinct active edges between the same pair (ent_a -> ent_b).
    wb.store_link(NewArchiveLink {
        archive_link_id: "alink-dep-1".to_string(),
        source_object_id: ent_a.derived_object_id.clone(),
        target_object_id: ent_b.derived_object_id.clone(),
        link_type: ArchiveLinkType::DependsOn,
        predicate: Some("uses_storage".to_string()),
        confidence_score: Some(0.95),
        rationale: Some("Default local relational backend".to_string()),
        contributed_by: Some("claude".to_string()),
        valid_from: None,
        valid_to: None,
    })
    .expect("depends_on link");
    wb.store_link(NewArchiveLink {
        archive_link_id: "alink-rel-1".to_string(),
        source_object_id: ent_a.derived_object_id.clone(),
        target_object_id: ent_b.derived_object_id.clone(),
        link_type: ArchiveLinkType::RelatedTo,
        predicate: Some("tested_with".to_string()),
        confidence_score: Some(0.85),
        rationale: Some("Primary inner-loop test target".to_string()),
        contributed_by: Some("claude".to_string()),
        valid_from: None,
        valid_to: None,
    })
    .expect("related_to link");

    // Both edges preserved (deduped by archive_link_id, NOT collapsed by neighbor ID).
    let out_edges = read_store
        .get_related_objects("ent-a", false, 20)
        .expect("outgoing");
    assert_eq!(out_edges.len(), 2);
    assert!(out_edges
        .iter()
        .all(|e| e.direction == Some(LinkDirection::Outgoing)));
    assert!(out_edges
        .iter()
        .any(|e| e.link_type == Some(ArchiveLinkType::DependsOn)
            && e.predicate.as_deref() == Some("uses_storage")));
    assert!(out_edges
        .iter()
        .any(|e| e.link_type == Some(ArchiveLinkType::RelatedTo)
            && e.predicate.as_deref() == Some("tested_with")));

    // Incoming perspective from ent-b.
    let in_edges = read_store
        .get_related_objects("ent-b", false, 20)
        .expect("incoming");
    assert_eq!(in_edges.len(), 2);
    assert!(in_edges
        .iter()
        .all(|e| e.direction == Some(LinkDirection::Incoming)));

    // Invalidate alink-rel-1, verify hidden when include_inactive=false, visible when true.
    wb.invalidate_link("alink-rel-1")
        .expect("invalidate link should succeed");
    let active_after_inv = read_store
        .get_related_objects("ent-a", false, 20)
        .expect("active after inv");
    assert_eq!(active_after_inv.len(), 1);
    assert_eq!(
        active_after_inv[0].archive_link_id.as_deref(),
        Some("alink-dep-1")
    );

    let all_after_inv = read_store
        .get_related_objects("ent-a", true, 20)
        .expect("all after inv");
    assert_eq!(all_after_inv.len(), 2);
    let invalidated = all_after_inv
        .iter()
        .find(|e| e.archive_link_id.as_deref() == Some("alink-rel-1"))
        .expect("invalidated link should appear when include_inactive=true");
    assert!(invalidated.invalidated_at.is_some());

    // Re-establish the same (source, target, link_type) with a new active edge.
    wb.store_link(NewArchiveLink {
        archive_link_id: "alink-rel-2".to_string(),
        source_object_id: "ent-a".to_string(),
        target_object_id: "ent-b".to_string(),
        link_type: ArchiveLinkType::RelatedTo,
        predicate: Some("reestablished".to_string()),
        confidence_score: Some(0.99),
        rationale: Some("Back in use".to_string()),
        contributed_by: Some("claude".to_string()),
        valid_from: None,
        valid_to: None,
    })
    .expect("re-establishing invalidated edge should succeed");

    let active_reestablished = read_store
        .get_related_objects("ent-a", false, 20)
        .expect("active after reestablish");
    assert_eq!(active_reestablished.len(), 2);
    assert!(active_reestablished
        .iter()
        .any(|e| e.archive_link_id.as_deref() == Some("alink-rel-2")));
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn global_entities_and_summary_classifications_searchable_via_oracle_search_and_context_pack() {
    let db = OracleContractDb::reset();
    let art_id = seed_imported_artifact(&db.config, "fts-art");
    let derived_store = OracleDerivedMetadataStore::new(db.config.clone());
    let wb = WritebackService::new(Arc::new(OracleWritebackStore::new(db.config.clone())));
    let read_store = Arc::new(OracleRetrievalReadStore::new(db.config.clone()));

    wb.store_entity(NewAgentEntity {
        derived_object_id: "ent-global-search".to_string(),
        artifact_id: None,
        title: "Hyperion Engine".to_string(),
        body_text: "Distributed graph indexing subsystem.".to_string(),
        entity_type: "technology".to_string(),
        candidate_key: None,
        contributed_by: Some("claude".to_string()),
    })
    .expect("global entity");

    let now = open_archive::SourceTimestamp::from(chrono::Utc::now());
    derived_store
        .write_derivation_attempt(WriteDerivationAttempt {
            run: NewDerivationRun {
                derivation_run_id: "run-fts-1".to_string(),
                artifact_id: Some(art_id.clone()),
                job_id: None,
                run_type: DerivationRunType::ArtifactReconciliation,
                pipeline_name: "test".to_string(),
                pipeline_version: "v2".to_string(),
                provider_name: Some("stub".to_string()),
                model_name: None,
                prompt_version: None,
                run_status: DerivationRunStatus::Completed,
                input_scope_type: InputScopeType::Artifact,
                input_scope_json: "{}".to_string(),
                started_at: now.clone(),
                completed_at: Some(now),
                error_message: None,
            },
            objects: vec![WriteDerivedObject {
                object: NewDerivedObject {
                    derived_object_id: "sum-fts-1".to_string(),
                    artifact_id: Some(art_id.clone()),
                    derivation_run_id: "run-fts-1".to_string(),
                    origin_kind: OriginKind::Inferred,
                    object_status: ObjectStatus::Active,
                    confidence_score: Some(0.9),
                    confidence_label: None,
                    scope_type: ScopeType::Artifact,
                    scope_id: art_id.clone(),
                    valid_from: None,
                    valid_to: None,
                    payload: DerivedObjectPayload::Summary {
                        title: Some("Research Notes".to_string()),
                        body_text: "Discussion of synaptic plasticity.".to_string(),
                        object_json: Some(SummaryObjectJson {
                            dossier: None,
                            summary_kind: Some("artifact".to_string()),
                            summary_version: Some("v2".to_string()),
                            classifications: vec![ClassificationTag {
                                classification_type: "domain".to_string(),
                                classification_value: "neuroscience".to_string(),
                            }],
                        }),
                    },
                },
            }],
            supports: Vec::new(),
            archive_links: Vec::new(),
            superseded_object_ids: Vec::new(),
            embed_job: None,
        })
        .expect("summary write");

    // Global entities retain a null artifact ID in lexical search.
    let entity_hits = read_store
        .search_objects(
            &ObjectSearchFilters {
                query: Some("Hyperion".to_string()),
                object_type: Some(DerivedObjectType::Entity),
                ..Default::default()
            },
            10,
        )
        .expect("entity search");
    assert_eq!(entity_hits.len(), 1);
    assert_eq!(entity_hits[0].derived_object_id, "ent-global-search");
    assert_eq!(entity_hits[0].artifact_id, None);
    assert_eq!(entity_hits[0].scope_type, ScopeType::Global);

    // Classification values match independently of the summary title and body.
    let tag_hits = read_store
        .search_objects(
            &ObjectSearchFilters {
                query: Some("neuroscience".to_string()),
                object_type: Some(DerivedObjectType::Summary),
                ..Default::default()
            },
            10,
        )
        .expect("classification lexical search");
    assert_eq!(tag_hits.len(), 1);
    assert_eq!(tag_hits[0].derived_object_id, "sum-fts-1");

    let search = ArchiveSearchService::new(read_store.clone());
    let classification_hits = search
        .search(ArchiveSearchRequest {
            query_text: "neuroscience!".into(),
            limit: 10,
            filters: Default::default(),
        })
        .expect("search for summary classification in archive");
    assert!(classification_hits.hits.iter().any(|hit| matches!(
        hit.match_kind,
        SearchMatchKind::DerivedObject {
            derived_type: DerivedObjectType::Summary,
            ..
        }
    )));

    let detail = read_store
        .load_artifact_detail(&art_id, true)
        .expect("load detail with segments")
        .expect("artifact exists");
    assert_eq!(detail.segments.len(), detail.segment_count);
    assert_eq!(detail.segments[0].text_content, "Content for fts-art");
    assert!(detail.derived_objects[0]
        .created_at
        .as_deref()
        .unwrap()
        .ends_with('Z'));

    // ContextPackService uses unified ArtifactDetailReadStore without loading segments.
    let cp_service = ContextPackService::new(read_store.clone());
    let pack = cp_service
        .assemble(ContextPackRequest {
            artifact_id: art_id,
        })
        .expect("assemble pack")
        .expect("pack exists");
    assert_eq!(pack.segment_count, 1);
    assert_eq!(pack.summaries.len(), 1);
    assert_eq!(pack.classifications.len(), 1);
    assert_eq!(pack.classifications[0].classification_value, "neuroscience");
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn object_reconcile_links_sibling_memories_within_same_mcp_live_session() {
    let db = OracleContractDb::reset();
    let wb_store = Arc::new(OracleWritebackStore::new(db.config.clone()));
    let wb = WritebackService::with_options(
        wb_store.clone(),
        WritebackOptions {
            enqueue_embed: false,
            enqueue_reconcile: true,
        },
    );
    let read_store = Arc::new(OracleRetrievalReadStore::new(db.config.clone()));
    let job_store = Arc::new(OracleEnrichmentJobStore::new(db.config.clone()));

    let m1 = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-sib-1".to_string(),
            artifact_id: None,
            session_key: Some("live:claude:2026-11-25".to_string()),
            title: "Rust preference".to_string(),
            body_text: "Prefer synchronous Rust in core modules.".to_string(),
            memory_type: "decision".to_string(),
            candidate_key: None,
            supersedes_object_id: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("m1 write");
    let session_art_id = m1.artifact_id.clone().expect("live artifact id");

    // Seed a second active sibling memory in the SAME live session artifact with the
    // exact same candidate_key (e.g. written concurrently or imported) and enqueue ObjectReconcile.
    let m1_loaded = open_archive::storage::DerivedObjectLookupStore::load_object_by_id(
        &*read_store,
        "mem-sib-1",
    )
    .expect("load m1")
    .expect("m1 exists");
    let shared_key = m1_loaded.candidate_key.expect("m1 candidate_key");
    {
        let conn = open_archive::db::connect(&db.config).expect("connect");
        let object_json = serde_json::json!({
            "candidate_key": shared_key,
            "memory_type": "decision",
            "memory_scope": "artifact",
            "memory_scope_value": session_art_id,
        })
        .to_string();
        conn.execute_named(
            "INSERT INTO oa_derived_object
             (derived_object_id, artifact_id, derivation_run_id, derived_object_type, origin_kind,
              object_status, scope_type, scope_id, title, body_text, object_json)
             VALUES ('mem-sib-2', :artifact_id, (SELECT derivation_run_id FROM oa_derived_object WHERE derived_object_id = 'mem-sib-1'),
                     'memory', 'agent_contributed', 'active', 'artifact', :artifact_id,
                     'Rust preference reiterated', 'Keep core synchronous in Rust.', :object_json)",
            &[("artifact_id", &session_art_id), ("object_json", &object_json)],
        )
        .expect("insert sibling");
        conn.commit().expect("commit sibling");
    }
    job_store
        .enqueue_jobs(&[NewEnrichmentJob {
            job_id: "job-obj-rec-sib-2".to_string(),
            artifact_id: Some(session_art_id.clone()),
            job_type: JobType::ObjectReconcile,
            enrichment_tier: open_archive::storage::EnrichmentTier::Default,
            spawned_by_job_id: None,
            job_status: JobStatus::Pending,
            max_attempts: 3,
            priority_no: 110,
            required_capabilities: vec!["text".to_string()],
            payload_json: open_archive::storage::ObjectReconcilePayload::new_v1(
                "mem-sib-2",
                Some(&session_art_id),
                DerivedObjectType::Memory,
            )
            .to_json(),
        }])
        .expect("enqueue object_reconcile");

    // Verify CrossArtifactReadStore finds same-artifact sibling when exclude_artifact_id = None.
    let matches = read_store
        .find_related_by_candidate_keys(None, Some("mem-sib-2"), &[shared_key], 10)
        .expect("sibling lookup");
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0].derived_object_id, "mem-sib-1");

    // Run real ObjectReconcile worker briefly and verify it links mem-sib-2 --Supports--> mem-sib-1!
    let pipeline_config = EnrichmentPipelineConfig {
        consolidation: Default::default(),
        poll_interval: Duration::from_millis(15),
        direct: DirectPipelineModeConfig {
            extract_workers: 0,
            reconcile_workers: 1,
            embedding_workers: 0,
        },
        batch: BatchPipelineModeConfig {
            extract_workers: 0,
            extract: StageConfig {
                batch_size: 1,
                max_concurrent_batches: 1,
            },
            reconcile_workers: 0,
            reconcile: StageConfig {
                batch_size: 1,
                max_concurrent_batches: 1,
            },
            embedding_workers: 0,
        },
        chunking: ExtractionChunkingConfig {
            max_segments_per_chunk: 50,
            chunk_overlap_segments: 5,
            max_chars_per_chunk: 20_000,
        },
    };
    let shutdown = ShutdownToken::new();
    let handles = start_enrichment_pipeline(
        &pipeline_config,
        InferenceExecutionMode::Direct,
        EnrichmentPipelineResources {
            consolidation_store: None,
            job_store: job_store.clone(),
            read_store: Arc::new(OracleArtifactReadStore::new(db.config.clone())),
            state_store: Arc::new(OracleDerivedMetadataStore::new(db.config.clone())),
            derived_store: Arc::new(OracleDerivedMetadataStore::new(db.config.clone())),
            cross_artifact_store: Some(read_store.clone()),
            lookup_store: Some(read_store.clone()),
            writeback_store: Some(wb_store),
            embedding_store: None,
            embedding_provider: None,
        },
        shutdown.clone(),
        Arc::new(StubProcessorFactory),
    )
    .expect("start pipeline");

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let rel = read_store
            .get_related_objects("mem-sib-2", false, 10)
            .expect("related");
        if rel.iter().any(|e| {
            e.derived_object_id == "mem-sib-1" && e.link_type == Some(ArchiveLinkType::Supports)
        }) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for ObjectReconcile worker to link sibling live-session memories"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    shutdown.signal();
    for handle in handles {
        handle.join().expect("worker join");
    }
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn fingerprint_and_canonical_entity_keys_preserve_punctuation_and_unicode() {
    let db = OracleContractDb::reset();
    let wb = WritebackService::new(Arc::new(OracleWritebackStore::new(db.config.clone())));

    // Distinct signs (+5 vs -5) with identical title/type must NOT collide as NOOP.
    let plus = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-plus".to_string(),
            artifact_id: None,
            session_key: Some("live:test:2026-11-25".to_string()),
            title: "Account delta".to_string(),
            body_text: "balance +5".to_string(),
            memory_type: "personal_fact".to_string(),
            candidate_key: None,
            supersedes_object_id: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("plus memory");
    let minus = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-minus".to_string(),
            artifact_id: None,
            session_key: Some("live:test:2026-11-25".to_string()),
            title: "Account delta".to_string(),
            body_text: "balance -5".to_string(),
            memory_type: "personal_fact".to_string(),
            candidate_key: None,
            supersedes_object_id: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("minus memory");
    assert_eq!(plus.action, WritebackAction::Added);
    assert_eq!(minus.action, WritebackAction::Added);
    assert_ne!(plus.derived_object_id, minus.derived_object_id);

    // C++ vs C# must produce distinct canonical entity keys and IDs.
    let cpp = wb
        .store_entity(NewAgentEntity {
            derived_object_id: "ent-cpp".to_string(),
            artifact_id: None,
            title: "C++".to_string(),
            body_text: "Systems programming language.".to_string(),
            entity_type: "technology".to_string(),
            candidate_key: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("cpp entity");
    let csharp = wb
        .store_entity(NewAgentEntity {
            derived_object_id: "ent-csharp".to_string(),
            artifact_id: None,
            title: "C#".to_string(),
            body_text: ".NET programming language.".to_string(),
            entity_type: "technology".to_string(),
            candidate_key: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("csharp entity");
    assert_eq!(cpp.action, WritebackAction::Added);
    assert_eq!(csharp.action, WritebackAction::Added);
    assert_ne!(cpp.derived_object_id, csharp.derived_object_id);
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn supersession_guards_protect_entities_and_link_upsert_returns_persisted_id() {
    let db = OracleContractDb::reset();
    let wb = WritebackService::new(Arc::new(OracleWritebackStore::new(db.config.clone())));
    let read_store = OracleRetrievalReadStore::new(db.config.clone());

    let ent = wb
        .store_entity(NewAgentEntity {
            derived_object_id: "ent-protected".to_string(),
            artifact_id: None,
            title: "Protected Entity".to_string(),
            body_text: "Must never be superseded.".to_string(),
            entity_type: "system".to_string(),
            candidate_key: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("entity");

    // store_memory must reject supersedes_object_id pointing to an Entity.
    assert!(wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-bad-sup".to_string(),
            artifact_id: None,
            session_key: Some("live:test:2026-11-25".to_string()),
            title: "Bad supersession".to_string(),
            body_text: "Should fail.".to_string(),
            memory_type: "reference".to_string(),
            candidate_key: None,
            supersedes_object_id: Some(ent.derived_object_id.clone()),
            valid_from: None,
            valid_to: None,
            contributed_by: Some("claude".to_string()),
        })
        .is_err());

    // Entity remains active.
    let active = read_store
        .load_active_objects_by_ids(std::slice::from_ref(&ent.derived_object_id))
        .expect("lookup");
    assert_eq!(active.len(), 1);

    // Repeated link_objects upsert returns the ORIGINAL persisted archive_link_id.
    let mem = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-link-src".to_string(),
            artifact_id: None,
            session_key: Some("live:test:2026-11-25".to_string()),
            title: "About protected entity".to_string(),
            body_text: "Fact referencing Protected Entity.".to_string(),
            memory_type: "project_fact".to_string(),
            candidate_key: None,
            supersedes_object_id: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("mem");
    let first_id = wb
        .store_link(NewArchiveLink {
            archive_link_id: "alink-orig-1".to_string(),
            source_object_id: mem.derived_object_id.clone(),
            target_object_id: ent.derived_object_id.clone(),
            link_type: ArchiveLinkType::About,
            predicate: Some("mentions".to_string()),
            confidence_score: Some(0.5),
            rationale: Some("Initial".to_string()),
            contributed_by: Some("claude".to_string()),
            valid_from: None,
            valid_to: None,
        })
        .expect("first link");
    let second_id = wb
        .store_link(NewArchiveLink {
            archive_link_id: "alink-new-2".to_string(),
            source_object_id: mem.derived_object_id.clone(),
            target_object_id: ent.derived_object_id.clone(),
            link_type: ArchiveLinkType::About,
            predicate: Some("mentions".to_string()),
            confidence_score: Some(0.95),
            rationale: Some("Updated".to_string()),
            contributed_by: Some("gemini".to_string()),
            valid_from: None,
            valid_to: None,
        })
        .expect("second link");
    assert_eq!(first_id, "alink-orig-1");
    assert_eq!(second_id, "alink-orig-1");

    // Superseding via link_objects against an entity must be rejected.
    assert!(wb
        .store_link(NewArchiveLink {
            archive_link_id: "alink-bad-sup".to_string(),
            source_object_id: mem.derived_object_id.clone(),
            target_object_id: ent.derived_object_id.clone(),
            link_type: ArchiveLinkType::Supersedes,
            predicate: None,
            confidence_score: Some(1.0),
            rationale: None,
            contributed_by: Some("claude".to_string()),
            valid_from: None,
            valid_to: None,
        })
        .is_err());

    // update_object_status(Superseded) without replacement_object_id must be rejected.
    assert!(wb
        .update_object_status(open_archive::storage::UpdateObjectStatus {
            derived_object_id: mem.derived_object_id,
            new_status: ObjectStatus::Superseded,
            replacement_object_id: None,
            contributed_by: Some("claude".to_string()),
        })
        .is_err());
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn deleting_enriched_artifact_preserves_shared_entity_and_other_artifact_support() {
    let db = OracleContractDb::reset();
    let art_a = seed_imported_artifact(&db.config, "del-a");
    let art_b = seed_imported_artifact(&db.config, "del-b");
    let derived_store = OracleDerivedMetadataStore::new(db.config.clone());
    let read_store = OracleRetrievalReadStore::new(db.config.clone());

    let run_a = "run-del-a".to_string();
    derived_store
        .write_derivation_attempt(WriteDerivationAttempt {
            run: NewDerivationRun {
                derivation_run_id: run_a.clone(),
                artifact_id: Some(art_a.clone()),
                job_id: Some("job-del-a".to_string()),
                run_type: DerivationRunType::ArtifactReconciliation,
                pipeline_name: "test".to_string(),
                pipeline_version: "2.0".to_string(),
                provider_name: Some("stub".to_string()),
                model_name: Some("stub".to_string()),
                prompt_version: Some("v2".to_string()),
                run_status: DerivationRunStatus::Completed,
                input_scope_type: InputScopeType::Artifact,
                input_scope_json: "{}".to_string(),
                started_at: open_archive::domain::SourceTimestamp::parse_rfc3339(
                    "2026-11-25T10:00:00Z",
                )
                .unwrap(),
                completed_at: Some(
                    open_archive::domain::SourceTimestamp::parse_rfc3339("2026-11-25T10:00:01Z")
                        .unwrap(),
                ),
                error_message: None,
            },
            objects: vec![
                WriteDerivedObject {
                    object: NewDerivedObject {
                        derived_object_id: "sum-del-a".to_string(),
                        artifact_id: Some(art_a.clone()),
                        derivation_run_id: run_a.clone(),
                        origin_kind: OriginKind::Inferred,
                        object_status: ObjectStatus::Active,
                        confidence_score: Some(0.9),
                        confidence_label: Some("high".to_string()),
                        scope_type: ScopeType::Artifact,
                        scope_id: art_a.clone(),
                        valid_from: None,
                        valid_to: None,
                        payload: DerivedObjectPayload::Summary {
                            title: Some("A summary".to_string()),
                            body_text: "Artifact A discusses SharedEntity.".to_string(),
                            object_json: Some(SummaryObjectJson::default()),
                        },
                    },
                },
                WriteDerivedObject {
                    object: NewDerivedObject {
                        derived_object_id: "ent-del-shared".to_string(),
                        artifact_id: None,
                        derivation_run_id: run_a.clone(),
                        origin_kind: OriginKind::Inferred,
                        object_status: ObjectStatus::Active,
                        confidence_score: Some(0.9),
                        confidence_label: Some("high".to_string()),
                        scope_type: ScopeType::Global,
                        scope_id: "entity:sharedentity:project".to_string(),
                        valid_from: None,
                        valid_to: None,
                        payload: DerivedObjectPayload::Entity {
                            title: Some("SharedEntity".to_string()),
                            body_text: "Shared across A and B.".to_string(),
                            object_json: EntityObjectJson {
                                candidate_key: "entity:sharedentity:project".to_string(),
                                entity_type: "project".to_string(),
                            },
                        },
                    },
                },
            ],
            supports: vec![NewObjectSupport {
                support_id: "sup-del-a".to_string(),
                derived_object_id: "ent-del-shared".to_string(),
                artifact_id: art_a.clone(),
                derivation_run_id: run_a.clone(),
                segment_id: None,
                origin_kind: OriginKind::Inferred,
            }],
            superseded_object_ids: Vec::new(),
            archive_links: vec![NewArchiveLink {
                archive_link_id: "alink-del-sum-ent".to_string(),
                source_object_id: "sum-del-a".to_string(),
                target_object_id: "ent-del-shared".to_string(),
                link_type: ArchiveLinkType::About,
                predicate: Some("about".to_string()),
                confidence_score: Some(1.0),
                rationale: None,
                contributed_by: None,
                valid_from: None,
                valid_to: None,
            }],
            embed_job: None,
        })
        .expect("enrich A");

    let run_b = "run-del-b".to_string();
    derived_store
        .write_derivation_attempt(WriteDerivationAttempt {
            run: NewDerivationRun {
                derivation_run_id: run_b.clone(),
                artifact_id: Some(art_b.clone()),
                job_id: Some("job-del-b".to_string()),
                run_type: DerivationRunType::ArtifactReconciliation,
                pipeline_name: "test".to_string(),
                pipeline_version: "2.0".to_string(),
                provider_name: Some("stub".to_string()),
                model_name: Some("stub".to_string()),
                prompt_version: Some("v2".to_string()),
                run_status: DerivationRunStatus::Completed,
                input_scope_type: InputScopeType::Artifact,
                input_scope_json: "{}".to_string(),
                started_at: open_archive::domain::SourceTimestamp::parse_rfc3339(
                    "2026-11-25T10:01:00Z",
                )
                .unwrap(),
                completed_at: Some(
                    open_archive::domain::SourceTimestamp::parse_rfc3339("2026-11-25T10:01:01Z")
                        .unwrap(),
                ),
                error_message: None,
            },
            objects: vec![WriteDerivedObject {
                object: NewDerivedObject {
                    derived_object_id: "ent-del-shared-b".to_string(),
                    artifact_id: None,
                    derivation_run_id: run_b.clone(),
                    origin_kind: OriginKind::Inferred,
                    object_status: ObjectStatus::Active,
                    confidence_score: Some(0.9),
                    confidence_label: Some("high".to_string()),
                    scope_type: ScopeType::Global,
                    scope_id: "entity:sharedentity:project".to_string(),
                    valid_from: None,
                    valid_to: None,
                    payload: DerivedObjectPayload::Entity {
                        title: Some("SharedEntity".to_string()),
                        body_text: "Shared across A and B.".to_string(),
                        object_json: EntityObjectJson {
                            candidate_key: "entity:sharedentity:project".to_string(),
                            entity_type: "project".to_string(),
                        },
                    },
                },
            }],
            supports: vec![NewObjectSupport {
                support_id: "sup-del-b".to_string(),
                derived_object_id: "ent-del-shared-b".to_string(),
                artifact_id: art_b.clone(),
                derivation_run_id: run_b,
                segment_id: None,
                origin_kind: OriginKind::Inferred,
            }],
            superseded_object_ids: Vec::new(),
            archive_links: Vec::new(),
            embed_job: None,
        })
        .expect("enrich B");

    let conn = open_archive::db::connect(&db.config).expect("Oracle connect");
    conn.execute("DELETE FROM oa_artifact WHERE artifact_id = :1", &[&art_a])
        .expect("delete enriched artifact A");
    conn.commit().expect("commit deletion");

    // Canonical entity and B's support both survive intact.
    let detail_b = read_store
        .load_artifact_detail(&art_b, false)
        .expect("detail B")
        .expect("B exists");
    assert!(detail_b
        .derived_objects
        .iter()
        .any(|o| o.derived_object_id == "ent-del-shared"));
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn archive_search_surfaces_all_global_entities_and_context_pack_discovers_other_supporting_artifact(
) {
    let db = OracleContractDb::reset();
    let art_a = seed_imported_artifact(&db.config, "gs-a");
    let art_b = seed_imported_artifact(&db.config, "gs-b");
    let wb = WritebackService::new(Arc::new(OracleWritebackStore::new(db.config.clone())));
    let read_store = Arc::new(OracleRetrievalReadStore::new(db.config.clone()));

    for (idx, name) in ["Orchid Alpha", "Orchid Beta", "Orchid Gamma"]
        .iter()
        .enumerate()
    {
        wb.store_entity(NewAgentEntity {
            derived_object_id: format!("ent-orchid-{idx}"),
            artifact_id: if idx == 0 { Some(art_a.clone()) } else { None },
            title: (*name).to_string(),
            body_text: format!("{name} botanical specimen."),
            entity_type: "concept".to_string(),
            candidate_key: None,
            contributed_by: Some("claude".to_string()),
        })
        .expect("store orchid entity");
    }
    // Also attach Orchid Alpha to art_b so A -> E -> B cross-artifact discovery finds art_b.
    wb.store_entity(NewAgentEntity {
        derived_object_id: "ent-orchid-0-b".to_string(),
        artifact_id: Some(art_b.clone()),
        title: "Orchid Alpha".to_string(),
        body_text: "Orchid Alpha botanical specimen.".to_string(),
        entity_type: "concept".to_string(),
        candidate_key: None,
        contributed_by: Some("claude".to_string()),
    })
    .expect("attach orchid alpha to B");

    let search = ArchiveSearchService::new(read_store.clone());
    let resp = search
        .search(ArchiveSearchRequest {
            query_text: "orchid".to_string(),
            limit: 10,
            filters: open_archive::storage::SearchFilters::default(),
        })
        .expect("archive search");
    assert_eq!(
        resp.hits.len(),
        3,
        "all 3 global entities should appear as distinct archive search hits"
    );
    assert!(resp.hits.iter().all(|h| h.artifact_id.is_none()));
    assert!(resp.hits.iter().all(|h| matches!(
        h.match_kind,
        SearchMatchKind::DerivedObject {
            derived_type: DerivedObjectType::Entity,
            ..
        }
    )));

    let ranked = read_store
        .search_objects(
            &ObjectSearchFilters {
                query: Some("orchid (beta)!".into()),
                object_type: Some(DerivedObjectType::Entity),
                ..Default::default()
            },
            10,
        )
        .expect("rank full and partial token matches");
    assert_eq!(ranked.len(), 3);
    assert_eq!(ranked[0].derived_object_id, "ent-orchid-1");
    assert!(ranked[0].score > ranked[1].score);

    let filtered = search
        .search(ArchiveSearchRequest {
            query_text: "orchid".into(),
            limit: 10,
            filters: open_archive::storage::SearchFilters {
                object_type: Some(DerivedObjectType::Entity),
                source_type: Some(SourceType::ChatGptExport),
                path_prefix: Some("CONV-GS-A".into()),
                ..Default::default()
            },
        })
        .expect("search global entities using supporting artifact filters");
    assert_eq!(filtered.hits.len(), 1);
    assert_eq!(filtered.hits[0].artifact_id, None);
    assert!(filtered.hits[0].snippet.contains("Orchid Alpha"));

    use open_archive::storage::{ArchiveRetrievalStore, RetrievalIntent};
    let intent = RetrievalIntent {
        intent_id: "entity-intent".into(),
        question: "Which specimen is a candidate?".into(),
        query_text: "orchid beta".into(),
        intent_type: "entity_lookup".into(),
    };
    let missing = RetrievalIntent {
        intent_id: "missing-intent".into(),
        query_text: "missing specimen".into(),
        ..intent.clone()
    };
    let context = read_store
        .retrieve_for_intents(&art_a, &[intent, missing], 1)
        .expect("retrieve context for populated and empty intents");
    assert_eq!(context.len(), 1);
    assert_eq!(context[0].object_id, "ent-orchid-1");

    // Context pack for art_a discovers art_b via oa_object_support instead of self-echoing None.
    let cp_service = ContextPackService::with_cross_artifact_store(read_store.clone(), read_store);
    let pack = cp_service
        .assemble(ContextPackRequest { artifact_id: art_a })
        .expect("context pack")
        .expect("exists");
    assert!(
        pack.related_objects
            .iter()
            .any(|r| r.derived_object_id == "ent-orchid-0"
                && r.artifact_id.as_deref() == Some(art_b.as_str())),
        "expected cross-artifact discovery to surface supporting artifact B, got {:?}",
        pack.related_objects
    );
    assert!(
        pack.related_objects.iter().all(|r| r.artifact_id.is_some()),
        "context pack should not self-echo canonical entity with artifact_id = None"
    );
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn native_vectors_find_supported_global_entities_and_apply_exclusions() {
    let db = OracleContractDb::reset();
    let art_a = seed_imported_artifact(&db.config, "vec-a");
    let art_b = seed_imported_artifact(&db.config, "vec-b");
    let writeback = WritebackService::new(Arc::new(OracleWritebackStore::new(db.config.clone())));
    let store = OracleRetrievalReadStore::new(db.config.clone());
    let embeddings = OracleDerivedObjectEmbeddingStore::new(db.config.clone());
    for (id, artifact, embedding) in [
        ("supported-entity", Some(art_a.clone()), vec![1.0, 0.0, 0.0]),
        ("other-entity", Some(art_b.clone()), vec![0.0, 1.0, 0.0]),
    ] {
        writeback
            .store_entity(NewAgentEntity {
                derived_object_id: id.into(),
                artifact_id: artifact,
                title: id.into(),
                body_text: format!("Vector example for {id}"),
                entity_type: "concept".into(),
                candidate_key: None,
                contributed_by: None,
            })
            .expect("store canonical entity");
        embeddings
            .upsert_embeddings(&[NewDerivedObjectEmbedding {
                derived_object_id: id.into(),
                artifact_id: None,
                scope_type: ScopeType::Global,
                derived_object_type: DerivedObjectType::Entity,
                provider_name: "test".into(),
                model_name: "test".into(),
                content_text_hash: id.into(),
                embedding,
            }])
            .expect("persist Oracle VECTOR");
    }
    let query = [1.0, 0.0, 0.0];
    let hits = store
        .search_objects_by_embedding(
            &ObjectSearchFilters {
                object_type: Some(DerivedObjectType::Entity),
                artifact_id: Some(art_a.clone()),
                scope_type: Some(ScopeType::Global),
                entity_type: Some("concept".into()),
                ..Default::default()
            },
            &query,
            10,
        )
        .expect("native support-aware vector search");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].derived_object_id, "supported-entity");
    assert_eq!(hits[0].artifact_id, None);
    assert_eq!(hits[0].object_subtype.as_deref(), Some("concept"));
    let wrong_subtype = store
        .search_objects_by_embedding(
            &ObjectSearchFilters {
                scope_type: Some(ScopeType::Global),
                entity_type: Some("person".into()),
                ..Default::default()
            },
            &query,
            10,
        )
        .expect("filter native vector results by entity subtype");
    assert!(wrong_subtype.is_empty());
    assert_eq!(hits[0].score, hits[0].similarity_score);
    assert!((hits[0].similarity_score.unwrap() - 1.0).abs() < 1e-6);

    let related = store
        .find_related_by_embedding(
            Some(&art_a),
            Some("supported-entity"),
            DerivedObjectType::Entity,
            &query,
            10,
        )
        .expect("cross-artifact native vector search");
    assert_eq!(related.len(), 1);
    assert_eq!(related[0].derived_object_id, "other-entity");
    assert!(related[0].similarity_score.unwrap().abs() < 1e-6);

    let mut ids: Vec<_> = (0..1100)
        .map(|index| format!("missing-{index:04}"))
        .collect();
    ids.insert(0, "supported-entity".into());
    ids.push("supported-entity".into());
    ids.push("other-entity".into());
    let hydrated = store
        .load_active_objects_by_ids_for_artifact(&ids, &art_a)
        .expect("chunked lookup with support membership");
    assert_eq!(hydrated.len(), 1);
    assert_eq!(hydrated[0].derived_object_id, "supported-entity");
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn explicit_neighbors_are_excluded_before_limiting_shared_key_neighbors() {
    let db = OracleContractDb::reset();
    let artifact_id = seed_imported_artifact(&db.config, "graph-page");
    let writeback = WritebackService::new(Arc::new(OracleWritebackStore::new(db.config.clone())));
    writeback
        .store_memory(NewAgentMemory {
            derived_object_id: "source".into(),
            artifact_id: Some(artifact_id),
            session_key: None,
            title: "Subject".into(),
            body_text: "Source subject".into(),
            memory_type: "decision".into(),
            candidate_key: Some("subject".into()),
            supersedes_object_id: None,
            valid_from: None,
            valid_to: None,
            contributed_by: None,
        })
        .expect("store source memory");
    let conn = open_archive::db::connect(&db.config).expect("Oracle connection");
    for id in ["a-explicit", "b-shared"] {
        conn.execute(
            "INSERT INTO oa_derived_object (
                 derived_object_id, artifact_id, derivation_run_id, derived_object_type,
                 origin_kind, object_status, scope_type, scope_id, title, body_text, object_json
             )
             SELECT :1, artifact_id, derivation_run_id, derived_object_type,
                    origin_kind, object_status, scope_type, scope_id, :2, body_text,
                    JSON_OBJECT('candidate_key' VALUE candidate_key RETURNING CLOB)
             FROM oa_derived_object WHERE derived_object_id = 'source'",
            &[&id, &id],
        )
        .expect("seed shared-key memory");
    }
    conn.commit().expect("commit shared-key memories");
    writeback
        .store_link(NewArchiveLink {
            archive_link_id: "explicit-link".into(),
            source_object_id: "source".into(),
            target_object_id: "a-explicit".into(),
            link_type: ArchiveLinkType::RelatedTo,
            predicate: None,
            confidence_score: None,
            rationale: None,
            contributed_by: None,
            valid_from: None,
            valid_to: None,
        })
        .expect("store explicit edge");

    let page = OracleRetrievalReadStore::new(db.config.clone())
        .get_related_objects("source", false, 2)
        .expect("load complete two-entry page");
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].archive_link_id.as_deref(), Some("explicit-link"));
    assert_eq!(page[1].derived_object_id, "b-shared");
    assert_eq!(page[1].relation_kind, "shared_candidate_key");
}

#[test]
#[ignore = "requires Oracle 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn archive_search_and_detail_read_imported_note_metadata_and_links() {
    use open_archive::storage::{ArchiveSearchReadStore, SearchCandidateKind, SearchFilters};

    let db = OracleContractDb::reset();
    let art_a = seed_imported_artifact(&db.config, "note-a");
    let art_b = seed_imported_artifact(&db.config, "note-b");
    let conn = open_archive::db::connect(&db.config).expect("Oracle connection");
    conn.execute(
        "UPDATE oa_artifact
         SET title = 'Orchard journal', source_conversation_key = 'Garden/Field.md',
             started_at = TO_TIMESTAMP_TZ('2025-03-04 12:30:55.123456789 -06:00',
                                          'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM')
         WHERE artifact_id = :1",
        &[&art_a],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO oa_artifact_note_tag (
             artifact_note_tag_id, artifact_id, raw_tag, normalized_tag, tag_path, source_kind, sequence_no
         ) VALUES ('garden-tag', :1, 'Seasonal', 'seasonal', 'seasonal', 'inline', 0)",
        &[&art_a],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO oa_artifact_note_alias (
             artifact_note_alias_id, artifact_id, alias_text, normalized_alias, sequence_no
         ) VALUES ('garden-alias', :1, 'Plot Notebook', 'plot notebook', 0)",
        &[&art_a],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO oa_artifact_note_link (
             artifact_note_link_id, artifact_id, link_kind, target_kind, raw_target,
             external_url, resolution_status, sequence_no
         ) VALUES ('garden-web', :1, 'link', 'external', 'https://example.org/seed-catalog',
                   'https://example.org/seed-catalog', 'external', 0)",
        &[&art_a],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO oa_artifact_note_link (
             artifact_note_link_id, artifact_id, link_kind, target_kind, raw_target,
             resolved_artifact_id, resolution_status, sequence_no
         ) VALUES ('garden-inbound', :1, 'link', 'note', 'Garden/Field.md', :2, 'resolved', 0)",
        &[&art_b, &art_a],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO oa_artifact_link (
             artifact_link_id, source_artifact_id, target_artifact_id, link_type, link_value
         ) VALUES ('garden-wikilink', :1, :2, 'wikilink', 'Garden/Field.md')",
        &[&art_b, &art_a],
    )
    .unwrap();
    conn.commit().unwrap();

    let read = OracleRetrievalReadStore::new(db.config.clone());
    let filters = SearchFilters {
        tag: Some("Seasonal".into()),
        alias: Some("Plot Notebook".into()),
        path_prefix: Some("garden/".into()),
        ..Default::default()
    };
    for (query, kind) in [
        ("orchard", SearchCandidateKind::ArtifactTitle),
        ("seasonal", SearchCandidateKind::ImportedNoteTag),
        ("plot notebook", SearchCandidateKind::ImportedNoteAlias),
        ("garden/field.md", SearchCandidateKind::ImportedNotePath),
        (
            "https://example.org/seed-catalog",
            SearchCandidateKind::ImportedExternalLink,
        ),
        ("Content", SearchCandidateKind::SegmentExcerpt),
    ] {
        let hits = read
            .search_candidates(query, 10, &filters)
            .expect("archive search");
        assert!(hits
            .iter()
            .any(|hit| hit.artifact_id.as_deref() == Some(&art_a)
                && hit.match_kind == kind
                && hit.started_at.as_deref() == Some("2025-03-04T18:30:55.123456789Z")));
    }

    let detail = read.load_artifact_detail(&art_a, false).unwrap().unwrap();
    assert_eq!(detail.segment_count, 1);
    assert!(detail.segments.is_empty());
    assert_eq!(detail.imported_note_metadata.tags.len(), 1);
    assert_eq!(detail.imported_note_metadata.aliases.len(), 1);
    assert_eq!(detail.imported_note_metadata.outbound_links.len(), 1);
    assert_eq!(detail.inbound_note_links.len(), 1);
    assert_eq!(detail.artifact_links.len(), 1);
    assert_eq!(detail.artifact_links[0].source_artifact_id, art_b);

    let other = read.load_artifact_detail(&art_b, false).unwrap().unwrap();
    assert!(other.imported_note_metadata.tags.is_empty());
    assert!(other.imported_note_metadata.aliases.is_empty());
    assert!(other.inbound_note_links.is_empty());
    assert!(read
        .load_artifact_detail("missing-artifact", false)
        .unwrap()
        .is_none());
}

#[test]
#[ignore = "requires disposable Oracle 26ai schema and OA_ORACLE_INTEGRATION_TESTS=1"]
fn oracle_subject_context_and_support_count_parity() {
    use open_archive::app::subject_context::{
        EntityContextRequest, SubjectContextService, TopicContextRequest,
    };
    use open_archive::storage::WritebackStore;

    let db = OracleContractDb::reset();
    let art_a = seed_imported_artifact(&db.config, "subj-a");
    let art_b = seed_imported_artifact(&db.config, "subj-b");
    let wb_store = Arc::new(OracleWritebackStore::new(db.config.clone()));
    let wb = WritebackService::with_options(wb_store.clone(), WritebackOptions::default());
    let read_store = Arc::new(OracleRetrievalReadStore::new(db.config.clone()));

    let ent = wb
        .store_entity(NewAgentEntity {
            derived_object_id: "ent-oracle-cobalt-a".to_string(),
            artifact_id: Some(art_a.clone()),
            title: "CobaltOracle".to_string(),
            body_text: "CobaltOracle canonical entity.".to_string(),
            entity_type: "project".to_string(),
            candidate_key: Some("entity:project:cobaltoracle".to_string()),
            contributed_by: Some("test".to_string()),
        })
        .expect("store entity A");
    wb.store_entity(NewAgentEntity {
        derived_object_id: "ent-oracle-cobalt-b".to_string(),
        artifact_id: Some(art_b.clone()),
        title: "CobaltOracle".to_string(),
        body_text: "CobaltOracle canonical entity corroborated.".to_string(),
        entity_type: "project".to_string(),
        candidate_key: Some("entity:project:cobaltoracle".to_string()),
        contributed_by: Some("test".to_string()),
    })
    .expect("store entity B");

    let mem = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-oracle-cobalt".to_string(),
            artifact_id: Some(art_b.clone()),
            session_key: None,
            title: "CobaltOracle fact".to_string(),
            body_text: "CobaltOracle uses pure Rust oracledb.".to_string(),
            memory_type: "project_fact".to_string(),
            candidate_key: None,
            supersedes_object_id: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("test".to_string()),
        })
        .expect("store memory");

    wb_store
        .store_archive_link(&NewArchiveLink {
            archive_link_id: "lnk-oracle-about".to_string(),
            source_object_id: mem.derived_object_id.clone(),
            target_object_id: ent.derived_object_id.clone(),
            link_type: ArchiveLinkType::About,
            predicate: Some("about".to_string()),
            confidence_score: Some(0.9),
            rationale: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("test".to_string()),
        })
        .expect("store link");

    let svc = SubjectContextService::new(read_store, None);
    let ctx = svc
        .get_entity_context(EntityContextRequest {
            entity_key: Some("entity:project:cobaltoracle".to_string()),
            include_history: false,
            limit: 20,
            ..Default::default()
        })
        .expect("oracle entity context");
    assert!(ctx.found);
    assert_eq!(ctx.entity.as_ref().unwrap().support_count, 2);
    assert_eq!(ctx.memories.len(), 1);
    assert_eq!(ctx.supporting_artifacts.len(), 2);

    let topic = svc
        .get_topic_context(TopicContextRequest {
            topic: "CobaltOracle".to_string(),
            limit: 20,
        })
        .expect("oracle topic context");
    assert!(!topic.entities.is_empty());
    assert!(!topic.memories.is_empty());
    assert_eq!(topic.supporting_artifacts.len(), 2);
}

#[path = "support/consolidation.rs"]
mod consolidation;

#[test]
#[ignore = "requires Oracle ADB 26ai; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn living_dossier_contract() {
    let db = OracleContractDb::reset();
    let artifacts = [
        seed_imported_artifact(&db.config, "dossier-a"),
        seed_imported_artifact(&db.config, "dossier-b"),
    ];
    let store = OracleDerivedMetadataStore::new(db.config.clone());
    let read = Arc::new(OracleRetrievalReadStore::new(db.config.clone()));
    consolidation::exercise(&store, &store, read, &artifacts);
}
