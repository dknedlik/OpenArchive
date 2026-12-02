#![deny(warnings)]

use std::env;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use open_archive::app::context_pack::{ContextPackRequest, ContextPackService};
use open_archive::app::search::{ArchiveSearchRequest, ArchiveSearchService, SearchMatchKind};
use open_archive::app::writeback::WritebackService;
use open_archive::config::{
    BatchPipelineModeConfig, DirectPipelineModeConfig, EnrichmentPipelineConfig,
    ExtractionChunkingConfig, InferenceExecutionMode, SqliteConfig, StageConfig,
};
use open_archive::enrichment_worker::{start_enrichment_pipeline, EnrichmentPipelineResources};
use open_archive::migrations;
use open_archive::object_store::StoredObject;
use open_archive::processor::{
    ArtifactProcessor, ArtifactProcessorFactory, ConsolidationProcessor,
    ConsolidationProcessorInput, ConsolidationProcessorOutput, ProcessorError,
    ReconciliationProcessor, StubConsolidationProcessor, StubProcessorFactory,
};
use open_archive::shutdown::ShutdownToken;
use open_archive::storage::{
    ArchiveLinkType, ArtifactClass, ArtifactDetailReadStore, ArtifactExtractPayload,
    ArtifactStatus, ClassificationTag, ConsolidationStore, CrossArtifactReadStore,
    DerivationRunStatus, DerivationRunType, DerivedMetadataWriteStore, DerivedObjectLookupStore,
    DerivedObjectPayload, DerivedObjectSearchStore, DerivedObjectType, EnrichmentJobLifecycleStore,
    EnrichmentStatus, EnrichmentTier, EntityObjectJson, ImportStatus, ImportWriteStore,
    InputScopeType, JobStatus, JobType, LinkDirection, NewAgentEntity, NewAgentMemory,
    NewArchiveLink, NewArtifact, NewDerivationRun, NewDerivedObject, NewEnrichmentJob, NewImport,
    NewImportObjectRef, NewObjectSupport, NewSegment, ObjectSearchFilters, ObjectStatus,
    OriginKind, PayloadFormat, ReviewWriteStore, ScopeType, SegmentType, SourceType,
    SqliteArtifactReadStore, SqliteDerivedMetadataStore, SqliteEnrichmentJobStore,
    SqliteImportWriteStore, SqliteRetrievalReadStore, SqliteWritebackStore, SummaryObjectJson,
    VisibilityStatus, WriteArtifactSet, WriteDerivationAttempt, WriteDerivedObject, WriteImportSet,
    WritebackAction, WritebackOptions,
};

static FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempSqliteDb {
    config: SqliteConfig,
    path: PathBuf,
}

impl TempSqliteDb {
    fn create(label: &str) -> Self {
        let db = Self::unmigrated(label);
        migrations::sqlite::migrate(&db.config).expect("sqlite migration should succeed");
        db
    }

    fn unmigrated(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let counter = FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = env::temp_dir().join(format!(
            "open_archive_v2_contract_{label}_{}_{}_{}.sqlite",
            std::process::id(),
            nanos,
            counter,
        ));
        let _ = std::fs::remove_file(&path);
        let config = SqliteConfig {
            path: path.clone(),
            busy_timeout: Duration::from_secs(5),
        };
        Self { config, path }
    }
}

impl Drop for TempSqliteDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        let _ = std::fs::remove_file(self.path.with_extension("sqlite-wal"));
        let _ = std::fs::remove_file(self.path.with_extension("sqlite-shm"));
    }
}

fn seed_imported_artifact(config: &SqliteConfig, suffix: &str) -> String {
    let payload_id = format!("payload-{suffix}");
    let import_id = format!("import-{suffix}");
    let artifact_id = format!("artifact-{suffix}");
    let segment_id = format!("seg-{suffix}-0");
    let job_id = format!("job-{suffix}");
    let store = SqliteImportWriteStore::new(config.clone());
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
fn canonical_entity_keeps_stable_id_and_inbound_edges_across_updates() {
    let db = TempSqliteDb::create("entity_id");
    let art_id = seed_imported_artifact(&db.config, "ent-art");

    let wb_store = Arc::new(SqliteWritebackStore::new(db.config.clone()));
    let wb = WritebackService::with_options(
        wb_store,
        WritebackOptions {
            enqueue_embed: true,
            enqueue_reconcile: true,
        },
    );
    let read_store = SqliteRetrievalReadStore::new(db.config.clone());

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
fn search_read_models_report_distinct_supporting_artifact_counts() {
    let db = TempSqliteDb::create("support_counts");
    let art_a = seed_imported_artifact(&db.config, "support-a");
    let art_b = seed_imported_artifact(&db.config, "support-b");
    let store = SqliteDerivedMetadataStore::new(db.config.clone());
    let reader = SqliteRetrievalReadStore::new(db.config.clone());
    for (suffix, artifact) in [("a", &art_a), ("b", &art_b)] {
        let run_id = format!("support-run-{suffix}");
        store
            .write_derivation_attempt(WriteDerivationAttempt {
                run: NewDerivationRun {
                    derivation_run_id: run_id.clone(),
                    artifact_id: Some(artifact.clone()),
                    job_id: None,
                    run_type: DerivationRunType::ArtifactReconciliation,
                    pipeline_name: "test".into(),
                    pipeline_version: "v2".into(),
                    provider_name: None,
                    model_name: None,
                    prompt_version: None,
                    run_status: DerivationRunStatus::Completed,
                    input_scope_type: InputScopeType::Artifact,
                    input_scope_json: "{}".into(),
                    started_at: open_archive::SourceTimestamp::parse_rfc3339(
                        "2026-11-25T10:00:00Z",
                    )
                    .unwrap(),
                    completed_at: None,
                    error_message: None,
                },
                objects: vec![WriteDerivedObject {
                    object: NewDerivedObject {
                        derived_object_id: "ent-support-shared".into(),
                        artifact_id: None,
                        derivation_run_id: run_id.clone(),
                        origin_kind: OriginKind::Inferred,
                        object_status: ObjectStatus::Active,
                        confidence_score: Some(0.9),
                        confidence_label: Some("high".into()),
                        scope_type: ScopeType::Global,
                        scope_id: "entity:support:project".into(),
                        valid_from: None,
                        valid_to: None,
                        payload: DerivedObjectPayload::Entity {
                            title: Some("SupportCountUnique".into()),
                            body_text: "distinct support count test".into(),
                            object_json: EntityObjectJson {
                                candidate_key: "entity:support:project".into(),
                                entity_type: "project".into(),
                            },
                        },
                    },
                }],
                supports: vec![NewObjectSupport {
                    support_id: format!("support-{suffix}"),
                    derived_object_id: "ent-support-shared".into(),
                    artifact_id: artifact.clone(),
                    derivation_run_id: run_id,
                    segment_id: None,
                    origin_kind: OriginKind::Inferred,
                }],
                superseded_object_ids: Vec::new(),
                archive_links: Vec::new(),
                embed_job: None,
            })
            .expect("write support derivation");
    }
    let found = reader
        .search_objects(
            &ObjectSearchFilters {
                query: Some("SupportCountUnique".into()),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    assert_eq!(
        found
            .iter()
            .find(|r| r.derived_object_id == "ent-support-shared")
            .unwrap()
            .support_count,
        2
    );
    let loaded = reader
        .load_active_objects_by_ids(&["ent-support-shared".into()])
        .unwrap();
    assert_eq!(loaded[0].support_count, 2);
    let conn = open_archive::sqlite_db::connect(&db.config).unwrap();
    conn.execute(
        "DELETE FROM oa_object_support WHERE support_id = ?1",
        ["support-a"],
    )
    .unwrap();
    assert_eq!(
        reader
            .load_active_objects_by_ids(&["ent-support-shared".into()])
            .unwrap()[0]
            .support_count,
        1
    );
}

#[test]
fn atomic_live_memory_writeback_gating_and_job_enqueue() {
    let db = TempSqliteDb::create("live_wb");
    let wb_store = Arc::new(SqliteWritebackStore::new(db.config.clone()));
    let wb = WritebackService::with_options(
        wb_store,
        WritebackOptions {
            enqueue_embed: true,
            enqueue_reconcile: true,
        },
    );
    let read_store = SqliteRetrievalReadStore::new(db.config.clone());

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
    assert!(read_store.retry_artifact_enrichment(&live_art_id).is_err());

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
fn reenrichment_preserves_live_mcp_memories_and_other_artifact_support() {
    let db = TempSqliteDb::create("reenrich");
    let art_a = seed_imported_artifact(&db.config, "art-a");
    let art_b = seed_imported_artifact(&db.config, "art-b");

    let derived_store = SqliteDerivedMetadataStore::new(db.config.clone());
    let wb = WritebackService::new(Arc::new(SqliteWritebackStore::new(db.config.clone())));
    let read_store = SqliteRetrievalReadStore::new(db.config.clone());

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
fn directed_multi_edge_graph_and_link_invalidation_reestablishment() {
    let db = TempSqliteDb::create("graph_edges");
    let wb = WritebackService::new(Arc::new(SqliteWritebackStore::new(db.config.clone())));
    let read_store = SqliteRetrievalReadStore::new(db.config.clone());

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

    // Re-establishing the same (source, target, link_type) succeeds under partial unique index.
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
fn global_entities_and_summary_classifications_searchable_via_fts5_and_context_pack() {
    let db = TempSqliteDb::create("fts_global");
    let art_id = seed_imported_artifact(&db.config, "fts-art");
    let derived_store = SqliteDerivedMetadataStore::new(db.config.clone());
    let wb = WritebackService::new(Arc::new(SqliteWritebackStore::new(db.config.clone())));
    let read_store = Arc::new(SqliteRetrievalReadStore::new(db.config.clone()));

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

    // Global entity (artifact_id = NULL) surfaces in FTS5 search_objects!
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

    // Classification tag inside SummaryObjectJson is indexed in oa_derived_object_fts!
    let tag_hits = read_store
        .search_objects(
            &ObjectSearchFilters {
                query: Some("neuroscience".to_string()),
                object_type: Some(DerivedObjectType::Summary),
                ..Default::default()
            },
            10,
        )
        .expect("classification fts search");
    assert_eq!(tag_hits.len(), 1);
    assert_eq!(tag_hits[0].derived_object_id, "sum-fts-1");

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
fn object_reconcile_links_sibling_memories_within_same_mcp_live_session() {
    let db = TempSqliteDb::create("obj_reconcile");
    let wb_store = Arc::new(SqliteWritebackStore::new(db.config.clone()));
    let wb = WritebackService::with_options(
        wb_store.clone(),
        WritebackOptions {
            enqueue_embed: false,
            enqueue_reconcile: true,
        },
    );
    let read_store = Arc::new(SqliteRetrievalReadStore::new(db.config.clone()));
    let job_store = Arc::new(SqliteEnrichmentJobStore::new(db.config.clone()));

    // Write two distinct memories into the SAME daily mcp_live session artifact.
    // Give mem-sib-1 a candidate_key, and then insert mem-sib-2 directly with the same
    // candidate_key? Wait: caller_candidate_key triggers UPDATE on writeback, so instead
    // we write mem-sib-1 via writeback, and write mem-sib-2 with a shared candidate_key
    // via a second artifact or test direct ObjectReconcile on same-artifact siblings!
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
        let conn = open_archive::sqlite_db::connect(&db.config).expect("connect");
        conn.execute(
            "INSERT INTO oa_derived_object
             (derived_object_id, artifact_id, derivation_run_id, derived_object_type, origin_kind,
              object_status, scope_type, scope_id, title, body_text, object_json)
             VALUES ('mem-sib-2', ?1, (SELECT derivation_run_id FROM oa_derived_object WHERE derived_object_id = 'mem-sib-1'),
                     'memory', 'agent_contributed', 'active', 'artifact', ?1,
                     'Rust preference reiterated', 'Keep core synchronous in Rust.', ?2)",
            rusqlite::params![
                session_art_id,
                serde_json::json!({
                    "candidate_key": shared_key,
                    "memory_type": "decision",
                    "memory_scope": "artifact",
                    "memory_scope_value": session_art_id,
                })
                .to_string(),
            ],
        )
        .expect("insert sibling");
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
            read_store: Arc::new(SqliteArtifactReadStore::new(db.config.clone())),
            state_store: Arc::new(SqliteDerivedMetadataStore::new(db.config.clone())),
            derived_store: Arc::new(SqliteDerivedMetadataStore::new(db.config.clone())),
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
fn fingerprint_and_canonical_entity_keys_preserve_punctuation_and_unicode() {
    let db = TempSqliteDb::create("punct_keys");
    let wb = WritebackService::new(Arc::new(SqliteWritebackStore::new(db.config.clone())));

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
fn supersession_guards_protect_entities_and_link_upsert_returns_persisted_id() {
    let db = TempSqliteDb::create("sup_guards");
    let wb = WritebackService::new(Arc::new(SqliteWritebackStore::new(db.config.clone())));
    let read_store = SqliteRetrievalReadStore::new(db.config.clone());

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
fn deleting_enriched_artifact_preserves_shared_entity_and_other_artifact_support() {
    let db = TempSqliteDb::create("del_art");
    let art_a = seed_imported_artifact(&db.config, "del-a");
    let art_b = seed_imported_artifact(&db.config, "del-b");
    let derived_store = SqliteDerivedMetadataStore::new(db.config.clone());
    let read_store = SqliteRetrievalReadStore::new(db.config.clone());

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

    // Deleting artifact A with PRAGMA foreign_keys = ON must succeed cleanly.
    let conn = open_archive::sqlite_db::connect(&db.config).expect("sqlite connect");
    conn.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
    conn.execute("DELETE FROM oa_artifact WHERE artifact_id = ?1", [&art_a])
        .expect("deleting enriched artifact A should not fail on foreign keys");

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
fn archive_search_surfaces_all_global_entities_and_context_pack_discovers_other_supporting_artifact(
) {
    let db = TempSqliteDb::create("global_search");
    let art_a = seed_imported_artifact(&db.config, "gs-a");
    let art_b = seed_imported_artifact(&db.config, "gs-b");
    let wb = WritebackService::new(Arc::new(SqliteWritebackStore::new(db.config.clone())));
    let read_store = Arc::new(SqliteRetrievalReadStore::new(db.config.clone()));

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
fn subject_context_retrieves_entity_and_topic_across_artifacts_with_history() {
    use open_archive::app::subject_context::{
        EntityContextRequest, SubjectContextService, TopicContextRequest,
    };
    use open_archive::storage::WritebackStore;

    let db = TempSqliteDb::create("subject_ctx");
    let art_a = seed_imported_artifact(&db.config, "subj-a");
    let art_b = seed_imported_artifact(&db.config, "subj-b");
    let wb_store = Arc::new(SqliteWritebackStore::new(db.config.clone()));
    let wb = WritebackService::with_options(wb_store.clone(), WritebackOptions::default());
    let read_store = Arc::new(SqliteRetrievalReadStore::new(db.config.clone()));

    let ent_primary = wb
        .store_entity(NewAgentEntity {
            derived_object_id: "ent-cobalt-primary".to_string(),
            artifact_id: Some(art_a.clone()),
            title: "CobaltEngine".to_string(),
            body_text: "Core CobaltEngine distributed runtime.".to_string(),
            entity_type: "project".to_string(),
            candidate_key: Some("entity:project:cobaltengine".to_string()),
            contributed_by: Some("test".to_string()),
        })
        .expect("store primary entity on A");
    let ent_primary_b = wb
        .store_entity(NewAgentEntity {
            derived_object_id: "ent-cobalt-primary-b".to_string(),
            artifact_id: Some(art_b.clone()),
            title: "CobaltEngine".to_string(),
            body_text: "Core CobaltEngine distributed runtime updated.".to_string(),
            entity_type: "project".to_string(),
            candidate_key: Some("entity:project:cobaltengine".to_string()),
            contributed_by: Some("test".to_string()),
        })
        .expect("add support from B");
    assert_eq!(
        ent_primary.derived_object_id,
        ent_primary_b.derived_object_id
    );

    let ent_dep = wb
        .store_entity(NewAgentEntity {
            derived_object_id: "ent-cobalt-storage".to_string(),
            artifact_id: Some(art_b.clone()),
            title: "CobaltStorage".to_string(),
            body_text: "CobaltEngine storage backend.".to_string(),
            entity_type: "system".to_string(),
            candidate_key: Some("entity:system:cobaltstorage".to_string()),
            contributed_by: Some("test".to_string()),
        })
        .expect("store dependency entity");

    let old_mem = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-cobalt-old".to_string(),
            artifact_id: Some(art_a.clone()),
            session_key: None,
            title: "CobaltEngine v1 transport".to_string(),
            body_text: "CobaltEngine initially used raw TCP.".to_string(),
            memory_type: "project_fact".to_string(),
            candidate_key: None,
            supersedes_object_id: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("test".to_string()),
        })
        .expect("store old memory");
    wb_store
        .store_archive_link(&NewArchiveLink {
            archive_link_id: format!(
                "lnk-{}-{}",
                old_mem.derived_object_id, ent_primary.derived_object_id
            ),
            source_object_id: old_mem.derived_object_id.clone(),
            target_object_id: ent_primary.derived_object_id.clone(),
            link_type: ArchiveLinkType::About,
            predicate: Some("about".to_string()),
            confidence_score: Some(0.95),
            rationale: None,
            valid_from: None,
            valid_to: None,
            contributed_by: Some("test".to_string()),
        })
        .expect("link old memory before superseding");
    let new_mem = wb
        .store_memory(NewAgentMemory {
            derived_object_id: "mem-cobalt-new".to_string(),
            artifact_id: Some(art_b.clone()),
            session_key: None,
            title: "CobaltEngine v2 transport".to_string(),
            body_text: "CobaltEngine migrated to QUIC transport.".to_string(),
            memory_type: "decision".to_string(),
            candidate_key: None,
            supersedes_object_id: Some(old_mem.derived_object_id.clone()),
            valid_from: None,
            valid_to: None,
            contributed_by: Some("test".to_string()),
        })
        .expect("store replacement memory");

    for (src, dst, link_type, pred) in [
        (
            new_mem.derived_object_id.as_str(),
            ent_primary.derived_object_id.as_str(),
            ArchiveLinkType::About,
            "about",
        ),
        (
            ent_primary.derived_object_id.as_str(),
            ent_dep.derived_object_id.as_str(),
            ArchiveLinkType::DependsOn,
            "depends_on",
        ),
    ] {
        wb_store
            .store_archive_link(&NewArchiveLink {
                archive_link_id: format!("lnk-{src}-{dst}"),
                source_object_id: src.to_string(),
                target_object_id: dst.to_string(),
                link_type,
                predicate: Some(pred.to_string()),
                confidence_score: Some(0.95),
                rationale: None,
                valid_from: None,
                valid_to: None,
                contributed_by: Some("test".to_string()),
            })
            .expect("store archive link");
    }

    let svc = SubjectContextService::new(read_store, None);

    let active_ctx = svc
        .get_entity_context(EntityContextRequest {
            entity_key: Some("entity:project:cobaltengine".to_string()),
            include_history: false,
            limit: 20,
            ..Default::default()
        })
        .expect("active entity context");
    assert!(active_ctx.found);
    let entity = active_ctx.entity.as_ref().unwrap();
    assert_eq!(entity.derived_object_id, ent_primary.derived_object_id);
    assert_eq!(entity.support_count, 2);
    assert_eq!(active_ctx.supporting_artifacts.len(), 2);
    assert_eq!(active_ctx.memories.len(), 1);
    assert_eq!(
        active_ctx.memories[0].derived_object_id,
        new_mem.derived_object_id
    );
    assert_eq!(active_ctx.related_entities.len(), 1);
    assert_eq!(
        active_ctx.related_entities[0].derived_object_id,
        ent_dep.derived_object_id
    );
    assert_eq!(
        active_ctx.related_entities[0].direction,
        Some(LinkDirection::Outgoing)
    );
    assert_eq!(
        active_ctx.related_entities[0].link_type,
        Some(ArchiveLinkType::DependsOn)
    );

    let history_ctx = svc
        .get_entity_context(EntityContextRequest {
            derived_object_id: Some(ent_primary.derived_object_id.clone()),
            include_history: true,
            limit: 20,
            ..Default::default()
        })
        .expect("history entity context");
    assert_eq!(history_ctx.memories.len(), 2);
    assert!(history_ctx
        .memories
        .iter()
        .any(|m| m.derived_object_id == old_mem.derived_object_id
            && m.object_status == ObjectStatus::Superseded));

    let topic_ctx = svc
        .get_topic_context(TopicContextRequest {
            topic: "CobaltEngine".to_string(),
            limit: 20,
        })
        .expect("topic context");
    assert!(topic_ctx
        .entities
        .iter()
        .any(|e| e.derived_object_id == ent_primary.derived_object_id));
    assert!(topic_ctx
        .memories
        .iter()
        .any(|m| m.derived_object_id == new_mem.derived_object_id));
    assert!(!topic_ctx.links.is_empty());
    assert_eq!(topic_ctx.supporting_artifacts.len(), 2);
}

#[path = "support/consolidation.rs"]
mod consolidation;

#[test]
fn living_dossier_contract_covers_global_search_revisions_and_provenance() {
    let db = TempSqliteDb::create("dossier_contract");
    let artifacts = [
        seed_imported_artifact(&db.config, "dossier-a"),
        seed_imported_artifact(&db.config, "dossier-b"),
    ];
    let store = SqliteDerivedMetadataStore::new(db.config.clone());
    let read = Arc::new(SqliteRetrievalReadStore::new(db.config.clone()));
    let (prior, current) = consolidation::exercise(&store, &store, read, &artifacts);

    let conn = open_archive::sqlite_db::connect(&db.config).unwrap();
    let count = |sql, id: &str| {
        conn.query_row(sql, [id], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    assert_eq!(count(
        "SELECT COUNT(*) FROM oa_derivation_run r JOIN oa_derived_object d USING (derivation_run_id)
         WHERE d.derived_object_id = ?1 AND r.artifact_id IS NULL
           AND run_type = 'entity_consolidation' AND input_scope_type = 'global'",
        &current,
    ), 1);
    assert_eq!(
        count(
            "SELECT COUNT(*) FROM oa_archive_link WHERE target_object_id = ?1
         AND link_type = 'supports' AND predicate = 'consolidated_into' AND invalidated_at IS NULL",
            &current,
        ),
        3
    );
    assert_eq!(count(
        "SELECT COUNT(*) FROM oa_archive_link WHERE target_object_id = ?1
         AND link_type = 'supports' AND predicate = 'consolidated_into' AND invalidated_at IS NOT NULL",
        &prior,
    ), 3);
    assert_eq!(count(
        "SELECT COUNT(*) FROM oa_archive_link WHERE source_object_id = ?1 AND link_type = 'supersedes'",
        &current,
    ), 1);
    assert_eq!(count(
        "SELECT COUNT(*) FROM oa_enrichment_job WHERE artifact_id IS NULL AND job_type = 'derived_object_embed'
          AND json_extract(payload_json, '$.objects[0].derived_object_id') = ?1
          AND json_extract(payload_json, '$.objects[0].scope_type') = 'global'",
        &current,
    ), 1);
    assert_eq!(
        count(
            "SELECT COUNT(*) FROM oa_derived_object WHERE derived_object_id = ?1
         AND origin_kind = 'agent_contributed' AND object_status = 'active'",
            "dossier-contract-memory-0",
        ),
        1
    );
}

#[test]
fn living_dossier_v002_preserves_existing_enrichment_foreign_keys() {
    use sha2::{Digest, Sha256};

    let db = TempSqliteDb::unmigrated("dossier_upgrade");
    let v1 = include_str!("../sql/sqlite/migrations/V001__current_schema.sql");
    let conn = open_archive::sqlite_db::connect(&db.config).unwrap();
    conn.execute_batch(v1).unwrap();
    conn.execute_batch(
        "CREATE TABLE oa_schema_migration (
             version TEXT PRIMARY KEY, name TEXT NOT NULL, filename TEXT NOT NULL,
             checksum TEXT NOT NULL, applied_at TEXT NOT NULL
         )",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO oa_schema_migration VALUES ('001', 'current schema', 'V001__current_schema.sql', ?1, 'now')",
        [format!("{:x}", Sha256::digest(v1))],
    ).unwrap();
    let artifact_id = seed_imported_artifact(&db.config, "dossier-upgrade");
    let store = SqliteDerivedMetadataStore::new(db.config.clone());
    consolidation::seed_memory(&store, &artifact_id, 0, OriginKind::Inferred);
    conn.execute(
        "UPDATE oa_derivation_run SET job_id = 'job-dossier-upgrade' WHERE artifact_id = ?1",
        [&artifact_id],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO oa_enrichment_job
         (job_id, job_type, job_status, spawned_by_job_id, payload_json)
         VALUES ('child', 'derived_object_embed', 'pending', 'job-dossier-upgrade', '{}')",
        [],
    )
    .unwrap();

    migrations::sqlite::migrate(&db.config).unwrap();
    migrations::sqlite::check(&db.config).unwrap();
    let run_job: String = conn
        .query_row(
            "SELECT job_id FROM oa_derivation_run WHERE artifact_id = ?1",
            [&artifact_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(run_job, "job-dossier-upgrade");
    let child_parent: String = conn
        .query_row(
            "SELECT spawned_by_job_id FROM oa_enrichment_job WHERE job_id = 'child'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(child_parent, run_job);
    let violations: i64 = conn
        .query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(violations, 0);
    assert!(conn
        .execute(
            "DELETE FROM oa_enrichment_job WHERE job_id = ?1",
            [&run_job]
        )
        .is_err());
}

struct ChangeEvidenceDuringInference(SqliteConfig);

impl ArtifactProcessorFactory for ChangeEvidenceDuringInference {
    fn build(&self, tier: EnrichmentTier) -> Result<Box<dyn ArtifactProcessor>, ProcessorError> {
        StubProcessorFactory.build(tier)
    }

    fn build_reconciliation_processor(
        &self,
        tier: EnrichmentTier,
    ) -> Result<Box<dyn ReconciliationProcessor>, ProcessorError> {
        StubProcessorFactory.build_reconciliation_processor(tier)
    }

    fn build_consolidation_processor(
        &self,
        _: EnrichmentTier,
    ) -> Result<Box<dyn ConsolidationProcessor>, ProcessorError> {
        Ok(Box::new(Self(self.0.clone())))
    }
}

impl ConsolidationProcessor for ChangeEvidenceDuringInference {
    fn consolidate(
        &self,
        input: &ConsolidationProcessorInput<'_>,
    ) -> Result<ConsolidationProcessorOutput, ProcessorError> {
        let conn = open_archive::sqlite_db::connect(&self.0).unwrap();
        let changed = conn
            .execute(
                "UPDATE oa_derived_object SET valid_from = '2000-01-01T00:00:00Z'
             WHERE derived_object_id = 'dossier-contract-memory-0' AND valid_from IS NULL",
                [],
            )
            .unwrap();
        if changed == 1 {
            let store = SqliteDerivedMetadataStore::new(self.0.clone());
            assert!(!store
                .enqueue_consolidation(
                    &open_archive::storage::consolidation_store::EntityConsolidatePayload {
                        entity_id: consolidation::ENTITY_ID.into(),
                        trigger: "changed_while_running".into(),
                        min_memories: None,
                    },
                    3,
                    25
                )
                .unwrap());
        }
        StubConsolidationProcessor.consolidate(input)
    }
}

#[test]
fn living_dossier_worker_executes_in_direct_and_batch_modes() {
    use open_archive::storage::consolidation_store::EntityConsolidatePayload;

    for (mode, change_evidence) in [
        (InferenceExecutionMode::Direct, false),
        (InferenceExecutionMode::Batch, false),
        (InferenceExecutionMode::Direct, true),
    ] {
        let db = TempSqliteDb::create("dossier_worker");
        let store = Arc::new(SqliteDerivedMetadataStore::new(db.config.clone()));
        for i in 0..3 {
            let artifact = seed_imported_artifact(&db.config, &format!("dossier-worker-{i}"));
            consolidation::seed_memory(store.as_ref(), &artifact, i, OriginKind::Inferred);
        }
        let payload = EntityConsolidatePayload {
            entity_id: consolidation::ENTITY_ID.into(),
            trigger: "contract".into(),
            min_memories: None,
        };
        let enqueue = || store.enqueue_consolidation(&payload, 3, 25).unwrap();
        if mode == InferenceExecutionMode::Direct {
            // Both contenders must observe one durable job between them.
            let (a, b) = std::thread::scope(|scope| {
                let a = scope.spawn(enqueue);
                let b = scope.spawn(enqueue);
                (a.join().unwrap(), b.join().unwrap())
            });
            assert_ne!(a, b);
        }
        let config = EnrichmentPipelineConfig {
            poll_interval: Duration::from_millis(10),
            direct: DirectPipelineModeConfig {
                extract_workers: 0,
                reconcile_workers: 0,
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
                max_segments_per_chunk: 20,
                chunk_overlap_segments: 4,
                max_chars_per_chunk: 25_000,
            },
            consolidation: open_archive::config::ConsolidationConfig {
                enabled: !change_evidence,
                ..Default::default()
            },
        };
        let shutdown = ShutdownToken::new();
        let factory: Arc<dyn ArtifactProcessorFactory> = if change_evidence {
            Arc::new(ChangeEvidenceDuringInference(db.config.clone()))
        } else {
            Arc::new(StubProcessorFactory)
        };
        let workers = start_enrichment_pipeline(
            &config,
            mode,
            EnrichmentPipelineResources {
                consolidation_store: Some(store.clone()),
                job_store: Arc::new(SqliteEnrichmentJobStore::new(db.config.clone())),
                read_store: Arc::new(SqliteArtifactReadStore::new(db.config.clone())),
                state_store: store.clone(),
                derived_store: store.clone(),
                cross_artifact_store: None,
                lookup_store: None,
                writeback_store: None,
                embedding_store: None,
                embedding_provider: None,
            },
            shutdown.clone(),
            factory,
        )
        .unwrap();
        let conn = open_archive::sqlite_db::connect(&db.config).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let expected = if change_evidence { (2, 2) } else { (1, 1) };
        let completed = loop {
            let statuses: (i64, i64) = conn
                .query_row(
                    "SELECT COUNT(*), COUNT(CASE WHEN job_status = 'completed' THEN 1 END)
                 FROM oa_enrichment_job WHERE job_type = 'entity_consolidate'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            if statuses.1 >= expected.1 || std::time::Instant::now() >= deadline {
                break statuses;
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        shutdown.signal();
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(completed, expected, "{mode:?}");
        if change_evidence {
            let follow_ups: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM oa_enrichment_job WHERE job_type = 'entity_consolidate'
                 AND json_extract(payload_json, '$.trigger') = 'post_completion'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(follow_ups, 1);
        }
        let material = store
            .load_consolidation_material(consolidation::ENTITY_ID, 25)
            .unwrap()
            .unwrap();
        assert!(material.current_dossier.is_some());
        assert!(!material.needs_consolidation(3));
    }
}

#[test]
fn living_dossier_revises_for_validity_edits_and_retires_below_threshold() {
    use open_archive::app::subject_context::{EntityContextRequest, SubjectContextService};
    use open_archive::enrichment_worker::consolidate_entity;
    use open_archive::storage::consolidation_store::PersistDossierOutcome;
    use open_archive::storage::UpdateObjectStatus;

    let db = TempSqliteDb::create("dossier_validity");
    let store = SqliteDerivedMetadataStore::new(db.config.clone());
    for i in 0..3 {
        let artifact = seed_imported_artifact(&db.config, &format!("dossier-validity-{i}"));
        consolidation::seed_memory(&store, &artifact, i, OriginKind::Inferred);
    }
    let config = open_archive::config::ConsolidationConfig {
        max_memories_per_entity: 1,
        ..Default::default()
    };
    let run = |factory: &dyn ArtifactProcessorFactory| {
        consolidate_entity(
            &store,
            factory,
            &config,
            consolidation::ENTITY_ID,
            EnrichmentTier::Default,
            None,
            false,
        )
        .unwrap()
    };
    assert_eq!(run(&StubProcessorFactory), PersistDossierOutcome::Written);

    let load = || {
        store
            .load_consolidation_material(consolidation::ENTITY_ID, 1)
            .unwrap()
            .unwrap()
    };
    let initial = load();
    let selected = &initial.memories[0].object.id;
    let unselected = (0..3)
        .map(|i| format!("dossier-contract-memory-{i}"))
        .filter(|id| id != selected)
        .find(|id| !id.ends_with("-1"))
        .unwrap();
    let conn = open_archive::sqlite_db::connect(&db.config).unwrap();
    for sql in [
        "UPDATE oa_derived_object SET valid_from = '2000-01-01T00:00:00Z' WHERE derived_object_id = ?1",
        "UPDATE oa_derived_object SET valid_to = '9999-01-01T00:00:00Z' WHERE derived_object_id = ?1",
        "UPDATE oa_archive_link SET valid_from = '2001-01-01T00:00:00Z'
         WHERE source_object_id = ?1 AND link_type = 'about'",
        "UPDATE oa_archive_link SET valid_to = '9998-01-01T00:00:00Z'
         WHERE source_object_id = ?1 AND link_type = 'about'",
        "UPDATE oa_derived_object SET body_text = 'Revised lens evidence' WHERE derived_object_id = ?1",
    ] {
        let prior = load();
        assert_eq!(conn.execute(sql, [&unselected]).unwrap(), 1);
        let changed = load();
        assert_eq!(changed.memory_count, 3);
        assert_eq!(&changed.memories[0].object.id, selected);
        assert_ne!(changed.fingerprint, prior.fingerprint);
        assert_eq!(run(&StubProcessorFactory), PersistDossierOutcome::Written);
        assert_ne!(load().current_dossier.unwrap().id, prior.current_dossier.unwrap().id);
    }

    for (sql, id) in [
        ("UPDATE oa_derived_object SET valid_to = '2000-01-02T00:00:00Z' WHERE derived_object_id = ?1",
            &unselected),
        ("UPDATE oa_derived_object SET valid_from = '9999-01-01T00:00:00Z' WHERE derived_object_id = ?1",
            selected),
    ] {
        conn.execute(sql, [id]).unwrap();
    }
    assert_eq!(load().memory_count, 1);
    conn.execute(
        "UPDATE oa_derived_object SET valid_from = NULL, valid_to = NULL",
        [],
    )
    .unwrap();

    let dossier_id = load().current_dossier.unwrap().id;
    let writeback = WritebackService::new(Arc::new(SqliteWritebackStore::new(db.config.clone())));
    writeback
        .update_object_status(UpdateObjectStatus {
            derived_object_id: unselected,
            new_status: ObjectStatus::Rejected,
            replacement_object_id: None,
            contributed_by: None,
        })
        .unwrap();
    assert_eq!(load().memory_count, 2);
    assert_eq!(
        store
            .discover_consolidation(None, 3, 1, 10)
            .unwrap()
            .eligible_entity_ids,
        [consolidation::ENTITY_ID]
    );
    struct NoInference;
    impl ArtifactProcessorFactory for NoInference {
        fn build(&self, _: EnrichmentTier) -> Result<Box<dyn ArtifactProcessor>, ProcessorError> {
            panic!("unexpected artifact inference");
        }

        fn build_reconciliation_processor(
            &self,
            _: EnrichmentTier,
        ) -> Result<Box<dyn ReconciliationProcessor>, ProcessorError> {
            panic!("unexpected reconciliation inference");
        }
    }
    assert_eq!(run(&NoInference), PersistDossierOutcome::Written);
    assert_eq!(run(&NoInference), PersistDossierOutcome::Unchanged);

    let read = Arc::new(SqliteRetrievalReadStore::new(db.config.clone()));
    let context = SubjectContextService::new(read.clone(), None);
    for include_history in [false, true] {
        let result = context
            .get_entity_context(EntityContextRequest {
                derived_object_id: Some(consolidation::ENTITY_ID.into()),
                include_history,
                limit: 20,
                ..Default::default()
            })
            .unwrap();
        assert!(result.living_dossier.is_none());
        let retired = result
            .summaries
            .iter()
            .find(|summary| summary.derived_object_id == dossier_id);
        assert_eq!(retired.is_some(), include_history);
        if let Some(summary) = retired {
            assert_eq!(summary.object_status, ObjectStatus::Superseded);
            assert!(summary.invalidated_at.is_some());
        }
    }
    assert!(read
        .search_objects(
            &ObjectSearchFilters {
                query: Some("telescope".into()),
                object_type: Some(DerivedObjectType::Summary),
                ..Default::default()
            },
            10
        )
        .unwrap()
        .is_empty());
    let archive_results = ArchiveSearchService::new(read)
        .search(ArchiveSearchRequest {
            query_text: "telescope".into(),
            limit: 20,
            filters: Default::default(),
        })
        .unwrap();
    assert!(!archive_results.hits.iter().any(|hit| matches!(
        &hit.match_kind,
        SearchMatchKind::DerivedObject { derived_object_id, .. } if derived_object_id == &dossier_id
    )));
    let active_edges: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM oa_archive_link WHERE link_type IN ('about', 'supports')
         AND invalidated_at IS NULL AND (source_object_id = ?1 OR target_object_id = ?1)",
            [&dossier_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(active_edges, 0);
}

#[test]
fn living_dossier_survives_reconciliation_and_cannot_claim_another_entity() {
    use open_archive::app::subject_context::{EntityContextRequest, SubjectContextService};
    use open_archive::domain::SourceTimestamp;
    use open_archive::enrichment_worker::consolidate_entity;

    let db = TempSqliteDb::create("dossier_owner");
    let store = SqliteDerivedMetadataStore::new(db.config.clone());
    let artifact_id = seed_imported_artifact(&db.config, "dossier-owner");
    consolidation::seed_memory(&store, &artifact_id, 0, OriginKind::AgentContributed);
    let config = open_archive::config::ConsolidationConfig {
        min_memories: 1,
        ..Default::default()
    };
    let consolidate = |entity_id| {
        consolidate_entity(
            &store,
            &StubProcessorFactory,
            &config,
            entity_id,
            EnrichmentTier::Default,
            None,
            false,
        )
        .unwrap()
    };
    let read = Arc::new(SqliteRetrievalReadStore::new(db.config.clone()));
    let context = SubjectContextService::new(read.clone(), None);
    let get = |id: &str| {
        context
            .get_entity_context(EntityContextRequest {
                derived_object_id: Some(id.into()),
                limit: 1,
                ..Default::default()
            })
            .unwrap()
    };
    consolidate(consolidation::ENTITY_ID);
    let dossier_id = get(consolidation::ENTITY_ID)
        .living_dossier
        .unwrap()
        .derived_object_id;

    let now = SourceTimestamp::from(chrono::Utc::now());
    store
        .write_derivation_attempt(WriteDerivationAttempt {
            run: NewDerivationRun {
                derivation_run_id: "hostile-reconciliation".into(),
                artifact_id: Some(artifact_id),
                job_id: None,
                run_type: DerivationRunType::ArtifactReconciliation,
                pipeline_name: "reconciliation".into(),
                pipeline_version: "1".into(),
                provider_name: None,
                model_name: None,
                prompt_version: None,
                run_status: DerivationRunStatus::Completed,
                input_scope_type: InputScopeType::Artifact,
                input_scope_json: "{}".into(),
                started_at: now.clone(),
                completed_at: Some(now),
                error_message: None,
            },
            objects: vec![],
            superseded_object_ids: vec![dossier_id.clone()],
            archive_links: vec![],
            supports: vec![],
            embed_job: None,
        })
        .unwrap();
    assert_eq!(
        get(consolidation::ENTITY_ID)
            .living_dossier
            .unwrap()
            .derived_object_id,
        dossier_id
    );

    let writeback = WritebackService::new(Arc::new(SqliteWritebackStore::new(db.config.clone())));
    let entity_b = writeback
        .store_entity(NewAgentEntity {
            derived_object_id: "dossier-other-entity".into(),
            artifact_id: None,
            title: "Other entity".into(),
            body_text: "Another subject".into(),
            entity_type: "concept".into(),
            candidate_key: Some("entity:concept:dossier-other-entity".into()),
            contributed_by: None,
        })
        .unwrap()
        .derived_object_id;
    let link = |id: &str, source: &str, predicate: Option<&str>| {
        writeback
            .store_link(NewArchiveLink {
                archive_link_id: id.into(),
                source_object_id: source.into(),
                target_object_id: entity_b.clone(),
                link_type: ArchiveLinkType::About,
                predicate: predicate.map(str::to_owned),
                confidence_score: None,
                rationale: None,
                contributed_by: None,
                valid_from: None,
                valid_to: None,
            })
            .unwrap()
    };
    let foreign_link = link("foreign-dossier-edge", &dossier_id, Some("living_dossier"));
    let wrong_owner = get(&entity_b);
    assert!(wrong_owner.living_dossier.is_none());
    assert_eq!(wrong_owner.summaries[0].derived_object_id, dossier_id);

    link("proper-evidence-edge", "dossier-contract-memory-0", None);
    consolidate(&entity_b);
    let conn = open_archive::sqlite_db::connect(&db.config).unwrap();
    conn.execute(
        "UPDATE oa_archive_link SET created_at = '9999-01-01T00:00:00Z' WHERE archive_link_id = ?1",
        [&foreign_link],
    )
    .unwrap();
    let proper = get(&entity_b).living_dossier.unwrap();
    assert_ne!(proper.derived_object_id, dossier_id);
    let canonical =
        DerivedObjectSearchStore::load_object_by_id(read.as_ref(), &proper.derived_object_id)
            .unwrap()
            .unwrap();
    assert_eq!(canonical.candidate_key, Some(format!("dossier:{entity_b}")));
}

#[test]
fn consolidate_dry_run_preserves_sqlite_journal_mode() {
    let db = TempSqliteDb::create("consolidate_dry_run");
    let artifact = seed_imported_artifact(&db.config, "dry-run");
    let store = SqliteDerivedMetadataStore::new(db.config.clone());
    consolidation::seed_memory(&store, &artifact, 0, OriginKind::Inferred);
    let conn = rusqlite::Connection::open(&db.path).unwrap();
    let mode: String = conn
        .query_row("PRAGMA journal_mode = DELETE", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
    drop(conn);
    let mut permissions = std::fs::metadata(&db.path).unwrap().permissions();
    permissions.set_readonly(true);
    std::fs::set_permissions(&db.path, permissions).unwrap();

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_open_archive"))
        .current_dir(db.path.parent().unwrap())
        .args(["consolidate", "--dry-run", "--min-memories", "1"])
        .env("HOME", db.path.parent().unwrap())
        .env("OA_RELATIONAL_STORE", "sqlite")
        .env("OA_SQLITE_PATH", &db.path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("scanned=1") && stdout.contains("eligible=1"),
        "{stdout}"
    );
    let conn = open_archive::sqlite_db::connect_read_only(&db.config).unwrap();
    assert!(conn.is_readonly(rusqlite::DatabaseName::Main).unwrap());
    let mode: String = conn
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
}

#[test]
fn consolidation_memory_observes_artifact_time_and_creation_fallback() {
    let db = TempSqliteDb::create("consolidation_time");
    let artifact = seed_imported_artifact(&db.config, "temporal-memory");
    let store = SqliteDerivedMetadataStore::new(db.config.clone());
    consolidation::seed_memory(&store, &artifact, 0, OriginKind::Inferred);
    let conn = open_archive::sqlite_db::connect(&db.config).unwrap();
    let load = || {
        store
            .load_consolidation_material(consolidation::ENTITY_ID, 10)
            .unwrap()
            .unwrap()
            .memories
            .remove(0)
    };
    for (started, ended, captured, expected) in [
        (
            Some("2020-01-01T00:00:00Z"),
            Some("2020-02-01T00:00:00Z"),
            Some("2021-01-01T00:00:00Z"),
            "2020-02-01T00:00:00.000Z",
        ),
        (
            Some("2020-01-01T00:00:00Z"),
            None,
            Some("2021-01-01T00:00:00Z"),
            "2020-01-01T00:00:00.000Z",
        ),
        (
            None,
            None,
            Some("2021-01-01T00:00:00Z"),
            "2021-01-01T00:00:00.000Z",
        ),
    ] {
        conn.execute("UPDATE oa_artifact SET started_at = ?1, ended_at = ?2, captured_at = ?3 WHERE artifact_id = ?4", rusqlite::params![started, ended, captured, artifact]).unwrap();
        conn.execute("UPDATE oa_derived_object SET created_at = '2019-01-01T00:00:00Z', valid_from = '2000-01-01T00:00:00Z', valid_to = '9999-01-01T00:00:00Z' WHERE derived_object_id = 'dossier-contract-memory-0'", []).unwrap();
        let memory = load();
        assert_eq!(memory.observed_at.as_deref(), Some(expected));
        assert_eq!(
            memory.valid_from.as_deref(),
            Some("2000-01-01T00:00:00.000Z")
        );
        assert_eq!(memory.valid_to.as_deref(), Some("9999-01-01T00:00:00.000Z"));
    }
    // Exercise the defensive creation-time fallback when the artifact join has no row.
    conn.pragma_update(None, "foreign_keys", "OFF").unwrap();
    conn.execute("UPDATE oa_derived_object SET artifact_id = 'missing-artifact' WHERE derived_object_id = 'dossier-contract-memory-0'", []).unwrap();
    assert_eq!(
        load().observed_at.as_deref(),
        Some("2019-01-01T00:00:00.000Z")
    );
}
