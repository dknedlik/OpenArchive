use super::reconcile::{build_derivation_attempt, prepare_reconciliation_work};
use crate::embedding::StubEmbeddingProvider;
use crate::error::StorageResult;
use crate::processor::{EntityOutput, MemoryOutput, ReconciliationProcessorInput, SummaryOutput};
use crate::storage::{
    ArchiveLinkType, ArtifactExtractionResult, CandidateEntity, CandidateRelationship, ClaimedJob,
    CrossArtifactReadStore, DerivedObjectSearchResult, DerivedObjectType, EnrichmentTier,
    ExtractedClassification, ExtractedMemory, JobType, OriginKind, ReconciliationDecision,
    ReconciliationDecisionKind, ScopeType, SourceType,
};

struct MockCrossArtifactReadStore {
    exact_matches: Vec<DerivedObjectSearchResult>,
    embedding_matches: Vec<DerivedObjectSearchResult>,
}

impl CrossArtifactReadStore for MockCrossArtifactReadStore {
    fn find_related_by_candidate_keys(
        &self,
        _exclude_artifact_id: Option<&str>,
        _exclude_object_id: Option<&str>,
        _candidate_keys: &[String],
        _limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        Ok(self.exact_matches.clone())
    }

    fn find_related_by_embedding(
        &self,
        _exclude_artifact_id: Option<&str>,
        _exclude_object_id: Option<&str>,
        _derived_object_type: DerivedObjectType,
        _query_embedding: &[f32],
        _limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        Ok(self.embedding_matches.clone())
    }
}

fn sample_match(
    id: &str,
    artifact_id: Option<&str>,
    obj_type: DerivedObjectType,
    candidate_key: Option<&str>,
    similarity_score: Option<f32>,
) -> DerivedObjectSearchResult {
    DerivedObjectSearchResult {
        derived_object_id: id.to_string(),
        artifact_id: artifact_id.map(ToOwned::to_owned),
        derived_object_type: obj_type,
        origin_kind: OriginKind::Inferred,
        object_subtype: None,
        scope_type: if artifact_id.is_some() {
            ScopeType::Artifact
        } else {
            ScopeType::Global
        },
        title: Some("Existing".to_string()),
        body_text: Some("Existing body".to_string()),
        candidate_key: candidate_key.map(ToOwned::to_owned),
        confidence_score: None,
        created_at: None,
        valid_from: None,
        valid_to: None,
        source_timestamp: None,
        support_count: 0,
        score: similarity_score,
        similarity_score,
    }
}

fn sample_reconciliation_input() -> ReconciliationProcessorInput {
    ReconciliationProcessorInput {
        artifact_id: "artifact-1".to_string(),
        source_type: SourceType::TextFile,
        summary: SummaryOutput {
            title: Some("Summary".to_string()),
            body_text: "Summary body".to_string(),
        },
        memories: vec![MemoryOutput {
            candidate_key: "memory-key".to_string(),
            title: Some("Memory".to_string()),
            body_text: "Memory body".to_string(),
            memory_type: "project_fact".to_string(),
            memory_scope: ScopeType::Artifact,
            memory_scope_value: "artifact-1".to_string(),
        }],
        entities: Vec::new(),
        relationships: Vec::new(),
        retrieval_results_json: "[]".to_string(),
    }
}

#[test]
fn prepare_reconciliation_work_attaches_exact_candidate_key_matches() {
    let input = sample_reconciliation_input();
    let cross_store = MockCrossArtifactReadStore {
        exact_matches: vec![sample_match(
            "dobj-9",
            Some("artifact-2"),
            DerivedObjectType::Memory,
            Some("memory-key"),
            None,
        )],
        embedding_matches: Vec::new(),
    };

    let prepared = prepare_reconciliation_work(&input, Some(&cross_store), None)
        .expect("prepare work should succeed");

    assert_eq!(prepared.deterministic_outputs.len(), 1);
    assert!(prepared.ambiguous_input.is_none());
    let output = &prepared.deterministic_outputs[0];
    assert_eq!(
        output.decision_kind,
        ReconciliationDecisionKind::AttachToExisting
    );
    assert_eq!(output.target_key, "memory-key");
    assert_eq!(output.matched_object_id.as_deref(), Some("dobj-9"));
}

#[test]
fn prepare_reconciliation_work_limits_model_fallback_to_ambiguous_embedding_matches() {
    let input = sample_reconciliation_input();
    let cross_store = MockCrossArtifactReadStore {
        exact_matches: Vec::new(),
        embedding_matches: vec![sample_match(
            "dobj-7",
            Some("artifact-2"),
            DerivedObjectType::Memory,
            Some("other-key"),
            Some(0.82),
        )],
    };
    let embedding_provider = StubEmbeddingProvider::new("stub".to_string(), 8);

    let prepared =
        prepare_reconciliation_work(&input, Some(&cross_store), Some(&embedding_provider))
            .expect("prepare work should succeed");

    assert!(prepared.deterministic_outputs.is_empty());
    let ambiguous_input = prepared
        .ambiguous_input
        .expect("ambiguous candidate should remain for model fallback");
    assert_eq!(ambiguous_input.memories.len(), 1);
    assert!(ambiguous_input.entities.is_empty());
    assert!(ambiguous_input.relationships.is_empty());
    assert!(ambiguous_input
        .retrieval_results_json
        .contains("\"object_id\": \"dobj-7\""));
}

#[test]
fn prepare_reconciliation_work_does_not_auto_merge_entities_by_embedding_similarity() {
    let input = ReconciliationProcessorInput {
        artifact_id: "artifact-1".to_string(),
        source_type: SourceType::TextFile,
        summary: SummaryOutput {
            title: Some("Summary".to_string()),
            body_text: "Summary body".to_string(),
        },
        memories: Vec::new(),
        entities: vec![EntityOutput {
            entity_key: "entity:postgres 16:software".to_string(),
            display_name: "Postgres 16".to_string(),
            entity_type: "software".to_string(),
            description: None,
        }],
        relationships: Vec::new(),
        retrieval_results_json: "[]".to_string(),
    };
    let cross_store = MockCrossArtifactReadStore {
        exact_matches: Vec::new(),
        embedding_matches: vec![sample_match(
            "dobj-pg15",
            None,
            DerivedObjectType::Entity,
            Some("entity:postgres 15:software"),
            Some(0.95),
        )],
    };
    let embedding_provider = StubEmbeddingProvider::new("stub".to_string(), 8);

    let prepared =
        prepare_reconciliation_work(&input, Some(&cross_store), Some(&embedding_provider))
            .expect("prepare work should succeed");

    assert!(
        prepared.deterministic_outputs.is_empty(),
        "entities must never auto-merge on embedding similarity alone"
    );
    let ambiguous = prepared
        .ambiguous_input
        .expect("high-similarity entity must route to LLM adjudication");
    assert_eq!(ambiguous.entities.len(), 1);
}

fn sample_claimed_job() -> ClaimedJob {
    ClaimedJob {
        job_id: "job-1".to_string(),
        artifact_id: Some("artifact-1".to_string()),
        job_type: JobType::ArtifactReconcile,
        enrichment_tier: EnrichmentTier::Default,
        spawned_by_job_id: None,
        attempt_count: 1,
        max_attempts: 3,
        required_capabilities: vec!["text".to_string()],
        payload_json: "{}".to_string(),
    }
}

fn sample_extraction_result() -> ArtifactExtractionResult {
    ArtifactExtractionResult {
        extraction_result_id: "extract-1".to_string(),
        artifact_id: "artifact-1".to_string(),
        job_id: "job-1".to_string(),
        pipeline_name: "artifact_extraction".to_string(),
        pipeline_version: "v2".to_string(),
        summary_title: Some("Summary".to_string()),
        summary_body_text: "Summary body".to_string(),
        classifications: vec![ExtractedClassification {
            title: Some("Rust".to_string()),
            body_text: None,
            classification_type: "topic".to_string(),
            classification_value: "Rust".to_string(),
        }],
        memories: vec![ExtractedMemory {
            title: Some("Memory".to_string()),
            body_text: "Memory body".to_string(),
            memory_type: "project_fact".to_string(),
            memory_scope: ScopeType::Artifact,
            memory_scope_value: "artifact-1".to_string(),
            candidate_key: "memory-key".to_string(),
        }],
        entities: vec![
            CandidateEntity {
                entity_key: "entity:openarchive:software".to_string(),
                display_name: "OpenArchive".to_string(),
                entity_type: "software".to_string(),
                description: None,
            },
            CandidateEntity {
                entity_key: "entity:sqlite:software".to_string(),
                display_name: "SQLite".to_string(),
                entity_type: "software".to_string(),
                description: None,
            },
        ],
        relationships: vec![CandidateRelationship {
            relationship_type: "uses".to_string(),
            subject_key: "entity:openarchive:software".to_string(),
            object_key: "entity:sqlite:software".to_string(),
            title: Some("OpenArchive uses SQLite".to_string()),
            body_text: "OpenArchive defaults to SQLite for local relational storage.".to_string(),
            confidence_label: "high".to_string(),
        }],
        status: "completed".to_string(),
        error_message: None,
    }
}

#[test]
fn build_derivation_attempt_persists_three_node_types_and_typed_links() {
    let attempt = build_derivation_attempt(
        &sample_claimed_job(),
        "artifact-1",
        &sample_extraction_result(),
        &[
            ReconciliationDecision {
                reconciliation_decision_id: "reconcile-1".to_string(),
                artifact_id: "artifact-1".to_string(),
                job_id: "job-1".to_string(),
                extraction_result_id: "extract-1".to_string(),
                pipeline_name: "artifact_reconciliation".to_string(),
                pipeline_version: "v2".to_string(),
                decision_kind: ReconciliationDecisionKind::AttachToExisting,
                target_kind: "memory".to_string(),
                target_key: "memory-key".to_string(),
                matched_object_id: Some("existing-1".to_string()),
                rationale: "same underlying memory".to_string(),
                status: "completed".to_string(),
                error_message: None,
            },
            ReconciliationDecision {
                reconciliation_decision_id: "reconcile-2".to_string(),
                artifact_id: "artifact-1".to_string(),
                job_id: "job-1".to_string(),
                extraction_result_id: "extract-1".to_string(),
                pipeline_name: "artifact_reconciliation".to_string(),
                pipeline_version: "v2".to_string(),
                decision_kind: ReconciliationDecisionKind::AttachToExisting,
                target_kind: "entity".to_string(),
                target_key: "entity:sqlite:software".to_string(),
                matched_object_id: Some("canonical-sqlite".to_string()),
                rationale: "exact entity match".to_string(),
                status: "completed".to_string(),
                error_message: None,
            },
        ],
        true,
    );

    // 1 Summary (with classification inside JSON) + 1 Memory + 1 new global Entity (OpenArchive);
    // SQLite reused its existing canonical ID instead of creating a duplicate row.
    assert_eq!(attempt.objects.len(), 3);
    assert_eq!(attempt.supports.len(), 4);
    assert!(attempt.embed_job.is_some());

    let memory_object = attempt
        .objects
        .iter()
        .find(|object| object.object.payload.derived_object_type() == DerivedObjectType::Memory)
        .expect("attached memory should still be persisted");
    assert!(attempt.archive_links.iter().any(|l| {
        l.source_object_id == memory_object.object.derived_object_id
            && l.target_object_id == "existing-1"
            && l.link_type == ArchiveLinkType::Supports
    }));

    // Extracted relationship "uses" converted to DependsOn edge between OpenArchive -> canonical-sqlite.
    let openarchive_entity = attempt
        .objects
        .iter()
        .find(|o| o.object.payload.derived_object_type() == DerivedObjectType::Entity)
        .expect("new entity should be global");
    assert_eq!(openarchive_entity.object.artifact_id, None);
    assert_eq!(openarchive_entity.object.scope_type, ScopeType::Global);
    assert!(attempt.archive_links.iter().any(|l| {
        l.source_object_id == openarchive_entity.object.derived_object_id
            && l.target_object_id == "canonical-sqlite"
            && l.link_type == ArchiveLinkType::DependsOn
            && l.predicate.as_deref() == Some("uses")
    }));
}

#[test]
fn artifact_reconciliation_links_memories_that_name_the_canonical_entity() {
    let mut result = sample_extraction_result();
    result.memories[0].body_text = "The OPENARCHIVE migration ran on SQLite.".into();

    let mut unrelated = result.memories[0].clone();
    unrelated.candidate_key = "unrelated".into();
    unrelated.body_text = "SQLiteTools released another component.".into();
    result.memories.push(unrelated);
    let attempt =
        build_derivation_attempt(&sample_claimed_job(), "artifact-1", &result, &[], false);
    let memory_ids = attempt
        .objects
        .iter()
        .filter(|object| object.object.payload.derived_object_type() == DerivedObjectType::Memory)
        .map(|object| object.object.derived_object_id.as_str())
        .collect::<Vec<_>>();
    let links = attempt
        .archive_links
        .iter()
        .filter(|link| {
            link.link_type == ArchiveLinkType::About
                && link.predicate.as_deref() == Some("entity_mention")
        })
        .collect::<Vec<_>>();
    assert_eq!(links.len(), 2);
    assert!(links
        .iter()
        .all(|link| link.source_object_id == memory_ids[0]));
}
