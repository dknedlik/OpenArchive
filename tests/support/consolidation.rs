use std::sync::Arc;

use open_archive::app::search::{ArchiveSearchRequest, ArchiveSearchService, SearchMatchKind};
use open_archive::app::subject_context::{EntityContextRequest, SubjectContextService};
use open_archive::domain::SourceTimestamp;
use open_archive::processor::{
    ConsolidationProcessor, ConsolidationProcessorInput, StubConsolidationProcessor,
};
use open_archive::storage::consolidation_store::{
    ConsolidationWrite, EntityConsolidatePayload, PersistDossierOutcome,
};
use open_archive::storage::{
    ArchiveLinkType, ArchiveSearchReadStore, ConsolidationStore, DerivationRunStatus,
    DerivationRunType, DerivedMetadataWriteStore, DerivedObjectPayload, DerivedObjectSearchStore,
    DerivedObjectType, EntityObjectJson, InputScopeType, MemoryObjectJson, NewArchiveLink,
    NewDerivationRun, NewDerivedObject, NewObjectSupport, ObjectSearchFilters, ObjectStatus,
    OriginKind, ScopeType, WriteDerivationAttempt, WriteDerivedObject,
};

pub const ENTITY_ID: &str = "dossier-contract-entity";

pub fn seed_memory(
    metadata: &dyn DerivedMetadataWriteStore,
    artifact_id: &str,
    ordinal: usize,
    origin: OriginKind,
) {
    let run_id = format!("dossier-contract-run-{ordinal}");
    let memory_id = format!("dossier-contract-memory-{ordinal}");
    let now = SourceTimestamp::from(chrono::Utc::now());
    let mut objects = vec![WriteDerivedObject {
        object: NewDerivedObject {
            derived_object_id: memory_id.clone(),
            artifact_id: Some(artifact_id.into()),
            derivation_run_id: run_id.clone(),
            origin_kind: origin,
            object_status: ObjectStatus::Active,
            confidence_score: None,
            confidence_label: None,
            scope_type: ScopeType::Artifact,
            scope_id: artifact_id.into(),
            valid_from: None,
            valid_to: None,
            payload: DerivedObjectPayload::Memory {
                title: Some(format!("Telescope observation {ordinal}")),
                body_text: format!("Observation {ordinal} describes the telescope lens."),
                object_json: MemoryObjectJson {
                    candidate_key: memory_id.clone(),
                    memory_type: "fact".into(),
                    memory_scope: ScopeType::Artifact,
                    memory_scope_value: artifact_id.into(),
                },
            },
        },
    }];
    if ordinal == 0 {
        objects.push(WriteDerivedObject {
            object: NewDerivedObject {
                derived_object_id: ENTITY_ID.into(),
                artifact_id: None,
                derivation_run_id: run_id.clone(),
                origin_kind: OriginKind::Inferred,
                object_status: ObjectStatus::Active,
                confidence_score: None,
                confidence_label: None,
                scope_type: ScopeType::Global,
                scope_id: ENTITY_ID.into(),
                valid_from: None,
                valid_to: None,
                payload: DerivedObjectPayload::Entity {
                    title: Some("Quartz Telescope".into()),
                    body_text: "A telescope used for observing the night sky.".into(),
                    object_json: EntityObjectJson {
                        entity_type: "object".into(),
                        candidate_key: "entity:object:quartz_telescope".into(),
                    },
                },
            },
        });
    }
    let edge = |target: &str, link_type: ArchiveLinkType| NewArchiveLink {
        archive_link_id: format!("{memory_id}-{link_type:?}"),
        source_object_id: memory_id.clone(),
        target_object_id: target.into(),
        link_type,
        predicate: None,
        confidence_score: None,
        rationale: None,
        contributed_by: None,
        valid_from: None,
        valid_to: None,
    };
    let mut entity_link = edge(ENTITY_ID, ArchiveLinkType::About);
    if ordinal == 1 {
        std::mem::swap(
            &mut entity_link.source_object_id,
            &mut entity_link.target_object_id,
        );
        entity_link.link_type = ArchiveLinkType::RelatedTo;
    }
    let mut archive_links = vec![entity_link];
    if ordinal == 2 {
        archive_links.push(edge(
            "dossier-contract-memory-0",
            ArchiveLinkType::Contradicts,
        ));
    }
    metadata
        .write_derivation_attempt(WriteDerivationAttempt {
            run: NewDerivationRun {
                derivation_run_id: run_id.clone(),
                artifact_id: (origin == OriginKind::Inferred).then(|| artifact_id.into()),
                job_id: None,
                run_type: if origin == OriginKind::Inferred {
                    DerivationRunType::ArtifactReconciliation
                } else {
                    DerivationRunType::AgentContributed
                },
                pipeline_name: "dossier_contract".into(),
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
            supports: vec![NewObjectSupport {
                support_id: format!("dossier-contract-support-{ordinal}"),
                derived_object_id: memory_id,
                artifact_id: artifact_id.into(),
                derivation_run_id: run_id,
                segment_id: None,
                origin_kind: origin,
            }],
            objects,
            superseded_object_ids: vec![],
            archive_links,
            embed_job: None,
        })
        .unwrap();
}

pub fn exercise<R>(
    metadata: &dyn DerivedMetadataWriteStore,
    store: &dyn ConsolidationStore,
    read: Arc<R>,
    artifacts: &[String; 2],
) -> (String, String)
where
    R: DerivedObjectSearchStore + ArchiveSearchReadStore + Send + Sync + 'static,
{
    let payload = EntityConsolidatePayload {
        entity_id: ENTITY_ID.into(),
        trigger: "contract".into(),
        min_memories: None,
    };
    seed_memory(metadata, &artifacts[0], 0, OriginKind::AgentContributed);
    seed_memory(metadata, &artifacts[1], 1, OriginKind::Inferred);
    let page = store.discover_consolidation(None, 3, 25, 10).unwrap();
    assert_eq!(page.scanned, 1);
    assert!(page.eligible_entity_ids.is_empty());
    assert!(!store.enqueue_consolidation(&payload, 3, 25).unwrap());
    seed_memory(metadata, &artifacts[0], 2, OriginKind::Inferred);

    let page = store.discover_consolidation(None, 3, 25, 10).unwrap();
    assert_eq!(page.eligible_entity_ids, [ENTITY_ID]);
    let bounded = store
        .load_consolidation_material(ENTITY_ID, 1)
        .unwrap()
        .unwrap();
    assert_eq!(bounded.memory_count, 3);
    assert_eq!(bounded.memories.len(), 1);

    let consolidate = |expected| {
        let material = store
            .load_consolidation_material(ENTITY_ID, 25)
            .unwrap()
            .unwrap();
        assert_eq!(material.needs_consolidation(3), expected);
        assert_eq!(material.memory_count, 3);
        let mut output = StubConsolidationProcessor
            .consolidate(&ConsolidationProcessorInput::from(&material))
            .unwrap();
        output
            .classifications
            .push(open_archive::storage::ClassificationTag {
                classification_type: "topic".into(),
                classification_value: "astrolensmarker".into(),
            });
        assert_eq!(
            store
                .persist_dossier(&ConsolidationWrite {
                    material: &material,
                    output: Some(&output),
                    min_memories: 3,
                    job_id: None,
                    max_memories: 25,
                    enqueue_embed: true,
                })
                .unwrap(),
            if expected {
                PersistDossierOutcome::Written
            } else {
                PersistDossierOutcome::Unchanged
            }
        );
        material
    };
    let initial = consolidate(true);
    assert_eq!(initial.relations.len(), 1);
    assert_eq!(initial.relations[0].link_type, "contradicts");
    assert!(!store.enqueue_consolidation(&payload, 3, 25).unwrap());
    consolidate(false);

    let context = SubjectContextService::new(read.clone(), None);
    let get_context = |include_history, limit| {
        context
            .get_entity_context(EntityContextRequest {
                derived_object_id: Some(ENTITY_ID.into()),
                include_history,
                limit,
                ..Default::default()
            })
            .unwrap()
    };
    let response = get_context(false, 1);
    assert!(response.summaries.is_empty());
    let prior_id = response.living_dossier.unwrap().derived_object_id;
    let supports = read
        .load_supporting_artifacts(std::slice::from_ref(&prior_id), 10)
        .unwrap();
    assert_eq!(supports.len(), 2);

    // A new inferred generation on a memory's artifact keeps the independent agent
    // contribution and the previous dossier's evidence, while forcing a new revision.
    seed_memory(metadata, &artifacts[0], 3, OriginKind::Inferred);
    assert_eq!(
        read.load_supporting_artifacts(std::slice::from_ref(&prior_id), 10)
            .unwrap()
            .len(),
        2
    );
    let stale_output = StubConsolidationProcessor
        .consolidate(&ConsolidationProcessorInput::from(&initial))
        .unwrap();
    assert_eq!(
        store
            .persist_dossier(&ConsolidationWrite {
                material: &initial,
                output: Some(&stale_output),
                min_memories: 3,
                job_id: None,
                max_memories: 25,
                enqueue_embed: true,
            })
            .unwrap(),
        PersistDossierOutcome::Stale
    );
    assert!(store.enqueue_consolidation(&payload, 3, 25).unwrap());
    assert!(!store.enqueue_consolidation(&payload, 3, 25).unwrap());
    assert!(store
        .discover_consolidation(None, 3, 25, 10)
        .unwrap()
        .eligible_entity_ids
        .is_empty());
    let material = consolidate(true);
    assert!(material
        .memories
        .iter()
        .any(|memory| memory.object.id == "dossier-contract-memory-0"));
    assert!(!material
        .memories
        .iter()
        .any(|memory| memory.object.id == "dossier-contract-memory-2"));
    assert_eq!(material.current_dossier.unwrap().id, prior_id);
    let current = get_context(true, 20);
    assert!(current.summaries.iter().any(|summary| {
        summary.derived_object_id == prior_id
            && summary.object_status == ObjectStatus::Superseded
            && summary.invalidated_at.is_some()
    }));
    assert!(get_context(false, 20).summaries.is_empty());
    let dossier_id = current.living_dossier.unwrap().derived_object_id;

    let by_id = read.load_object_by_id(&dossier_id).unwrap().unwrap();
    assert_eq!(by_id.scope_type, ScopeType::Global);
    assert_eq!(by_id.derived_object_type, DerivedObjectType::Summary);
    assert_eq!(by_id.origin_kind, OriginKind::Inferred);
    assert!(by_id.artifact_id.is_none());
    assert_eq!(
        by_id.candidate_key.as_deref(),
        Some(format!("dossier:{ENTITY_ID}").as_str())
    );
    for query in ["telescope", "astrolensmarker"] {
        let matches = read
            .search_objects(
                &ObjectSearchFilters {
                    query: Some(query.into()),
                    object_type: Some(DerivedObjectType::Summary),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].derived_object_id, dossier_id);
    }
    let archive = ArchiveSearchService::new(read);
    for query in ["telescope", "astrolensmarker"] {
        let results = archive
            .search(ArchiveSearchRequest {
                query_text: query.into(),
                limit: 20,
                filters: Default::default(),
            })
            .unwrap();
        assert!(
            results.hits.iter().any(|hit| hit.artifact_id.is_none()
                && matches!(
                    hit.match_kind,
                    SearchMatchKind::DerivedObject {
                        derived_type: DerivedObjectType::Summary,
                        ..
                    }
                )),
            "missing dossier for query {query}"
        );
    }

    (prior_id, dossier_id)
}
