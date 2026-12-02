use std::{collections::HashSet, sync::Arc};

use crate::{
    embedding::EmbeddingProvider,
    error::Result,
    storage::{
        DerivedObjectSearchResult, DerivedObjectSearchStore, DerivedObjectType, GraphRelatedEntry,
        ObjectSearchFilters, SupportingArtifactSummary,
    },
};

use super::search::ObjectSearchService;

pub struct SubjectContextService {
    store: Arc<dyn DerivedObjectSearchStore + Send + Sync>,
    object_search: ObjectSearchService,
}

#[derive(Debug, Clone, Default)]
pub struct EntityContextRequest {
    pub derived_object_id: Option<String>,
    pub entity_key: Option<String>,
    pub query: Option<String>,
    pub include_history: bool,
    pub limit: usize,
}
#[derive(Debug, Clone, serde::Serialize)]
pub struct EntityContextResponse {
    pub found: bool,
    pub entity: Option<DerivedObjectSearchResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub living_dossier: Option<GraphRelatedEntry>,
    pub supporting_artifacts: Vec<SupportingArtifactSummary>,
    pub memories: Vec<GraphRelatedEntry>,
    pub summaries: Vec<GraphRelatedEntry>,
    pub related_entities: Vec<GraphRelatedEntry>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub alternate_entities: Vec<DerivedObjectSearchResult>,
}
impl EntityContextResponse {
    pub fn not_found() -> Self {
        Self {
            found: false,
            entity: None,
            living_dossier: None,
            supporting_artifacts: vec![],
            memories: vec![],
            summaries: vec![],
            related_entities: vec![],
            alternate_entities: vec![],
        }
    }
}
#[derive(Debug, Clone, Default)]
pub struct TopicContextRequest {
    pub topic: String,
    pub limit: usize,
}
#[derive(Debug, Clone, serde::Serialize)]
pub struct TopicContextResponse {
    pub topic: String,
    pub entities: Vec<DerivedObjectSearchResult>,
    pub memories: Vec<DerivedObjectSearchResult>,
    pub summaries: Vec<DerivedObjectSearchResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub living_dossiers: Vec<GraphRelatedEntry>,
    pub links: Vec<GraphRelatedEntry>,
    pub supporting_artifacts: Vec<SupportingArtifactSummary>,
}

impl SubjectContextService {
    pub fn new(
        store: Arc<dyn DerivedObjectSearchStore + Send + Sync>,
        provider: Option<Arc<dyn EmbeddingProvider>>,
    ) -> Self {
        Self {
            object_search: ObjectSearchService::new(store.clone(), provider),
            store,
        }
    }
    pub fn get_entity_context(
        &self,
        request: EntityContextRequest,
    ) -> Result<EntityContextResponse> {
        let limit = request.limit.clamp(1, 50);
        let mut alternates = Vec::new();
        let entity = if let Some(id) = request
            .derived_object_id
            .as_deref()
            .map(str::trim)
            .filter(|x| !x.is_empty())
        {
            match self.store.load_object_by_id(id)? {
                Some(o) if o.derived_object_type == DerivedObjectType::Entity => Some(o),
                _ => None,
            }
        } else if let Some(key) = request
            .entity_key
            .as_deref()
            .map(str::trim)
            .filter(|x| !x.is_empty())
        {
            self.object_search
                .search(
                    ObjectSearchFilters {
                        object_type: Some(DerivedObjectType::Entity),
                        candidate_key: Some(key.into()),
                        ..Default::default()
                    },
                    5,
                )?
                .into_iter()
                .next()
        } else if let Some(q) = request
            .query
            .as_deref()
            .map(str::trim)
            .filter(|x| !x.is_empty())
        {
            let mut found = self.object_search.search(
                ObjectSearchFilters {
                    query: Some(q.into()),
                    object_type: Some(DerivedObjectType::Entity),
                    ..Default::default()
                },
                5,
            )?;
            if found.is_empty() {
                None
            } else {
                alternates = found.drain(1..).collect();
                Some(found.remove(0))
            }
        } else {
            None
        };
        let Some(entity) = entity else {
            return Ok(EntityContextResponse::not_found());
        };
        // Search projections stay inexpensive; refresh only the selected global entity.
        let entity = if entity.artifact_id.is_none()
            && request
                .derived_object_id
                .as_deref()
                .is_none_or(|id| id.trim().is_empty())
        {
            self.store
                .load_object_by_id(&entity.derived_object_id)?
                .unwrap_or(entity)
        } else {
            entity
        };
        let neighbors = self.store.get_related_objects(
            &entity.derived_object_id,
            request.include_history,
            limit.saturating_mul(4).clamp(limit, 160),
        )?;
        let mut living_dossier = None;
        let mut memories = Vec::new();
        let mut summaries = Vec::new();
        let mut related_entities = Vec::new();
        for n in neighbors {
            match n.derived_object_type {
                DerivedObjectType::Memory => memories.push(n),
                DerivedObjectType::Summary if n.canonical_living_dossier => {
                    living_dossier.get_or_insert(n);
                }
                DerivedObjectType::Summary => summaries.push(n),
                DerivedObjectType::Entity => related_entities.push(n),
            }
        }
        if let Some(dossier) = &living_dossier {
            summaries.retain(|summary| summary.derived_object_id != dossier.derived_object_id);
        }
        memories = diversify_artifacts(memories, limit);
        summaries = diversify_artifacts(summaries, limit);
        related_entities.truncate(limit);
        alternates.retain(|alternate| {
            alternate.derived_object_id != entity.derived_object_id
                && !related_entities
                    .iter()
                    .any(|related| related.derived_object_id == alternate.derived_object_id)
        });
        let mut ids = vec![entity.derived_object_id.clone()];
        ids.extend(
            memories
                .iter()
                .chain(&summaries)
                .chain(&living_dossier)
                .filter(|n| n.object_status == crate::storage::ObjectStatus::Active)
                .map(|n| n.derived_object_id.clone()),
        );
        dedup(&mut ids);
        let supporting_artifacts = self.store.load_supporting_artifacts(&ids, limit)?;
        Ok(EntityContextResponse {
            found: true,
            entity: Some(entity),
            living_dossier,
            supporting_artifacts,
            memories,
            summaries,
            related_entities,
            alternate_entities: alternates,
        })
    }
    pub fn get_topic_context(&self, request: TopicContextRequest) -> Result<TopicContextResponse> {
        let topic = request.topic.trim().to_string();
        let limit = request.limit.clamp(1, 50);
        if topic.is_empty() {
            return Ok(TopicContextResponse {
                topic,
                entities: vec![],
                memories: vec![],
                summaries: vec![],
                living_dossiers: vec![],
                links: vec![],
                supporting_artifacts: vec![],
            });
        }
        let search = |kind| {
            self.object_search.search(
                ObjectSearchFilters {
                    query: Some(topic.clone()),
                    object_type: Some(kind),
                    ..Default::default()
                },
                limit,
            )
        };
        let entities = search(DerivedObjectType::Entity)?
            .into_iter()
            .take(10)
            .collect::<Vec<_>>();
        let memories = search(DerivedObjectType::Memory)?;
        let mut summaries = search(DerivedObjectType::Summary)?
            .into_iter()
            .take(10)
            .collect::<Vec<_>>();
        let mut links = Vec::new();
        let mut seen = HashSet::new();
        let mut living_dossiers = Vec::new();
        let mut dossier_ids = HashSet::new();
        let dossier_limit = 5.min(limit);
        for (index, entity) in entities.iter().take(5).enumerate() {
            for edge in self
                .store
                .get_related_objects(&entity.derived_object_id, false, 15)?
            {
                if edge.derived_object_type == DerivedObjectType::Summary
                    && edge.canonical_living_dossier
                {
                    if living_dossiers.len() < dossier_limit
                        && dossier_ids.insert(edge.derived_object_id.clone())
                    {
                        living_dossiers.push(edge);
                    }
                } else if index < 3 && links.len() < limit {
                    let key = edge.archive_link_id.clone().unwrap_or_else(|| {
                        format!("{}:{}", edge.relation_kind, edge.derived_object_id)
                    });
                    if seen.insert(key) {
                        links.push(edge);
                    }
                }
            }
        }
        summaries.retain(|summary| !dossier_ids.contains(&summary.derived_object_id));
        let mut ids = entities
            .iter()
            .chain(&memories)
            .chain(&summaries)
            .map(|o| o.derived_object_id.clone())
            .collect::<Vec<_>>();
        ids.extend(
            links
                .iter()
                .chain(&living_dossiers)
                .filter(|l| {
                    l.object_status == crate::storage::ObjectStatus::Active
                        && matches!(
                            l.derived_object_type,
                            DerivedObjectType::Memory | DerivedObjectType::Summary
                        )
                })
                .map(|l| l.derived_object_id.clone()),
        );
        dedup(&mut ids);
        let supporting_artifacts = self.store.load_supporting_artifacts(&ids, limit)?;
        Ok(TopicContextResponse {
            topic,
            entities,
            memories,
            summaries,
            living_dossiers,
            links,
            supporting_artifacts,
        })
    }
}
fn dedup(ids: &mut Vec<String>) {
    let mut seen = HashSet::new();
    ids.retain(|id| seen.insert(id.clone()));
}

/// Keep artifact first-appearance order while taking one item per artifact each pass.
fn diversify_artifacts(entries: Vec<GraphRelatedEntry>, limit: usize) -> Vec<GraphRelatedEntry> {
    let mut buckets: Vec<(
        Option<String>,
        std::collections::VecDeque<GraphRelatedEntry>,
    )> = Vec::new();
    for entry in entries {
        if let Some((_, bucket)) = buckets.iter_mut().find(|(id, _)| *id == entry.artifact_id) {
            bucket.push_back(entry);
        } else {
            buckets.push((
                entry.artifact_id.clone(),
                std::collections::VecDeque::from([entry]),
            ));
        }
    }
    let mut selected = Vec::new();
    while selected.len() < limit {
        let before = selected.len();
        for (_, bucket) in &mut buckets {
            if let Some(entry) = bucket.pop_front() {
                selected.push(entry);
            }
            if selected.len() == limit {
                break;
            }
        }
        if selected.len() == before {
            break;
        }
    }
    selected
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::StorageResult;
    use crate::storage::{
        ArchiveLinkType, LinkDirection, ObjectStatus, OriginKind, ScopeType, SourceType,
    };

    struct MockSubjectStore {
        objects: Vec<DerivedObjectSearchResult>,
        related: Vec<GraphRelatedEntry>,
        related_by_entity: std::collections::HashMap<String, Vec<GraphRelatedEntry>>,
        artifacts: Vec<SupportingArtifactSummary>,
    }

    impl DerivedObjectSearchStore for MockSubjectStore {
        fn search_objects(
            &self,
            filters: &ObjectSearchFilters,
            limit: usize,
        ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
            Ok(self
                .objects
                .iter()
                .filter(|obj| {
                    filters
                        .object_type
                        .is_none_or(|kind| obj.derived_object_type == kind)
                        && filters
                            .candidate_key
                            .as_deref()
                            .is_none_or(|key| obj.candidate_key.as_deref() == Some(key))
                        && filters.query.as_deref().is_none_or(|query| {
                            let q = query.to_ascii_lowercase();
                            obj.title
                                .as_deref()
                                .unwrap_or_default()
                                .to_ascii_lowercase()
                                .contains(&q)
                                || obj
                                    .body_text
                                    .as_deref()
                                    .unwrap_or_default()
                                    .to_ascii_lowercase()
                                    .contains(&q)
                        })
                })
                .take(limit)
                .cloned()
                .collect())
        }

        fn search_objects_by_embedding(
            &self,
            _filters: &ObjectSearchFilters,
            _query_embedding: &[f32],
            _limit: usize,
        ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
            Ok(Vec::new())
        }

        fn get_related_objects(
            &self,
            derived_object_id: &str,
            include_inactive: bool,
            limit: usize,
        ) -> StorageResult<Vec<GraphRelatedEntry>> {
            Ok(self
                .related_by_entity
                .get(derived_object_id)
                .unwrap_or(&self.related)
                .iter()
                .filter(|entry| {
                    include_inactive
                        || (entry.invalidated_at.is_none()
                            && entry.object_status == ObjectStatus::Active)
                })
                .take(limit)
                .cloned()
                .collect())
        }

        fn load_object_by_id(
            &self,
            derived_object_id: &str,
        ) -> StorageResult<Option<DerivedObjectSearchResult>> {
            Ok(self
                .objects
                .iter()
                .find(|obj| obj.derived_object_id == derived_object_id)
                .cloned())
        }

        fn load_supporting_artifacts(
            &self,
            derived_object_ids: &[String],
            limit: usize,
        ) -> StorageResult<Vec<SupportingArtifactSummary>> {
            let wanted: HashSet<&str> = derived_object_ids.iter().map(String::as_str).collect();
            Ok(self
                .artifacts
                .iter()
                .filter(|art| {
                    art.supporting_object_ids
                        .iter()
                        .any(|id| wanted.contains(id.as_str()))
                })
                .take(limit)
                .cloned()
                .collect())
        }
    }

    fn sample_object(
        id: &str,
        kind: DerivedObjectType,
        title: &str,
        key: Option<&str>,
    ) -> DerivedObjectSearchResult {
        DerivedObjectSearchResult {
            derived_object_id: id.to_string(),
            artifact_id: if kind == DerivedObjectType::Entity {
                None
            } else {
                Some("art-1".to_string())
            },
            derived_object_type: kind,
            origin_kind: OriginKind::Inferred,
            object_subtype: None,
            scope_type: if kind == DerivedObjectType::Entity {
                ScopeType::Global
            } else {
                ScopeType::Artifact
            },
            title: Some(title.to_string()),
            body_text: Some(format!("Details about {title}")),
            candidate_key: key.map(str::to_string),
            confidence_score: Some(0.9),
            created_at: None,
            valid_from: None,
            valid_to: None,
            source_timestamp: None,
            support_count: 2,
            score: Some(1.0),
            similarity_score: None,
        }
    }

    fn sample_related(
        link_id: &str,
        neighbor_id: &str,
        kind: DerivedObjectType,
        status: ObjectStatus,
        link_type: ArchiveLinkType,
    ) -> GraphRelatedEntry {
        GraphRelatedEntry {
            source_timestamp: None,
            canonical_living_dossier: false,
            archive_link_id: Some(link_id.to_string()),
            direction: Some(LinkDirection::Incoming),
            derived_object_id: neighbor_id.to_string(),
            artifact_id: Some("art-2".to_string()),
            derived_object_type: kind,
            object_status: status,
            title: Some(format!("Title {neighbor_id}")),
            body_text: Some(format!("Body {neighbor_id}")),
            relation_kind: "archive_link".to_string(),
            link_type: Some(link_type),
            predicate: Some("about".to_string()),
            confidence_score: Some(0.9),
            rationale: None,
            valid_from: None,
            valid_to: None,
            invalidated_at: None,
        }
    }

    fn sample_store() -> Arc<MockSubjectStore> {
        Arc::new(MockSubjectStore {
            objects: vec![
                sample_object(
                    "ent-1",
                    DerivedObjectType::Entity,
                    "OpenArchive",
                    Some("entity:project:openarchive"),
                ),
                sample_object(
                    "ent-2",
                    DerivedObjectType::Entity,
                    "OpenArchive CLI",
                    Some("entity:system:openarchive_cli"),
                ),
                sample_object(
                    "mem-1",
                    DerivedObjectType::Memory,
                    "OpenArchive uses Rust",
                    None,
                ),
                sample_object(
                    "sum-1",
                    DerivedObjectType::Summary,
                    "OpenArchive overview",
                    None,
                ),
            ],
            related: vec![
                sample_related(
                    "link-1",
                    "mem-1",
                    DerivedObjectType::Memory,
                    ObjectStatus::Active,
                    ArchiveLinkType::About,
                ),
                sample_related(
                    "link-2",
                    "mem-old",
                    DerivedObjectType::Memory,
                    ObjectStatus::Superseded,
                    ArchiveLinkType::About,
                ),
                sample_related(
                    "link-3",
                    "sum-1",
                    DerivedObjectType::Summary,
                    ObjectStatus::Active,
                    ArchiveLinkType::About,
                ),
                sample_related(
                    "link-4",
                    "ent-2",
                    DerivedObjectType::Entity,
                    ObjectStatus::Active,
                    ArchiveLinkType::DependsOn,
                ),
            ],
            related_by_entity: Default::default(),
            artifacts: vec![
                SupportingArtifactSummary {
                    artifact_id: "art-1".to_string(),
                    title: Some("First note".to_string()),
                    source_type: SourceType::MarkdownFile,
                    note_path: Some("notes/oa.md".to_string()),
                    started_at: None,
                    ended_at: None,
                    captured_at: Some("2026-01-01T00:00:00Z".to_string()),
                    supporting_object_ids: vec!["ent-1".to_string(), "mem-1".to_string()],
                },
                SupportingArtifactSummary {
                    artifact_id: "art-2".to_string(),
                    title: Some("Second chat".to_string()),
                    source_type: SourceType::ChatGptExport,
                    note_path: None,
                    started_at: None,
                    ended_at: None,
                    captured_at: Some("2026-02-01T00:00:00Z".to_string()),
                    supporting_object_ids: vec!["ent-1".to_string()],
                },
            ],
        })
    }

    #[test]
    fn entity_context_diversifies_artifacts_without_bucket_starvation() {
        let mut fixture = Arc::try_unwrap(sample_store()).ok().unwrap();
        fixture.related.clear();
        for kind in [
            DerivedObjectType::Entity,
            DerivedObjectType::Memory,
            DerivedObjectType::Summary,
        ] {
            for artifact in 0..14 {
                for item in 0..1 {
                    let id = format!("{kind:?}-{artifact}-{item}");
                    let mut entry = sample_related(
                        &id,
                        &id,
                        kind,
                        ObjectStatus::Active,
                        ArchiveLinkType::About,
                    );
                    entry.artifact_id = Some(format!("artifact-{artifact}"));
                    fixture.related.push(entry);
                }
            }
        }
        // Interleave object kinds so the bounded candidate pool contains all buckets.
        fixture
            .related
            .sort_by_key(|entry| entry.artifact_id.clone());
        let alternate = fixture
            .objects
            .iter()
            .find(|object| object.derived_object_id == "ent-2")
            .unwrap()
            .clone();
        fixture.related[0].derived_object_id = alternate.derived_object_id;
        fixture.related[0].derived_object_type = DerivedObjectType::Entity;
        let response = SubjectContextService::new(Arc::new(fixture), None)
            .get_entity_context(EntityContextRequest {
                query: Some("OpenArchive".into()),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(response.related_entities.len(), 10);
        for entries in [&response.memories, &response.summaries] {
            assert_eq!(entries.len(), 10);
            assert_eq!(
                entries
                    .iter()
                    .map(|entry| &entry.artifact_id)
                    .collect::<std::collections::HashSet<_>>()
                    .len(),
                10
            );
        }
        assert!(response.alternate_entities.is_empty());
    }

    #[test]
    fn artifact_round_robin_represents_ten_of_fourteen_artifacts() {
        let mut entries = Vec::new();
        for artifact in 0..14 {
            for item in 0..8 {
                let id = format!("memory-{artifact}-{item}");
                let mut entry = sample_related(
                    &id,
                    &id,
                    DerivedObjectType::Memory,
                    ObjectStatus::Active,
                    ArchiveLinkType::About,
                );
                entry.artifact_id = Some(format!("artifact-{artifact}"));
                entries.push(entry);
            }
        }
        let selected = diversify_artifacts(entries, 10);
        assert_eq!(selected.len(), 10);
        assert_eq!(
            selected
                .iter()
                .map(|entry| &entry.artifact_id)
                .collect::<std::collections::HashSet<_>>()
                .len(),
            10
        );
        assert!(selected
            .iter()
            .all(|entry| entry.derived_object_id.ends_with("-0")));
    }

    #[test]
    fn entity_context_resolves_by_id_key_query_and_honors_history() {
        let svc = SubjectContextService::new(sample_store(), None);

        // Non-entity ID is rejected as not found.
        let non_entity = svc
            .get_entity_context(EntityContextRequest {
                derived_object_id: Some("mem-1".to_string()),
                ..Default::default()
            })
            .expect("call should succeed");
        assert!(!non_entity.found);

        // Resolve by entity_key without history excludes superseded neighbors.
        let by_key = svc
            .get_entity_context(EntityContextRequest {
                entity_key: Some("entity:project:openarchive".to_string()),
                include_history: false,
                limit: 20,
                ..Default::default()
            })
            .expect("resolve by key");
        assert!(by_key.found);
        assert_eq!(by_key.entity.as_ref().unwrap().derived_object_id, "ent-1");
        assert_eq!(by_key.memories.len(), 1);
        assert_eq!(by_key.summaries.len(), 1);
        assert_eq!(by_key.related_entities.len(), 1);
        assert_eq!(by_key.supporting_artifacts.len(), 2);

        // Resolve by query includes alternate entities and honors include_history=true.
        let by_query = svc
            .get_entity_context(EntityContextRequest {
                query: Some("OpenArchive".to_string()),
                include_history: true,
                limit: 20,
                ..Default::default()
            })
            .expect("resolve by query");
        assert!(by_query.found);
        assert!(by_query.alternate_entities.is_empty());
        assert_eq!(by_query.memories.len(), 2);
    }

    #[test]
    fn topic_context_aggregates_objects_deduped_links_and_artifacts() {
        let svc = SubjectContextService::new(sample_store(), None);

        let blank = svc
            .get_topic_context(TopicContextRequest {
                topic: "   ".to_string(),
                limit: 10,
            })
            .expect("blank topic");
        assert!(blank.entities.is_empty());
        assert!(blank.memories.is_empty());

        let ctx = svc
            .get_topic_context(TopicContextRequest {
                topic: "OpenArchive".to_string(),
                limit: 20,
            })
            .expect("topic context");
        assert_eq!(ctx.topic, "OpenArchive");
        assert_eq!(ctx.entities.len(), 2);
        assert_eq!(ctx.memories.len(), 1);
        assert_eq!(ctx.summaries.len(), 1);
        // Active links are deduplicated across the two matched entities.
        assert_eq!(ctx.links.len(), 3);
        assert_eq!(ctx.supporting_artifacts.len(), 2);
    }

    #[test]
    fn topic_dossiers_have_an_independent_cap_and_include_provenance() {
        let mut store = sample_store();
        let fixture = Arc::get_mut(&mut store).unwrap();
        fixture.objects.extend((3..=6).map(|index| {
            sample_object(
                &format!("ent-{index}"),
                DerivedObjectType::Entity,
                "OpenArchive",
                None,
            )
        }));
        let dossier = |id: &str| GraphRelatedEntry {
            canonical_living_dossier: true,
            ..sample_related(
                id,
                id,
                DerivedObjectType::Summary,
                ObjectStatus::Active,
                ArchiveLinkType::About,
            )
        };
        fixture.related_by_entity.insert(
            "ent-4".into(),
            vec![
                dossier("sum-1"),
                dossier("unique-dossier"),
                sample_related(
                    "fourth-link",
                    "fourth-memory",
                    DerivedObjectType::Memory,
                    ObjectStatus::Active,
                    ArchiveLinkType::About,
                ),
            ],
        );
        fixture.related_by_entity.insert(
            "ent-5".into(),
            vec![
                dossier("unique-dossier"),
                dossier("fifth-dossier"),
                dossier("fourth-dossier"),
                dossier("fifth-unique"),
                dossier("over-cap"),
            ],
        );
        fixture
            .related_by_entity
            .insert("ent-6".into(), vec![dossier("sixth-dossier")]);
        fixture
            .related
            .retain(|edge| edge.derived_object_id != "sum-1");
        fixture.artifacts.push(SupportingArtifactSummary {
            artifact_id: "art-dossier".into(),
            supporting_object_ids: vec!["unique-dossier".into()],
            ..fixture.artifacts[0].clone()
        });

        let service = SubjectContextService::new(store, None);
        let response = service
            .get_topic_context(TopicContextRequest {
                topic: "OpenArchive".into(),
                limit: 20,
            })
            .unwrap();
        let ids: Vec<_> = response
            .living_dossiers
            .iter()
            .map(|edge| edge.derived_object_id.as_str())
            .collect();
        assert_eq!(
            ids,
            [
                "sum-1",
                "unique-dossier",
                "fifth-dossier",
                "fourth-dossier",
                "fifth-unique"
            ]
        );
        assert!(response.summaries.is_empty());
        assert_eq!(response.links.len(), 2);
        assert!(response
            .supporting_artifacts
            .iter()
            .any(|artifact| artifact.artifact_id == "art-dossier"));

        let response = service
            .get_topic_context(TopicContextRequest {
                topic: "OpenArchive".into(),
                limit: 4,
            })
            .unwrap();
        assert!(response.living_dossiers.len() <= 4);
    }
}
