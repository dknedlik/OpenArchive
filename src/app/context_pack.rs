use std::collections::HashSet;
use std::sync::Arc;

use crate::error::{OpenArchiveError, Result};
use crate::storage::{
    ArtifactDetailReadStore, ArtifactLinkRecord, ClassificationTag, CrossArtifactReadStore,
    DerivedObjectType, EnrichmentStatus, ImportedNoteLinkRecord, ImportedNoteMetadata, ScopeType,
    SourceType,
};

// ---------------------------------------------------------------------------
// Request
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ContextPackRequest {
    pub artifact_id: String,
}

// ---------------------------------------------------------------------------
// Response
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextPackReadiness {
    /// Enrichment has not produced any usable output yet.
    NotReady,
    /// Some derived objects exist but the minimum useful set (at least one
    /// summary) is missing or enrichment itself is incomplete.
    Partial,
    /// Enrichment completed and the minimum useful object set is present.
    Ready,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct ContextDerivedEntry {
    pub derived_object_id: String,
    pub derived_object_type: DerivedObjectType,
    pub title: Option<String>,
    pub body_text: Option<String>,
    pub scope_type: ScopeType,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub suppressed_variant_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct PackProvenance {
    pub total_segments: usize,
    /// True when the artifact's enrichment has not yet started or is still
    /// running.  This is a pack-level signal — not derived from row counts.
    pub enrichment_incomplete: bool,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct RelatedObjectEntry {
    pub derived_object_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    pub derived_object_type: DerivedObjectType,
    pub title: Option<String>,
    pub body_text: Option<String>,
    pub candidate_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct ContextPackResponse {
    pub artifact_id: String,
    pub title: Option<String>,
    pub note_path: Option<String>,
    pub source_type: SourceType,
    pub imported_note_metadata: ImportedNoteMetadata,
    pub inbound_note_links: Vec<ImportedNoteLinkRecord>,
    pub artifact_links: Vec<ArtifactLinkRecord>,
    pub readiness: ContextPackReadiness,
    pub summaries: Vec<ContextDerivedEntry>,
    pub classifications: Vec<ClassificationTag>,
    pub memories: Vec<ContextDerivedEntry>,
    pub entities: Vec<ContextDerivedEntry>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub related_objects: Vec<RelatedObjectEntry>,
    pub segment_count: usize,
    pub provenance: PackProvenance,
}

// ---------------------------------------------------------------------------
// Service
// ---------------------------------------------------------------------------

pub struct ContextPackService {
    read_store: Arc<dyn ArtifactDetailReadStore + Send + Sync>,
    cross_artifact_store: Option<Arc<dyn CrossArtifactReadStore + Send + Sync>>,
}

impl ContextPackService {
    pub fn new(read_store: Arc<dyn ArtifactDetailReadStore + Send + Sync>) -> Self {
        Self {
            read_store,
            cross_artifact_store: None,
        }
    }

    pub fn with_cross_artifact_store(
        read_store: Arc<dyn ArtifactDetailReadStore + Send + Sync>,
        cross_artifact_store: Arc<dyn CrossArtifactReadStore + Send + Sync>,
    ) -> Self {
        Self {
            read_store,
            cross_artifact_store: Some(cross_artifact_store),
        }
    }

    pub fn assemble(&self, request: ContextPackRequest) -> Result<Option<ContextPackResponse>> {
        let material = self
            .read_store
            .load_artifact_detail(&request.artifact_id, false)
            .map_err(OpenArchiveError::from)?;

        let material = match material {
            Some(m) => m,
            None => return Ok(None),
        };

        // Bucket derived objects by type.
        let mut summaries = Vec::new();
        let mut classifications = Vec::new();
        let mut memories = Vec::new();
        let mut entities = Vec::new();

        for obj in &material.derived_objects {
            let entry = ContextDerivedEntry {
                derived_object_id: obj.derived_object_id.clone(),
                derived_object_type: obj.derived_object_type,
                title: obj.title.clone(),
                body_text: obj.body_text.clone(),
                scope_type: obj.scope_type,
                suppressed_variant_ids: Vec::new(),
            };

            match obj.derived_object_type {
                DerivedObjectType::Summary => {
                    classifications.extend(obj.classifications.iter().cloned());
                    summaries.push(entry);
                }
                DerivedObjectType::Memory => memories.push(entry),
                DerivedObjectType::Entity => entities.push(entry),
            }
        }

        memories = self.deduplicate_memories(memories);

        // Readiness.
        let has_summary = !summaries.is_empty();
        let has_any_objects = has_summary
            || !classifications.is_empty()
            || !memories.is_empty()
            || !entities.is_empty();

        let readiness = compute_readiness(
            material.artifact.enrichment_status,
            has_summary,
            has_any_objects,
        );

        // Provenance.
        let total_segments = material.segment_count;
        let enrichment_incomplete = matches!(
            material.artifact.enrichment_status,
            EnrichmentStatus::Pending | EnrichmentStatus::Running
        );

        let provenance = PackProvenance {
            total_segments,
            enrichment_incomplete,
        };

        // Cross-artifact related objects lookup.
        let mut related_objects = Vec::new();
        if let Some(cross_store) = &self.cross_artifact_store {
            let pack_object_ids: HashSet<&str> = material
                .derived_objects
                .iter()
                .map(|obj| obj.derived_object_id.as_str())
                .collect();
            let candidate_keys: Vec<String> = material
                .derived_objects
                .iter()
                .filter_map(|obj| obj.candidate_key.clone())
                .filter(|k| !k.is_empty())
                .collect::<HashSet<_>>()
                .into_iter()
                .collect();

            if !candidate_keys.is_empty() {
                match cross_store.find_related_by_candidate_keys(
                    Some(&request.artifact_id),
                    None,
                    &candidate_keys,
                    30,
                ) {
                    Ok(related) => {
                        related_objects = related
                            .into_iter()
                            .filter(|r| {
                                // Exclude self-echoed global objects with no other supporting artifact.
                                !(r.artifact_id.is_none()
                                    && pack_object_ids.contains(r.derived_object_id.as_str()))
                            })
                            .map(|r| RelatedObjectEntry {
                                derived_object_id: r.derived_object_id,
                                artifact_id: r.artifact_id,
                                derived_object_type: r.derived_object_type,
                                title: r.title,
                                body_text: r.body_text,
                                candidate_key: r.candidate_key,
                            })
                            .collect();
                    }
                    Err(err) => return Err(OpenArchiveError::from(err)),
                }
            }
        }

        Ok(Some(ContextPackResponse {
            artifact_id: material.artifact.artifact_id.clone(),
            title: material.artifact.title.clone(),
            note_path: material.artifact.note_path.clone(),
            source_type: material.artifact.source_type,
            imported_note_metadata: material.imported_note_metadata,
            inbound_note_links: material.inbound_note_links,
            artifact_links: material.artifact_links,
            readiness,
            summaries,
            classifications,
            memories,
            entities,
            related_objects,
            segment_count: total_segments,
            provenance,
        }))
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn compute_readiness(
    enrichment_status: EnrichmentStatus,
    has_summary: bool,
    has_any_objects: bool,
) -> ContextPackReadiness {
    match enrichment_status {
        EnrichmentStatus::Pending | EnrichmentStatus::Running => ContextPackReadiness::NotReady,
        EnrichmentStatus::Completed => {
            if has_summary {
                ContextPackReadiness::Ready
            } else if has_any_objects {
                ContextPackReadiness::Partial
            } else {
                ContextPackReadiness::NotReady
            }
        }
        EnrichmentStatus::Partial => {
            if has_any_objects {
                ContextPackReadiness::Partial
            } else {
                ContextPackReadiness::NotReady
            }
        }
        EnrichmentStatus::Failed => {
            if has_any_objects {
                ContextPackReadiness::Partial
            } else {
                ContextPackReadiness::NotReady
            }
        }
    }
}

impl ContextPackService {
    fn deduplicate_memories(&self, memories: Vec<ContextDerivedEntry>) -> Vec<ContextDerivedEntry> {
        cluster_exact_memory_duplicates(memories)
    }
}

fn cluster_exact_memory_duplicates(memories: Vec<ContextDerivedEntry>) -> Vec<ContextDerivedEntry> {
    let mut deduped = Vec::<ContextDerivedEntry>::new();
    for memory in memories {
        if let Some(existing) = deduped
            .iter_mut()
            .find(|existing| exact_memory_duplicate(existing, &memory))
        {
            merge_context_memory(existing, &memory);
        } else {
            deduped.push(memory);
        }
    }
    deduped
}

fn exact_memory_duplicate(left: &ContextDerivedEntry, right: &ContextDerivedEntry) -> bool {
    if left.scope_type != right.scope_type {
        return false;
    }
    let left_title = normalize_memory_text(left.title.as_deref().unwrap_or_default());
    let right_title = normalize_memory_text(right.title.as_deref().unwrap_or_default());
    let left_body = normalize_memory_text(left.body_text.as_deref().unwrap_or_default());
    let right_body = normalize_memory_text(right.body_text.as_deref().unwrap_or_default());
    (!left_body.is_empty() && left_body == right_body)
        || (!left_title.is_empty() && left_title == right_title && left_body == right_body)
}

fn merge_context_memory(target: &mut ContextDerivedEntry, incoming: &ContextDerivedEntry) {
    if incoming.body_text.as_deref().unwrap_or_default().len()
        > target.body_text.as_deref().unwrap_or_default().len()
    {
        target.body_text = incoming.body_text.clone();
    }
    if incoming.title.as_deref().unwrap_or_default().len()
        > target.title.as_deref().unwrap_or_default().len()
    {
        target.title = incoming.title.clone();
    }
    if incoming.derived_object_id != target.derived_object_id
        && !target
            .suppressed_variant_ids
            .contains(&incoming.derived_object_id)
    {
        target
            .suppressed_variant_ids
            .push(incoming.derived_object_id.clone());
    }
    for suppressed in &incoming.suppressed_variant_ids {
        if !target.suppressed_variant_ids.contains(suppressed) {
            target.suppressed_variant_ids.push(suppressed.clone());
        }
    }
}

fn normalize_memory_text(value: &str) -> String {
    let mut normalized = String::with_capacity(value.len());
    let mut previous_space = true;
    for ch in value.chars().flat_map(char::to_lowercase) {
        let ch = if ch.is_ascii_alphanumeric() || ch.is_whitespace() {
            ch
        } else {
            ' '
        };
        if ch.is_whitespace() {
            if !previous_space {
                normalized.push(' ');
                previous_space = true;
            }
        } else {
            normalized.push(ch);
            previous_space = false;
        }
    }
    normalized.trim().to_string()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::StorageResult;
    use crate::storage::{
        ArtifactDetailDerivedObject, ArtifactDetailReadStore, ArtifactDetailRecord,
        ArtifactDetailView, OriginKind,
    };

    struct MockPackReadStore {
        material: Option<ArtifactDetailView>,
    }

    impl ArtifactDetailReadStore for MockPackReadStore {
        fn load_artifact_detail(
            &self,
            _artifact_id: &str,
            _include_segments: bool,
        ) -> StorageResult<Option<ArtifactDetailView>> {
            Ok(self.material.clone())
        }
    }

    fn make_artifact(status: EnrichmentStatus) -> ArtifactDetailRecord {
        ArtifactDetailRecord {
            artifact_id: "art-1".to_string(),
            title: Some("Test conversation".to_string()),
            source_type: SourceType::ChatGptExport,
            enrichment_status: status,
            note_path: None,
            started_at: None,
            ended_at: None,
        }
    }

    fn make_derived_object(id: &str, obj_type: DerivedObjectType) -> ArtifactDetailDerivedObject {
        ArtifactDetailDerivedObject {
            derived_object_id: id.to_string(),
            derived_object_type: obj_type,
            origin_kind: OriginKind::Inferred,
            title: Some(format!("{id} title")),
            body_text: Some(format!("{id} body")),
            confidence_score: None,
            scope_id: "art-1".to_string(),
            scope_type: ScopeType::Artifact,
            candidate_key: None,
            classifications: Vec::new(),
            created_at: None,
            valid_from: None,
            valid_to: None,
        }
    }

    fn service_with(material: Option<ArtifactDetailView>) -> ContextPackService {
        ContextPackService::new(Arc::new(MockPackReadStore { material }))
    }

    fn request() -> ContextPackRequest {
        ContextPackRequest {
            artifact_id: "art-1".to_string(),
        }
    }

    #[test]
    fn not_found_returns_none() {
        let svc = service_with(None);
        let result = svc.assemble(request()).expect("should succeed");
        assert!(result.is_none());
    }

    #[test]
    fn not_ready_when_enrichment_pending() {
        let svc = service_with(Some(ArtifactDetailView {
            artifact: make_artifact(EnrichmentStatus::Pending),
            segment_count: 1,
            segments: Vec::new(),
            imported_note_metadata: crate::storage::ImportedNoteMetadata::default(),
            inbound_note_links: Vec::new(),
            artifact_links: Vec::new(),
            derived_objects: vec![],
        }));

        let pack = svc.assemble(request()).unwrap().unwrap();
        assert_eq!(pack.readiness, ContextPackReadiness::NotReady);
        assert!(pack.provenance.enrichment_incomplete);
        assert_eq!(pack.provenance.total_segments, 1);
    }

    #[test]
    fn running_enrichment_reports_incomplete_provenance() {
        let svc = service_with(Some(ArtifactDetailView {
            artifact: make_artifact(EnrichmentStatus::Running),
            segment_count: 3,
            segments: Vec::new(),
            imported_note_metadata: crate::storage::ImportedNoteMetadata::default(),
            inbound_note_links: Vec::new(),
            artifact_links: Vec::new(),
            derived_objects: vec![],
        }));

        let pack = svc.assemble(request()).unwrap().unwrap();
        assert!(pack.provenance.enrichment_incomplete);
        assert_eq!(pack.provenance.total_segments, 3);
    }

    #[test]
    fn not_ready_when_completed_but_no_derived_objects() {
        let svc = service_with(Some(ArtifactDetailView {
            artifact: make_artifact(EnrichmentStatus::Completed),
            segment_count: 1,
            segments: Vec::new(),
            imported_note_metadata: crate::storage::ImportedNoteMetadata::default(),
            inbound_note_links: Vec::new(),
            artifact_links: Vec::new(),
            derived_objects: vec![],
        }));

        let pack = svc.assemble(request()).unwrap().unwrap();
        assert_eq!(pack.readiness, ContextPackReadiness::NotReady);
        assert!(!pack.provenance.enrichment_incomplete);
    }

    #[test]
    fn partial_when_completed_with_memory_but_no_summary() {
        let svc = service_with(Some(ArtifactDetailView {
            artifact: make_artifact(EnrichmentStatus::Completed),
            segment_count: 1,
            segments: Vec::new(),
            imported_note_metadata: crate::storage::ImportedNoteMetadata::default(),
            inbound_note_links: Vec::new(),
            artifact_links: Vec::new(),
            derived_objects: vec![make_derived_object("mem-1", DerivedObjectType::Memory)],
        }));

        let pack = svc.assemble(request()).unwrap().unwrap();
        assert_eq!(pack.readiness, ContextPackReadiness::Partial);
        assert_eq!(pack.memories.len(), 1);
        assert!(pack.summaries.is_empty());
    }

    #[test]
    fn partial_when_enrichment_partial_with_summary() {
        let svc = service_with(Some(ArtifactDetailView {
            artifact: make_artifact(EnrichmentStatus::Partial),
            segment_count: 1,
            segments: Vec::new(),
            imported_note_metadata: crate::storage::ImportedNoteMetadata::default(),
            inbound_note_links: Vec::new(),
            artifact_links: Vec::new(),
            derived_objects: vec![make_derived_object("sum-1", DerivedObjectType::Summary)],
        }));

        let pack = svc.assemble(request()).unwrap().unwrap();
        assert_eq!(pack.readiness, ContextPackReadiness::Partial);
        assert_eq!(pack.summaries.len(), 1);
    }

    #[test]
    fn ready_when_completed_with_summary() {
        let svc = service_with(Some(ArtifactDetailView {
            artifact: make_artifact(EnrichmentStatus::Completed),
            segment_count: 2,
            segments: Vec::new(),
            imported_note_metadata: crate::storage::ImportedNoteMetadata::default(),
            inbound_note_links: Vec::new(),
            artifact_links: Vec::new(),
            derived_objects: vec![
                make_derived_object("sum-1", DerivedObjectType::Summary),
                make_derived_object("mem-1", DerivedObjectType::Memory),
            ],
        }));

        let pack = svc.assemble(request()).unwrap().unwrap();
        assert_eq!(pack.readiness, ContextPackReadiness::Ready);
        assert_eq!(pack.summaries.len(), 1);
        assert_eq!(pack.memories.len(), 1);
        assert_eq!(pack.provenance.total_segments, 2);
        assert!(!pack.provenance.enrichment_incomplete);
    }

    #[test]
    fn type_grouping_is_correct() {
        let mut summary = make_derived_object("sum-1", DerivedObjectType::Summary);
        summary.classifications.push(ClassificationTag {
            classification_type: "topic".to_string(),
            classification_value: "rust".to_string(),
        });
        let svc = service_with(Some(ArtifactDetailView {
            artifact: make_artifact(EnrichmentStatus::Completed),
            segment_count: 1,
            segments: Vec::new(),
            imported_note_metadata: crate::storage::ImportedNoteMetadata::default(),
            inbound_note_links: Vec::new(),
            artifact_links: Vec::new(),
            derived_objects: vec![
                summary,
                make_derived_object("mem-1", DerivedObjectType::Memory),
                make_derived_object("ent-1", DerivedObjectType::Entity),
            ],
        }));

        let pack = svc.assemble(request()).unwrap().unwrap();
        assert_eq!(pack.summaries.len(), 1);
        assert_eq!(pack.summaries[0].derived_object_id, "sum-1");
        assert_eq!(pack.classifications.len(), 1);
        assert_eq!(pack.classifications[0].classification_value, "rust");
        assert_eq!(pack.memories.len(), 1);
        assert_eq!(pack.memories[0].derived_object_id, "mem-1");
        assert_eq!(pack.entities.len(), 1);
        assert_eq!(pack.entities[0].derived_object_id, "ent-1");
    }

    #[test]
    fn failed_enrichment_with_objects_is_partial() {
        let svc = service_with(Some(ArtifactDetailView {
            artifact: make_artifact(EnrichmentStatus::Failed),
            segment_count: 1,
            segments: Vec::new(),
            imported_note_metadata: crate::storage::ImportedNoteMetadata::default(),
            inbound_note_links: Vec::new(),
            artifact_links: Vec::new(),
            derived_objects: vec![make_derived_object("mem-1", DerivedObjectType::Memory)],
        }));

        let pack = svc.assemble(request()).unwrap().unwrap();
        assert_eq!(pack.readiness, ContextPackReadiness::Partial);
    }

    #[test]
    fn failed_enrichment_without_objects_is_not_ready() {
        let svc = service_with(Some(ArtifactDetailView {
            artifact: make_artifact(EnrichmentStatus::Failed),
            segment_count: 1,
            segments: Vec::new(),
            imported_note_metadata: crate::storage::ImportedNoteMetadata::default(),
            inbound_note_links: Vec::new(),
            artifact_links: Vec::new(),
            derived_objects: vec![],
        }));

        let pack = svc.assemble(request()).unwrap().unwrap();
        assert_eq!(pack.readiness, ContextPackReadiness::NotReady);
    }

    #[test]
    fn memory_dedup_suppresses_variants() {
        let svc = service_with(Some(ArtifactDetailView {
            artifact: make_artifact(EnrichmentStatus::Completed),
            segment_count: 1,
            segments: Vec::new(),
            imported_note_metadata: crate::storage::ImportedNoteMetadata::default(),
            inbound_note_links: Vec::new(),
            artifact_links: Vec::new(),
            derived_objects: vec![
                ArtifactDetailDerivedObject {
                    derived_object_id: "mem-1".to_string(),
                    derived_object_type: DerivedObjectType::Memory,
                    origin_kind: OriginKind::Inferred,
                    title: Some("Alice prefers tea".to_string()),
                    body_text: Some("Alice prefers tea over coffee.".to_string()),
                    confidence_score: None,
                    scope_id: "art-1".to_string(),
                    scope_type: ScopeType::Artifact,
                    candidate_key: None,
                    classifications: Vec::new(),
                    created_at: None,
                    valid_from: None,
                    valid_to: None,
                },
                ArtifactDetailDerivedObject {
                    derived_object_id: "mem-2".to_string(),
                    derived_object_type: DerivedObjectType::Memory,
                    origin_kind: OriginKind::Inferred,
                    title: Some("alice prefers tea".to_string()),
                    body_text: Some("Alice prefers tea over coffee".to_string()),
                    confidence_score: None,
                    scope_id: "art-1".to_string(),
                    scope_type: ScopeType::Artifact,
                    candidate_key: None,
                    classifications: Vec::new(),
                    created_at: None,
                    valid_from: None,
                    valid_to: None,
                },
            ],
        }));

        let pack = svc.assemble(request()).unwrap().unwrap();
        assert_eq!(pack.memories.len(), 1);
        assert_eq!(pack.memories[0].derived_object_id, "mem-1");
        assert_eq!(pack.memories[0].suppressed_variant_ids, vec!["mem-2"]);
    }

    #[test]
    fn carries_imported_note_metadata_and_links() {
        let svc = service_with(Some(ArtifactDetailView {
            artifact: ArtifactDetailRecord {
                artifact_id: "art-1".to_string(),
                title: Some("Inbox".to_string()),
                source_type: SourceType::ObsidianVault,
                enrichment_status: EnrichmentStatus::Completed,
                note_path: Some("Inbox.md".to_string()),
                started_at: None,
                ended_at: None,
            },
            segment_count: 1,
            segments: Vec::new(),
            imported_note_metadata: crate::storage::ImportedNoteMetadata {
                note_path: Some("Inbox.md".to_string()),
                properties: vec![],
                tags: vec![crate::storage::ImportedNoteTagRecord {
                    raw_tag: "#inbox".to_string(),
                    normalized_tag: "inbox".to_string(),
                    tag_path: "inbox".to_string(),
                    source_kind: crate::storage::ImportedNoteTagSourceKind::Inline,
                }],
                aliases: vec![crate::storage::ImportedNoteAliasRecord {
                    alias_text: "OA Inbox".to_string(),
                    normalized_alias: "oa inbox".to_string(),
                }],
                outbound_links: vec![crate::storage::ImportedNoteLinkRecord {
                    imported_note_link_id: "out-1".to_string(),
                    source_segment_id: Some("seg-1".to_string()),
                    link_kind: crate::storage::ImportedNoteLinkKind::Link,
                    target_kind: crate::storage::ImportedNoteLinkTargetKind::Note,
                    raw_target: "Projects/Acme".to_string(),
                    normalized_target: Some("projects/acme".to_string()),
                    display_text: Some("Acme".to_string()),
                    target_path: Some("Projects/Acme.md".to_string()),
                    target_heading: None,
                    target_block: None,
                    external_url: None,
                    resolved_artifact_id: Some("art-2".to_string()),
                    resolution_status: crate::storage::ImportedNoteLinkResolutionStatus::Resolved,
                    locator_json: None,
                }],
            },
            inbound_note_links: vec![crate::storage::ImportedNoteLinkRecord {
                imported_note_link_id: "in-1".to_string(),
                source_segment_id: None,
                link_kind: crate::storage::ImportedNoteLinkKind::Link,
                target_kind: crate::storage::ImportedNoteLinkTargetKind::Note,
                raw_target: "Inbox".to_string(),
                normalized_target: Some("inbox".to_string()),
                display_text: Some("Inbox".to_string()),
                target_path: Some("Inbox.md".to_string()),
                target_heading: None,
                target_block: None,
                external_url: None,
                resolved_artifact_id: Some("art-1".to_string()),
                resolution_status: crate::storage::ImportedNoteLinkResolutionStatus::Resolved,
                locator_json: None,
            }],
            artifact_links: vec![crate::storage::ArtifactLinkRecord {
                artifact_link_id: "artlink-1".to_string(),
                source_artifact_id: "art-1".to_string(),
                source_title: Some("Inbox".to_string()),
                source_note_path: Some("Inbox.md".to_string()),
                target_artifact_id: "art-2".to_string(),
                target_title: Some("Acme".to_string()),
                target_note_path: Some("Projects/Acme.md".to_string()),
                link_type: crate::storage::ArtifactLinkType::Wikilink,
                link_value: "Projects/Acme.md".to_string(),
            }],
            derived_objects: vec![],
        }));

        let pack = svc.assemble(request()).unwrap().unwrap();
        assert_eq!(pack.note_path.as_deref(), Some("Inbox.md"));
        assert_eq!(pack.imported_note_metadata.tags.len(), 1);
        assert_eq!(pack.imported_note_metadata.aliases.len(), 1);
        assert_eq!(pack.imported_note_metadata.outbound_links.len(), 1);
        assert_eq!(pack.inbound_note_links.len(), 1);
        assert_eq!(pack.artifact_links.len(), 1);
    }
}
