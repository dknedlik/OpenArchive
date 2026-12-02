use crate::error::StorageResult;
use crate::storage::types::{
    ArchiveLinkType, ArtifactLinkRecord, ClassificationTag, DerivedObjectType, EnrichmentStatus,
    ImportedNoteLinkRecord, ImportedNoteMetadata, LinkDirection, ObjectStatus, OriginKind,
    ScopeType, SourceType,
};
use crate::ParticipantRole;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SearchFilters {
    pub object_type: Option<DerivedObjectType>,
    pub source_type: Option<SourceType>,
    pub tag: Option<String>,
    pub alias: Option<String>,
    pub path_prefix: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SearchCandidateKind {
    ArtifactTitle,
    ImportedNoteTag,
    ImportedNoteAlias,
    ImportedNotePath,
    ImportedExternalLink,
    DerivedObject { derived_type: DerivedObjectType },
    SegmentExcerpt,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveSearchCandidate {
    pub artifact_id: Option<String>,
    pub match_record_id: String,
    pub match_kind: SearchCandidateKind,
    pub snippet: String,
    pub score_hint: i32,
    pub started_at: Option<String>,
    pub ended_at: Option<String>,
}

pub trait ArchiveSearchReadStore: Send + Sync {
    fn search_candidates(
        &self,
        query_text: &str,
        limit: usize,
        filters: &SearchFilters,
    ) -> StorageResult<Vec<ArchiveSearchCandidate>>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactDetailRecord {
    pub artifact_id: String,
    pub title: Option<String>,
    pub source_type: SourceType,
    pub enrichment_status: EnrichmentStatus,
    pub note_path: Option<String>,
    pub started_at: Option<String>,
    pub ended_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactDetailSegment {
    pub segment_id: String,
    pub participant_id: Option<String>,
    pub participant_role: Option<ParticipantRole>,
    pub sequence_no: i32,
    pub text_content: String,
    pub created_at_source: Option<String>,
}

/// Unified derived-object projection shared by artifact detail and context pack assembly.
#[derive(Debug, Clone, PartialEq)]
pub struct ArtifactDetailDerivedObject {
    pub derived_object_id: String,
    pub derived_object_type: DerivedObjectType,
    pub origin_kind: OriginKind,
    pub title: Option<String>,
    pub body_text: Option<String>,
    pub confidence_score: Option<f64>,
    pub scope_id: String,
    pub scope_type: ScopeType,
    pub candidate_key: Option<String>,
    pub classifications: Vec<ClassificationTag>,
    pub created_at: Option<String>,
    pub valid_from: Option<String>,
    pub valid_to: Option<String>,
}

/// Unified artifact detail + context pack read projection.
#[derive(Debug, Clone, PartialEq)]
pub struct ArtifactDetailView {
    pub artifact: ArtifactDetailRecord,
    pub segment_count: usize,
    pub segments: Vec<ArtifactDetailSegment>,
    pub imported_note_metadata: ImportedNoteMetadata,
    pub inbound_note_links: Vec<ImportedNoteLinkRecord>,
    pub artifact_links: Vec<ArtifactLinkRecord>,
    pub derived_objects: Vec<ArtifactDetailDerivedObject>,
}

pub trait ArtifactDetailReadStore: Send + Sync {
    /// Load artifact metadata, active derived objects (including supported
    /// canonical entities), links, and segment count. When `include_segments`
    /// is `false`, segment bodies are not fetched.
    fn load_artifact_detail(
        &self,
        artifact_id: &str,
        include_segments: bool,
    ) -> StorageResult<Option<ArtifactDetailView>>;
}

#[derive(Debug, Clone, Default)]
pub struct ObjectSearchFilters {
    pub scope_type: Option<ScopeType>,
    pub memory_type: Option<String>,
    pub entity_type: Option<String>,
    pub query: Option<String>,
    pub object_type: Option<DerivedObjectType>,
    pub candidate_key: Option<String>,
    pub artifact_id: Option<String>,
}

/// Unified derived-object search, lookup, and cross-artifact relation projection.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct DerivedObjectSearchResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object_subtype: Option<String>,
    pub derived_object_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    pub derived_object_type: DerivedObjectType,
    pub origin_kind: OriginKind,
    pub scope_type: ScopeType,
    pub title: Option<String>,
    pub body_text: Option<String>,
    pub candidate_key: Option<String>,
    pub confidence_score: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub valid_from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub valid_to: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_timestamp: Option<String>,
    #[serde(default)]
    pub support_count: usize,
    /// Lexical or blended application search score.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub score: Option<f32>,
    /// Raw cosine similarity score from vector search (kept distinct from blended `score`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub similarity_score: Option<f32>,
}

pub trait DerivedObjectSearchStore: Send + Sync {
    fn search_objects(
        &self,
        filters: &ObjectSearchFilters,
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>>;

    fn search_objects_by_embedding(
        &self,
        filters: &ObjectSearchFilters,
        query_embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>>;

    /// Traverse 1-hop graph neighbors and shared-key links.
    /// Deduplicates by `archive_link_id` so multiple predicates to the same
    /// neighbor are preserved. When `include_inactive` is `true`, invalidated
    /// edges and links pointing to superseded/rejected predecessors are included.
    fn get_related_objects(
        &self,
        derived_object_id: &str,
        include_inactive: bool,
        limit: usize,
    ) -> StorageResult<Vec<GraphRelatedEntry>>;

    fn load_object_by_id(
        &self,
        _derived_object_id: &str,
    ) -> StorageResult<Option<DerivedObjectSearchResult>> {
        Ok(None)
    }
    fn load_supporting_artifacts(
        &self,
        _derived_object_ids: &[String],
        _limit: usize,
    ) -> StorageResult<Vec<SupportingArtifactSummary>> {
        Ok(Vec::new())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct SupportingArtifactSummary {
    pub artifact_id: String,
    pub title: Option<String>,
    pub source_type: SourceType,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub captured_at: Option<String>,
    pub supporting_object_ids: Vec<String>,
}

pub trait DerivedObjectLookupStore: Send + Sync {
    fn load_active_objects_by_ids(
        &self,
        derived_object_ids: &[String],
    ) -> StorageResult<Vec<DerivedObjectSearchResult>>;

    /// Load active derived objects belonging to or supported by `artifact_id`
    /// (via `oa_object_support`), used to enforce authoritative artifact
    /// membership when hydrating vector hits from Qdrant.
    fn load_active_objects_by_ids_for_artifact(
        &self,
        derived_object_ids: &[String],
        artifact_id: &str,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        let all = self.load_active_objects_by_ids(derived_object_ids)?;
        Ok(all
            .into_iter()
            .filter(|obj| obj.artifact_id.as_deref() == Some(artifact_id))
            .collect())
    }

    /// Load a single derived object (active or inactive) by ID for object-scoped
    /// reconciliation and curation workflows.
    fn load_object_by_id(
        &self,
        derived_object_id: &str,
    ) -> StorageResult<Option<DerivedObjectSearchResult>>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorSearchHit {
    pub derived_object_id: String,
    pub score: f32,
}

pub trait VectorSearchStore: Send + Sync {
    fn search_by_embedding(
        &self,
        filters: &ObjectSearchFilters,
        query_embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<VectorSearchHit>>;

    fn find_related_by_embedding(
        &self,
        exclude_artifact_id: Option<&str>,
        exclude_object_id: Option<&str>,
        derived_object_type: DerivedObjectType,
        query_embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<VectorSearchHit>>;
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct GraphRelatedEntry {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_timestamp: Option<String>,
    #[serde(skip)]
    pub canonical_living_dossier: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archive_link_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub direction: Option<LinkDirection>,
    pub derived_object_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    pub derived_object_type: DerivedObjectType,
    pub object_status: ObjectStatus,
    pub title: Option<String>,
    pub body_text: Option<String>,
    pub relation_kind: String,
    pub link_type: Option<ArchiveLinkType>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub predicate: Option<String>,
    pub confidence_score: Option<f64>,
    pub rationale: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub valid_from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub valid_to: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub invalidated_at: Option<String>,
}

pub trait MvpRetrievalReadStore: ArchiveSearchReadStore + ArtifactDetailReadStore {}

impl<T> MvpRetrievalReadStore for T where T: ArchiveSearchReadStore + ArtifactDetailReadStore {}

pub trait CrossArtifactReadStore: Send + Sync {
    /// Find active derived objects sharing any of `candidate_keys`, optionally
    /// excluding an artifact (for artifact-level reconciliation) or a single
    /// object (for object-scoped reconciliation within a live session).
    fn find_related_by_candidate_keys(
        &self,
        exclude_artifact_id: Option<&str>,
        exclude_object_id: Option<&str>,
        candidate_keys: &[String],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>>;

    /// Find active derived objects of the same type ordered by embedding
    /// similarity (`DerivedObjectSearchResult::similarity_score`).
    fn find_related_by_embedding(
        &self,
        exclude_artifact_id: Option<&str>,
        exclude_object_id: Option<&str>,
        derived_object_type: DerivedObjectType,
        query_embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>>;
}

pub(crate) fn format_derived_object_snippet(
    title: Option<&str>,
    body_text: Option<&str>,
    fallback: &str,
) -> String {
    const MAX_LEN: usize = 240;
    let clean = |value: Option<&str>| -> Option<String> {
        let compact = value?.split_whitespace().collect::<Vec<_>>().join(" ");
        if compact.is_empty() {
            None
        } else {
            Some(compact)
        }
    };
    let combined = match (clean(title), clean(body_text)) {
        (Some(title), Some(body)) if !title.eq_ignore_ascii_case(&body) => {
            format!("{title}: {body}")
        }
        (Some(title), _) => title,
        (None, Some(body)) => body,
        (None, None) => fallback.to_string(),
    };
    if combined.len() <= MAX_LEN {
        combined
    } else {
        let mut end = MAX_LEN;
        while end > 0 && !combined.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}...", &combined[..end])
    }
}
