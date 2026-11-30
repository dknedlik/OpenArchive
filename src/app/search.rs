use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use std::sync::Arc;

use log::warn;

use crate::embedding::EmbeddingProvider;
use crate::error::{OpenArchiveError, Result};
use crate::storage::{
    ArchiveSearchReadStore, DerivedObjectSearchResult, DerivedObjectSearchStore, DerivedObjectType,
    GraphRelatedEntry, ObjectSearchFilters, SearchCandidateKind, SearchFilters,
};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ArchiveSearchRequest {
    pub query_text: String,
    pub limit: usize,
    #[serde(skip)]
    pub filters: SearchFilters,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchMatchKind {
    ArtifactTitle,
    ImportedNoteTag {
        tag_id: String,
    },
    ImportedNoteAlias {
        alias_id: String,
    },
    ImportedNotePath,
    ImportedExternalLink {
        link_id: String,
    },
    DerivedObject {
        derived_object_id: String,
        derived_type: DerivedObjectType,
    },
    SegmentExcerpt {
        segment_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct ArchiveSearchHit {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    pub match_kind: SearchMatchKind,
    pub snippet: String,
    pub score: f32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct ArchiveSearchResponse {
    pub hits: Vec<ArchiveSearchHit>,
}

pub struct ArchiveSearchService {
    read_store: Arc<dyn ArchiveSearchReadStore + Send + Sync>,
    semantic_store: Option<Arc<dyn DerivedObjectSearchStore + Send + Sync>>,
    embedding_provider: Option<Arc<dyn EmbeddingProvider>>,
}

impl ArchiveSearchService {
    pub fn new(read_store: Arc<dyn ArchiveSearchReadStore + Send + Sync>) -> Self {
        Self {
            read_store,
            semantic_store: None,
            embedding_provider: None,
        }
    }

    pub fn with_semantic_fallback(
        read_store: Arc<dyn ArchiveSearchReadStore + Send + Sync>,
        semantic_store: Arc<dyn DerivedObjectSearchStore + Send + Sync>,
        embedding_provider: Option<Arc<dyn EmbeddingProvider>>,
    ) -> Self {
        Self {
            read_store,
            semantic_store: Some(semantic_store),
            embedding_provider,
        }
    }

    pub fn search(&self, request: ArchiveSearchRequest) -> Result<ArchiveSearchResponse> {
        self.search_at(request, current_utc_time())
    }

    fn search_at(
        &self,
        request: ArchiveSearchRequest,
        now: DateTime<Utc>,
    ) -> Result<ArchiveSearchResponse> {
        let query_text = request.query_text.trim();
        if query_text.is_empty() {
            return Ok(ArchiveSearchResponse { hits: Vec::new() });
        }

        let limit = request.limit.max(1);
        let candidate_limit = expanded_archive_limit(limit);
        let lexical_hits = self
            .read_store
            .search_candidates(query_text, candidate_limit, &request.filters)
            .map_err(OpenArchiveError::from)?
            .into_iter()
            .map(|candidate| ArchiveSearchHit {
                artifact_id: candidate.artifact_id,
                match_kind: match candidate.match_kind {
                    SearchCandidateKind::ArtifactTitle => SearchMatchKind::ArtifactTitle,
                    SearchCandidateKind::ImportedNoteTag => SearchMatchKind::ImportedNoteTag {
                        tag_id: candidate.match_record_id,
                    },
                    SearchCandidateKind::ImportedNoteAlias => SearchMatchKind::ImportedNoteAlias {
                        alias_id: candidate.match_record_id,
                    },
                    SearchCandidateKind::ImportedNotePath => SearchMatchKind::ImportedNotePath,
                    SearchCandidateKind::ImportedExternalLink => {
                        SearchMatchKind::ImportedExternalLink {
                            link_id: candidate.match_record_id,
                        }
                    }
                    SearchCandidateKind::DerivedObject { derived_type } => {
                        SearchMatchKind::DerivedObject {
                            derived_object_id: candidate.match_record_id,
                            derived_type,
                        }
                    }
                    SearchCandidateKind::SegmentExcerpt => SearchMatchKind::SegmentExcerpt {
                        segment_id: candidate.match_record_id,
                    },
                },
                snippet: candidate.snippet,
                score: (candidate.score_hint as f32 / 100.0)
                    * (1.0
                        + recency_bonus(
                            candidate
                                .ended_at
                                .as_deref()
                                .or(candidate.started_at.as_deref())
                                .and_then(parse_utc_timestamp),
                            now,
                        )),
                started_at: candidate.started_at,
                ended_at: candidate.ended_at,
            })
            .collect::<Vec<_>>();
        let mut hits = group_archive_hits(lexical_hits);

        if should_supplement_archive_hits(&request.filters, query_text, hits.len(), limit) {
            let semantic_hits =
                self.semantic_archive_hits(query_text, &request.filters, limit, now)?;
            append_unique_hits(&mut hits, group_archive_hits(semantic_hits), limit);
        }

        hits.truncate(limit);

        Ok(ArchiveSearchResponse { hits })
    }

    fn semantic_archive_hits(
        &self,
        query_text: &str,
        filters: &SearchFilters,
        limit: usize,
        now: DateTime<Utc>,
    ) -> Result<Vec<ArchiveSearchHit>> {
        let Some(semantic_store) = &self.semantic_store else {
            return Ok(Vec::new());
        };
        let Some(provider) = &self.embedding_provider else {
            return Ok(Vec::new());
        };

        let mut query_vectors = match provider.embed_texts(&[query_text.to_string()]) {
            Ok(vectors) => vectors,
            Err(err) => {
                warn!(
                    "archive semantic fallback skipped after embedding failure from provider={} model={}: {}",
                    provider.provider_name(),
                    provider.model_name(),
                    err
                );
                return Ok(Vec::new());
            }
        };
        let query_vector = query_vectors.pop().unwrap_or_default();
        if query_vector.is_empty() {
            return Ok(Vec::new());
        }

        let semantic_results = semantic_store
            .search_objects_by_embedding(
                &ObjectSearchFilters {
                    query: None,
                    object_type: filters.object_type,
                    candidate_key: None,
                    artifact_id: None,
                },
                &query_vector,
                expanded_archive_limit(limit),
            )
            .map_err(OpenArchiveError::from)?;

        Ok(semantic_results
            .into_iter()
            .map(|result| {
                let snippet = archive_semantic_snippet(&result);
                ArchiveSearchHit {
                    artifact_id: result.artifact_id.clone(),
                    match_kind: SearchMatchKind::DerivedObject {
                        derived_object_id: result.derived_object_id.clone(),
                        derived_type: result.derived_object_type,
                    },
                    snippet,
                    score: apply_object_ranking_signals(
                        result.similarity_score.or(result.score).unwrap_or_default(),
                        &result,
                        now,
                    ),
                    started_at: result
                        .source_timestamp
                        .clone()
                        .or(result.valid_from.clone())
                        .or(result.created_at.clone()),
                    ended_at: None,
                }
            })
            .collect())
    }
}

fn expanded_archive_limit(limit: usize) -> usize {
    limit.saturating_mul(8).clamp(limit.max(1), 200)
}

fn should_supplement_archive_hits(
    filters: &SearchFilters,
    query_text: &str,
    current_hits: usize,
    limit: usize,
) -> bool {
    if filters.source_type.is_some()
        || filters.tag.is_some()
        || filters.alias.is_some()
        || filters.path_prefix.is_some()
    {
        return false;
    }

    current_hits < limit && query_text.split_whitespace().count() >= 3
}

fn archive_semantic_snippet(result: &DerivedObjectSearchResult) -> String {
    crate::storage::format_derived_object_snippet(
        result.title.as_deref(),
        result.body_text.as_deref(),
        result.derived_object_type.as_str(),
    )
}

fn archive_hit_group_key(hit: &ArchiveSearchHit) -> (bool, String) {
    if let Some(artifact_id) = hit.artifact_id.as_ref() {
        (false, artifact_id.clone())
    } else {
        let obj_key = match &hit.match_kind {
            SearchMatchKind::DerivedObject {
                derived_object_id, ..
            } => derived_object_id.clone(),
            _ => hit.snippet.clone(),
        };
        (true, obj_key)
    }
}

fn group_archive_hits(hits: Vec<ArchiveSearchHit>) -> Vec<ArchiveSearchHit> {
    use std::collections::HashMap;

    let mut best_by_key = HashMap::new();
    for hit in hits {
        let key = archive_hit_group_key(&hit);
        match best_by_key.get_mut(&key) {
            Some(existing) => {
                if archive_hit_cmp(&hit, existing).is_lt() {
                    *existing = hit;
                }
            }
            None => {
                best_by_key.insert(key, hit);
            }
        }
    }

    let mut grouped = best_by_key.into_values().collect::<Vec<_>>();
    grouped.sort_by(archive_hit_cmp);
    grouped
}

fn append_unique_hits(
    hits: &mut Vec<ArchiveSearchHit>,
    extra_hits: Vec<ArchiveSearchHit>,
    limit: usize,
) {
    for hit in extra_hits {
        let key = archive_hit_group_key(&hit);
        if hits
            .iter()
            .any(|existing| archive_hit_group_key(existing) == key)
        {
            continue;
        }
        hits.push(hit);
        if hits.len() >= limit {
            break;
        }
    }
    hits.sort_by(archive_hit_cmp);
}

fn archive_hit_cmp(left: &ArchiveSearchHit, right: &ArchiveSearchHit) -> std::cmp::Ordering {
    right
        .score
        .total_cmp(&left.score)
        .then_with(|| left.artifact_id.cmp(&right.artifact_id))
        .then_with(|| left.snippet.cmp(&right.snippet))
}

pub struct ObjectSearchService {
    store: Arc<dyn DerivedObjectSearchStore + Send + Sync>,
    embedding_provider: Option<Arc<dyn EmbeddingProvider>>,
}

impl ObjectSearchService {
    pub fn new(
        store: Arc<dyn DerivedObjectSearchStore + Send + Sync>,
        embedding_provider: Option<Arc<dyn EmbeddingProvider>>,
    ) -> Self {
        Self {
            store,
            embedding_provider,
        }
    }

    pub fn search(
        &self,
        filters: ObjectSearchFilters,
        limit: usize,
    ) -> Result<Vec<DerivedObjectSearchResult>> {
        self.search_at(filters, limit, current_utc_time())
    }

    fn search_at(
        &self,
        mut filters: ObjectSearchFilters,
        limit: usize,
        now: DateTime<Utc>,
    ) -> Result<Vec<DerivedObjectSearchResult>> {
        let limit = limit.max(1);
        filters.query = filters
            .query
            .take()
            .map(|query| query.trim().to_string())
            .filter(|query| !query.is_empty());

        let fetch_limit = limit.saturating_mul(3).min(100);
        let lexical = self
            .store
            .search_objects(&filters, fetch_limit)
            .map_err(OpenArchiveError::from)?;

        let Some(query) = filters.query.clone() else {
            return Ok(rank_filter_only(lexical, limit, now));
        };
        let Some(provider) = &self.embedding_provider else {
            return Ok(rank_lexical_only(lexical, limit, now));
        };

        let mut query_vectors = match provider.embed_texts(&[query]) {
            Ok(vectors) => vectors,
            Err(err) => {
                warn!(
                    "object semantic search falling back to lexical results after embedding failure from provider={} model={}: {}",
                    provider.provider_name(),
                    provider.model_name(),
                    err
                );
                return Ok(rank_lexical_only(lexical, limit, now));
            }
        };
        let query_vector = query_vectors.pop().unwrap_or_default();
        if query_vector.is_empty() {
            return Ok(rank_lexical_only(lexical, limit, now));
        }
        let semantic = self
            .store
            .search_objects_by_embedding(&filters, &query_vector, fetch_limit)
            .map_err(OpenArchiveError::from)?;

        Ok(merge_results_at(lexical, semantic, limit, now))
    }

    pub fn get_related(
        &self,
        derived_object_id: &str,
        include_inactive: bool,
        limit: usize,
    ) -> Result<Vec<GraphRelatedEntry>> {
        let limit = limit.clamp(1, 50);
        self.store
            .get_related_objects(derived_object_id, include_inactive, limit)
            .map_err(OpenArchiveError::from)
    }
}

fn merge_results_at(
    lexical: Vec<DerivedObjectSearchResult>,
    semantic: Vec<DerivedObjectSearchResult>,
    limit: usize,
    now: DateTime<Utc>,
) -> Vec<DerivedObjectSearchResult> {
    use std::collections::HashMap;
    use std::collections::HashSet;

    // Collect semantic IDs so we can tell which lexical results had no semantic match.
    let semantic_ids: HashSet<String> = semantic
        .iter()
        .map(|r| r.derived_object_id.clone())
        .collect();

    let mut merged: HashMap<String, DerivedObjectSearchResult> = HashMap::new();

    for mut result in lexical {
        let norm = normalize_lexical_score(result.score.unwrap_or_default());
        // Lexical-only results (no semantic match) get weighted down — their semantic
        // component is effectively 0, so they score `norm * 0.4` rather than the full value.
        result.score = if semantic_ids.contains(result.derived_object_id.as_str()) {
            Some(norm) // will be blended when we process the semantic list
        } else {
            Some(norm * 0.4)
        };
        merged.insert(result.derived_object_id.clone(), result);
    }

    for mut result in semantic {
        let semantic_score = result
            .similarity_score
            .or(result.score)
            .unwrap_or_default()
            .clamp(0.0, 1.0);
        match merged.get_mut(&result.derived_object_id) {
            Some(existing) => {
                // This entry appeared in both lists — `existing.score` was already normalized above.
                let lexical_score = existing.score.unwrap_or_default();
                let base_score = (lexical_score * 0.4) + (semantic_score * 0.6);
                existing.similarity_score = Some(semantic_score);
                if existing.title.is_none() {
                    existing.title = result.title.take();
                }
                if existing.body_text.is_none() {
                    existing.body_text = result.body_text.take();
                }
                existing.support_count = existing.support_count.max(result.support_count);
                existing.valid_from = existing.valid_from.take().or(result.valid_from.take());
                existing.valid_to = existing.valid_to.take().or(result.valid_to.take());
                existing.source_timestamp = existing
                    .source_timestamp
                    .take()
                    .or(result.source_timestamp.take());
                existing.created_at = existing.created_at.take().or(result.created_at.take());
                existing.score = Some(apply_object_ranking_signals(base_score, existing, now));
            }
            None => {
                // Semantic-only: keep full semantic score — penalizing these
                // would bury the best semantic matches below lexical noise.
                result.score = Some(apply_object_ranking_signals(semantic_score, &result, now));
                result.similarity_score = Some(semantic_score);
                merged.insert(result.derived_object_id.clone(), result);
            }
        }
    }

    let mut results = merged.into_values().collect::<Vec<_>>();
    for result in &mut results {
        if !semantic_ids.contains(&result.derived_object_id) {
            let base = result.score.unwrap_or_default();
            result.score = Some(apply_object_ranking_signals(base, result, now));
        }
    }
    sort_object_results(&mut results);
    results.truncate(limit);
    results
}

fn rank_lexical_only(
    mut results: Vec<DerivedObjectSearchResult>,
    limit: usize,
    now: DateTime<Utc>,
) -> Vec<DerivedObjectSearchResult> {
    for result in &mut results {
        result.score = Some(apply_object_ranking_signals(
            normalize_lexical_score(result.score.unwrap_or_default()),
            result,
            now,
        ));
    }
    sort_object_results(&mut results);
    results.truncate(limit);
    results
}

fn rank_filter_only(
    mut results: Vec<DerivedObjectSearchResult>,
    limit: usize,
    now: DateTime<Utc>,
) -> Vec<DerivedObjectSearchResult> {
    results.sort_by(|a, b| {
        let a_score = apply_object_ranking_signals(
            a.confidence_score.unwrap_or(0.5).clamp(0.1, 1.0) as f32,
            a,
            now,
        );
        let b_score = apply_object_ranking_signals(
            b.confidence_score.unwrap_or(0.5).clamp(0.1, 1.0) as f32,
            b,
            now,
        );
        b_score
            .total_cmp(&a_score)
            .then_with(|| a.artifact_id.cmp(&b.artifact_id))
            .then_with(|| a.derived_object_id.cmp(&b.derived_object_id))
    });
    results.truncate(limit);
    results
}

fn sort_object_results(results: &mut [DerivedObjectSearchResult]) {
    results.sort_by(|a, b| {
        b.score
            .unwrap_or_default()
            .total_cmp(&a.score.unwrap_or_default())
            .then_with(|| a.artifact_id.cmp(&b.artifact_id))
            .then_with(|| a.derived_object_id.cmp(&b.derived_object_id))
    });
}

fn current_utc_time() -> DateTime<Utc> {
    DateTime::<Utc>::from(std::time::SystemTime::now())
}

fn parse_utc_timestamp(value: &str) -> Option<DateTime<Utc>> {
    let s = value.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(ts) = DateTime::parse_from_rfc3339(s) {
        return Some(ts.with_timezone(&Utc));
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Some(DateTime::from_naive_utc_and_offset(dt, Utc));
        }
    }
    NaiveDate::parse_from_str(s, "%Y-%m-%d").ok().map(|d| {
        DateTime::from_naive_utc_and_offset(d.and_hms_opt(0, 0, 0).expect("valid midnight"), Utc)
    })
}

fn recency_bonus(timestamp: Option<DateTime<Utc>>, now: DateTime<Utc>) -> f32 {
    timestamp
        .map(|ts| 0.08 / (1.0 + (now - ts).num_seconds().max(0) as f32 / 86_400.0 / 90.0))
        .unwrap_or(0.0)
}

fn validity_multiplier(valid_to: Option<&str>, now: DateTime<Utc>) -> f32 {
    if valid_to
        .and_then(parse_utc_timestamp)
        .is_some_and(|end| end < now)
    {
        0.85
    } else {
        1.0
    }
}

fn origin_bonus(origin: crate::storage::OriginKind) -> f32 {
    match origin {
        crate::storage::OriginKind::Explicit | crate::storage::OriginKind::UserConfirmed => 0.10,
        crate::storage::OriginKind::AgentContributed => 0.06,
        crate::storage::OriginKind::Inferred | crate::storage::OriginKind::Deterministic => 0.0,
    }
}

fn corroboration_bonus(support_count: usize) -> f32 {
    if support_count <= 1 {
        0.0
    } else {
        (0.04 * (support_count as f32).ln()).min(0.12)
    }
}

fn apply_object_ranking_signals(
    base_score: f32,
    result: &DerivedObjectSearchResult,
    now: DateTime<Utc>,
) -> f32 {
    let valid_from = result.valid_from.as_deref().and_then(parse_utc_timestamp);
    let effective_ts = match valid_from {
        Some(timestamp) => (timestamp <= now).then_some(timestamp),
        None => [
            result.source_timestamp.as_deref(),
            result.created_at.as_deref(),
        ]
        .into_iter()
        .flatten()
        .find_map(parse_utc_timestamp),
    };
    (base_score.max(0.0)
        * (1.0
            + recency_bonus(effective_ts, now)
            + origin_bonus(result.origin_kind)
            + corroboration_bonus(result.support_count)))
        * validity_multiplier(result.valid_to.as_deref(), now)
}

fn normalize_lexical_score(score: f32) -> f32 {
    if score <= 0.0 {
        0.0
    } else {
        score / (score + 1.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::embedding::{EmbeddingProvider, StubEmbeddingProvider};
    use crate::error::{EmbeddingError, EmbeddingResult, StorageResult};
    use crate::storage::retrieval_read_store::GraphRelatedEntry;
    use crate::storage::{
        ArchiveSearchCandidate, ArchiveSearchReadStore, DerivedObjectSearchStore,
    };

    struct MockSearchReadStore {
        candidates: Vec<ArchiveSearchCandidate>,
    }

    impl ArchiveSearchReadStore for MockSearchReadStore {
        fn search_candidates(
            &self,
            _query_text: &str,
            _limit: usize,
            _filters: &SearchFilters,
        ) -> StorageResult<Vec<ArchiveSearchCandidate>> {
            Ok(self.candidates.clone())
        }
    }

    struct MockObjectSearchStore;

    impl DerivedObjectSearchStore for MockObjectSearchStore {
        fn search_objects(
            &self,
            _filters: &ObjectSearchFilters,
            _limit: usize,
        ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
            Ok(vec![DerivedObjectSearchResult {
                derived_object_id: "obj-1".to_string(),
                artifact_id: Some("artifact-1".to_string()),
                derived_object_type: DerivedObjectType::Memory,
                origin_kind: crate::storage::OriginKind::Inferred,
                scope_type: crate::storage::ScopeType::Artifact,
                title: Some("Lexical".to_string()),
                body_text: Some("lexical match".to_string()),
                candidate_key: None,
                confidence_score: None,
                created_at: None,
                valid_from: None,
                valid_to: None,
                source_timestamp: None,
                support_count: 0,
                score: Some(2.0),
                similarity_score: None,
            }])
        }

        fn search_objects_by_embedding(
            &self,
            _filters: &ObjectSearchFilters,
            _query_embedding: &[f32],
            _limit: usize,
        ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
            Ok(vec![DerivedObjectSearchResult {
                derived_object_id: "obj-1".to_string(),
                artifact_id: Some("artifact-1".to_string()),
                derived_object_type: DerivedObjectType::Memory,
                origin_kind: crate::storage::OriginKind::Inferred,
                scope_type: crate::storage::ScopeType::Artifact,
                title: Some("Semantic".to_string()),
                body_text: Some("semantic match".to_string()),
                candidate_key: None,
                confidence_score: None,
                created_at: None,
                valid_from: None,
                valid_to: None,
                source_timestamp: None,
                support_count: 0,
                score: Some(0.75),
                similarity_score: Some(0.75),
            }])
        }

        fn get_related_objects(
            &self,
            _derived_object_id: &str,
            _include_inactive: bool,
            _limit: usize,
        ) -> StorageResult<Vec<GraphRelatedEntry>> {
            Ok(Vec::new())
        }
    }

    struct FailingEmbeddingProvider;

    impl EmbeddingProvider for FailingEmbeddingProvider {
        fn provider_name(&self) -> &'static str {
            "failing"
        }

        fn model_name(&self) -> &str {
            "failing-model"
        }

        fn dimensions(&self) -> usize {
            3072
        }

        fn embed_texts(&self, _texts: &[String]) -> EmbeddingResult<Vec<Vec<f32>>> {
            Err(EmbeddingError::HttpStatus {
                status: 404,
                body_preview: "not found".to_string(),
            })
        }
    }

    #[test]
    fn search_returns_empty_results_for_blank_query() {
        let service = ArchiveSearchService::new(Arc::new(MockSearchReadStore {
            candidates: vec![ArchiveSearchCandidate {
                artifact_id: Some("artifact-1".to_string()),
                match_record_id: "artifact-1".to_string(),
                match_kind: SearchCandidateKind::ArtifactTitle,
                snippet: "ignored".to_string(),
                score_hint: 300,
                started_at: None,
                ended_at: None,
            }],
        }));

        let response = service
            .search(ArchiveSearchRequest {
                query_text: "   ".to_string(),
                limit: 5,
                filters: SearchFilters::default(),
            })
            .expect("blank query should succeed");

        assert!(response.hits.is_empty());
    }

    fn fixed_now() -> DateTime<Utc> {
        parse_utc_timestamp("2026-01-01T00:00:00Z").unwrap()
    }

    fn ranked_result(
        id: &str,
        origin: crate::storage::OriginKind,
        timestamp: Option<&str>,
    ) -> DerivedObjectSearchResult {
        DerivedObjectSearchResult {
            derived_object_id: id.to_string(),
            artifact_id: Some(format!("artifact-{id}")),
            derived_object_type: DerivedObjectType::Memory,
            origin_kind: origin,
            scope_type: crate::storage::ScopeType::Artifact,
            title: None,
            body_text: None,
            candidate_key: None,
            confidence_score: Some(0.5),
            created_at: None,
            valid_from: timestamp.map(str::to_string),
            valid_to: None,
            source_timestamp: None,
            support_count: 0,
            score: Some(1.0),
            similarity_score: Some(0.8),
        }
    }

    #[test]
    fn object_ranking_falls_back_to_each_parseable_timestamp() {
        let now = fixed_now();
        let recent = ranked_result(
            "test",
            crate::storage::OriginKind::Inferred,
            Some("2025-12-30T00:00:00Z"),
        );
        let expected = apply_object_ranking_signals(1.0, &recent, now);
        assert!(expected > 1.0);

        let mut fallback = recent;
        fallback.valid_from = Some("malformed-valid-from".into());
        fallback.source_timestamp = Some("2025-12-29T19:00:00-05:00".into());
        assert_eq!(apply_object_ranking_signals(1.0, &fallback, now), expected);

        fallback.source_timestamp = Some("malformed-source-timestamp".into());
        fallback.created_at = Some("2025-12-30T02:00:00+02:00".into());
        assert_eq!(apply_object_ranking_signals(1.0, &fallback, now), expected);
    }

    #[test]
    fn object_ranking_gives_no_recency_bonus_before_valid_from() {
        let now = fixed_now();
        let mut future = ranked_result(
            "future",
            crate::storage::OriginKind::Inferred,
            Some("2025-12-31T19:30:00-05:00"),
        );
        future.source_timestamp = Some("2025-12-31".into());
        assert_eq!(apply_object_ranking_signals(1.0, &future, now), 1.0);
    }

    #[test]
    fn object_ranking_signals_cover_recency_validity_origin_and_support() {
        let now = fixed_now();
        let recent = ranked_result(
            "recent",
            crate::storage::OriginKind::Inferred,
            Some("2025-12-31"),
        );
        let old = ranked_result(
            "old",
            crate::storage::OriginKind::Inferred,
            Some("2020-01-01"),
        );
        assert!(
            apply_object_ranking_signals(1.0, &recent, now)
                > apply_object_ranking_signals(1.0, &old, now)
        );

        let mut expired = recent.clone();
        expired.valid_to = Some("2025-12-31".into());
        assert!(
            apply_object_ranking_signals(1.0, &recent, now)
                > apply_object_ranking_signals(1.0, &expired, now)
        );

        let explicit = ranked_result("explicit", crate::storage::OriginKind::Explicit, None);
        let agent = ranked_result("agent", crate::storage::OriginKind::AgentContributed, None);
        let inferred = ranked_result("inferred", crate::storage::OriginKind::Inferred, None);
        assert!(
            apply_object_ranking_signals(1.0, &explicit, now)
                > apply_object_ranking_signals(1.0, &agent, now)
        );
        assert!(
            apply_object_ranking_signals(1.0, &agent, now)
                > apply_object_ranking_signals(1.0, &inferred, now)
        );

        let mut corroborated = inferred.clone();
        corroborated.support_count = 20;
        assert!(
            apply_object_ranking_signals(1.0, &corroborated, now)
                > apply_object_ranking_signals(1.0, &inferred, now)
        );
        assert!(
            apply_object_ranking_signals(0.9, &inferred, now)
                > apply_object_ranking_signals(0.1, &corroborated, now)
        );
        assert_eq!(corroborated.similarity_score, Some(0.8));
    }

    #[test]
    fn lexical_hybrid_and_filter_search_apply_deterministic_signals() {
        let now = fixed_now();
        let old = ranked_result(
            "old",
            crate::storage::OriginKind::Inferred,
            Some("2020-01-01"),
        );
        let recent = ranked_result(
            "recent",
            crate::storage::OriginKind::Inferred,
            Some("2025-12-31"),
        );
        let lexical = rank_lexical_only(vec![old.clone(), recent.clone()], 10, now);
        assert_eq!(lexical[0].derived_object_id, "recent");
        let hybrid = merge_results_at(vec![old.clone()], vec![recent.clone()], 10, now);
        assert_eq!(hybrid[0].derived_object_id, "recent");
        let mut inferred = ranked_result("inferred", crate::storage::OriginKind::Inferred, None);
        inferred.score = None;
        let mut explicit = ranked_result("explicit", crate::storage::OriginKind::Explicit, None);
        explicit.score = None;
        let filtered = rank_filter_only(vec![inferred, explicit], 10, now);
        assert_eq!(filtered[0].derived_object_id, "explicit");
        assert!(filtered.iter().all(|r| r.score.is_none()));
    }

    #[test]
    fn search_maps_each_match_kind_and_ranks_hits() {
        let service = ArchiveSearchService::new(Arc::new(MockSearchReadStore {
            candidates: vec![
                ArchiveSearchCandidate {
                    artifact_id: Some("artifact-2".to_string()),
                    match_record_id: "segment-1".to_string(),
                    match_kind: SearchCandidateKind::SegmentExcerpt,
                    snippet: "segment hit".to_string(),
                    score_hint: 100,
                    started_at: None,
                    ended_at: None,
                },
                ArchiveSearchCandidate {
                    artifact_id: Some("artifact-1".to_string()),
                    match_record_id: "derived-1".to_string(),
                    match_kind: SearchCandidateKind::DerivedObject {
                        derived_type: DerivedObjectType::Memory,
                    },
                    snippet: "memory hit".to_string(),
                    score_hint: 200,
                    started_at: None,
                    ended_at: None,
                },
                ArchiveSearchCandidate {
                    artifact_id: Some("artifact-3".to_string()),
                    match_record_id: "artifact-3".to_string(),
                    match_kind: SearchCandidateKind::ArtifactTitle,
                    snippet: "title hit".to_string(),
                    score_hint: 300,
                    started_at: None,
                    ended_at: None,
                },
            ],
        }));

        let response = service
            .search(ArchiveSearchRequest {
                query_text: "hit".to_string(),
                limit: 10,
                filters: SearchFilters::default(),
            })
            .expect("search should succeed");

        assert_eq!(response.hits.len(), 3);
        assert!(matches!(
            response.hits[0].match_kind,
            SearchMatchKind::ArtifactTitle
        ));
        assert!(matches!(
            response.hits[1].match_kind,
            SearchMatchKind::DerivedObject {
                derived_object_id: _,
                derived_type: DerivedObjectType::Memory
            }
        ));
        assert!(matches!(
            response.hits[2].match_kind,
            SearchMatchKind::SegmentExcerpt { segment_id: _ }
        ));
        assert_eq!(response.hits[0].score, 3.0);
        assert_eq!(response.hits[1].score, 2.0);
        assert_eq!(response.hits[2].score, 1.0);
    }

    #[test]
    fn search_applies_limit_after_ranking() {
        let service = ArchiveSearchService::new(Arc::new(MockSearchReadStore {
            candidates: vec![
                ArchiveSearchCandidate {
                    artifact_id: Some("artifact-1".to_string()),
                    match_record_id: "artifact-1".to_string(),
                    match_kind: SearchCandidateKind::ArtifactTitle,
                    snippet: "title hit".to_string(),
                    score_hint: 300,
                    started_at: None,
                    ended_at: None,
                },
                ArchiveSearchCandidate {
                    artifact_id: Some("artifact-2".to_string()),
                    match_record_id: "derived-1".to_string(),
                    match_kind: SearchCandidateKind::DerivedObject {
                        derived_type: DerivedObjectType::Summary,
                    },
                    snippet: "summary hit".to_string(),
                    score_hint: 200,
                    started_at: None,
                    ended_at: None,
                },
            ],
        }));

        let response = service
            .search(ArchiveSearchRequest {
                query_text: "hit".to_string(),
                limit: 1,
                filters: SearchFilters::default(),
            })
            .expect("search should succeed");

        assert_eq!(response.hits.len(), 1);
        assert_eq!(response.hits[0].artifact_id.as_deref(), Some("artifact-1"));
    }

    #[test]
    fn search_groups_duplicate_artifact_hits_to_best_match() {
        let service = ArchiveSearchService::new(Arc::new(MockSearchReadStore {
            candidates: vec![
                ArchiveSearchCandidate {
                    artifact_id: Some("artifact-1".to_string()),
                    match_record_id: "segment-1".to_string(),
                    match_kind: SearchCandidateKind::SegmentExcerpt,
                    snippet: "segment hit".to_string(),
                    score_hint: 200,
                    started_at: None,
                    ended_at: None,
                },
                ArchiveSearchCandidate {
                    artifact_id: Some("artifact-1".to_string()),
                    match_record_id: "derived-1".to_string(),
                    match_kind: SearchCandidateKind::DerivedObject {
                        derived_type: DerivedObjectType::Summary,
                    },
                    snippet: "summary hit".to_string(),
                    score_hint: 300,
                    started_at: None,
                    ended_at: None,
                },
                ArchiveSearchCandidate {
                    artifact_id: Some("artifact-2".to_string()),
                    match_record_id: "artifact-2".to_string(),
                    match_kind: SearchCandidateKind::ArtifactTitle,
                    snippet: "title hit".to_string(),
                    score_hint: 250,
                    started_at: None,
                    ended_at: None,
                },
            ],
        }));

        let response = service
            .search(ArchiveSearchRequest {
                query_text: "artifact".to_string(),
                limit: 10,
                filters: SearchFilters::default(),
            })
            .expect("search should succeed");

        assert_eq!(response.hits.len(), 2);
        assert_eq!(response.hits[0].artifact_id.as_deref(), Some("artifact-1"));
        assert!(matches!(
            response.hits[0].match_kind,
            SearchMatchKind::DerivedObject {
                derived_object_id: _,
                derived_type: DerivedObjectType::Summary
            }
        ));
    }

    #[test]
    fn search_maps_imported_external_link_hits() {
        let service = ArchiveSearchService::new(Arc::new(MockSearchReadStore {
            candidates: vec![ArchiveSearchCandidate {
                artifact_id: Some("artifact-1".to_string()),
                match_record_id: "link-1".to_string(),
                match_kind: SearchCandidateKind::ImportedExternalLink,
                snippet: "obsidian://show-plugin?id=obsidian-importer".to_string(),
                score_hint: 390,
                started_at: None,
                ended_at: None,
            }],
        }));

        let response = service
            .search(ArchiveSearchRequest {
                query_text: "obsidian-importer".to_string(),
                limit: 10,
                filters: SearchFilters::default(),
            })
            .expect("search should succeed");

        assert_eq!(response.hits.len(), 1);
        assert!(matches!(
            response.hits[0].match_kind,
            SearchMatchKind::ImportedExternalLink { ref link_id } if link_id == "link-1"
        ));
    }

    #[test]
    fn search_falls_back_to_semantic_object_hits_when_lexical_archive_hits_are_sparse() {
        let service = ArchiveSearchService::with_semantic_fallback(
            Arc::new(MockSearchReadStore {
                candidates: Vec::new(),
            }),
            Arc::new(MockObjectSearchStore),
            Some(Arc::new(StubEmbeddingProvider::new("stub".to_string(), 8))),
        );

        let response = service
            .search(ArchiveSearchRequest {
                query_text: "memory retrieval question".to_string(),
                limit: 10,
                filters: SearchFilters::default(),
            })
            .expect("semantic fallback search should succeed");

        assert_eq!(response.hits.len(), 1);
        assert_eq!(response.hits[0].artifact_id.as_deref(), Some("artifact-1"));
        assert!(matches!(
            response.hits[0].match_kind,
            SearchMatchKind::DerivedObject {
                derived_object_id: _,
                derived_type: DerivedObjectType::Memory
            }
        ));
    }

    #[test]
    fn object_search_merges_lexical_and_semantic_scores() {
        let service = ObjectSearchService::new(
            Arc::new(MockObjectSearchStore),
            Some(Arc::new(StubEmbeddingProvider::new("stub".to_string(), 8))),
        );

        let results = service
            .search(
                ObjectSearchFilters {
                    query: Some("memory".to_string()),
                    object_type: None,
                    candidate_key: None,
                    artifact_id: None,
                },
                10,
            )
            .expect("object search should succeed");

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].derived_object_id, "obj-1");
        assert!(results[0].score.unwrap_or_default() > 0.0);
    }

    #[test]
    fn object_search_falls_back_to_lexical_results_when_query_embedding_fails() {
        let service = ObjectSearchService::new(
            Arc::new(MockObjectSearchStore),
            Some(Arc::new(FailingEmbeddingProvider)),
        );

        let results = service
            .search(
                ObjectSearchFilters {
                    query: Some("memory".to_string()),
                    object_type: None,
                    candidate_key: None,
                    artifact_id: None,
                },
                10,
            )
            .expect("object search should fall back to lexical results");

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].derived_object_id, "obj-1");
        assert_eq!(results[0].title.as_deref(), Some("Lexical"));
    }
}
