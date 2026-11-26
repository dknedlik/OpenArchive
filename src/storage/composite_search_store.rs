use std::collections::HashMap;
use std::sync::Arc;

use crate::error::StorageResult;
use crate::storage::retrieval_read_store::{
    CrossArtifactReadStore, DerivedObjectLookupStore, DerivedObjectSearchResult,
    DerivedObjectSearchStore, GraphRelatedEntry, ObjectSearchFilters, SupportingArtifactSummary,
    VectorSearchHit, VectorSearchStore,
};
use crate::storage::types::DerivedObjectType;

const VECTOR_FETCH_LIMIT_CAP: usize = 512;

pub struct CompositeDerivedObjectSearchStore {
    lexical_store: Arc<dyn DerivedObjectSearchStore + Send + Sync>,
    lookup_store: Arc<dyn DerivedObjectLookupStore + Send + Sync>,
    cross_artifact_store: Arc<dyn CrossArtifactReadStore + Send + Sync>,
    vector_store: Arc<dyn VectorSearchStore + Send + Sync>,
}

impl CompositeDerivedObjectSearchStore {
    pub fn new(
        lexical_store: Arc<dyn DerivedObjectSearchStore + Send + Sync>,
        lookup_store: Arc<dyn DerivedObjectLookupStore + Send + Sync>,
        cross_artifact_store: Arc<dyn CrossArtifactReadStore + Send + Sync>,
        vector_store: Arc<dyn VectorSearchStore + Send + Sync>,
    ) -> Self {
        Self {
            lexical_store,
            lookup_store,
            cross_artifact_store,
            vector_store,
        }
    }
}

impl DerivedObjectSearchStore for CompositeDerivedObjectSearchStore {
    fn load_object_by_id(&self, id: &str) -> StorageResult<Option<DerivedObjectSearchResult>> {
        self.lookup_store.load_object_by_id(id)
    }
    fn load_supporting_artifacts(
        &self,
        ids: &[String],
        limit: usize,
    ) -> StorageResult<Vec<SupportingArtifactSummary>> {
        self.lexical_store.load_supporting_artifacts(ids, limit)
    }
    fn search_objects(
        &self,
        filters: &ObjectSearchFilters,
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        self.lexical_store.search_objects(filters, limit)
    }

    fn search_objects_by_embedding(
        &self,
        filters: &ObjectSearchFilters,
        query_embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        let hits = self.vector_store.search_by_embedding(
            filters,
            query_embedding,
            expanded_vector_limit(limit),
        )?;
        let ids = hits
            .iter()
            .map(|hit| hit.derived_object_id.clone())
            .collect::<Vec<_>>();
        let hydrated = if let Some(artifact_id) = filters.artifact_id.as_deref() {
            self.lookup_store
                .load_active_objects_by_ids_for_artifact(&ids, artifact_id)?
        } else {
            self.lookup_store.load_active_objects_by_ids(&ids)?
        };
        Ok(hydrate_vector_results(hits, hydrated, filters, limit))
    }

    fn get_related_objects(
        &self,
        derived_object_id: &str,
        include_inactive: bool,
        limit: usize,
    ) -> StorageResult<Vec<GraphRelatedEntry>> {
        self.lexical_store
            .get_related_objects(derived_object_id, include_inactive, limit)
    }
}

impl CrossArtifactReadStore for CompositeDerivedObjectSearchStore {
    fn find_related_by_candidate_keys(
        &self,
        exclude_artifact_id: Option<&str>,
        exclude_object_id: Option<&str>,
        candidate_keys: &[String],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        self.cross_artifact_store.find_related_by_candidate_keys(
            exclude_artifact_id,
            exclude_object_id,
            candidate_keys,
            limit,
        )
    }

    fn find_related_by_embedding(
        &self,
        exclude_artifact_id: Option<&str>,
        exclude_object_id: Option<&str>,
        derived_object_type: DerivedObjectType,
        query_embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        let hits = self.vector_store.find_related_by_embedding(
            exclude_artifact_id,
            exclude_object_id,
            derived_object_type,
            query_embedding,
            expanded_vector_limit(limit),
        )?;
        let hydrated = self.lookup_store.load_active_objects_by_ids(
            &hits
                .iter()
                .map(|hit| hit.derived_object_id.clone())
                .collect::<Vec<_>>(),
        )?;
        Ok(hydrate_related_results(
            hits,
            hydrated,
            exclude_artifact_id,
            exclude_object_id,
            derived_object_type,
            limit,
        ))
    }
}

fn hydrate_vector_results(
    hits: Vec<VectorSearchHit>,
    hydrated: Vec<DerivedObjectSearchResult>,
    filters: &ObjectSearchFilters,
    limit: usize,
) -> Vec<DerivedObjectSearchResult> {
    let mut hydrated_by_id = hydrated
        .into_iter()
        .map(|result| (result.derived_object_id.clone(), result))
        .collect::<HashMap<_, _>>();

    let mut results = Vec::new();
    for hit in hits {
        let Some(mut result) = hydrated_by_id.remove(&hit.derived_object_id) else {
            continue;
        };
        if !matches_object_filters(&result, filters) {
            continue;
        }
        result.similarity_score = Some(hit.score);
        result.score = Some(hit.score);
        results.push(result);
        if results.len() >= limit {
            break;
        }
    }
    results
}

fn hydrate_related_results(
    hits: Vec<VectorSearchHit>,
    hydrated: Vec<DerivedObjectSearchResult>,
    exclude_artifact_id: Option<&str>,
    exclude_object_id: Option<&str>,
    derived_object_type: DerivedObjectType,
    limit: usize,
) -> Vec<DerivedObjectSearchResult> {
    let mut hydrated_by_id = hydrated
        .into_iter()
        .map(|result| (result.derived_object_id.clone(), result))
        .collect::<HashMap<_, _>>();

    let mut results = Vec::new();
    for hit in hits {
        let Some(mut result) = hydrated_by_id.remove(&hit.derived_object_id) else {
            continue;
        };
        if result.derived_object_type != derived_object_type {
            continue;
        }
        if let Some(excluded) = exclude_artifact_id {
            if result.artifact_id.as_deref() == Some(excluded) {
                continue;
            }
        }
        if let Some(excluded) = exclude_object_id {
            if result.derived_object_id == excluded {
                continue;
            }
        }
        result.similarity_score = Some(hit.score);
        results.push(result);
        if results.len() >= limit {
            break;
        }
    }
    results
}

fn matches_object_filters(
    result: &DerivedObjectSearchResult,
    filters: &ObjectSearchFilters,
) -> bool {
    if let Some(object_type) = filters.object_type {
        if result.derived_object_type != object_type {
            return false;
        }
    }
    // Note: `filters.artifact_id` is enforced relationally (including
    // `oa_object_support` for global entities) by `load_active_objects_by_ids_for_artifact`.
    if let Some(candidate_key) = filters.candidate_key.as_deref() {
        if result.candidate_key.as_deref() != Some(candidate_key) {
            return false;
        }
    }
    true
}

fn expanded_vector_limit(limit: usize) -> usize {
    limit
        .saturating_mul(8)
        .clamp(limit.max(1), VECTOR_FETCH_LIMIT_CAP)
}
