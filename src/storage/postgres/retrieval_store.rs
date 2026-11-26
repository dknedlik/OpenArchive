use crate::config::PostgresConfig;
use crate::error::StorageResult;
use crate::postgres_db::SharedPostgresClient;
use crate::storage::archive_retrieval_store::ArchiveRetrievalStore;
use crate::storage::retrieval_read_store::{
    ArchiveSearchCandidate, ArchiveSearchReadStore, ArtifactDetailReadStore, ArtifactDetailView,
    CrossArtifactReadStore, DerivedObjectLookupStore, DerivedObjectSearchResult,
    DerivedObjectSearchStore, GraphRelatedEntry, ObjectSearchFilters, SearchFilters,
    SupportingArtifactSummary,
};
use crate::storage::review_read_store::{
    NewReviewDecision, ReviewCandidate, ReviewQueueFilters, ReviewReadStore, ReviewWriteStore,
};
use crate::storage::types::{DerivedObjectType, RetrievalIntent, RetrievedContextItem};

use super::{retrieval, review};

pub struct PostgresArchiveRetrievalStore {
    client: SharedPostgresClient,
}

impl PostgresArchiveRetrievalStore {
    pub fn new(config: PostgresConfig) -> Self {
        Self {
            client: SharedPostgresClient::new(config),
        }
    }
}

pub struct PostgresRetrievalReadStore {
    client: SharedPostgresClient,
}

impl PostgresRetrievalReadStore {
    pub fn new(config: PostgresConfig) -> Self {
        Self {
            client: SharedPostgresClient::new(config),
        }
    }
}

fn retrieve_for_intents_with_client(
    client: &SharedPostgresClient,
    artifact_id: &str,
    intents: &[RetrievalIntent],
    limit_per_intent: usize,
) -> StorageResult<Vec<RetrievedContextItem>> {
    client.with_client(|pg| {
        retrieval::retrieve_for_intents(
            pg,
            client.connection_string(),
            artifact_id,
            intents,
            limit_per_intent,
        )
    })
}

impl ArchiveRetrievalStore for PostgresArchiveRetrievalStore {
    fn retrieve_for_intents(
        &self,
        artifact_id: &str,
        intents: &[RetrievalIntent],
        limit_per_intent: usize,
    ) -> StorageResult<Vec<RetrievedContextItem>> {
        retrieve_for_intents_with_client(&self.client, artifact_id, intents, limit_per_intent)
    }
}

impl ArchiveRetrievalStore for PostgresRetrievalReadStore {
    fn retrieve_for_intents(
        &self,
        artifact_id: &str,
        intents: &[RetrievalIntent],
        limit_per_intent: usize,
    ) -> StorageResult<Vec<RetrievedContextItem>> {
        retrieve_for_intents_with_client(&self.client, artifact_id, intents, limit_per_intent)
    }
}

impl ArchiveSearchReadStore for PostgresRetrievalReadStore {
    fn search_candidates(
        &self,
        query_text: &str,
        limit: usize,
        filters: &SearchFilters,
    ) -> StorageResult<Vec<ArchiveSearchCandidate>> {
        self.client.with_client(|client| {
            retrieval::search_candidates(
                client,
                self.client.connection_string(),
                query_text,
                limit,
                filters,
            )
        })
    }
}

impl ArtifactDetailReadStore for PostgresRetrievalReadStore {
    fn load_artifact_detail(
        &self,
        artifact_id: &str,
        include_segments: bool,
    ) -> StorageResult<Option<ArtifactDetailView>> {
        self.client.with_client(|client| {
            retrieval::load_artifact_detail(
                client,
                self.client.connection_string(),
                artifact_id,
                include_segments,
            )
        })
    }
}

impl DerivedObjectSearchStore for PostgresRetrievalReadStore {
    fn load_object_by_id(&self, id: &str) -> StorageResult<Option<DerivedObjectSearchResult>> {
        self.client
            .with_client(|c| retrieval::load_object_by_id(c, self.client.connection_string(), id))
    }
    fn load_supporting_artifacts(
        &self,
        ids: &[String],
        limit: usize,
    ) -> StorageResult<Vec<SupportingArtifactSummary>> {
        self.client.with_client(|c| {
            retrieval::load_supporting_artifacts(c, self.client.connection_string(), ids, limit)
        })
    }
    fn search_objects(
        &self,
        filters: &ObjectSearchFilters,
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        self.client.with_client(|client| {
            retrieval::search_objects(client, self.client.connection_string(), filters, limit)
        })
    }

    fn search_objects_by_embedding(
        &self,
        filters: &ObjectSearchFilters,
        query_embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        self.client.with_client(|client| {
            retrieval::search_objects_by_embedding(
                client,
                self.client.connection_string(),
                filters,
                query_embedding,
                limit,
            )
        })
    }

    fn get_related_objects(
        &self,
        derived_object_id: &str,
        include_inactive: bool,
        limit: usize,
    ) -> StorageResult<Vec<GraphRelatedEntry>> {
        self.client.with_client(|client| {
            retrieval::get_related_objects(
                client,
                self.client.connection_string(),
                derived_object_id,
                include_inactive,
                limit,
            )
        })
    }
}

impl DerivedObjectLookupStore for PostgresRetrievalReadStore {
    fn load_active_objects_by_ids(
        &self,
        derived_object_ids: &[String],
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        self.client.with_client(|client| {
            retrieval::load_active_objects_by_ids(
                client,
                self.client.connection_string(),
                derived_object_ids,
            )
        })
    }

    fn load_active_objects_by_ids_for_artifact(
        &self,
        derived_object_ids: &[String],
        artifact_id: &str,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        self.client.with_client(|client| {
            retrieval::load_active_objects_by_ids_for_artifact(
                client,
                self.client.connection_string(),
                derived_object_ids,
                artifact_id,
            )
        })
    }

    fn load_object_by_id(
        &self,
        derived_object_id: &str,
    ) -> StorageResult<Option<DerivedObjectSearchResult>> {
        self.client.with_client(|client| {
            retrieval::load_object_by_id(client, self.client.connection_string(), derived_object_id)
        })
    }
}

impl CrossArtifactReadStore for PostgresRetrievalReadStore {
    fn find_related_by_candidate_keys(
        &self,
        exclude_artifact_id: Option<&str>,
        exclude_object_id: Option<&str>,
        candidate_keys: &[String],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        self.client.with_client(|client| {
            retrieval::find_related_by_candidate_keys(
                client,
                self.client.connection_string(),
                exclude_artifact_id,
                exclude_object_id,
                candidate_keys,
                limit,
            )
        })
    }

    fn find_related_by_embedding(
        &self,
        exclude_artifact_id: Option<&str>,
        exclude_object_id: Option<&str>,
        derived_object_type: DerivedObjectType,
        query_embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        self.client.with_client(|client| {
            retrieval::find_related_by_embedding(
                client,
                self.client.connection_string(),
                exclude_artifact_id,
                exclude_object_id,
                derived_object_type,
                query_embedding,
                limit,
            )
        })
    }
}

impl ReviewReadStore for PostgresRetrievalReadStore {
    fn list_review_candidates(
        &self,
        filters: &ReviewQueueFilters,
        limit: usize,
    ) -> StorageResult<Vec<ReviewCandidate>> {
        self.client.with_client(|client| {
            review::list_review_candidates(client, self.client.connection_string(), filters, limit)
        })
    }
}

impl ReviewWriteStore for PostgresRetrievalReadStore {
    fn record_review_decision(&self, decision: &NewReviewDecision) -> StorageResult<()> {
        self.client.with_client(|client| {
            review::record_review_decision(client, self.client.connection_string(), decision)
        })
    }

    fn retry_artifact_enrichment(&self, artifact_id: &str) -> StorageResult<String> {
        self.client.with_client(|client| {
            review::retry_artifact_enrichment(client, self.client.connection_string(), artifact_id)
        })
    }
}
