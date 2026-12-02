pub mod artifact_detail;
pub mod artifacts;
pub mod context_pack;
pub mod imports;
pub mod retrieval;
pub mod review;
pub mod search;
pub mod subject_context;
pub mod writeback;

use std::sync::Arc;

use crate::config::ConsolidationConfig;
use crate::embedding::EmbeddingProvider;
use crate::object_store::ObjectStore;
use crate::storage::{
    ArchiveRetrievalStore, ArchiveSearchReadStore, ArtifactDetailReadStore, ArtifactReadStore,
    ConsolidationStore, CrossArtifactReadStore, DerivedObjectSearchStore, ImportWriteStore,
    OperatorStore, ReviewStore, WritebackOptions, WritebackStore,
};

pub struct ArchiveApplication {
    pub operator_store: Option<Arc<dyn OperatorStore + Send + Sync>>,
    pub artifacts: artifacts::ArtifactQueryService,
    pub imports: imports::ImportApplicationService,
    pub retrieval: Arc<dyn retrieval::ArchiveRetrievalServiceApi>,
    pub search: Option<search::ArchiveSearchService>,
    pub artifact_detail: Option<artifact_detail::ArtifactDetailService>,
    pub context_pack: Option<context_pack::ContextPackService>,
    pub object_search: Option<search::ObjectSearchService>,
    pub subject_context: Option<subject_context::SubjectContextService>,
    pub review: Option<review::ReviewService>,
    pub writeback: Option<writeback::WritebackService>,
}

pub struct ArchiveApplicationDeps {
    pub operator_store: Option<Arc<dyn OperatorStore + Send + Sync>>,
    pub import_store: Arc<dyn ImportWriteStore + Send + Sync>,
    pub read_store: Arc<dyn ArtifactReadStore + Send + Sync>,
    pub retrieval_store: Arc<dyn ArchiveRetrievalStore + Send + Sync>,
    pub search_read_store: Option<Arc<dyn ArchiveSearchReadStore + Send + Sync>>,
    pub artifact_detail_store: Option<Arc<dyn ArtifactDetailReadStore + Send + Sync>>,
    pub cross_artifact_store: Option<Arc<dyn CrossArtifactReadStore + Send + Sync>>,
    pub object_search_store: Option<Arc<dyn DerivedObjectSearchStore + Send + Sync>>,
    pub review_store: Option<Arc<dyn ReviewStore + Send + Sync>>,
    pub object_search_embedding_provider: Option<Arc<dyn EmbeddingProvider>>,
    pub object_store: Arc<dyn ObjectStore + Send + Sync>,
    pub writeback_store: Option<Arc<dyn WritebackStore + Send + Sync>>,
    pub writeback_options: WritebackOptions,
    pub consolidation_store: Option<Arc<dyn ConsolidationStore>>,
}

impl ArchiveApplication {
    pub fn require_operator_store(
        &self,
    ) -> crate::error::StorageResult<&(dyn OperatorStore + Send + Sync)> {
        self.operator_store
            .as_deref()
            .ok_or(crate::error::StorageError::ServiceUnavailable {
                service_name: "operator_store",
            })
    }

    pub fn require_search(&self) -> crate::error::StorageResult<&search::ArchiveSearchService> {
        self.search
            .as_ref()
            .ok_or(crate::error::StorageError::ServiceUnavailable {
                service_name: "search",
            })
    }

    pub fn require_object_search(
        &self,
    ) -> crate::error::StorageResult<&search::ObjectSearchService> {
        self.object_search
            .as_ref()
            .ok_or(crate::error::StorageError::ServiceUnavailable {
                service_name: "object_search",
            })
    }

    pub fn require_subject_context(
        &self,
    ) -> crate::error::StorageResult<&subject_context::SubjectContextService> {
        self.subject_context
            .as_ref()
            .ok_or(crate::error::StorageError::ServiceUnavailable {
                service_name: "subject_context",
            })
    }

    pub fn require_artifact_detail(
        &self,
    ) -> crate::error::StorageResult<&artifact_detail::ArtifactDetailService> {
        self.artifact_detail
            .as_ref()
            .ok_or(crate::error::StorageError::ServiceUnavailable {
                service_name: "artifact_detail",
            })
    }

    pub fn require_context_pack(
        &self,
    ) -> crate::error::StorageResult<&context_pack::ContextPackService> {
        self.context_pack
            .as_ref()
            .ok_or(crate::error::StorageError::ServiceUnavailable {
                service_name: "context_pack",
            })
    }

    pub fn require_review(&self) -> crate::error::StorageResult<&review::ReviewService> {
        self.review
            .as_ref()
            .ok_or(crate::error::StorageError::ServiceUnavailable {
                service_name: "review",
            })
    }

    pub fn require_writeback(&self) -> crate::error::StorageResult<&writeback::WritebackService> {
        self.writeback
            .as_ref()
            .ok_or(crate::error::StorageError::ServiceUnavailable {
                service_name: "writeback",
            })
    }

    pub fn new(deps: ArchiveApplicationDeps) -> Self {
        let ArchiveApplicationDeps {
            operator_store,
            import_store,
            read_store,
            retrieval_store,
            search_read_store,
            artifact_detail_store,
            cross_artifact_store,
            object_search_store,
            review_store,
            object_search_embedding_provider,
            object_store,
            writeback_store,
            writeback_options,
            consolidation_store,
        } = deps;
        let context_pack = match (artifact_detail_store.clone(), cross_artifact_store) {
            (Some(cp), Some(ca)) => Some(
                context_pack::ContextPackService::with_cross_artifact_store(cp, ca),
            ),
            (Some(cp), None) => Some(context_pack::ContextPackService::new(cp)),
            _ => None,
        };
        Self {
            operator_store,
            artifacts: artifacts::ArtifactQueryService::new(read_store),
            imports: imports::ImportApplicationService::new(import_store, object_store),
            retrieval: Arc::new(retrieval::ArchiveRetrievalService::new(retrieval_store)),
            search: search_read_store.map(|store| match object_search_store.clone() {
                Some(object_store) => search::ArchiveSearchService::with_semantic_fallback(
                    store,
                    object_store,
                    object_search_embedding_provider.clone(),
                ),
                None => search::ArchiveSearchService::new(store),
            }),
            artifact_detail: artifact_detail_store.map(artifact_detail::ArtifactDetailService::new),
            context_pack,
            object_search: object_search_store.clone().map(|store| {
                search::ObjectSearchService::new(store, object_search_embedding_provider.clone())
            }),
            subject_context: object_search_store.map(|store| {
                subject_context::SubjectContextService::new(
                    store,
                    object_search_embedding_provider.clone(),
                )
            }),
            review: review_store.map(review::ReviewService::new),
            writeback: writeback_store.map(|store| {
                let config = ConsolidationConfig::from_env().unwrap_or_default();
                writeback::WritebackService::with_consolidation(
                    store,
                    writeback_options,
                    consolidation_store,
                    config,
                )
            }),
        }
    }
}
