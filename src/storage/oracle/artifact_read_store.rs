use crate::config::OracleConfig;
use crate::db;
use crate::error::StorageResult;
use crate::storage::ArtifactReadStore;

use super::artifact;

pub struct OracleArtifactReadStore {
    config: OracleConfig,
}

impl OracleArtifactReadStore {
    pub fn new(config: OracleConfig) -> Self {
        Self { config }
    }
}

impl ArtifactReadStore for OracleArtifactReadStore {
    fn list_artifacts(&self) -> StorageResult<Vec<crate::storage::types::ArtifactListItem>> {
        let conn = db::connect(&self.config)?;
        artifact::list_artifacts(&conn)
    }

    fn list_artifacts_filtered(
        &self,
        filters: &crate::storage::types::ArtifactListFilters,
        limit: usize,
        offset: usize,
    ) -> StorageResult<Vec<crate::storage::types::ArtifactListItem>> {
        let conn = db::connect(&self.config)?;
        artifact::list_artifacts_filtered(&conn, filters, limit, offset)
    }

    fn get_timeline(
        &self,
        filters: &crate::storage::types::TimelineFilters,
        limit: usize,
        offset: usize,
    ) -> StorageResult<Vec<crate::storage::types::TimelineEntry>> {
        let conn = db::connect(&self.config)?;
        artifact::get_timeline(&conn, filters, limit, offset)
    }

    fn load_artifact_for_enrichment(
        &self,
        artifact_id: &str,
    ) -> StorageResult<Option<crate::storage::types::LoadedArtifactForEnrichment>> {
        let conn = db::connect(&self.config)?;
        artifact::load_artifact_for_enrichment(&conn, artifact_id)
    }
}
