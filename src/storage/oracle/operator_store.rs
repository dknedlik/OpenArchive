use crate::config::OracleConfig;
use crate::db;
use crate::error::StorageError;
use crate::storage::{
    ArchiveStatusSnapshot, ArtifactEnrichmentCount, ArtifactSourceCount, EnrichmentJobCount,
    EnrichmentStatus, JobStatus, OperatorStore, SourceType,
};

pub struct OracleOperatorStore {
    config: OracleConfig,
}

impl OracleOperatorStore {
    pub fn new(config: OracleConfig) -> Self {
        Self { config }
    }
}

impl OperatorStore for OracleOperatorStore {
    fn load_archive_status(&self) -> crate::error::StorageResult<ArchiveStatusSnapshot> {
        let conn = db::connect(&self.config)?;
        let artifact_count = super::read_statement(&conn, "SELECT COUNT(*) FROM oa_artifact")
            .and_then(|statement| statement.query_row(&[]))
            .and_then(|row| row.get::<i64>(0))
            .map_err(|source| StorageError::ListArtifacts {
                source: Box::new(source),
            })?;

        let source_rows = super::read_statement(
            &conn,
            "SELECT source_type, COUNT(*), \
             TO_CHAR(SYS_EXTRACT_UTC(MIN(COALESCE(started_at, ended_at, created_at_source, captured_at))), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9\"Z\"'), \
             TO_CHAR(SYS_EXTRACT_UTC(MAX(COALESCE(ended_at, started_at, created_at_source, captured_at))), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9\"Z\"'), \
             TO_CHAR(SYS_EXTRACT_UTC(MAX(captured_at)), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9\"Z\"') \
             FROM oa_artifact \
             GROUP BY source_type \
             ORDER BY source_type",
        )
        .and_then(|statement| statement.query(&[]))
        .map_err(|source| StorageError::ListArtifacts {
            source: Box::new(source),
        })?;
        let mut artifacts_by_source = Vec::new();
        for row_result in source_rows {
            let row = row_result.map_err(|source| StorageError::ListArtifacts {
                source: Box::new(source),
            })?;
            let source_type: String = row.get(0).map_err(|source| StorageError::ListArtifacts {
                source: Box::new(source),
            })?;
            let count: i64 = row.get(1).map_err(|source| StorageError::ListArtifacts {
                source: Box::new(source),
            })?;
            artifacts_by_source.push(ArtifactSourceCount {
                earliest_at: row.get(2).map_err(|source| StorageError::ListArtifacts {
                    source: Box::new(source),
                })?,
                latest_at: row.get(3).map_err(|source| StorageError::ListArtifacts {
                    source: Box::new(source),
                })?,
                latest_captured_at: row.get(4).map_err(|source| StorageError::ListArtifacts {
                    source: Box::new(source),
                })?,
                source_type: SourceType::parse(&source_type).ok_or_else(|| {
                    StorageError::InvalidStatusRead {
                        detail: format!("invalid source_type in status snapshot: {source_type}"),
                    }
                })?,
                count: usize::try_from(count).map_err(|_| StorageError::InvalidStatusRead {
                    detail: format!("invalid artifact count in status snapshot: {count}"),
                })?,
            });
        }

        let enrichment_rows = super::read_statement(
            &conn,
            "SELECT enrichment_status, COUNT(*) \
             FROM oa_artifact \
             GROUP BY enrichment_status \
             ORDER BY enrichment_status",
        )
        .and_then(|statement| statement.query(&[]))
        .map_err(|source| StorageError::ListArtifacts {
            source: Box::new(source),
        })?;
        let mut artifacts_by_enrichment_status = Vec::new();
        for row_result in enrichment_rows {
            let row = row_result.map_err(|source| StorageError::ListArtifacts {
                source: Box::new(source),
            })?;
            let enrichment_status: String =
                row.get(0).map_err(|source| StorageError::ListArtifacts {
                    source: Box::new(source),
                })?;
            let count: i64 = row.get(1).map_err(|source| StorageError::ListArtifacts {
                source: Box::new(source),
            })?;
            artifacts_by_enrichment_status.push(ArtifactEnrichmentCount {
                enrichment_status: EnrichmentStatus::parse(&enrichment_status).ok_or_else(
                    || StorageError::InvalidStatusRead {
                        detail: format!(
                            "invalid enrichment_status in status snapshot: {enrichment_status}"
                        ),
                    },
                )?,
                count: usize::try_from(count).map_err(|_| StorageError::InvalidStatusRead {
                    detail: format!("invalid enrichment count in status snapshot: {count}"),
                })?,
            });
        }

        let job_rows = super::read_statement(
            &conn,
            "SELECT job_status, COUNT(*) \
             FROM oa_enrichment_job \
             GROUP BY job_status \
             ORDER BY job_status",
        )
        .and_then(|statement| statement.query(&[]))
        .map_err(|source| StorageError::ListArtifacts {
            source: Box::new(source),
        })?;
        let mut jobs_by_status = Vec::new();
        for row_result in job_rows {
            let row = row_result.map_err(|source| StorageError::ListArtifacts {
                source: Box::new(source),
            })?;
            let job_status: String = row.get(0).map_err(|source| StorageError::ListArtifacts {
                source: Box::new(source),
            })?;
            let count: i64 = row.get(1).map_err(|source| StorageError::ListArtifacts {
                source: Box::new(source),
            })?;
            jobs_by_status.push(EnrichmentJobCount {
                job_status: JobStatus::parse(&job_status).ok_or_else(|| {
                    StorageError::InvalidStatusRead {
                        detail: format!("invalid job_status in status snapshot: {job_status}"),
                    }
                })?,
                count: usize::try_from(count).map_err(|_| StorageError::InvalidStatusRead {
                    detail: format!("invalid job count in status snapshot: {count}"),
                })?,
            });
        }

        Ok(ArchiveStatusSnapshot {
            artifact_count: usize::try_from(artifact_count).map_err(|_| {
                StorageError::InvalidStatusRead {
                    detail: format!(
                        "invalid total artifact count in status snapshot: {artifact_count}"
                    ),
                }
            })?,
            artifacts_by_source,
            artifacts_by_enrichment_status,
            jobs_by_status,
        })
    }
}
