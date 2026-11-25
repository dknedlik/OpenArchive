use oracledb::Connection;

use crate::config::OracleConfig;
use crate::db;
use crate::error::{StorageError, StorageResult};
use crate::storage::review_read_store::{
    NewReviewDecision, ReviewCandidate, ReviewItemKind, ReviewQueueFilters, ReviewReadStore,
    ReviewWriteStore,
};
use crate::storage::types::{
    ArtifactExtractPayload, DerivedObjectType, EnrichmentStatus, EnrichmentTier, JobStatus,
    JobType, NewEnrichmentJob, SourceType,
};

use super::derivation::derivation_db_error;
use super::job;
use super::tx::in_transaction;
use super::{invalid_write, new_id, optional_row};

/// Reads the review queue and records review and retry actions in Oracle.
pub struct OracleReviewStore {
    config: OracleConfig,
}

impl OracleReviewStore {
    pub fn new(config: OracleConfig) -> Self {
        Self { config }
    }
}

impl ReviewReadStore for OracleReviewStore {
    fn list_review_candidates(
        &self,
        filters: &ReviewQueueFilters,
        limit: usize,
    ) -> StorageResult<Vec<ReviewCandidate>> {
        let fetch_limit = i64::try_from(limit).map_err(|_| {
            invalid_write(format!("review limit {limit} exceeds the supported range"))
        })?;
        let conn = db::connect(&self.config)?;
        let mut candidates = Vec::new();
        for (kind, sql) in REVIEW_QUERIES {
            if filters
                .kinds
                .as_ref()
                .is_some_and(|kinds| !kinds.is_empty() && !kinds.contains(&kind))
            {
                continue;
            }
            // Re-executing a cached candidate cursor can raise ORA-01002 in beta.6.
            let rows = conn
                .statement(sql)
                .and_then(|builder| builder.exclude_from_cache().build())
                .and_then(|statement| statement.query(&[&fetch_limit]))
                .map_err(review_read_error)?;
            for row in rows {
                candidates.push(decode_candidate(kind, row.map_err(review_read_error)?)?);
            }
        }
        Ok(candidates)
    }
}

impl ReviewWriteStore for OracleReviewStore {
    fn record_review_decision(&self, decision: &NewReviewDecision) -> StorageResult<()> {
        in_transaction(&self.config, "record review decision", |conn| {
            let binds: &[(&str, &dyn oracledb::ToDbValue)] = &[
                ("id", &decision.review_decision_id),
                ("item_id", &decision.item_id),
                ("item_kind", &decision.item_kind.as_str()),
                ("artifact_id", &decision.artifact_id),
                ("object_id", &decision.derived_object_id),
                ("status", &decision.decision_status.as_str()),
                ("note", &decision.note_text),
                ("decided_by", &decision.decided_by),
            ];
            let update = || {
                conn.execute_named(
                    "UPDATE oa_review_decision
                     SET item_id = :item_id, item_kind = :item_kind, artifact_id = :artifact_id,
                         derived_object_id = :object_id, decision_status = :status, note_text = :note,
                         decided_by = :decided_by
                     WHERE review_decision_id = :id",
                    binds,
                )
            };
            let map_error = |source| derivation_db_error("record review decision", source);
            if update().map_err(map_error)?.rows_affected() == 0 {
                match conn.execute_named(
                    "INSERT INTO oa_review_decision
                     (review_decision_id, item_id, item_kind, artifact_id, derived_object_id,
                      decision_status, note_text, decided_by)
                     VALUES (:id, :item_id, :item_kind, :artifact_id, :object_id, :status, :note, :decided_by)",
                    binds,
                ) {
                    Ok(_) => {}
                    Err(source) if source.db_error_code() == Some(1) => {
                        update().map_err(map_error)?;
                    }
                    Err(source) => return Err(map_error(source)),
                }
            }
            Ok(())
        })
    }

    fn retry_artifact_enrichment(&self, artifact_id: &str) -> StorageResult<String> {
        in_transaction(&self.config, "retry artifact enrichment", |conn| {
            retry_artifact(conn, artifact_id)
        })
    }
}

const REVIEW_QUERIES: [(ReviewItemKind, &str); 4] = [
    (
        ReviewItemKind::ArtifactNeedsAttention,
        "SELECT a.artifact_id, a.source_type,
             TO_CHAR(SYS_EXTRACT_UTC(a.captured_at), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9\"Z\"'),
             a.title, a.enrichment_status
      FROM oa_artifact a
      WHERE a.enrichment_status IN ('partial', 'failed')
        AND NOT EXISTS (
            SELECT 1 FROM oa_review_decision rd
            WHERE rd.item_id = 'review:artifact_needs_attention:' || a.artifact_id
              AND rd.decision_status IN ('dismissed', 'resolved')
        )
      ORDER BY a.captured_at DESC, a.artifact_id ASC
      FETCH FIRST :1 ROWS ONLY",
    ),
    (
        ReviewItemKind::ArtifactMissingSummary,
        "SELECT a.artifact_id, a.source_type,
             TO_CHAR(SYS_EXTRACT_UTC(a.captured_at), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9\"Z\"'),
             a.title, a.enrichment_status
      FROM oa_artifact a
      WHERE a.enrichment_status IN ('completed', 'partial')
        AND NOT EXISTS (
            SELECT 1 FROM oa_review_decision rd
            WHERE rd.item_id = 'review:artifact_missing_summary:' || a.artifact_id
              AND rd.decision_status IN ('dismissed', 'resolved')
        )
        AND NOT EXISTS (
            SELECT 1 FROM oa_derived_object d
            WHERE d.artifact_id = a.artifact_id AND d.derived_object_type = 'summary'
              AND d.object_status = 'active'
        )
      ORDER BY a.captured_at DESC, a.artifact_id ASC
      FETCH FIRST :1 ROWS ONLY",
    ),
    (
        ReviewItemKind::ObjectLowConfidence,
        "SELECT a.artifact_id, a.source_type,
             TO_CHAR(SYS_EXTRACT_UTC(a.captured_at), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9\"Z\"'),
             d.title, d.derived_object_id, d.derived_object_type, d.body_text, d.confidence_score
      FROM oa_derived_object d
      JOIN oa_artifact a ON a.artifact_id = d.artifact_id
      WHERE d.object_status = 'active' AND d.confidence_score < 0.60
        AND NOT EXISTS (
            SELECT 1 FROM oa_review_decision rd
            WHERE rd.item_id = 'review:object_low_confidence:' || d.derived_object_id
              AND rd.decision_status IN ('dismissed', 'resolved')
        )
      ORDER BY d.confidence_score ASC, a.captured_at DESC, d.derived_object_id ASC
      FETCH FIRST :1 ROWS ONLY",
    ),
    (
        ReviewItemKind::CandidateKeyCollision,
        "WITH collided_keys AS (
          SELECT candidate_key, COUNT(DISTINCT artifact_id) artifact_count
          FROM oa_derived_object
          WHERE object_status = 'active' AND candidate_key IS NOT NULL
          GROUP BY candidate_key
          HAVING COUNT(DISTINCT artifact_id) > 1
      )
      SELECT a.artifact_id, a.source_type,
             TO_CHAR(SYS_EXTRACT_UTC(a.captured_at), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9\"Z\"'),
             d.title, d.derived_object_id, d.derived_object_type, d.body_text,
             d.candidate_key, ck.artifact_count
      FROM collided_keys ck
      JOIN oa_derived_object d ON d.candidate_key = ck.candidate_key
      JOIN oa_artifact a ON a.artifact_id = d.artifact_id
      WHERE d.object_status = 'active'
        AND NOT EXISTS (
            SELECT 1 FROM oa_review_decision rd
            WHERE rd.item_id = 'review:candidate_key_collision:' || d.derived_object_id
              AND rd.decision_status IN ('dismissed', 'resolved')
        )
      ORDER BY ck.artifact_count DESC, a.captured_at DESC, d.derived_object_id ASC
      FETCH FIRST :1 ROWS ONLY",
    ),
];

fn decode_candidate(kind: ReviewItemKind, row: oracledb::Row) -> StorageResult<ReviewCandidate> {
    let artifact_id: String = row.get(0).map_err(review_read_error)?;
    let mut candidate = ReviewCandidate {
        kind,
        source_type: parse_source_type(&artifact_id, row.get(1).map_err(review_read_error)?)?,
        artifact_id,
        captured_at: row.get(2).map_err(review_read_error)?,
        title: row.get(3).map_err(review_read_error)?,
        derived_object_id: None,
        derived_object_type: None,
        body_text: None,
        candidate_key: None,
        enrichment_status: None,
        confidence_score: None,
        related_artifact_count: None,
    };

    if matches!(
        kind,
        ReviewItemKind::ArtifactNeedsAttention | ReviewItemKind::ArtifactMissingSummary
    ) {
        let value: String = row.get(4).map_err(review_read_error)?;
        candidate.enrichment_status = Some(EnrichmentStatus::parse(&value).ok_or_else(|| {
            StorageError::InvalidEnrichmentStatus {
                artifact_id: candidate.artifact_id.clone(),
                value,
            }
        })?);
    } else {
        candidate.derived_object_id = Some(row.get(4).map_err(review_read_error)?);
        let value: String = row.get(5).map_err(review_read_error)?;
        candidate.derived_object_type =
            Some(DerivedObjectType::parse(&value).ok_or_else(|| {
                StorageError::InvalidDerivedObjectType {
                    artifact_id: candidate.artifact_id.clone(),
                    value,
                }
            })?);
        candidate.body_text = row.get(6).map_err(review_read_error)?;
        if kind == ReviewItemKind::ObjectLowConfidence {
            candidate.confidence_score = row.get(7).map_err(review_read_error)?;
        } else {
            candidate.candidate_key = row.get(7).map_err(review_read_error)?;
            let count: i64 = row.get(8).map_err(review_read_error)?;
            candidate.related_artifact_count = Some(usize::try_from(count).map_err(|_| {
                invalid_write(format!(
                    "candidate key collision artifact count {count} exceeds usize range"
                ))
            })?);
        }
    }
    Ok(candidate)
}

fn retry_artifact(conn: &Connection, artifact_id: &str) -> StorageResult<String> {
    let row = optional_row(
        conn,
        "SELECT import_id, source_type FROM oa_artifact WHERE artifact_id = :1 FOR UPDATE",
        &[&artifact_id],
        "lock artifact for retry",
    )?
    .ok_or_else(|| invalid_write(format!("artifact {artifact_id} not found for retry")))?;
    let import_id: Option<String> = row.get(0).map_err(review_read_error)?;
    let source_type = parse_source_type(artifact_id, row.get(1).map_err(review_read_error)?)?;
    let Some(import_id) = import_id.filter(|_| source_type != SourceType::McpLive) else {
        return Err(invalid_write(format!(
            "artifact {artifact_id} has no retryable import payload and cannot be re-extracted"
        )));
    };

    let active_jobs: i64 = super::read_statement(
        conn,
        "SELECT COUNT(*) FROM oa_enrichment_job
         WHERE artifact_id = :1 AND job_status IN ('pending', 'running', 'retryable')",
    )
    .and_then(|statement| statement.query_row(&[&artifact_id]))
    .and_then(|row| row.get(0))
    .map_err(|source| derivation_db_error("count active jobs before retry", source))?;
    if active_jobs > 0 {
        return Err(invalid_write(format!(
            "artifact {artifact_id} already has active enrichment work"
        )));
    }

    let job_id = new_id("job");
    job::insert_job(
        conn,
        &NewEnrichmentJob {
            job_id: job_id.clone(),
            artifact_id: Some(artifact_id.to_string()),
            job_type: JobType::ArtifactExtract,
            enrichment_tier: EnrichmentTier::Default,
            spawned_by_job_id: None,
            job_status: JobStatus::Pending,
            max_attempts: 3,
            priority_no: 100,
            required_capabilities: vec!["text".to_string()],
            payload_json: ArtifactExtractPayload::new_v1(
                artifact_id,
                &import_id,
                source_type,
                None,
                Vec::new(),
                Vec::new(),
            )
            .to_json(),
        },
    )?;
    job::recompute_artifact_enrichment_status(conn, artifact_id)?;
    Ok(job_id)
}

fn parse_source_type(artifact_id: &str, value: String) -> StorageResult<SourceType> {
    SourceType::parse(&value).ok_or_else(|| StorageError::InvalidSourceType {
        artifact_id: artifact_id.to_string(),
        value,
    })
}

fn review_read_error(source: oracledb::Error) -> StorageError {
    derivation_db_error("read review candidate or artifact", source)
}
