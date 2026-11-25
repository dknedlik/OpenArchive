use serde::de::DeserializeOwned;

use crate::config::OracleConfig;
use crate::db;
use crate::error::{StorageError, StorageResult};
use crate::storage::derivation_store::{
    DerivationWriteResult, DerivedMetadataWriteStore, WriteDerivationAttempt,
};
use crate::storage::enrichment_state_store::EnrichmentStateStore;
use crate::storage::types::{ArtifactExtractionResult, OriginKind, ReconciliationDecision};
use crate::storage::StorageTx;

use super::tx::{begin_storage_tx, in_transaction, rollback_connection};
use super::{artifact_link, derivation, read_statement};

pub struct OracleDerivedMetadataStore {
    config: OracleConfig,
}

impl OracleDerivedMetadataStore {
    pub fn new(config: OracleConfig) -> Self {
        Self { config }
    }
}

fn deserialize_json<T: DeserializeOwned>(json: &str, detail: String) -> StorageResult<T> {
    serde_json::from_str(json).map_err(|err| StorageError::InvalidDerivationWrite {
        detail: format!("{detail}: {err}"),
    })
}

fn load_json_row<T: DeserializeOwned>(
    conn: &oracledb::Connection,
    sql: &str,
    id: &str,
    label: &str,
) -> StorageResult<Option<T>> {
    match read_statement(conn, sql)
        .and_then(|statement| statement.query_row(&[&id]))
        .and_then(|row| row.get::<String>(0))
    {
        Ok(json) => {
            deserialize_json(&json, format!("failed to deserialize {label} {id}")).map(Some)
        }
        Err(source) if matches!(source.kind(), oracledb::ErrorKind::NoDataFound) => Ok(None),
        Err(source) => Err(derivation::derivation_db_error(
            "load enrichment state JSON",
            source,
        )),
    }
}

impl DerivedMetadataWriteStore for OracleDerivedMetadataStore {
    fn write_derivation_attempt(
        &self,
        attempt: WriteDerivationAttempt,
    ) -> StorageResult<DerivationWriteResult> {
        let mut tx = begin_storage_tx(&self.config)?;

        let result = (|| {
            // Serialize concurrent derivation attempts for the same artifact before
            // reading, retiring, or replacing its generation.
            if let Some(artifact_id) = attempt.run.artifact_id.as_deref() {
                derivation::lock_artifact_for_derivation(&tx.conn, artifact_id)?;
            }
            derivation::validate_derivation_attempt(&tx.conn, &attempt)?;
            let prev_inferred_link_ids =
                if let Some(artifact_id) = attempt.run.artifact_id.as_deref() {
                    derivation::supersede_active_inferred_derived_objects(&tx.conn, artifact_id)?
                } else {
                    Vec::new()
                };
            derivation::insert_derivation_run(&tx.conn, &attempt.run)?;

            let mut derived_object_ids = Vec::with_capacity(attempt.objects.len());
            let mut remapped_ids = std::collections::HashMap::<String, String>::new();
            for object_write in &attempt.objects {
                let object = &object_write.object;
                let resolved_id = derivation::resolve_derived_object(&tx.conn, object)?;
                if resolved_id != object.derived_object_id {
                    remapped_ids.insert(object.derived_object_id.clone(), resolved_id.clone());
                }
                derived_object_ids.push(resolved_id);
            }

            let mut actually_superseded = std::collections::HashSet::<String>::new();
            for superseded_id in &attempt.superseded_object_ids {
                if derivation::supersede_derived_object_by_id(&tx.conn, superseded_id)? {
                    actually_superseded.insert(superseded_id.clone());
                }
            }

            for support in &attempt.supports {
                let resolved_id = remapped_ids
                    .get(&support.derived_object_id)
                    .map(String::as_str)
                    .unwrap_or(support.derived_object_id.as_str());
                derivation::upsert_object_support(&tx.conn, support, resolved_id)?;
            }

            let mut resolved_links = Vec::with_capacity(attempt.archive_links.len());
            for (link_idx, link) in attempt.archive_links.iter().enumerate() {
                let source_object_id = remapped_ids
                    .get(&link.source_object_id)
                    .cloned()
                    .unwrap_or_else(|| link.source_object_id.clone());
                let target_object_id = remapped_ids
                    .get(&link.target_object_id)
                    .cloned()
                    .unwrap_or_else(|| link.target_object_id.clone());
                if source_object_id == target_object_id {
                    continue;
                }
                if link.link_type == crate::storage::types::ArchiveLinkType::Supersedes
                    && !actually_superseded.contains(&target_object_id)
                {
                    continue;
                }
                let mut resolved_link = link.clone();
                resolved_link.source_object_id = source_object_id;
                resolved_link.target_object_id = target_object_id;
                let persisted_link_id = derivation::insert_archive_link(
                    &tx.conn,
                    &resolved_link,
                    OriginKind::Inferred,
                )?;
                if let Some(artifact_id) = attempt.run.artifact_id.as_deref() {
                    if resolved_link.link_type != crate::storage::types::ArchiveLinkType::Supersedes
                    {
                        let lsup_id = format!("lsup-{}-{link_idx}", attempt.run.derivation_run_id);
                        derivation::upsert_inferred_link_support(
                            &tx.conn,
                            &lsup_id,
                            &persisted_link_id,
                            artifact_id,
                            &attempt.run.derivation_run_id,
                        )?;
                    }
                }
                resolved_link.archive_link_id = persisted_link_id;
                resolved_links.push(resolved_link);
            }
            derivation::retire_unsupported_inferred_links(&tx.conn, &prev_inferred_link_ids)?;
            artifact_link::sync_reconcile_links_for_archive_links(&tx.conn, &resolved_links)?;

            if let Some(embed_job) = attempt.embed_job.as_ref().and_then(|job| {
                crate::storage::derivation_store::rewrite_embed_job_for_resolved_ids(
                    job,
                    &remapped_ids,
                )
            }) {
                super::job::insert_job(&tx.conn, &embed_job)?;
            }

            if let Some(artifact_id) = attempt.run.artifact_id.as_deref() {
                super::job::recompute_artifact_enrichment_status(&tx.conn, artifact_id)?;
            }

            Ok(DerivationWriteResult {
                derivation_run_id: attempt.run.derivation_run_id.clone(),
                derived_object_ids,
            })
        })();

        match result {
            Ok(result) => {
                tx.commit()?;
                Ok(result)
            }
            Err(error) => {
                if let Err(rollback_err) = rollback_connection(
                    &tx.conn,
                    format!(
                        "failed derivation attempt {}",
                        attempt.run.derivation_run_id
                    ),
                ) {
                    log::error!("{rollback_err:#}");
                }
                Err(error)
            }
        }
    }
}

impl EnrichmentStateStore for OracleDerivedMetadataStore {
    fn save_extraction_result(&self, result: &ArtifactExtractionResult) -> StorageResult<()> {
        let result_json = serde_json::to_string(result).expect("extraction result serializable");
        in_transaction(&self.config, "save extraction result", |conn| {
            // Direct UPDATE/INSERT binds support CLOB payloads >4 KB (unlike MERGE SELECT FROM dual).
            let update = || {
                conn.execute(
                    "UPDATE oa_artifact_extraction_result
                     SET pipeline_name = :1, pipeline_version = :2, result_json = :3
                     WHERE extraction_result_id = :4",
                    &[
                        &result.pipeline_name,
                        &result.pipeline_version,
                        &result_json,
                        &result.extraction_result_id,
                    ],
                )
            };
            let map_error =
                |source| derivation::derivation_db_error("save extraction result", source);
            if update().map_err(map_error)?.rows_affected() == 0 {
                match conn.execute(
                    "INSERT INTO oa_artifact_extraction_result
                     (extraction_result_id, artifact_id, job_id, pipeline_name, pipeline_version, result_json)
                     VALUES (:1, :2, :3, :4, :5, :6)",
                    &[
                        &result.extraction_result_id,
                        &result.artifact_id,
                        &result.job_id,
                        &result.pipeline_name,
                        &result.pipeline_version,
                        &result_json,
                    ],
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

    fn load_extraction_result(
        &self,
        extraction_result_id: &str,
    ) -> StorageResult<Option<ArtifactExtractionResult>> {
        let conn = db::connect(&self.config)?;
        load_json_row(
            &conn,
            "SELECT result_json
             FROM oa_artifact_extraction_result
             WHERE extraction_result_id = :1",
            extraction_result_id,
            "extraction result",
        )
    }

    fn save_reconciliation_decisions(
        &self,
        decisions: &[ReconciliationDecision],
    ) -> StorageResult<()> {
        if decisions.is_empty() {
            return Ok(());
        }
        in_transaction(&self.config, "save reconciliation decisions", |conn| {
            let map_error =
                |source| derivation::derivation_db_error("save reconciliation decision", source);
            for decision in decisions {
                let decision_kind = serde_json::to_string(&decision.decision_kind)
                    .expect("decision kind serializable");
                let decision_json = serde_json::to_string(decision).expect("decision serializable");
                let update = || {
                    conn.execute(
                        "UPDATE oa_reconciliation_decision
                         SET rationale = :1, decision_json = :2
                         WHERE reconciliation_decision_id = :3",
                        &[
                            &decision.rationale,
                            &decision_json,
                            &decision.reconciliation_decision_id,
                        ],
                    )
                };
                if update().map_err(map_error)?.rows_affected() == 0 {
                    match conn.execute(
                        "INSERT INTO oa_reconciliation_decision
                         (reconciliation_decision_id, artifact_id, job_id, extraction_result_id,
                          pipeline_name, pipeline_version, decision_kind, target_kind, target_key,
                          matched_object_id, rationale, decision_json)
                         VALUES (:1, :2, :3, :4, :5, :6, :7, :8, :9, :10, :11, :12)",
                        &[
                            &decision.reconciliation_decision_id,
                            &decision.artifact_id,
                            &decision.job_id,
                            &decision.extraction_result_id,
                            &decision.pipeline_name,
                            &decision.pipeline_version,
                            &decision_kind,
                            &decision.target_kind,
                            &decision.target_key,
                            &decision.matched_object_id,
                            &decision.rationale,
                            &decision_json,
                        ],
                    ) {
                        Ok(_) => {}
                        Err(source) if source.db_error_code() == Some(1) => {
                            update().map_err(map_error)?;
                        }
                        Err(source) => return Err(map_error(source)),
                    }
                }
            }
            Ok(())
        })
    }

    fn load_reconciliation_decisions(
        &self,
        extraction_result_id: &str,
    ) -> StorageResult<Vec<ReconciliationDecision>> {
        let conn = db::connect(&self.config)?;
        let map_error =
            |source| derivation::derivation_db_error("load reconciliation decisions", source);
        let rows = read_statement(
            &conn,
            "SELECT decision_json
             FROM oa_reconciliation_decision
             WHERE extraction_result_id = :1
             ORDER BY reconciliation_decision_id",
        )
        .and_then(|statement| statement.query(&[&extraction_result_id]))
        .map_err(map_error)?;
        let mut decisions = Vec::new();
        for row_result in rows {
            let row = row_result.map_err(map_error)?;
            let decision_json = row.get::<String>(0).map_err(map_error)?;
            decisions.push(deserialize_json(
                &decision_json,
                format!(
                    "failed to deserialize reconciliation decision for extraction result {extraction_result_id}"
                ),
            )?);
        }
        Ok(decisions)
    }
}
