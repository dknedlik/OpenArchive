use crate::storage::consolidation_store::{
    discover, enqueue, load_material, source_entities, storage_error, AttemptInput,
    ConsolidationMaterial, ConsolidationPage, ConsolidationQueries, ConsolidationSource,
    ConsolidationStore, ConsolidationWrite, EntityConsolidatePayload, PersistDossierOutcome,
    CANONICAL_ENTITY, RETIRE_DOSSIER, RETIRE_DOSSIER_EDGES,
};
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
        self.write_attempt(AttemptInput::Standard(&attempt))
            .map(|(result, _)| result.expect("standard derivation attempts are always executed"))
    }
}

impl OracleDerivedMetadataStore {
    fn write_attempt(
        &self,
        input: AttemptInput<'_>,
    ) -> StorageResult<(Option<DerivationWriteResult>, PersistDossierOutcome)> {
        let mut tx = begin_storage_tx(&self.config)?;

        let result = (|| {
            let attempt = match input.prepare(&mut OracleConsolidationQueries(&tx.conn))? {
                Ok(attempt) => attempt,
                Err(outcome) => {
                    return Ok((None, outcome));
                }
            };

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
                    && matches!(input, AttemptInput::Standard(_))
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

            Ok((
                Some(DerivationWriteResult {
                    derivation_run_id: attempt.run.derivation_run_id.clone(),
                    derived_object_ids,
                }),
                PersistDossierOutcome::Written,
            ))
        })();

        match result {
            Ok(result) => {
                tx.commit()?;
                Ok(result)
            }
            Err(error) => {
                if let Err(rollback_err) =
                    rollback_connection(&tx.conn, "failed derivation attempt")
                {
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

impl ConsolidationStore for OracleDerivedMetadataStore {
    fn discover_consolidation(
        &self,
        after: Option<&str>,
        min_memories: usize,
        max_memories: usize,
        limit: usize,
    ) -> StorageResult<ConsolidationPage> {
        let connection = crate::db::connect(&self.config)?;
        discover(
            &mut OracleConsolidationQueries(&connection),
            after,
            min_memories,
            max_memories,
            limit,
        )
    }

    fn load_consolidation_material(
        &self,
        entity_id: &str,
        max_memories: usize,
    ) -> StorageResult<Option<ConsolidationMaterial>> {
        let connection = crate::db::connect(&self.config)?;
        load_material(
            &mut OracleConsolidationQueries(&connection),
            entity_id,
            max_memories,
        )
    }

    fn entities_for_consolidation_source(
        &self,
        source: ConsolidationSource<'_>,
    ) -> StorageResult<Vec<String>> {
        let connection = crate::db::connect(&self.config)?;
        source_entities(&mut OracleConsolidationQueries(&connection), source)
    }

    fn schedule_consolidation(
        &self,
        payload: &EntityConsolidatePayload,
        min_memories: usize,
        max_memories: usize,
        force: bool,
    ) -> StorageResult<bool> {
        super::tx::in_transaction(&self.config, "enqueue consolidation", |conn| {
            let job = enqueue(
                &mut OracleConsolidationQueries(conn),
                payload,
                min_memories,
                max_memories,
                force,
            )?;
            let Some(job) = job else {
                return Ok(false);
            };
            super::job::insert_job(conn, &job)?;

            Ok(true)
        })
    }

    fn persist_dossier(
        &self,
        write: &ConsolidationWrite<'_>,
    ) -> StorageResult<PersistDossierOutcome> {
        self.write_attempt(AttemptInput::Dossier(write))
            .map(|(_, outcome)| outcome)
    }
}

struct OracleConsolidationQueries<'a>(&'a oracledb::Connection);

impl ConsolidationQueries for OracleConsolidationQueries<'_> {
    fn query<const N: usize>(
        &mut self,
        sql: &str,
        value: &str,
    ) -> StorageResult<Vec<[Option<String>; N]>> {
        let sql = sql
            .replace("@text_observed", "TO_CHAR(SYS_EXTRACT_UTC(COALESCE(a.ended_at, a.started_at, a.captured_at, m.created_at)), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9\"Z\"')")
            .replace("@id", ":id")
            .replace(
                "@fingerprint",
                "JSON_VALUE(d.object_json, '$.consolidation_fingerprint' RETURNING VARCHAR2(64))",
            )
            .replace("@time", "")
            .replace("@now", "SYSTIMESTAMP")
            .replace(
                "@text_m_from",
                "TO_CHAR(SYS_EXTRACT_UTC(m.valid_from), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9\"Z\"')",
            )
            .replace(
                "@text_m_to",
                "TO_CHAR(SYS_EXTRACT_UTC(m.valid_to), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9\"Z\"')",
            )
            .replace(
                "@text_l_from",
                "TO_CHAR(SYS_EXTRACT_UTC(l.valid_from), 'YYYY-MM-DD HH24:MI:SS.FF9')",
            )
            .replace(
                "@text_l_to",
                "TO_CHAR(SYS_EXTRACT_UTC(l.valid_to), 'YYYY-MM-DD HH24:MI:SS.FF9')",
            );
        let statement = super::read_statement(self.0, &sql)
            .map_err(|source| storage_error("prepare consolidation query", source))?;
        let rows = statement
            .query_named(&[("id", &value)])
            .map_err(|source| storage_error("query material", source))?;
        rows.map(|row| {
            let row = row.map_err(|source| storage_error("read query row", source))?;
            let mut values = std::array::from_fn(|_| None);
            for (index, value) in values.iter_mut().enumerate() {
                *value = row
                    .get(index)
                    .map_err(|source| storage_error("decode query row", source))?;
            }
            Ok(values)
        })
        .collect()
    }

    fn has_active_job(&mut self, entity_id: &str) -> StorageResult<bool> {
        let rows = self.query::<1>(
            "SELECT job_id FROM oa_enrichment_job WHERE
                CASE WHEN job_type = 'entity_consolidate' AND job_status IN ('pending', 'running', 'retryable')
                     THEN JSON_VALUE(payload_json, '$.entity_id' RETURNING VARCHAR2(128 CHAR)) END = @id",
            entity_id,
        )?;
        Ok(!rows.is_empty())
    }

    fn lock_entity(&mut self, entity_id: &str) -> StorageResult<bool> {
        Ok(!self.query::<1>(&format!(
            "SELECT derived_object_id FROM oa_derived_object WHERE derived_object_id = @id AND {CANONICAL_ENTITY} FOR UPDATE"
        ), entity_id)?.is_empty())
    }

    fn retire_dossier(&mut self, dossier_id: &str) -> StorageResult<()> {
        let object_sql = RETIRE_DOSSIER.replace("@id", ":id");
        self.0
            .execute_named(&object_sql, &[("id", &dossier_id)])
            .map_err(|source| storage_error("retire dossier", source))?;
        let sql = RETIRE_DOSSIER_EDGES
            .replace("@id", ":id")
            .replace("@now", "SYSTIMESTAMP");
        self.0
            .execute_named(&sql, &[("id", &dossier_id)])
            .map(|_| ())
            .map_err(|source| storage_error("retire dossier edges", source))
    }
}
