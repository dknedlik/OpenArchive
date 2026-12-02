use crate::storage::consolidation_store::{
    discover, enqueue, load_material, source_entities, storage_error, AttemptInput,
    ConsolidationMaterial, ConsolidationPage, ConsolidationQueries, ConsolidationSource,
    ConsolidationStore, ConsolidationWrite, EntityConsolidatePayload, PersistDossierOutcome,
    CANONICAL_ENTITY, RETIRE_DOSSIER, RETIRE_DOSSIER_EDGES,
};
use serde::de::DeserializeOwned;

use crate::config::PostgresConfig;
use crate::error::StorageResult;
use crate::postgres_db;
use crate::storage::derivation_store::{
    DerivationWriteResult, DerivedMetadataWriteStore, WriteDerivationAttempt,
};
use crate::storage::enrichment_state_store::EnrichmentStateStore;
use crate::storage::types::{ArtifactExtractionResult, ReconciliationDecision};

use super::tx::{begin_transaction, commit_transaction, rollback_transaction, storage_db_error};
use super::{artifact_link, derivation};

pub struct PostgresDerivedMetadataStore {
    config: PostgresConfig,
}

impl PostgresDerivedMetadataStore {
    pub fn new(config: PostgresConfig) -> Self {
        Self { config }
    }
}

fn deserialize_json<T: DeserializeOwned>(json: &str, detail: String) -> StorageResult<T> {
    serde_json::from_str(json).map_err(|err| crate::error::StorageError::InvalidDerivationWrite {
        detail: format!("{detail}: {err}"),
    })
}

fn load_json_record<T: DeserializeOwned>(
    client: &mut postgres::Client,
    connection_string: &str,
    sql: &str,
    record_id: &str,
    record_label: &str,
) -> StorageResult<Option<T>> {
    let row = client
        .query_opt(sql, &[&record_id])
        .map_err(|source| storage_db_error(connection_string, source))?;
    row.map(|row| {
        deserialize_json::<T>(
            &row.get::<_, String>(0),
            format!("failed to deserialize {record_label} {record_id}"),
        )
    })
    .transpose()
}

impl EnrichmentStateStore for PostgresDerivedMetadataStore {
    fn save_extraction_result(&self, result: &ArtifactExtractionResult) -> StorageResult<()> {
        let mut client = postgres_db::connect(&self.config)?;
        client
            .execute(
                "INSERT INTO oa_artifact_extraction_result
                 (extraction_result_id, artifact_id, job_id, pipeline_name, pipeline_version, result_json)
                 VALUES ($1, $2, $3, $4, $5, $6::text::jsonb)
                 ON CONFLICT (extraction_result_id) DO UPDATE
                 SET result_json = EXCLUDED.result_json,
                     pipeline_name = EXCLUDED.pipeline_name,
                     pipeline_version = EXCLUDED.pipeline_version",
                &[
                    &result.extraction_result_id,
                    &result.artifact_id,
                    &result.job_id,
                    &result.pipeline_name,
                    &result.pipeline_version,
                    &serde_json::to_string(result).expect("extraction result serializable"),
                ],
            )
            .map_err(|source| storage_db_error(&self.config.connection_string, source))?;
        Ok(())
    }

    fn load_extraction_result(
        &self,
        extraction_result_id: &str,
    ) -> StorageResult<Option<ArtifactExtractionResult>> {
        let mut client = postgres_db::connect(&self.config)?;
        load_json_record(
            &mut client,
            &self.config.connection_string,
            "SELECT result_json::text
             FROM oa_artifact_extraction_result
             WHERE extraction_result_id = $1",
            extraction_result_id,
            "extraction result",
        )
    }

    fn save_reconciliation_decisions(
        &self,
        decisions: &[ReconciliationDecision],
    ) -> StorageResult<()> {
        let mut client = postgres_db::connect(&self.config)?;
        for decision in decisions {
            client
                .execute(
                    "INSERT INTO oa_reconciliation_decision
                     (reconciliation_decision_id, artifact_id, job_id, extraction_result_id,
                      pipeline_name, pipeline_version, decision_kind, target_kind, target_key, matched_object_id,
                      rationale, decision_json)
                     VALUES ($1, $2, $3, $4, $5, $6, $7::text::jsonb, $8, $9, $10, $11, $12::text::jsonb)
                     ON CONFLICT (reconciliation_decision_id) DO UPDATE
                     SET decision_json = EXCLUDED.decision_json,
                         rationale = EXCLUDED.rationale",
                    &[
                        &decision.reconciliation_decision_id,
                        &decision.artifact_id,
                        &decision.job_id,
                        &decision.extraction_result_id,
                        &decision.pipeline_name,
                        &decision.pipeline_version,
                        &serde_json::to_string(&decision.decision_kind)
                            .expect("decision kind serializable"),
                        &decision.target_kind,
                        &decision.target_key,
                        &decision.matched_object_id,
                        &decision.rationale,
                        &serde_json::to_string(decision).expect("decision serializable"),
                    ],
                )
                .map_err(|source| storage_db_error(&self.config.connection_string, source))?;
        }
        Ok(())
    }

    fn load_reconciliation_decisions(
        &self,
        extraction_result_id: &str,
    ) -> StorageResult<Vec<ReconciliationDecision>> {
        let mut client = postgres_db::connect(&self.config)?;
        let rows = client
            .query(
                "SELECT decision_json::text
                 FROM oa_reconciliation_decision
                 WHERE extraction_result_id = $1
                 ORDER BY reconciliation_decision_id",
                &[&extraction_result_id],
            )
            .map_err(|source| storage_db_error(&self.config.connection_string, source))?;
        rows.into_iter()
            .map(|row| {
                deserialize_json::<ReconciliationDecision>(
                    &row.get::<_, String>(0),
                    format!(
                        "failed to deserialize reconciliation decision for extraction result {extraction_result_id}"
                    ),
                )
            })
            .collect()
    }
}

impl DerivedMetadataWriteStore for PostgresDerivedMetadataStore {
    fn write_derivation_attempt(
        &self,
        attempt: WriteDerivationAttempt,
    ) -> StorageResult<DerivationWriteResult> {
        self.write_attempt(AttemptInput::Standard(&attempt))
            .map(|(result, _)| result.expect("standard derivation attempts are always executed"))
    }
}

impl PostgresDerivedMetadataStore {
    fn write_attempt(
        &self,
        input: AttemptInput<'_>,
    ) -> StorageResult<(Option<DerivationWriteResult>, PersistDossierOutcome)> {
        let mut client = postgres_db::connect(&self.config)?;
        begin_transaction(&mut client, &self.config.connection_string)?;

        let result = (|| {
            let attempt = match input.prepare(&mut PostgresConsolidationQueries(&mut client))? {
                Ok(attempt) => attempt,
                Err(outcome) => {
                    return Ok((None, outcome));
                }
            };

            // Serialize concurrent derivation attempts for the same artifact before
            // reading, retiring, or replacing its generation.
            if let Some(artifact_id) = attempt.run.artifact_id.as_deref() {
                derivation::lock_artifact_for_derivation(
                    &mut client,
                    &self.config.connection_string,
                    artifact_id,
                )?;
            }
            derivation::validate_derivation_attempt(
                &mut client,
                &self.config.connection_string,
                &attempt,
            )?;
            let prev_inferred_link_ids =
                if let Some(artifact_id) = attempt.run.artifact_id.as_deref() {
                    derivation::supersede_active_inferred_derived_objects(
                        &mut client,
                        &self.config.connection_string,
                        artifact_id,
                    )?
                } else {
                    Vec::new()
                };
            derivation::insert_derivation_run(
                &mut client,
                &self.config.connection_string,
                &attempt.run,
            )?;

            let mut derived_object_ids = Vec::with_capacity(attempt.objects.len());
            let mut remapped_ids = std::collections::HashMap::<String, String>::new();
            for object_write in &attempt.objects {
                let object = &object_write.object;
                if object.scope_type == crate::storage::types::ScopeType::Global
                    && object.payload.derived_object_type()
                        == crate::storage::types::DerivedObjectType::Entity
                {
                    if let crate::storage::types::DerivedObjectPayload::Entity {
                        object_json, ..
                    } = &object.payload
                    {
                        if !object_json.candidate_key.is_empty() {
                            let lock_key = format!("oa:entity:{}", object_json.candidate_key);
                            derivation::acquire_xact_advisory_lock(
                                &mut client,
                                &self.config.connection_string,
                                &lock_key,
                            )?;
                            if let Some(existing_id) = derivation::find_active_global_entity_by_key(
                                &mut client,
                                &self.config.connection_string,
                                &object_json.candidate_key,
                            )? {
                                remapped_ids
                                    .insert(object.derived_object_id.clone(), existing_id.clone());
                                derived_object_ids.push(existing_id);
                                continue;
                            }
                        }
                    }
                }
                derivation::insert_derived_object(
                    &mut client,
                    &self.config.connection_string,
                    object,
                )?;
                derived_object_ids.push(object.derived_object_id.clone());
            }

            let mut actually_superseded = std::collections::HashSet::<String>::new();
            for superseded_id in &attempt.superseded_object_ids {
                if derivation::supersede_derived_object_by_id(
                    &mut client,
                    &self.config.connection_string,
                    superseded_id,
                )? {
                    actually_superseded.insert(superseded_id.clone());
                }
            }

            for support in &attempt.supports {
                let resolved_id = remapped_ids
                    .get(&support.derived_object_id)
                    .map(String::as_str)
                    .unwrap_or(support.derived_object_id.as_str());
                derivation::upsert_object_support(
                    &mut client,
                    &self.config.connection_string,
                    support,
                    resolved_id,
                )?;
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
                    &mut client,
                    &self.config.connection_string,
                    &resolved_link,
                )?;
                if let Some(artifact_id) = attempt.run.artifact_id.as_deref() {
                    if resolved_link.link_type != crate::storage::types::ArchiveLinkType::Supersedes
                    {
                        let lsup_id = format!("lsup-{}-{link_idx}", attempt.run.derivation_run_id);
                        derivation::upsert_inferred_link_support(
                            &mut client,
                            &self.config.connection_string,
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
            derivation::retire_unsupported_inferred_links(
                &mut client,
                &self.config.connection_string,
                &prev_inferred_link_ids,
            )?;
            artifact_link::sync_reconcile_links_for_archive_links(
                &mut client,
                &self.config.connection_string,
                &resolved_links,
            )?;

            if let Some(embed_job) = attempt.embed_job.as_ref().and_then(|job| {
                crate::storage::derivation_store::rewrite_embed_job_for_resolved_ids(
                    job,
                    &remapped_ids,
                )
            }) {
                super::job::insert_job(&mut client, &embed_job)?;
            }

            if let Some(artifact_id) = attempt.run.artifact_id.as_deref() {
                super::job::recompute_artifact_enrichment_status(&mut client, artifact_id)?;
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
                commit_transaction(&mut client, &self.config.connection_string)?;
                Ok(result)
            }
            Err(error) => {
                rollback_transaction(&mut client, &self.config.connection_string)?;
                Err(error)
            }
        }
    }
}

impl ConsolidationStore for PostgresDerivedMetadataStore {
    fn discover_consolidation(
        &self,
        after: Option<&str>,
        min_memories: usize,
        max_memories: usize,
        limit: usize,
    ) -> StorageResult<ConsolidationPage> {
        let mut connection = postgres_db::connect(&self.config)?;
        discover(
            &mut PostgresConsolidationQueries(&mut connection),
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
        let mut connection = postgres_db::connect(&self.config)?;
        load_material(
            &mut PostgresConsolidationQueries(&mut connection),
            entity_id,
            max_memories,
        )
    }

    fn entities_for_consolidation_source(
        &self,
        source: ConsolidationSource<'_>,
    ) -> StorageResult<Vec<String>> {
        let mut connection = postgres_db::connect(&self.config)?;
        source_entities(&mut PostgresConsolidationQueries(&mut connection), source)
    }

    fn schedule_consolidation(
        &self,
        payload: &EntityConsolidatePayload,
        min_memories: usize,
        max_memories: usize,
        force: bool,
    ) -> StorageResult<bool> {
        {
            let mut connection = postgres_db::connect(&self.config)?;
            let mut tx = connection
                .transaction()
                .map_err(|source| storage_error("begin enqueue transaction", source))?;
            let job = enqueue(
                &mut PostgresConsolidationQueries(&mut tx),
                payload,
                min_memories,
                max_memories,
                force,
            )?;
            let Some(job) = job else {
                return Ok(false);
            };
            super::job::insert_job(&mut tx, &job)?;
            tx.commit()
                .map_err(|source| storage_error("commit enqueue transaction", source))?;
            Ok(true)
        }
    }

    fn persist_dossier(
        &self,
        write: &ConsolidationWrite<'_>,
    ) -> StorageResult<PersistDossierOutcome> {
        self.write_attempt(AttemptInput::Dossier(write))
            .map(|(_, outcome)| outcome)
    }
}

struct PostgresConsolidationQueries<'a, C>(&'a mut C);

impl<C: postgres::GenericClient> ConsolidationQueries for PostgresConsolidationQueries<'_, C> {
    fn query<const N: usize>(
        &mut self,
        sql: &str,
        value: &str,
    ) -> StorageResult<Vec<[Option<String>; N]>> {
        let sql = sql
            .replace("@text_observed", "TO_CHAR(COALESCE(a.ended_at, a.started_at, a.captured_at, m.created_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')")
            .replace("@id", "$1")
            .replace(
                "@fingerprint",
                "(d.object_json ->> 'consolidation_fingerprint')",
            )
            .replace("@time", "")
            .replace("@now", "CURRENT_TIMESTAMP")
            .replace(
                "@text_m_from",
                "TO_CHAR(m.valid_from AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')",
            )
            .replace(
                "@text_m_to",
                "TO_CHAR(m.valid_to AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')",
            )
            .replace(
                "@text_l_from",
                "TO_CHAR(l.valid_from AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')",
            )
            .replace(
                "@text_l_to",
                "TO_CHAR(l.valid_to AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')",
            );
        let rows = self
            .0
            .query(&sql, &[&value])
            .map_err(|source| storage_error("query material", source))?;
        rows.into_iter()
            .map(|row| {
                let mut values = std::array::from_fn(|_| None);
                for (index, value) in values.iter_mut().enumerate() {
                    *value = row
                        .try_get(index)
                        .map_err(|source| storage_error("decode query row", source))?;
                }
                Ok(values)
            })
            .collect()
    }

    fn has_active_job(&mut self, entity_id: &str) -> StorageResult<bool> {
        let rows = self.query::<1>(
            "SELECT job_id FROM oa_enrichment_job WHERE job_type = 'entity_consolidate'
             AND job_status IN ('pending', 'running', 'retryable')
             AND payload_json ->> 'entity_id' = @id",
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
        let object_sql = RETIRE_DOSSIER.replace("@id", "$1");
        self.0
            .execute(&object_sql, &[&dossier_id])
            .map_err(|source| storage_error("retire dossier", source))?;
        let sql = RETIRE_DOSSIER_EDGES
            .replace("@id", "$1")
            .replace("@now", "CURRENT_TIMESTAMP");
        self.0
            .execute(&sql, &[&dossier_id])
            .map(|_| ())
            .map_err(|source| storage_error("retire dossier edges", source))
    }
}
