use crate::storage::consolidation_store::{
    discover, enqueue, load_material, source_entities, storage_error, AttemptInput,
    ConsolidationMaterial, ConsolidationPage, ConsolidationQueries, ConsolidationSource,
    ConsolidationStore, ConsolidationWrite, EntityConsolidatePayload, PersistDossierOutcome,
    CANONICAL_ENTITY, RETIRE_DOSSIER, RETIRE_DOSSIER_EDGES,
};
use std::collections::{HashMap, HashSet};

use rusqlite::{params, OptionalExtension, TransactionBehavior};

use crate::domain::SourceTimestamp;
use crate::error::StorageError;
use crate::storage::derivation_store::{
    rewrite_embed_job_for_resolved_ids, validate_derivation_attempt_structure,
    DerivationWriteResult, DerivedMetadataWriteStore, WriteDerivationAttempt,
};
use crate::storage::enrichment_state_store::EnrichmentStateStore;
use crate::storage::types::{
    ArchiveLinkType, ArtifactExtractionResult, DerivedObjectType, ReconciliationDecision, ScopeType,
};

use super::job::{insert_job_in_tx, recompute_artifact_enrichment_status_sqlite};
use super::links::sync_reconcile_links_for_archive_links;
use super::{
    db_err, deserialize_json, next_id, open_connection, with_sqlite_write_retry,
    SqliteDerivedMetadataStore, StorageResult,
};

impl EnrichmentStateStore for SqliteDerivedMetadataStore {
    fn save_extraction_result(&self, result: &ArtifactExtractionResult) -> StorageResult<()> {
        with_sqlite_write_retry(&self.config, || {
            let connection = open_connection(&self.config)?;
            connection
                .execute(
                    "INSERT INTO oa_artifact_extraction_result
                     (extraction_result_id, artifact_id, job_id, pipeline_name, pipeline_version, result_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                     ON CONFLICT(extraction_result_id) DO UPDATE SET
                         result_json = excluded.result_json,
                         pipeline_name = excluded.pipeline_name,
                         pipeline_version = excluded.pipeline_version",
                    params![
                        result.extraction_result_id,
                        result.artifact_id,
                        result.job_id,
                        result.pipeline_name,
                        result.pipeline_version,
                        serde_json::to_string(result).expect("extraction result serializable")
                    ],
                )
                .map_err(|source| db_err(&self.config, source))?;
            Ok(())
        })
    }

    fn load_extraction_result(
        &self,
        extraction_result_id: &str,
    ) -> StorageResult<Option<ArtifactExtractionResult>> {
        let connection = open_connection(&self.config)?;
        let json: Option<String> = connection
            .query_row(
                "SELECT result_json FROM oa_artifact_extraction_result WHERE extraction_result_id = ?1",
                [extraction_result_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|source| db_err(&self.config, source))?;
        json.map(|json| deserialize_json(&json, "failed to deserialize extraction result"))
            .transpose()
    }

    fn save_reconciliation_decisions(
        &self,
        decisions: &[ReconciliationDecision],
    ) -> StorageResult<()> {
        with_sqlite_write_retry(&self.config, || {
            let mut connection = open_connection(&self.config)?;
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|source| db_err(&self.config, source))?;
            for decision in decisions {
                tx.execute(
                    "INSERT INTO oa_reconciliation_decision
                     (reconciliation_decision_id, artifact_id, job_id, extraction_result_id, pipeline_name,
                      pipeline_version, decision_kind, target_kind, target_key, matched_object_id, rationale, decision_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
                     ON CONFLICT(reconciliation_decision_id) DO UPDATE SET
                        decision_json = excluded.decision_json,
                        rationale = excluded.rationale",
                    params![
                        decision.reconciliation_decision_id,
                        decision.artifact_id,
                        decision.job_id,
                        decision.extraction_result_id,
                        decision.pipeline_name,
                        decision.pipeline_version,
                        serde_json::to_string(&decision.decision_kind).expect("decision kind serializable"),
                        decision.target_kind,
                        decision.target_key,
                        decision.matched_object_id,
                        decision.rationale,
                        serde_json::to_string(decision).expect("decision serializable")
                    ],
                )
                .map_err(|source| db_err(&self.config, source))?;
            }
            tx.commit().map_err(|source| db_err(&self.config, source))?;
            Ok(())
        })
    }

    fn load_reconciliation_decisions(
        &self,
        extraction_result_id: &str,
    ) -> StorageResult<Vec<ReconciliationDecision>> {
        let connection = open_connection(&self.config)?;
        let mut stmt = connection
            .prepare(
                "SELECT decision_json
                 FROM oa_reconciliation_decision
                 WHERE extraction_result_id = ?1
                 ORDER BY reconciliation_decision_id",
            )
            .map_err(|source| db_err(&self.config, source))?;
        let rows = stmt
            .query_map([extraction_result_id], |row| row.get::<_, String>(0))
            .map_err(|source| db_err(&self.config, source))?;
        let mut decisions = Vec::new();
        for row in rows {
            decisions.push(deserialize_json(
                &row.map_err(|source| db_err(&self.config, source))?,
                "failed to deserialize reconciliation decision",
            )?);
        }
        Ok(decisions)
    }
}

impl DerivedMetadataWriteStore for SqliteDerivedMetadataStore {
    fn write_derivation_attempt(
        &self,
        attempt: WriteDerivationAttempt,
    ) -> StorageResult<DerivationWriteResult> {
        self.write_attempt(AttemptInput::Standard(&attempt))
            .map(|(result, _)| result.expect("standard derivation attempts are always executed"))
    }
}

impl SqliteDerivedMetadataStore {
    fn write_attempt(
        &self,
        input: AttemptInput<'_>,
    ) -> StorageResult<(Option<DerivationWriteResult>, PersistDossierOutcome)> {
        with_sqlite_write_retry(&self.config, || {
            let mut connection = open_connection(&self.config)?;
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|source| db_err(&self.config, source))?;

            let attempt = match input.prepare(&mut SqliteConsolidationQueries(&tx))? {
                Ok(attempt) => attempt,
                Err(outcome) => {
                    tx.commit().map_err(|source| db_err(&self.config, source))?;
                    return Ok((None, outcome));
                }
            };
            validate_derivation_attempt_structure(&attempt)?;

            let mut prev_inferred_link_ids: Vec<String> = Vec::new();
            if let Some(artifact_id) = attempt.run.artifact_id.as_deref() {
                let artifact_exists: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM oa_artifact WHERE artifact_id = ?1)",
                        [artifact_id],
                        |row| row.get(0),
                    )
                    .map_err(|source| db_err(&self.config, source))?;
                if !artifact_exists {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!("artifact {artifact_id} does not exist"),
                    });
                }

                // Validate segment references belong to this artifact.
                for object_write in &attempt.objects {
                    if object_write.object.scope_type == ScopeType::Segment {
                        let seg_art: Option<String> = tx
                            .query_row(
                                "SELECT artifact_id FROM oa_segment WHERE segment_id = ?1",
                                [&object_write.object.scope_id],
                                |row| row.get(0),
                            )
                            .optional()
                            .map_err(|source| db_err(&self.config, source))?;
                        if seg_art.as_deref() != Some(artifact_id) {
                            return Err(StorageError::InvalidDerivationWrite {
                                detail: format!(
                                    "segment {} does not belong to artifact {artifact_id}",
                                    object_write.object.scope_id
                                ),
                            });
                        }
                    }
                }
                for support in &attempt.supports {
                    if let Some(seg_id) = support.segment_id.as_deref() {
                        let seg_art: Option<String> = tx
                            .query_row(
                                "SELECT artifact_id FROM oa_segment WHERE segment_id = ?1",
                                [seg_id],
                                |row| row.get(0),
                            )
                            .optional()
                            .map_err(|source| db_err(&self.config, source))?;
                        if seg_art.as_deref() != Some(artifact_id) {
                            return Err(StorageError::InvalidDerivationWrite {
                                detail: format!(
                                    "support segment {seg_id} does not belong to artifact {artifact_id}"
                                ),
                            });
                        }
                    }
                }

                // Supersede only pipeline-owned (`inferred`) objects for this artifact so
                // independent user/agent writebacks attached to the artifact survive re-enrichment.
                tx.execute(
                    "UPDATE oa_derived_object SET object_status = 'superseded'
                     WHERE artifact_id = ?1
                       AND object_status = 'active'
                       AND origin_kind = 'inferred'",
                    [artifact_id],
                )
                .map_err(|source| db_err(&self.config, source))?;

                // Replace only this artifact's inferred support records for canonical objects.
                tx.execute(
                    "DELETE FROM oa_object_support
                     WHERE artifact_id = ?1
                       AND origin_kind = 'inferred'
               AND NOT EXISTS (
                   SELECT 1 FROM oa_derivation_run r
                   WHERE r.derivation_run_id = oa_object_support.derivation_run_id
                     AND r.run_type = 'entity_consolidation'
               )",
                    [artifact_id],
                )
                .map_err(|source| db_err(&self.config, source))?;

                // Track previously supported inferred links so edges losing their last
                // supporting artifact are retired when no longer emitted.
                {
                    let mut stmt = tx
                        .prepare(
                            "SELECT archive_link_id
                             FROM oa_link_support
                             WHERE artifact_id = ?1
                               AND origin_kind = 'inferred'",
                        )
                        .map_err(|source| db_err(&self.config, source))?;
                    let rows = stmt
                        .query_map([artifact_id], |row| row.get::<_, String>(0))
                        .map_err(|source| db_err(&self.config, source))?;
                    for row in rows {
                        prev_inferred_link_ids
                            .push(row.map_err(|source| db_err(&self.config, source))?);
                    }
                }
                tx.execute(
                    "DELETE FROM oa_link_support
                     WHERE artifact_id = ?1
                       AND origin_kind = 'inferred'",
                    [artifact_id],
                )
                .map_err(|source| db_err(&self.config, source))?;
            }

            tx.execute(
                "INSERT INTO oa_derivation_run
                 (derivation_run_id, artifact_id, job_id, run_type, pipeline_name, pipeline_version,
                  provider_name, model_name, prompt_version, run_status, input_scope_type, input_scope_json,
                  started_at, completed_at, error_message)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                params![
                    attempt.run.derivation_run_id,
                    attempt.run.artifact_id,
                    attempt.run.job_id,
                    attempt.run.run_type.as_str(),
                    attempt.run.pipeline_name,
                    attempt.run.pipeline_version,
                    attempt.run.provider_name,
                    attempt.run.model_name,
                    attempt.run.prompt_version,
                    attempt.run.run_status.as_str(),
                    attempt.run.input_scope_type.as_str(),
                    attempt.run.input_scope_json,
                    attempt.run.started_at.as_str(),
                    attempt.run.completed_at.as_ref().map(SourceTimestamp::as_str),
                    attempt.run.error_message
                ],
            )
            .map_err(|source| db_err(&self.config, source))?;

            let mut derived_object_ids = Vec::with_capacity(attempt.objects.len());
            let mut remapped_ids: HashMap<String, String> = HashMap::new();

            for object_write in &attempt.objects {
                let object = &object_write.object;
                // Canonical global entities keep a stable ID across concurrent runs/imports.
                if object.scope_type == ScopeType::Global
                    && object.payload.derived_object_type() == DerivedObjectType::Entity
                {
                    if let crate::storage::types::DerivedObjectPayload::Entity {
                        object_json, ..
                    } = &object.payload
                    {
                        if !object_json.candidate_key.is_empty() {
                            let existing_id: Option<String> = tx
                                .query_row(
                                    "SELECT derived_object_id
                                     FROM oa_derived_object
                                     WHERE derived_object_type = 'entity'
                                       AND scope_type = 'global'
                                       AND object_status = 'active'
                                       AND candidate_key = ?1
                                     LIMIT 1",
                                    [&object_json.candidate_key],
                                    |row| row.get(0),
                                )
                                .optional()
                                .map_err(|source| db_err(&self.config, source))?;
                            if let Some(existing_id) = existing_id {
                                remapped_ids
                                    .insert(object.derived_object_id.clone(), existing_id.clone());
                                derived_object_ids.push(existing_id);
                                continue;
                            }
                        }
                    }
                }

                tx.execute(
                    "INSERT INTO oa_derived_object
                     (derived_object_id, artifact_id, derivation_run_id, derived_object_type, origin_kind,
                      object_status, confidence_score, confidence_label, scope_type, scope_id, title,
                      body_text, object_json, valid_from, valid_to)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                    params![
                        object.derived_object_id,
                        object.artifact_id,
                        object.derivation_run_id,
                        object.payload.derived_object_type().as_str(),
                        object.origin_kind.as_str(),
                        object.object_status.as_str(),
                        object.confidence_score,
                        object.confidence_label,
                        object.scope_type.as_str(),
                        object.scope_id,
                        object.payload.title(),
                        object.payload.body_text(),
                        object.payload.object_json(),
                        object.valid_from.as_ref().map(SourceTimestamp::as_str),
                        object.valid_to.as_ref().map(SourceTimestamp::as_str),
                    ],
                )
                .map_err(|source| db_err(&self.config, source))?;
                derived_object_ids.push(object.derived_object_id.clone());
            }

            // Pipeline reconciliation may only supersede active pipeline-owned non-entity rows.
            let mut actually_superseded: HashSet<String> = HashSet::new();
            for superseded_id in &attempt.superseded_object_ids {
                let updated = tx
                    .execute(
                        "UPDATE oa_derived_object
                         SET object_status = 'superseded'
                         WHERE derived_object_id = ?1
                           AND object_status = 'active'
                           AND origin_kind = 'inferred'
                           AND derived_object_type <> 'entity'
                           AND NOT (derived_object_type = 'summary' AND scope_type = 'global')",
                        [superseded_id],
                    )
                    .map_err(|source| db_err(&self.config, source))?;
                if updated > 0 {
                    actually_superseded.insert(superseded_id.clone());
                }
            }

            for support in &attempt.supports {
                let resolved_object_id = remapped_ids
                    .get(&support.derived_object_id)
                    .map(String::as_str)
                    .unwrap_or(support.derived_object_id.as_str());
                tx.execute(
                    "INSERT INTO oa_object_support
                     (support_id, derived_object_id, artifact_id, derivation_run_id, segment_id, origin_kind)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                     ON CONFLICT(derived_object_id, artifact_id, origin_kind) DO UPDATE SET
                         derivation_run_id = excluded.derivation_run_id,
                         segment_id = COALESCE(excluded.segment_id, oa_object_support.segment_id)",
                    params![
                        support.support_id,
                        resolved_object_id,
                        support.artifact_id,
                        support.derivation_run_id,
                        support.segment_id,
                        support.origin_kind.as_str(),
                    ],
                )
                .map_err(|source| db_err(&self.config, source))?;
            }

            let mut resolved_links = Vec::with_capacity(attempt.archive_links.len());
            for link in &attempt.archive_links {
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
                if link.link_type == ArchiveLinkType::Supersedes
                    && matches!(input, AttemptInput::Standard(_))
                    && !actually_superseded.contains(&target_object_id)
                {
                    continue;
                }
                let mut resolved_link = link.clone();
                resolved_link.source_object_id = source_object_id;
                resolved_link.target_object_id = target_object_id;
                let persisted_link_id: String = tx
                    .query_row(
                        "INSERT INTO oa_archive_link
                         (archive_link_id, source_object_id, target_object_id, link_type, predicate,
                          confidence_score, rationale, origin_kind, contributed_by, valid_from, valid_to)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'inferred', ?8, ?9, ?10)
                         ON CONFLICT(source_object_id, target_object_id, link_type)
                         WHERE invalidated_at IS NULL DO UPDATE SET
                            predicate = COALESCE(excluded.predicate, oa_archive_link.predicate),
                            confidence_score = COALESCE(excluded.confidence_score, oa_archive_link.confidence_score),
                            rationale = COALESCE(excluded.rationale, oa_archive_link.rationale),
                            contributed_by = COALESCE(excluded.contributed_by, oa_archive_link.contributed_by),
                            valid_from = COALESCE(excluded.valid_from, oa_archive_link.valid_from),
                            valid_to = COALESCE(excluded.valid_to, oa_archive_link.valid_to)
                         RETURNING archive_link_id",
                        params![
                            resolved_link.archive_link_id,
                            resolved_link.source_object_id,
                            resolved_link.target_object_id,
                            resolved_link.link_type.as_str(),
                            resolved_link.predicate,
                            resolved_link.confidence_score,
                            resolved_link.rationale,
                            resolved_link.contributed_by,
                            resolved_link.valid_from.as_ref().map(SourceTimestamp::as_str),
                            resolved_link.valid_to.as_ref().map(SourceTimestamp::as_str),
                        ],
                        |row| row.get(0),
                    )
                    .map_err(|source| db_err(&self.config, source))?;

                if let Some(artifact_id) = attempt.run.artifact_id.as_deref() {
                    if resolved_link.link_type != ArchiveLinkType::Supersedes {
                        tx.execute(
                            "INSERT INTO oa_link_support
                             (link_support_id, archive_link_id, artifact_id, derivation_run_id, origin_kind)
                             VALUES (?1, ?2, ?3, ?4, 'inferred')
                             ON CONFLICT(archive_link_id, artifact_id, origin_kind) DO UPDATE SET
                                 derivation_run_id = excluded.derivation_run_id",
                            params![
                                next_id("lsup"),
                                persisted_link_id,
                                artifact_id,
                                attempt.run.derivation_run_id,
                            ],
                        )
                        .map_err(|source| db_err(&self.config, source))?;
                    }
                }

                resolved_link.archive_link_id = persisted_link_id;
                resolved_links.push(resolved_link);
            }

            // Retire inferred links whose last supporting artifact withdrew support.
            for old_link_id in &prev_inferred_link_ids {
                tx.execute(
                    "UPDATE oa_archive_link
                     SET invalidated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
                     WHERE archive_link_id = ?1
                       AND origin_kind = 'inferred'
                       AND link_type <> 'supersedes'
                       AND invalidated_at IS NULL
                       AND NOT EXISTS (
                           SELECT 1 FROM oa_link_support s
                           WHERE s.archive_link_id = oa_archive_link.archive_link_id
                       )",
                    [old_link_id],
                )
                .map_err(|source| db_err(&self.config, source))?;
            }

            sync_reconcile_links_for_archive_links(&tx, &resolved_links)?;

            if let Some(embed_job) = attempt
                .embed_job
                .as_ref()
                .and_then(|job| rewrite_embed_job_for_resolved_ids(job, &remapped_ids))
            {
                insert_job_in_tx(&tx, &embed_job)?;
            }

            if let Some(artifact_id) = attempt.run.artifact_id.as_deref() {
                recompute_artifact_enrichment_status_sqlite(&tx, artifact_id)?;
            }
            tx.commit().map_err(|source| db_err(&self.config, source))?;

            Ok((
                Some(DerivationWriteResult {
                    derivation_run_id: attempt.run.derivation_run_id.clone(),
                    derived_object_ids,
                }),
                PersistDossierOutcome::Written,
            ))
        })
    }
}

impl ConsolidationStore for SqliteDerivedMetadataStore {
    fn discover_consolidation(
        &self,
        after: Option<&str>,
        min_memories: usize,
        max_memories: usize,
        limit: usize,
    ) -> StorageResult<ConsolidationPage> {
        let connection = crate::sqlite_db::connect_read_only(&self.config)?;
        discover(
            &mut SqliteConsolidationQueries(&connection),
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
        let connection = crate::sqlite_db::connect_read_only(&self.config)?;
        load_material(
            &mut SqliteConsolidationQueries(&connection),
            entity_id,
            max_memories,
        )
    }

    fn entities_for_consolidation_source(
        &self,
        source: ConsolidationSource<'_>,
    ) -> StorageResult<Vec<String>> {
        let connection = open_connection(&self.config)?;
        source_entities(&mut SqliteConsolidationQueries(&connection), source)
    }

    fn schedule_consolidation(
        &self,
        payload: &EntityConsolidatePayload,
        min_memories: usize,
        max_memories: usize,
        force: bool,
    ) -> StorageResult<bool> {
        with_sqlite_write_retry(&self.config, || {
            let mut connection = open_connection(&self.config)?;
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|source| db_err(&self.config, source))?;
            let job = enqueue(
                &mut SqliteConsolidationQueries(&tx),
                payload,
                min_memories,
                max_memories,
                force,
            )?;
            let Some(job) = job else {
                return Ok(false);
            };
            insert_job_in_tx(&tx, &job)?;
            tx.commit().map_err(|source| db_err(&self.config, source))?;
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

struct SqliteConsolidationQueries<'a>(&'a rusqlite::Connection);

impl ConsolidationQueries for SqliteConsolidationQueries<'_> {
    fn query<const N: usize>(
        &mut self,
        sql: &str,
        value: &str,
    ) -> StorageResult<Vec<[Option<String>; N]>> {
        let sql = sql
            .replace("@text_observed", "strftime('%Y-%m-%dT%H:%M:%fZ', COALESCE(a.ended_at, a.started_at, a.captured_at, m.created_at))")
            .replace("@id", "?1")
            .replace(
                "@fingerprint",
                "json_extract(d.object_json, '$.consolidation_fingerprint')",
            )
            .replace("@time", "julianday")
            .replace("@now", "julianday('now')")
            .replace("@text_m_from", "strftime('%Y-%m-%dT%H:%M:%fZ', m.valid_from)")
            .replace("@text_m_to", "strftime('%Y-%m-%dT%H:%M:%fZ', m.valid_to)")
            .replace("@text_l_from", "l.valid_from")
            .replace("@text_l_to", "l.valid_to");
        let query = || {
            let mut statement = self.0.prepare(&sql)?;
            let rows = statement.query_map([value], |row| {
                let mut values = std::array::from_fn(|_| None);
                for (index, value) in values.iter_mut().enumerate() {
                    *value = row.get(index)?;
                }
                Ok(values)
            })?;
            rows.collect::<Result<Vec<_>, _>>()
        };
        query().map_err(|source| storage_error("query material", source))
    }

    fn has_active_job(&mut self, entity_id: &str) -> StorageResult<bool> {
        let rows = self.query::<1>(
            "SELECT job_id FROM oa_enrichment_job WHERE job_type = 'entity_consolidate'
             AND job_status IN ('pending', 'running', 'retryable')
             AND json_extract(payload_json, '$.entity_id') = @id",
            entity_id,
        )?;
        Ok(!rows.is_empty())
    }

    fn lock_entity(&mut self, entity_id: &str) -> StorageResult<bool> {
        // Both consolidation writes use an IMMEDIATE transaction.
        Ok(!self.query::<1>(&format!(
            "SELECT derived_object_id FROM oa_derived_object WHERE derived_object_id = @id AND {CANONICAL_ENTITY}"
        ), entity_id)?.is_empty())
    }

    fn retire_dossier(&mut self, dossier_id: &str) -> StorageResult<()> {
        let object_sql = RETIRE_DOSSIER.replace("@id", "?1");
        self.0
            .execute(&object_sql, [dossier_id])
            .map_err(|source| storage_error("retire dossier", source))?;
        let sql = RETIRE_DOSSIER_EDGES
            .replace("@id", "?1")
            .replace("@now", "strftime('%Y-%m-%dT%H:%M:%fZ','now')");
        self.0
            .execute(&sql, [dossier_id])
            .map(|_| ())
            .map_err(|source| storage_error("retire dossier edges", source))
    }
}
