use rusqlite::{params, OptionalExtension, TransactionBehavior};
use sha2::{Digest, Sha256};

use crate::domain::SourceTimestamp;
use crate::error::StorageError;
use crate::storage::types::{
    ArchiveLinkType, DerivedObjectEmbeddingItem, DerivedObjectEmbeddingPayload, DerivedObjectType,
    EnrichmentTier, JobStatus, JobType, NewEnrichmentJob, ObjectReconcilePayload, ObjectStatus,
    ScopeType,
};
use crate::storage::writeback_store::{
    NewArchiveLink, ResolvedAgentEntity, ResolvedAgentMemory, UpdateObjectStatus, WritebackAction,
    WritebackOptions, WritebackResult, WritebackStore,
};

use super::job::insert_job_in_tx;
use super::links::sync_reconcile_links_for_archive_links;
use super::{
    db_err, next_id, open_connection, with_sqlite_write_retry, SqliteWritebackStore, StorageResult,
};

fn sha256_hex(input: &str) -> String {
    format!("{:x}", Sha256::digest(input.as_bytes()))
}

fn ensure_artifact_exists(tx: &rusqlite::Transaction<'_>, artifact_id: &str) -> StorageResult<()> {
    let exists: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM oa_artifact WHERE artifact_id = ?1)",
            [artifact_id],
            |row| row.get(0),
        )
        .map_err(|source| StorageError::InvalidDerivationWrite {
            detail: format!("failed to verify artifact {artifact_id}: {source}"),
        })?;
    if !exists {
        return Err(StorageError::InvalidDerivationWrite {
            detail: format!("artifact {artifact_id} does not exist"),
        });
    }
    Ok(())
}

fn resolve_or_create_live_artifact_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_key: &str,
    session_title: &str,
) -> StorageResult<String> {
    if let Some(existing_id) = tx
        .query_row(
            "SELECT artifact_id FROM oa_artifact WHERE session_key = ?1",
            [session_key],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(|source| StorageError::InvalidDerivationWrite {
            detail: format!("failed to look up live session artifact {session_key}: {source}"),
        })?
    {
        return Ok(existing_id);
    }

    let artifact_id = next_id("art-live");
    let session_hash = sha256_hex(session_key);
    tx.execute(
        "INSERT OR IGNORE INTO oa_artifact
         (artifact_id, import_id, artifact_class, source_type, artifact_status, enrichment_status,
          source_conversation_key, source_conversation_hash, session_key, title,
          started_at, ended_at, content_hash_version, content_facets_json, normalization_version)
         VALUES (?1, NULL, 'conversation', 'mcp_live', 'normalized', 'completed',
                 ?2, ?3, ?2, ?4,
                 strftime('%Y-%m-%dT%H:%M:%fZ','now'), strftime('%Y-%m-%dT%H:%M:%fZ','now'),
                 'live-v1', '[\"writeback\"]', 'live-v1')",
        params![artifact_id, session_key, session_hash, session_title],
    )
    .map_err(|source| StorageError::InvalidDerivationWrite {
        detail: format!("failed to create live session artifact {session_key}: {source}"),
    })?;

    tx.query_row(
        "SELECT artifact_id FROM oa_artifact WHERE session_key = ?1",
        [session_key],
        |row| row.get::<_, String>(0),
    )
    .map_err(|source| StorageError::InvalidDerivationWrite {
        detail: format!("failed to reload live session artifact {session_key}: {source}"),
    })
}

struct WritebackJobTarget<'a> {
    derived_object_id: &'a str,
    artifact_id: Option<&'a str>,
    scope_type: ScopeType,
    derived_object_type: DerivedObjectType,
    title: &'a str,
    body_text: &'a str,
}

fn enqueue_writeback_jobs_in_tx(
    tx: &rusqlite::Transaction<'_>,
    target: &WritebackJobTarget<'_>,
    options: WritebackOptions,
) -> StorageResult<(Option<String>, Option<String>)> {
    let mut embed_job_id = None;
    let mut reconcile_job_id = None;

    if options.enqueue_embed {
        let job_id = next_id("job");
        let payload = DerivedObjectEmbeddingPayload::new_v1(
            target.artifact_id,
            vec![DerivedObjectEmbeddingItem {
                derived_object_id: target.derived_object_id.to_string(),
                artifact_id: target.artifact_id.map(str::to_string),
                scope_type: target.scope_type,
                derived_object_type: target.derived_object_type.as_str().to_string(),
                title: Some(target.title.to_string()),
                body_text: target.body_text.to_string(),
            }],
        );
        let job = NewEnrichmentJob {
            job_id: job_id.clone(),
            artifact_id: target.artifact_id.map(str::to_string),
            job_type: JobType::DerivedObjectEmbed,
            enrichment_tier: EnrichmentTier::Default,
            spawned_by_job_id: None,
            job_status: JobStatus::Pending,
            max_attempts: 3,
            priority_no: 50,
            required_capabilities: vec!["embedding".to_string()],
            payload_json: payload.to_json(),
        };
        insert_job_in_tx(tx, &job)?;
        embed_job_id = Some(job_id);
    }

    if options.enqueue_reconcile {
        let job_id = next_id("job");
        let payload = ObjectReconcilePayload::new_v1(
            target.derived_object_id,
            target.artifact_id,
            target.derived_object_type,
        );
        let job = NewEnrichmentJob {
            job_id: job_id.clone(),
            artifact_id: target.artifact_id.map(str::to_string),
            job_type: JobType::ObjectReconcile,
            enrichment_tier: EnrichmentTier::Default,
            spawned_by_job_id: None,
            job_status: JobStatus::Pending,
            max_attempts: 3,
            priority_no: 60,
            required_capabilities: vec!["text".to_string()],
            payload_json: payload.to_json(),
        };
        insert_job_in_tx(tx, &job)?;
        reconcile_job_id = Some(job_id);
    }

    Ok((embed_job_id, reconcile_job_id))
}

fn upsert_archive_link_in_tx(
    tx: &rusqlite::Transaction<'_>,
    link: &NewArchiveLink,
    origin_kind: &str,
) -> StorageResult<String> {
    let persisted_id: String = tx
        .query_row(
            "INSERT INTO oa_archive_link
             (archive_link_id, source_object_id, target_object_id, link_type, predicate,
              confidence_score, rationale, origin_kind, contributed_by, valid_from, valid_to)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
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
                link.archive_link_id,
                link.source_object_id,
                link.target_object_id,
                link.link_type.as_str(),
                link.predicate,
                link.confidence_score,
                link.rationale,
                origin_kind,
                link.contributed_by,
                link.valid_from.as_ref().map(SourceTimestamp::as_str),
                link.valid_to.as_ref().map(SourceTimestamp::as_str),
            ],
            |row| row.get(0),
        )
        .map_err(|source| StorageError::InvalidDerivationWrite {
            detail: format!("failed to upsert archive link {}: {source}", link.archive_link_id),
        })?;
    sync_reconcile_links_for_archive_links(tx, std::slice::from_ref(link))?;
    Ok(persisted_id)
}

fn attach_agent_support_in_tx(
    tx: &rusqlite::Transaction<'_>,
    derived_object_id: &str,
    artifact_id: &str,
    contributed_by: Option<&str>,
) -> StorageResult<()> {
    let run_id = format!("agentrun-{}", next_id("sup"));
    tx.execute(
        "INSERT INTO oa_derivation_run
         (derivation_run_id, artifact_id, run_type, pipeline_name, pipeline_version, provider_name,
          run_status, input_scope_type, input_scope_json, started_at, completed_at)
         VALUES (?1, ?2, 'agent_contributed', 'agent_writeback', '2.0', ?3,
                 'completed', 'artifact', '{}',
                 strftime('%Y-%m-%dT%H:%M:%fZ','now'), strftime('%Y-%m-%dT%H:%M:%fZ','now'))",
        params![run_id, artifact_id, contributed_by],
    )
    .map_err(|source| StorageError::InvalidDerivationWrite {
        detail: format!(
            "failed to insert support derivation run for {derived_object_id}: {source}"
        ),
    })?;
    tx.execute(
        "INSERT INTO oa_object_support
         (support_id, derived_object_id, artifact_id, derivation_run_id, segment_id, origin_kind)
         VALUES (?1, ?2, ?3, ?4, NULL, 'agent_contributed')
         ON CONFLICT(derived_object_id, artifact_id, origin_kind) DO UPDATE SET
             derivation_run_id = excluded.derivation_run_id",
        params![next_id("sup"), derived_object_id, artifact_id, run_id],
    )
    .map_err(|source| StorageError::InvalidDerivationWrite {
        detail: format!("failed to record object support for {derived_object_id}: {source}"),
    })?;
    Ok(())
}

fn load_object_type_and_status(
    tx: &rusqlite::Transaction<'_>,
    object_id: &str,
) -> StorageResult<Option<(String, String)>> {
    tx.query_row(
        "SELECT derived_object_type, object_status
         FROM oa_derived_object
         WHERE derived_object_id = ?1",
        [object_id],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
    )
    .optional()
    .map_err(|source| StorageError::InvalidDerivationWrite {
        detail: format!("failed to inspect derived object {object_id}: {source}"),
    })
}

impl WritebackStore for SqliteWritebackStore {
    fn store_agent_memory(
        &self,
        memory: &ResolvedAgentMemory,
        options: WritebackOptions,
    ) -> StorageResult<WritebackResult> {
        with_sqlite_write_retry(&self.config, || {
            let mut connection = open_connection(&self.config)?;
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|source| db_err(&self.config, source))?;

            if let Some(id) = memory.artifact_id.as_deref() {
                ensure_artifact_exists(&tx, id)?;
            }

            let incoming_valid_from = memory.valid_from.as_ref().map(SourceTimestamp::as_str);
            let incoming_valid_to = memory.valid_to.as_ref().map(SourceTimestamp::as_str);

            // Determine gating outcome inside the transaction so concurrent
            // writers cannot race between lookup and insert/update/supersede.
            let mut action = WritebackAction::Added;
            let mut predecessor_id: Option<String> = None;

            if let Some(target_id) = memory.supersedes_object_id.as_deref() {
                let target_info = load_object_type_and_status(&tx, target_id)?;
                match target_info.as_ref().map(|(t, s)| (t.as_str(), s.as_str())) {
                    Some(("memory", "active")) => {
                        action = WritebackAction::Superseded;
                        predecessor_id = Some(target_id.to_string());
                    }
                    Some((other_type, "active")) => {
                        return Err(StorageError::InvalidDerivationWrite {
                            detail: format!(
                                "supersedes_object_id {target_id} targets {other_type}; only active memories may be superseded by store_memory"
                            ),
                        });
                    }
                    _ => {
                        return Err(StorageError::InvalidDerivationWrite {
                            detail: format!(
                                "supersedes_object_id {target_id} does not match an active memory"
                            ),
                        });
                    }
                }
            } else {
                // Exact content fingerprint + factual validity match -> NOOP
                let exact_dup: Option<(String, Option<String>)> = tx
                    .query_row(
                        "SELECT derived_object_id, artifact_id
                         FROM oa_derived_object
                         WHERE derived_object_type = 'memory'
                           AND object_status = 'active'
                           AND json_extract(object_json, '$.content_fingerprint') = ?1
                           AND COALESCE(valid_from, '') = COALESCE(?2, '')
                           AND COALESCE(valid_to, '') = COALESCE(?3, '')
                         LIMIT 1",
                        params![
                            &memory.content_fingerprint,
                            incoming_valid_from,
                            incoming_valid_to
                        ],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()
                    .map_err(|source| db_err(&self.config, source))?;
                if let Some((existing_id, existing_artifact_id)) = exact_dup {
                    if let Some(explicit_art) = memory.artifact_id.as_deref() {
                        if existing_artifact_id.as_deref() != Some(explicit_art) {
                            attach_agent_support_in_tx(
                                &tx,
                                &existing_id,
                                explicit_art,
                                memory.contributed_by.as_deref(),
                            )?;
                        }
                    }
                    tx.commit().map_err(|source| db_err(&self.config, source))?;
                    return Ok(WritebackResult {
                        action: WritebackAction::Noop,
                        derived_object_id: existing_id,
                        artifact_id: existing_artifact_id,
                        queued_embed_job_id: None,
                        queued_reconcile_job_id: None,
                    });
                }

                // Caller-supplied stable candidate_key -> UPDATE
                if let Some(caller_key) = memory.caller_candidate_key.as_deref() {
                    let existing_by_key: Option<(String, Option<String>, String)> = tx
                        .query_row(
                            "SELECT derived_object_id, artifact_id, origin_kind
                             FROM oa_derived_object
                             WHERE derived_object_type = 'memory'
                               AND object_status = 'active'
                               AND candidate_key = ?1
                             ORDER BY created_at DESC, derived_object_id DESC
                             LIMIT 1",
                            [caller_key],
                            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                        )
                        .optional()
                        .map_err(|source| db_err(&self.config, source))?;
                    if let Some((existing_id, existing_artifact_id, origin_kind)) = existing_by_key
                    {
                        if origin_kind == "inferred" {
                            // Never mutate a pipeline-owned inferred row in place (which would
                            // disappear on re-enrichment); replace with a new agent-authored row.
                            action = WritebackAction::Updated;
                            predecessor_id = Some(existing_id);
                        } else {
                            let target_artifact_id = match existing_artifact_id {
                                Some(id) => id,
                                None => match memory.artifact_id.as_deref() {
                                    Some(id) => id.to_string(),
                                    None => resolve_or_create_live_artifact_in_tx(
                                        &tx,
                                        &memory.session_key,
                                        &memory.session_title,
                                    )?,
                                },
                            };
                            let object_json = serde_json::json!({
                                "memory_type": memory.memory_type,
                                "candidate_key": memory.candidate_key,
                                "content_fingerprint": memory.content_fingerprint,
                                "memory_scope": "artifact",
                                "memory_scope_value": target_artifact_id,
                            })
                            .to_string();
                            tx.execute(
                                "UPDATE oa_derived_object
                                 SET title = ?2,
                                     body_text = ?3,
                                     object_json = ?4,
                                     valid_from = COALESCE(?5, valid_from),
                                     valid_to = COALESCE(?6, valid_to)
                                 WHERE derived_object_id = ?1",
                                params![
                                    existing_id,
                                    memory.title,
                                    memory.body_text,
                                    object_json,
                                    incoming_valid_from,
                                    incoming_valid_to,
                                ],
                            )
                            .map_err(|source| db_err(&self.config, source))?;

                            if let Some(explicit_art) = memory.artifact_id.as_deref() {
                                if explicit_art != target_artifact_id {
                                    attach_agent_support_in_tx(
                                        &tx,
                                        &existing_id,
                                        explicit_art,
                                        memory.contributed_by.as_deref(),
                                    )?;
                                }
                            }

                            let (queued_embed_job_id, queued_reconcile_job_id) =
                                enqueue_writeback_jobs_in_tx(
                                    &tx,
                                    &WritebackJobTarget {
                                        derived_object_id: &existing_id,
                                        artifact_id: Some(&target_artifact_id),
                                        scope_type: ScopeType::Artifact,
                                        derived_object_type: DerivedObjectType::Memory,
                                        title: &memory.title,
                                        body_text: &memory.body_text,
                                    },
                                    options,
                                )?;

                            tx.commit().map_err(|source| db_err(&self.config, source))?;
                            return Ok(WritebackResult {
                                action: WritebackAction::Updated,
                                derived_object_id: existing_id,
                                artifact_id: Some(target_artifact_id),
                                queued_embed_job_id,
                                queued_reconcile_job_id,
                            });
                        }
                    }
                }
            }

            let artifact_id = match memory.artifact_id.as_deref() {
                Some(id) => id.to_string(),
                None => resolve_or_create_live_artifact_in_tx(
                    &tx,
                    &memory.session_key,
                    &memory.session_title,
                )?,
            };

            let derivation_run_id = format!("agentrun-{}", memory.derived_object_id);
            tx.execute(
                "INSERT INTO oa_derivation_run
                 (derivation_run_id, artifact_id, run_type, pipeline_name, pipeline_version, provider_name,
                  run_status, input_scope_type, input_scope_json, started_at, completed_at)
                 VALUES (?1, ?2, 'agent_contributed', 'agent_writeback', '2.0', ?3,
                         'completed', 'artifact', '{}',
                         strftime('%Y-%m-%dT%H:%M:%fZ','now'), strftime('%Y-%m-%dT%H:%M:%fZ','now'))",
                params![derivation_run_id, artifact_id, memory.contributed_by],
            )
            .map_err(|source| db_err(&self.config, source))?;

            let object_json = serde_json::json!({
                "memory_type": memory.memory_type,
                "candidate_key": memory.candidate_key,
                "content_fingerprint": memory.content_fingerprint,
                "memory_scope": "artifact",
                "memory_scope_value": artifact_id,
            })
            .to_string();

            tx.execute(
                "INSERT INTO oa_derived_object
                 (derived_object_id, artifact_id, derivation_run_id, derived_object_type, origin_kind,
                  object_status, scope_type, scope_id, title, body_text, object_json, valid_from, valid_to)
                 VALUES (?1, ?2, ?3, 'memory', 'agent_contributed', 'active', 'artifact', ?2, ?4, ?5, ?6, ?7, ?8)",
                params![
                    memory.derived_object_id,
                    artifact_id,
                    derivation_run_id,
                    memory.title,
                    memory.body_text,
                    object_json,
                    incoming_valid_from,
                    incoming_valid_to,
                ],
            )
            .map_err(|source| db_err(&self.config, source))?;

            if let Some(old_id) = predecessor_id.as_deref() {
                let updated = tx
                    .execute(
                        "UPDATE oa_derived_object
                         SET object_status = 'superseded'
                         WHERE derived_object_id = ?1
                           AND object_status = 'active'
                           AND derived_object_type <> 'entity'",
                        [old_id],
                    )
                    .map_err(|source| db_err(&self.config, source))?;
                if updated == 0 {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!("failed to supersede predecessor {old_id}"),
                    });
                }
                let link = NewArchiveLink {
                    archive_link_id: next_id("alink"),
                    source_object_id: memory.derived_object_id.clone(),
                    target_object_id: old_id.to_string(),
                    link_type: ArchiveLinkType::Supersedes,
                    predicate: Some(match action {
                        WritebackAction::Updated => "updates".to_string(),
                        _ => "supersedes".to_string(),
                    }),
                    confidence_score: Some(1.0),
                    rationale: Some(match action {
                        WritebackAction::Updated => {
                            "Replaced inferred memory with agent-contributed update".to_string()
                        }
                        _ => "Explicitly superseded via agent writeback".to_string(),
                    }),
                    contributed_by: memory.contributed_by.clone(),
                    valid_from: memory.valid_from.clone(),
                    valid_to: None,
                };
                upsert_archive_link_in_tx(&tx, &link, "agent_contributed")?;
            }

            let (queued_embed_job_id, queued_reconcile_job_id) = enqueue_writeback_jobs_in_tx(
                &tx,
                &WritebackJobTarget {
                    derived_object_id: &memory.derived_object_id,
                    artifact_id: Some(&artifact_id),
                    scope_type: ScopeType::Artifact,
                    derived_object_type: DerivedObjectType::Memory,
                    title: &memory.title,
                    body_text: &memory.body_text,
                },
                options,
            )?;

            tx.commit().map_err(|source| db_err(&self.config, source))?;
            Ok(WritebackResult {
                action,
                derived_object_id: memory.derived_object_id.clone(),
                artifact_id: Some(artifact_id),
                queued_embed_job_id,
                queued_reconcile_job_id,
            })
        })
    }

    fn store_agent_entity(
        &self,
        entity: &ResolvedAgentEntity,
        options: WritebackOptions,
    ) -> StorageResult<WritebackResult> {
        with_sqlite_write_retry(&self.config, || {
            let mut connection = open_connection(&self.config)?;
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|source| db_err(&self.config, source))?;

            if let Some(artifact_id) = entity.support_artifact_id.as_deref() {
                ensure_artifact_exists(&tx, artifact_id)?;
            }

            let existing: Option<(String, Option<String>, Option<String>)> = tx
                .query_row(
                    "SELECT derived_object_id, title, body_text
                     FROM oa_derived_object
                     WHERE derived_object_type = 'entity'
                       AND scope_type = 'global'
                       AND object_status = 'active'
                       AND candidate_key = ?1
                     LIMIT 1",
                    [&entity.candidate_key],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(|source| db_err(&self.config, source))?;

            let object_json = serde_json::json!({
                "entity_type": entity.entity_type,
                "candidate_key": entity.candidate_key,
                "content_fingerprint": entity.content_fingerprint,
            })
            .to_string();

            let (action, resolved_id, should_enqueue, needs_run) =
                if let Some((existing_id, existing_title, existing_body)) = existing {
                    let same_title = existing_title
                        .as_deref()
                        .unwrap_or_default()
                        .trim()
                        .eq_ignore_ascii_case(entity.title.trim());
                    let same_body = existing_body
                        .as_deref()
                        .unwrap_or_default()
                        .trim()
                        .eq_ignore_ascii_case(entity.body_text.trim());
                    if same_title && same_body {
                        (
                            WritebackAction::Noop,
                            existing_id,
                            false,
                            entity.support_artifact_id.is_some(),
                        )
                    } else {
                        // Canonical entity updates in place so its stable derived_object_id
                        // preserves all existing inbound `About` and structural edges.
                        tx.execute(
                            "UPDATE oa_derived_object
                         SET title = ?2,
                             body_text = ?3,
                             object_json = ?4
                         WHERE derived_object_id = ?1",
                            params![existing_id, entity.title, entity.body_text, object_json],
                        )
                        .map_err(|source| db_err(&self.config, source))?;
                        (
                            WritebackAction::Updated,
                            existing_id,
                            true,
                            entity.support_artifact_id.is_some(),
                        )
                    }
                } else {
                    (
                        WritebackAction::Added,
                        entity.derived_object_id.clone(),
                        true,
                        true,
                    )
                };

            let derivation_run_id = if needs_run {
                let run_id = format!("agentrun-{}", next_id("ent"));
                tx.execute(
                    "INSERT INTO oa_derivation_run
                     (derivation_run_id, artifact_id, run_type, pipeline_name, pipeline_version, provider_name,
                      run_status, input_scope_type, input_scope_json, started_at, completed_at)
                     VALUES (?1, ?2, 'agent_contributed', 'agent_writeback', '2.0', ?3,
                             'completed', 'artifact', '{}',
                             strftime('%Y-%m-%dT%H:%M:%fZ','now'), strftime('%Y-%m-%dT%H:%M:%fZ','now'))",
                    params![run_id, entity.support_artifact_id, entity.contributed_by],
                )
                .map_err(|source| db_err(&self.config, source))?;
                Some(run_id)
            } else {
                None
            };

            if action == WritebackAction::Added {
                tx.execute(
                    "INSERT INTO oa_derived_object
                     (derived_object_id, artifact_id, derivation_run_id, derived_object_type, origin_kind,
                      object_status, scope_type, scope_id, title, body_text, object_json)
                     VALUES (?1, NULL, ?2, 'entity', 'agent_contributed', 'active', 'global', ?3, ?4, ?5, ?6)",
                    params![
                        entity.derived_object_id,
                        derivation_run_id.as_deref().expect("run inserted for add"),
                        entity.candidate_key,
                        entity.title,
                        entity.body_text,
                        object_json,
                    ],
                )
                .map_err(|source| db_err(&self.config, source))?;
            }

            if let Some(artifact_id) = entity.support_artifact_id.as_deref() {
                tx.execute(
                    "INSERT INTO oa_object_support
                     (support_id, derived_object_id, artifact_id, derivation_run_id, segment_id, origin_kind)
                     VALUES (?1, ?2, ?3, ?4, NULL, 'agent_contributed')
                     ON CONFLICT(derived_object_id, artifact_id, origin_kind) DO UPDATE SET
                         derivation_run_id = excluded.derivation_run_id",
                    params![
                        next_id("sup"),
                        resolved_id,
                        artifact_id,
                        derivation_run_id.as_deref().expect("run inserted for support"),
                    ],
                )
                .map_err(|source| db_err(&self.config, source))?;
            }

            let (queued_embed_job_id, queued_reconcile_job_id) = if should_enqueue {
                enqueue_writeback_jobs_in_tx(
                    &tx,
                    &WritebackJobTarget {
                        derived_object_id: &resolved_id,
                        artifact_id: None,
                        scope_type: ScopeType::Global,
                        derived_object_type: DerivedObjectType::Entity,
                        title: &entity.title,
                        body_text: &entity.body_text,
                    },
                    WritebackOptions {
                        enqueue_embed: options.enqueue_embed,
                        enqueue_reconcile: options.enqueue_reconcile
                            && action == WritebackAction::Added,
                    },
                )?
            } else {
                (None, None)
            };

            tx.commit().map_err(|source| db_err(&self.config, source))?;
            Ok(WritebackResult {
                action,
                derived_object_id: resolved_id,
                artifact_id: entity.support_artifact_id.clone(),
                queued_embed_job_id,
                queued_reconcile_job_id,
            })
        })
    }

    fn store_archive_link(&self, link: &NewArchiveLink) -> StorageResult<String> {
        with_sqlite_write_retry(&self.config, || {
            let mut connection = open_connection(&self.config)?;
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|source| db_err(&self.config, source))?;

            let source_info = load_object_type_and_status(&tx, &link.source_object_id)?;
            let target_info = load_object_type_and_status(&tx, &link.target_object_id)?;
            let Some((_, source_status)) = source_info else {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!("source object {} does not exist", link.source_object_id),
                });
            };
            let Some((target_type, target_status)) = target_info else {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!("target object {} does not exist", link.target_object_id),
                });
            };
            if source_status != "active" {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "source object {} is not active (status={source_status})",
                        link.source_object_id
                    ),
                });
            }
            if target_status != "active" {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "target object {} is not active (status={target_status})",
                        link.target_object_id
                    ),
                });
            }

            if link.link_type == ArchiveLinkType::Supersedes {
                if target_type == "entity" {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!(
                            "canonical entity {} cannot be superseded via a revision link",
                            link.target_object_id
                        ),
                    });
                }
                let reverse_exists: bool = tx
                    .query_row(
                        "SELECT EXISTS(
                             SELECT 1 FROM oa_archive_link
                             WHERE source_object_id = ?1
                               AND target_object_id = ?2
                               AND link_type = 'supersedes'
                               AND invalidated_at IS NULL
                         )",
                        params![link.target_object_id, link.source_object_id],
                        |row| row.get(0),
                    )
                    .map_err(|source| db_err(&self.config, source))?;
                if reverse_exists {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!(
                            "supersession cycle rejected between {} and {}",
                            link.source_object_id, link.target_object_id
                        ),
                    });
                }
            }

            let persisted_id = upsert_archive_link_in_tx(&tx, link, "agent_contributed")?;
            if link.link_type == ArchiveLinkType::Supersedes {
                let updated = tx
                    .execute(
                        "UPDATE oa_derived_object
                         SET object_status = 'superseded'
                         WHERE derived_object_id = ?1
                           AND object_status = 'active'
                           AND derived_object_type <> 'entity'",
                        [&link.target_object_id],
                    )
                    .map_err(|source| db_err(&self.config, source))?;
                if updated == 0 {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!(
                            "failed to mark target {} as superseded",
                            link.target_object_id
                        ),
                    });
                }
            }
            tx.commit().map_err(|source| db_err(&self.config, source))?;
            Ok(persisted_id)
        })
    }

    fn invalidate_archive_link(&self, archive_link_id: &str) -> StorageResult<()> {
        with_sqlite_write_retry(&self.config, || {
            let mut connection = open_connection(&self.config)?;
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|source| db_err(&self.config, source))?;
            let link_type: Option<String> = tx
                .query_row(
                    "SELECT link_type
                     FROM oa_archive_link
                     WHERE archive_link_id = ?1
                       AND invalidated_at IS NULL",
                    [archive_link_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|source| db_err(&self.config, source))?;
            let Some(link_type) = link_type else {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!("no active archive link found with id {archive_link_id}"),
                });
            };
            if link_type == "supersedes" {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "cannot invalidate supersedes revision link {archive_link_id} without restoring predecessor status"
                    ),
                });
            }
            tx.execute(
                "UPDATE oa_archive_link
                 SET invalidated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
                 WHERE archive_link_id = ?1
                   AND invalidated_at IS NULL",
                [archive_link_id],
            )
            .map_err(|source| db_err(&self.config, source))?;
            tx.commit().map_err(|source| db_err(&self.config, source))?;
            Ok(())
        })
    }

    fn update_object_status(&self, update: &UpdateObjectStatus) -> StorageResult<()> {
        with_sqlite_write_retry(&self.config, || {
            let mut connection = open_connection(&self.config)?;
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|source| db_err(&self.config, source))?;

            let Some((target_type, target_status)) =
                load_object_type_and_status(&tx, &update.derived_object_id)?
            else {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "no active derived object found with id {} to update",
                        update.derived_object_id
                    ),
                });
            };
            if target_status != "active" {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "no active derived object found with id {} to update",
                        update.derived_object_id
                    ),
                });
            }

            if update.new_status == ObjectStatus::Superseded {
                if target_type == "entity" {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!(
                            "canonical entity {} cannot be marked superseded",
                            update.derived_object_id
                        ),
                    });
                }
                let Some(replacement_id) = update
                    .replacement_object_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|id| !id.is_empty())
                else {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: "superseding an object requires replacement_object_id".to_string(),
                    });
                };
                if replacement_id == update.derived_object_id {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: "replacement_object_id must differ from derived_object_id"
                            .to_string(),
                    });
                }
                let Some((_, replacement_status)) =
                    load_object_type_and_status(&tx, replacement_id)?
                else {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!("replacement object {replacement_id} does not exist"),
                    });
                };
                if replacement_status != "active" {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!("replacement object {replacement_id} is not active"),
                    });
                }
                let link = NewArchiveLink {
                    archive_link_id: next_id("alink"),
                    source_object_id: replacement_id.to_string(),
                    target_object_id: update.derived_object_id.clone(),
                    link_type: ArchiveLinkType::Supersedes,
                    predicate: Some("supersedes".to_string()),
                    confidence_score: Some(1.0),
                    rationale: Some("Marked superseded via update_object".to_string()),
                    contributed_by: update.contributed_by.clone(),
                    valid_from: None,
                    valid_to: None,
                };
                upsert_archive_link_in_tx(&tx, &link, "agent_contributed")?;
            }

            let rows = tx
                .execute(
                    "UPDATE oa_derived_object
                     SET object_status = ?2
                     WHERE derived_object_id = ?1
                       AND object_status = 'active'",
                    params![update.derived_object_id, update.new_status.as_str()],
                )
                .map_err(|source| db_err(&self.config, source))?;
            if rows == 0 {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "no active derived object found with id {} to update",
                        update.derived_object_id
                    ),
                });
            }

            tx.commit().map_err(|source| db_err(&self.config, source))?;
            Ok(())
        })
    }
}
