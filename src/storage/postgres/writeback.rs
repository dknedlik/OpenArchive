use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use postgres::Client;
use sha2::{Digest, Sha256};

use crate::domain::SourceTimestamp;
use crate::error::{DbError, StorageError, StorageResult};
use crate::storage::types::{
    ArchiveLinkType, DerivedObjectEmbeddingItem, DerivedObjectEmbeddingPayload, DerivedObjectType,
    EnrichmentTier, JobStatus, JobType, NewEnrichmentJob, ObjectReconcilePayload, ObjectStatus,
    ScopeType,
};
use crate::storage::writeback_store::{
    NewArchiveLink, ResolvedAgentEntity, ResolvedAgentMemory, UpdateObjectStatus, WritebackAction,
    WritebackOptions, WritebackResult,
};

use super::{artifact_link, job};

static ID_COUNTER: AtomicU64 = AtomicU64::new(0);

fn next_id(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    let counter = ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}-{nanos}-{counter}")
}

fn sha256_hex(input: &str) -> String {
    format!("{:x}", Sha256::digest(input.as_bytes()))
}

fn pg_error(connection_string: &str, source: postgres::Error) -> StorageError {
    StorageError::Db(DbError::ConnectPostgres {
        connection_string: connection_string.to_string(),
        source: Box::new(source),
    })
}

fn ensure_artifact_exists(
    client: &mut Client,
    connection_string: &str,
    artifact_id: &str,
) -> StorageResult<()> {
    let row = client
        .query_opt(
            "SELECT artifact_id FROM oa_artifact WHERE artifact_id = $1",
            &[&artifact_id],
        )
        .map_err(|source| pg_error(connection_string, source))?;
    if row.is_none() {
        return Err(StorageError::InvalidDerivationWrite {
            detail: format!("artifact {artifact_id} does not exist"),
        });
    }
    Ok(())
}

fn resolve_or_create_live_artifact(
    client: &mut Client,
    connection_string: &str,
    session_key: &str,
    session_title: &str,
) -> StorageResult<String> {
    if let Some(row) = client
        .query_opt(
            "SELECT artifact_id FROM oa_artifact WHERE session_key = $1",
            &[&session_key],
        )
        .map_err(|source| pg_error(connection_string, source))?
    {
        return Ok(row.get(0));
    }

    let artifact_id = next_id("art-live");
    let session_hash = sha256_hex(session_key);
    client
        .execute(
            "INSERT INTO oa_artifact \
             (artifact_id, import_id, artifact_class, source_type, artifact_status, enrichment_status, \
              source_conversation_key, source_conversation_hash, session_key, title, \
              started_at, ended_at, content_hash_version, content_facets_json, normalization_version) \
             VALUES ($1, NULL, 'conversation', 'mcp_live', 'normalized', 'completed', \
                     $2, $3, $2, $4, NOW(), NOW(), 'live-v1', '[\"writeback\"]'::jsonb, 'live-v1') \
             ON CONFLICT (session_key) WHERE session_key IS NOT NULL DO NOTHING",
            &[&artifact_id, &session_key, &session_hash, &session_title],
        )
        .map_err(|source| pg_error(connection_string, source))?;

    let row = client
        .query_one(
            "SELECT artifact_id FROM oa_artifact WHERE session_key = $1",
            &[&session_key],
        )
        .map_err(|source| pg_error(connection_string, source))?;
    Ok(row.get(0))
}

struct WritebackJobTarget<'a> {
    derived_object_id: &'a str,
    artifact_id: Option<&'a str>,
    scope_type: ScopeType,
    derived_object_type: DerivedObjectType,
    title: &'a str,
    body_text: &'a str,
}

fn enqueue_writeback_jobs(
    client: &mut Client,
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
        let new_job = NewEnrichmentJob {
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
        job::insert_job(client, &new_job)?;
        embed_job_id = Some(job_id);
    }

    if options.enqueue_reconcile {
        let job_id = next_id("job");
        let payload = ObjectReconcilePayload::new_v1(
            target.derived_object_id,
            target.artifact_id,
            target.derived_object_type,
        );
        let new_job = NewEnrichmentJob {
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
        job::insert_job(client, &new_job)?;
        reconcile_job_id = Some(job_id);
    }

    Ok((embed_job_id, reconcile_job_id))
}

fn upsert_archive_link_in_tx(
    client: &mut Client,
    connection_string: &str,
    link: &NewArchiveLink,
    origin_kind: &str,
) -> StorageResult<String> {
    let link_type = link.link_type.as_str();
    let valid_from = link.valid_from.as_ref().map(SourceTimestamp::as_str);
    let valid_to = link.valid_to.as_ref().map(SourceTimestamp::as_str);
    let row = client
        .query_one(
            "INSERT INTO oa_archive_link \
             (archive_link_id, source_object_id, target_object_id, link_type, predicate, \
              confidence_score, rationale, origin_kind, contributed_by, valid_from, valid_to) \
             VALUES ($1, $2, $3, $4, $5, $6::double precision, $7, $8, $9, \
                     $10::text::timestamptz, $11::text::timestamptz) \
             ON CONFLICT (source_object_id, target_object_id, link_type) \
             WHERE invalidated_at IS NULL DO UPDATE \
             SET predicate = COALESCE(EXCLUDED.predicate, oa_archive_link.predicate), \
                 confidence_score = COALESCE(EXCLUDED.confidence_score, oa_archive_link.confidence_score), \
                 rationale = COALESCE(EXCLUDED.rationale, oa_archive_link.rationale), \
                 contributed_by = COALESCE(EXCLUDED.contributed_by, oa_archive_link.contributed_by), \
                 valid_from = COALESCE(EXCLUDED.valid_from, oa_archive_link.valid_from), \
                 valid_to = COALESCE(EXCLUDED.valid_to, oa_archive_link.valid_to) \
             RETURNING archive_link_id",
            &[
                &link.archive_link_id,
                &link.source_object_id,
                &link.target_object_id,
                &link_type,
                &link.predicate,
                &link.confidence_score,
                &link.rationale,
                &origin_kind,
                &link.contributed_by,
                &valid_from,
                &valid_to,
            ],
        )
        .map_err(|source| pg_error(connection_string, source))?;
    let persisted_id: String = row.get(0);
    artifact_link::sync_reconcile_links_for_archive_links(
        client,
        connection_string,
        std::slice::from_ref(link),
    )?;
    Ok(persisted_id)
}

fn attach_agent_support_in_tx(
    client: &mut Client,
    connection_string: &str,
    derived_object_id: &str,
    artifact_id: &str,
    contributed_by: Option<&str>,
    now_str: &str,
) -> StorageResult<()> {
    let run_id = format!("agentrun-{}", next_id("sup"));
    client
        .execute(
            "INSERT INTO oa_derivation_run \
             (derivation_run_id, artifact_id, job_id, run_type, pipeline_name, pipeline_version, \
              provider_name, model_name, prompt_version, run_status, input_scope_type, \
              input_scope_json, started_at, completed_at) \
             VALUES ($1, $2, NULL, 'agent_contributed', 'agent_writeback', '2.0', \
                     $3, NULL, NULL, 'completed', 'artifact', \
                     '{}'::jsonb, $4::text::timestamptz, $4::text::timestamptz)",
            &[&run_id, &artifact_id, &contributed_by, &now_str],
        )
        .map_err(|source| pg_error(connection_string, source))?;
    let support_id = next_id("sup");
    client
        .execute(
            "INSERT INTO oa_object_support \
             (support_id, derived_object_id, artifact_id, derivation_run_id, segment_id, origin_kind) \
             VALUES ($1, $2, $3, $4, NULL, 'agent_contributed') \
             ON CONFLICT (derived_object_id, artifact_id, origin_kind) DO UPDATE \
             SET derivation_run_id = EXCLUDED.derivation_run_id",
            &[&support_id, &derived_object_id, &artifact_id, &run_id],
        )
        .map_err(|source| pg_error(connection_string, source))?;
    Ok(())
}

fn load_object_type_and_status(
    client: &mut Client,
    connection_string: &str,
    object_id: &str,
    for_update: bool,
) -> StorageResult<Option<(String, String)>> {
    let sql = if for_update {
        "SELECT derived_object_type, object_status \
         FROM oa_derived_object \
         WHERE derived_object_id = $1 \
         FOR UPDATE"
    } else {
        "SELECT derived_object_type, object_status \
         FROM oa_derived_object \
         WHERE derived_object_id = $1"
    };
    let row = client
        .query_opt(sql, &[&object_id])
        .map_err(|source| pg_error(connection_string, source))?;
    Ok(row.map(|r| (r.get::<_, String>(0), r.get::<_, String>(1))))
}

pub fn store_agent_memory(
    client: &mut Client,
    connection_string: &str,
    memory: &ResolvedAgentMemory,
    options: WritebackOptions,
) -> StorageResult<WritebackResult> {
    let now_str = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, false);
    client
        .batch_execute("BEGIN")
        .map_err(|source| pg_error(connection_string, source))?;

    let result = (|| -> StorageResult<WritebackResult> {
        if let Some(id) = memory.artifact_id.as_deref() {
            ensure_artifact_exists(client, connection_string, id)?;
        }

        // Acquire deterministic transaction-scoped advisory locks before gating so
        // concurrent Postgres connections cannot both miss the same fingerprint or key.
        let mut lock_keys = vec![format!("oa:mem_fp:{}", memory.content_fingerprint)];
        if let Some(caller_key) = memory.caller_candidate_key.as_deref() {
            lock_keys.push(format!("oa:mem_key:{caller_key}"));
        }
        lock_keys.sort();
        lock_keys.dedup();
        for lock_key in &lock_keys {
            super::derivation::acquire_xact_advisory_lock(client, connection_string, lock_key)?;
        }

        let valid_from = memory.valid_from.as_ref().map(SourceTimestamp::as_str);
        let valid_to = memory.valid_to.as_ref().map(SourceTimestamp::as_str);

        let mut action = WritebackAction::Added;
        let mut predecessor_id: Option<String> = None;

        if let Some(target_id) = memory.supersedes_object_id.as_deref() {
            let target_info =
                load_object_type_and_status(client, connection_string, target_id, true)?;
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
            let exact_dup = client
                .query_opt(
                    "SELECT derived_object_id, artifact_id \
                     FROM oa_derived_object \
                     WHERE derived_object_type = 'memory' \
                       AND object_status = 'active' \
                       AND object_json->>'content_fingerprint' = $1 \
                       AND valid_from IS NOT DISTINCT FROM $2::text::timestamptz \
                       AND valid_to IS NOT DISTINCT FROM $3::text::timestamptz \
                     LIMIT 1",
                    &[&memory.content_fingerprint, &valid_from, &valid_to],
                )
                .map_err(|source| pg_error(connection_string, source))?;
            if let Some(row) = exact_dup {
                let existing_id: String = row.get(0);
                let existing_artifact_id: Option<String> = row.get(1);
                if let Some(explicit_art) = memory.artifact_id.as_deref() {
                    if existing_artifact_id.as_deref() != Some(explicit_art) {
                        attach_agent_support_in_tx(
                            client,
                            connection_string,
                            &existing_id,
                            explicit_art,
                            memory.contributed_by.as_deref(),
                            &now_str,
                        )?;
                    }
                }
                return Ok(WritebackResult {
                    action: WritebackAction::Noop,
                    derived_object_id: existing_id,
                    artifact_id: existing_artifact_id,
                    queued_embed_job_id: None,
                    queued_reconcile_job_id: None,
                });
            }

            if let Some(caller_key) = memory.caller_candidate_key.as_deref() {
                let existing_by_key = client
                    .query_opt(
                        "SELECT derived_object_id, artifact_id, origin_kind \
                         FROM oa_derived_object \
                         WHERE derived_object_type = 'memory' \
                           AND object_status = 'active' \
                           AND candidate_key = $1 \
                         ORDER BY created_at DESC, derived_object_id DESC \
                         LIMIT 1 \
                         FOR UPDATE",
                        &[&caller_key],
                    )
                    .map_err(|source| pg_error(connection_string, source))?;
                if let Some(row) = existing_by_key {
                    let existing_id: String = row.get(0);
                    let existing_artifact_id: Option<String> = row.get(1);
                    let origin_kind: String = row.get(2);
                    if origin_kind == "inferred" {
                        action = WritebackAction::Updated;
                        predecessor_id = Some(existing_id);
                    } else {
                        let target_artifact_id = match existing_artifact_id {
                            Some(id) => id,
                            None => match memory.artifact_id.as_deref() {
                                Some(id) => id.to_string(),
                                None => resolve_or_create_live_artifact(
                                    client,
                                    connection_string,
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
                        client
                            .execute(
                                "UPDATE oa_derived_object \
                                 SET title = $2, \
                                     body_text = $3, \
                                     object_json = $4::text::jsonb, \
                                     valid_from = COALESCE($5::text::timestamptz, valid_from), \
                                     valid_to = COALESCE($6::text::timestamptz, valid_to) \
                                 WHERE derived_object_id = $1",
                                &[
                                    &existing_id,
                                    &memory.title,
                                    &memory.body_text,
                                    &object_json,
                                    &valid_from,
                                    &valid_to,
                                ],
                            )
                            .map_err(|source| pg_error(connection_string, source))?;

                        if let Some(explicit_art) = memory.artifact_id.as_deref() {
                            if explicit_art != target_artifact_id {
                                attach_agent_support_in_tx(
                                    client,
                                    connection_string,
                                    &existing_id,
                                    explicit_art,
                                    memory.contributed_by.as_deref(),
                                    &now_str,
                                )?;
                            }
                        }

                        let (queued_embed_job_id, queued_reconcile_job_id) =
                            enqueue_writeback_jobs(
                                client,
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
                        if queued_embed_job_id.is_some() || queued_reconcile_job_id.is_some() {
                            job::recompute_artifact_enrichment_status(client, &target_artifact_id)?;
                        }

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
            None => resolve_or_create_live_artifact(
                client,
                connection_string,
                &memory.session_key,
                &memory.session_title,
            )?,
        };

        let derivation_run_id = format!("agentrun-{}", &memory.derived_object_id);
        client
            .execute(
                "INSERT INTO oa_derivation_run \
                 (derivation_run_id, artifact_id, job_id, run_type, pipeline_name, pipeline_version, \
                  provider_name, model_name, prompt_version, run_status, input_scope_type, \
                  input_scope_json, started_at, completed_at) \
                 VALUES ($1, $2, NULL, 'agent_contributed', 'agent_writeback', '2.0', \
                         $3, NULL, NULL, 'completed', 'artifact', \
                         '{}'::jsonb, $4::text::timestamptz, $4::text::timestamptz)",
                &[&derivation_run_id, &artifact_id, &memory.contributed_by, &now_str],
            )
            .map_err(|source| pg_error(connection_string, source))?;

        let object_json = serde_json::json!({
            "memory_type": memory.memory_type,
            "candidate_key": memory.candidate_key,
            "content_fingerprint": memory.content_fingerprint,
            "memory_scope": "artifact",
            "memory_scope_value": artifact_id,
        })
        .to_string();

        client
            .execute(
                "INSERT INTO oa_derived_object \
                 (derived_object_id, artifact_id, derivation_run_id, derived_object_type, origin_kind, \
                  object_status, confidence_score, confidence_label, scope_type, scope_id, title, \
                  body_text, object_json, valid_from, valid_to) \
                 VALUES ($1, $2, $3, 'memory', 'agent_contributed', \
                         'active', NULL, NULL, 'artifact', $2, $4, $5, $6::text::jsonb, \
                         $7::text::timestamptz, $8::text::timestamptz)",
                &[
                    &memory.derived_object_id,
                    &artifact_id,
                    &derivation_run_id,
                    &memory.title,
                    &memory.body_text,
                    &object_json,
                    &valid_from,
                    &valid_to,
                ],
            )
            .map_err(|source| pg_error(connection_string, source))?;

        if let Some(old_id) = predecessor_id.as_deref() {
            let updated = client
                .execute(
                    "UPDATE oa_derived_object \
                     SET object_status = 'superseded' \
                     WHERE derived_object_id = $1 \
                       AND object_status = 'active' \
                       AND derived_object_type <> 'entity'",
                    &[&old_id],
                )
                .map_err(|source| pg_error(connection_string, source))?;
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
            upsert_archive_link_in_tx(client, connection_string, &link, "agent_contributed")?;
        }

        let (queued_embed_job_id, queued_reconcile_job_id) = enqueue_writeback_jobs(
            client,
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
        if queued_embed_job_id.is_some() || queued_reconcile_job_id.is_some() {
            job::recompute_artifact_enrichment_status(client, &artifact_id)?;
        }

        Ok(WritebackResult {
            action,
            derived_object_id: memory.derived_object_id.clone(),
            artifact_id: Some(artifact_id),
            queued_embed_job_id,
            queued_reconcile_job_id,
        })
    })();

    match result {
        Ok(res) => {
            client
                .batch_execute("COMMIT")
                .map_err(|source| pg_error(connection_string, source))?;
            Ok(res)
        }
        Err(err) => {
            let _ = client.batch_execute("ROLLBACK");
            Err(err)
        }
    }
}

pub fn store_agent_entity(
    client: &mut Client,
    connection_string: &str,
    entity: &ResolvedAgentEntity,
    options: WritebackOptions,
) -> StorageResult<WritebackResult> {
    let now_str = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, false);
    client
        .batch_execute("BEGIN")
        .map_err(|source| pg_error(connection_string, source))?;

    let result = (|| -> StorageResult<WritebackResult> {
        if let Some(artifact_id) = entity.support_artifact_id.as_deref() {
            ensure_artifact_exists(client, connection_string, artifact_id)?;
        }

        let lock_key = format!("oa:entity:{}", entity.candidate_key);
        super::derivation::acquire_xact_advisory_lock(client, connection_string, &lock_key)?;

        let existing = client
            .query_opt(
                "SELECT derived_object_id, title, body_text \
                 FROM oa_derived_object \
                 WHERE derived_object_type = 'entity' \
                   AND scope_type = 'global' \
                   AND object_status = 'active' \
                   AND candidate_key = $1 \
                 LIMIT 1 \
                 FOR UPDATE",
                &[&entity.candidate_key],
            )
            .map_err(|source| pg_error(connection_string, source))?;

        let object_json = serde_json::json!({
            "entity_type": entity.entity_type,
            "candidate_key": entity.candidate_key,
            "content_fingerprint": entity.content_fingerprint,
        })
        .to_string();

        let (action, resolved_id, should_enqueue, needs_run) = if let Some(row) = existing {
            let existing_id: String = row.get(0);
            let existing_title: Option<String> = row.get(1);
            let existing_body: Option<String> = row.get(2);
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
                client
                    .execute(
                        "UPDATE oa_derived_object \
                         SET title = $2, body_text = $3, object_json = $4::text::jsonb \
                         WHERE derived_object_id = $1",
                        &[&existing_id, &entity.title, &entity.body_text, &object_json],
                    )
                    .map_err(|source| pg_error(connection_string, source))?;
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
            client
                .execute(
                    "INSERT INTO oa_derivation_run \
                     (derivation_run_id, artifact_id, job_id, run_type, pipeline_name, pipeline_version, \
                      provider_name, model_name, prompt_version, run_status, input_scope_type, \
                      input_scope_json, started_at, completed_at) \
                     VALUES ($1, $2, NULL, 'agent_contributed', 'agent_writeback', '2.0', \
                             $3, NULL, NULL, 'completed', 'artifact', \
                             '{}'::jsonb, $4::text::timestamptz, $4::text::timestamptz)",
                    &[
                        &run_id,
                        &entity.support_artifact_id,
                        &entity.contributed_by,
                        &now_str,
                    ],
                )
                .map_err(|source| pg_error(connection_string, source))?;
            Some(run_id)
        } else {
            None
        };

        if action == WritebackAction::Added {
            let run_id = derivation_run_id.as_deref().expect("run inserted for add");
            client
                .execute(
                    "INSERT INTO oa_derived_object \
                     (derived_object_id, artifact_id, derivation_run_id, derived_object_type, origin_kind, \
                      object_status, confidence_score, confidence_label, scope_type, scope_id, title, \
                      body_text, object_json) \
                     VALUES ($1, NULL, $2, 'entity', 'agent_contributed', \
                             'active', NULL, NULL, 'global', $3, $4, $5, $6::text::jsonb)",
                    &[
                        &entity.derived_object_id,
                        &run_id,
                        &entity.candidate_key,
                        &entity.title,
                        &entity.body_text,
                        &object_json,
                    ],
                )
                .map_err(|source| pg_error(connection_string, source))?;
        }

        if let Some(artifact_id) = entity.support_artifact_id.as_deref() {
            let run_id = derivation_run_id
                .as_deref()
                .expect("run inserted for support");
            let support_id = next_id("sup");
            client
                .execute(
                    "INSERT INTO oa_object_support \
                     (support_id, derived_object_id, artifact_id, derivation_run_id, segment_id, origin_kind) \
                     VALUES ($1, $2, $3, $4, NULL, 'agent_contributed') \
                     ON CONFLICT (derived_object_id, artifact_id, origin_kind) DO UPDATE \
                     SET derivation_run_id = EXCLUDED.derivation_run_id",
                    &[&support_id, &resolved_id, &artifact_id, &run_id],
                )
                .map_err(|source| pg_error(connection_string, source))?;
        }

        let (queued_embed_job_id, queued_reconcile_job_id) = if should_enqueue {
            enqueue_writeback_jobs(
                client,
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

        Ok(WritebackResult {
            action,
            derived_object_id: resolved_id,
            artifact_id: entity.support_artifact_id.clone(),
            queued_embed_job_id,
            queued_reconcile_job_id,
        })
    })();

    match result {
        Ok(res) => {
            client
                .batch_execute("COMMIT")
                .map_err(|source| pg_error(connection_string, source))?;
            Ok(res)
        }
        Err(err) => {
            let _ = client.batch_execute("ROLLBACK");
            Err(err)
        }
    }
}

pub fn store_archive_link(
    client: &mut Client,
    connection_string: &str,
    link: &NewArchiveLink,
) -> StorageResult<String> {
    client
        .batch_execute("BEGIN")
        .map_err(|source| pg_error(connection_string, source))?;
    let result = (|| -> StorageResult<String> {
        let source_info =
            load_object_type_and_status(client, connection_string, &link.source_object_id, false)?;
        let target_info = load_object_type_and_status(
            client,
            connection_string,
            &link.target_object_id,
            link.link_type == ArchiveLinkType::Supersedes,
        )?;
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
            let reverse = client
                .query_opt(
                    "SELECT archive_link_id FROM oa_archive_link \
                     WHERE source_object_id = $1 \
                       AND target_object_id = $2 \
                       AND link_type = 'supersedes' \
                       AND invalidated_at IS NULL \
                     LIMIT 1",
                    &[&link.target_object_id, &link.source_object_id],
                )
                .map_err(|source| pg_error(connection_string, source))?;
            if reverse.is_some() {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "supersession cycle rejected between {} and {}",
                        link.source_object_id, link.target_object_id
                    ),
                });
            }
        }

        let persisted_id =
            upsert_archive_link_in_tx(client, connection_string, link, "agent_contributed")?;
        if link.link_type == ArchiveLinkType::Supersedes {
            let updated = client
                .execute(
                    "UPDATE oa_derived_object \
                     SET object_status = 'superseded' \
                     WHERE derived_object_id = $1 \
                       AND object_status = 'active' \
                       AND derived_object_type <> 'entity'",
                    &[&link.target_object_id],
                )
                .map_err(|source| pg_error(connection_string, source))?;
            if updated == 0 {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "failed to mark target {} as superseded",
                        link.target_object_id
                    ),
                });
            }
        }
        Ok(persisted_id)
    })();
    match result {
        Ok(id) => {
            client
                .batch_execute("COMMIT")
                .map_err(|source| pg_error(connection_string, source))?;
            Ok(id)
        }
        Err(err) => {
            let _ = client.batch_execute("ROLLBACK");
            Err(err)
        }
    }
}

pub fn invalidate_archive_link(
    client: &mut Client,
    connection_string: &str,
    archive_link_id: &str,
) -> StorageResult<()> {
    client
        .batch_execute("BEGIN")
        .map_err(|source| pg_error(connection_string, source))?;
    let result = (|| -> StorageResult<()> {
        let row = client
            .query_opt(
                "SELECT link_type FROM oa_archive_link \
                 WHERE archive_link_id = $1 AND invalidated_at IS NULL \
                 FOR UPDATE",
                &[&archive_link_id],
            )
            .map_err(|source| pg_error(connection_string, source))?;
        let Some(row) = row else {
            return Err(StorageError::InvalidDerivationWrite {
                detail: format!("no active archive link found with id {archive_link_id}"),
            });
        };
        let link_type: String = row.get(0);
        if link_type == "supersedes" {
            return Err(StorageError::InvalidDerivationWrite {
                detail: format!(
                    "cannot invalidate supersedes revision link {archive_link_id} without restoring predecessor status"
                ),
            });
        }
        client
            .execute(
                "UPDATE oa_archive_link \
                 SET invalidated_at = NOW() \
                 WHERE archive_link_id = $1 AND invalidated_at IS NULL",
                &[&archive_link_id],
            )
            .map_err(|source| pg_error(connection_string, source))?;
        Ok(())
    })();
    match result {
        Ok(()) => {
            client
                .batch_execute("COMMIT")
                .map_err(|source| pg_error(connection_string, source))?;
            Ok(())
        }
        Err(err) => {
            let _ = client.batch_execute("ROLLBACK");
            Err(err)
        }
    }
}

pub fn update_object_status(
    client: &mut Client,
    connection_string: &str,
    update: &UpdateObjectStatus,
) -> StorageResult<()> {
    let status_str = update.new_status.as_str().to_string();
    client
        .batch_execute("BEGIN")
        .map_err(|source| pg_error(connection_string, source))?;
    let result = (|| -> StorageResult<()> {
        let Some((target_type, target_status)) = load_object_type_and_status(
            client,
            connection_string,
            &update.derived_object_id,
            true,
        )?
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
                    detail: "replacement_object_id must differ from derived_object_id".to_string(),
                });
            }
            let Some((_, replacement_status)) =
                load_object_type_and_status(client, connection_string, replacement_id, false)?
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
            upsert_archive_link_in_tx(client, connection_string, &link, "agent_contributed")?;
        }

        let rows = client
            .execute(
                "UPDATE oa_derived_object \
                 SET object_status = $2 \
                 WHERE derived_object_id = $1 \
                   AND object_status = 'active'",
                &[&update.derived_object_id, &status_str],
            )
            .map_err(|source| pg_error(connection_string, source))?;

        if rows == 0 {
            return Err(StorageError::InvalidDerivationWrite {
                detail: format!(
                    "no active derived object found with id {} to update",
                    update.derived_object_id
                ),
            });
        }
        Ok(())
    })();

    match result {
        Ok(()) => {
            client
                .batch_execute("COMMIT")
                .map_err(|source| pg_error(connection_string, source))?;
            Ok(())
        }
        Err(err) => {
            let _ = client.batch_execute("ROLLBACK");
            Err(err)
        }
    }
}
