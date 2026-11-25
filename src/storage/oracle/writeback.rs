use oracledb::{Connection, ErrorKind};
use sha2::{Digest, Sha256};

use crate::config::OracleConfig;
use crate::error::{StorageError, StorageResult};
use crate::storage::types::{
    ArchiveLinkType, DerivationRunStatus, DerivationRunType, DerivedObjectEmbeddingItem,
    DerivedObjectEmbeddingPayload, DerivedObjectType, EnrichmentTier, InputScopeType, JobStatus,
    JobType, NewDerivationRun, NewEnrichmentJob, NewObjectSupport, ObjectReconcilePayload,
    ObjectStatus, OriginKind, ScopeType,
};
use crate::storage::writeback_store::{
    NewArchiveLink, ResolvedAgentEntity, ResolvedAgentMemory, UpdateObjectStatus, WritebackAction,
    WritebackOptions, WritebackResult, WritebackStore,
};
use crate::SourceTimestamp;

use super::artifact_link::sync_reconcile_links_for_archive_links;
use super::derivation::{self, derivation_db_error};
use super::job;
use super::tx::in_transaction;
use super::{invalid_write, new_id, optional_row};

/// Applies agent writebacks and their provenance, links, and jobs atomically in Oracle.
pub struct OracleWritebackStore {
    config: OracleConfig,
}

impl OracleWritebackStore {
    pub fn new(config: OracleConfig) -> Self {
        Self { config }
    }
}

impl WritebackStore for OracleWritebackStore {
    fn store_agent_memory(
        &self,
        memory: &ResolvedAgentMemory,
        options: WritebackOptions,
    ) -> StorageResult<WritebackResult> {
        in_transaction(&self.config, "store agent memory", |conn| {
            store_memory(conn, memory, options)
        })
    }

    fn store_agent_entity(
        &self,
        entity: &ResolvedAgentEntity,
        options: WritebackOptions,
    ) -> StorageResult<WritebackResult> {
        in_transaction(&self.config, "store agent entity", |conn| {
            store_entity(conn, entity, options)
        })
    }

    fn store_archive_link(&self, link: &NewArchiveLink) -> StorageResult<String> {
        in_transaction(&self.config, "store archive link", |conn| {
            let target_type =
                lock_active_endpoints(conn, &link.source_object_id, &link.target_object_id)?;
            if link.link_type == ArchiveLinkType::Supersedes {
                validate_supersession(
                    conn,
                    &link.source_object_id,
                    &link.target_object_id,
                    &target_type,
                )?;
                set_status(conn, &link.target_object_id, ObjectStatus::Superseded)?;
            }
            upsert_link(conn, link)
        })
    }

    fn invalidate_archive_link(&self, archive_link_id: &str) -> StorageResult<()> {
        in_transaction(&self.config, "invalidate archive link", |conn| {
            let row = optional_row(
                conn,
                "SELECT link_type FROM oa_archive_link
                 WHERE archive_link_id = :1 AND invalidated_at IS NULL FOR UPDATE",
                &[&archive_link_id],
                "lock active archive link",
            )?
            .ok_or_else(|| {
                invalid_write(format!(
                    "no active archive link found with id {archive_link_id}"
                ))
            })?;
            let link_type: String = row
                .get(0)
                .map_err(|source| derivation_db_error("read active archive link type", source))?;
            if link_type == "supersedes" {
                return Err(invalid_write(format!(
                    "cannot invalidate supersedes revision link {archive_link_id} without restoring predecessor status"
                )));
            }
            conn.execute(
                "UPDATE oa_archive_link SET invalidated_at = SYSTIMESTAMP
                 WHERE archive_link_id = :1 AND invalidated_at IS NULL",
                &[&archive_link_id],
            )
            .map_err(|source| derivation_db_error("invalidate archive link", source))?;
            Ok(())
        })
    }

    fn update_object_status(&self, update: &UpdateObjectStatus) -> StorageResult<()> {
        in_transaction(&self.config, "update object status", |conn| {
            let target = &update.derived_object_id;
            if update.new_status == ObjectStatus::Superseded {
                let replacement = update
                    .replacement_object_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| {
                        invalid_write("superseding an object requires replacement_object_id")
                    })?;
                if replacement == target {
                    return Err(invalid_write(
                        "replacement_object_id must differ from derived_object_id",
                    ));
                }
                let target_type = lock_active_endpoints(conn, replacement, target)?;
                validate_supersession(conn, replacement, target, &target_type)?;
                upsert_link(
                    conn,
                    &supersedes_link(
                        replacement,
                        target,
                        "Marked superseded via update_object",
                        &update.contributed_by,
                        None,
                    ),
                )?;
            } else {
                lock_active_object(conn, target, "derived")?;
            }
            set_status(conn, target, update.new_status)
        })
    }
}

fn store_memory(
    conn: &Connection,
    memory: &ResolvedAgentMemory,
    options: WritebackOptions,
) -> StorageResult<WritebackResult> {
    if let Some(artifact_id) = memory.artifact_id.as_deref() {
        ensure_artifact_exists(conn, artifact_id)?;
    }
    lock_memory_keys(conn, memory)?;

    let valid_from = memory.valid_from.as_ref().map(SourceTimestamp::as_str);
    let valid_to = memory.valid_to.as_ref().map(SourceTimestamp::as_str);
    let mut action = WritebackAction::Added;
    let mut predecessor = None;
    if let Some(target) = memory.supersedes_object_id.as_deref() {
        let target_type = lock_active_object(conn, target, "supersession target")?;
        if target_type != "memory" {
            return Err(invalid_write(format!(
                "supersedes_object_id {target} targets {target_type}; only active memories may be superseded by store_memory"
            )));
        }
        action = WritebackAction::Superseded;
        predecessor = Some(target.to_string());
    } else {
        let duplicate = optional_row(
            conn,
            "SELECT derived_object_id, artifact_id
             FROM oa_derived_object
             WHERE object_status = 'active' AND derived_object_id = (
                 SELECT d.derived_object_id
                 FROM oa_derived_object d
                 CROSS JOIN (
                     SELECT TO_TIMESTAMP_TZ(:1, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM') valid_from,
                            TO_TIMESTAMP_TZ(:2, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM') valid_to
                     FROM dual
                 ) incoming
                 WHERE d.derived_object_type = 'memory' AND d.object_status = 'active'
                   AND JSON_VALUE(d.object_json, '$.content_fingerprint' RETURNING VARCHAR2(128 CHAR)) = :3
                   AND (d.valid_from = incoming.valid_from OR
                        (d.valid_from IS NULL AND incoming.valid_from IS NULL))
                   AND (d.valid_to = incoming.valid_to OR
                        (d.valid_to IS NULL AND incoming.valid_to IS NULL))
                   AND ROWNUM = 1
             ) FOR UPDATE",
            &[&valid_from, &valid_to, &memory.content_fingerprint],
            "find duplicate memory",
        )?;
        if let Some(row) = duplicate {
            let (id, artifact_id) = row
                .get::<String>(0)
                .and_then(|id| Ok((id, row.get::<Option<String>>(1)?)))
                .map_err(|source| derivation_db_error("read duplicate memory", source))?;
            attach_memory_support(conn, memory, &id, artifact_id.as_deref())?;
            return Ok(WritebackResult {
                action: WritebackAction::Noop,
                derived_object_id: id,
                artifact_id,
                queued_embed_job_id: None,
                queued_reconcile_job_id: None,
            });
        }

        if let Some(caller_key) = memory.caller_candidate_key.as_deref() {
            // Oracle forbids combining FETCH FIRST with FOR UPDATE in one query block.
            let existing = optional_row(
                conn,
                "SELECT derived_object_id, artifact_id, origin_kind
                 FROM oa_derived_object
                 WHERE object_status = 'active' AND derived_object_id = (
                     SELECT derived_object_id FROM oa_derived_object
                     WHERE derived_object_type = 'memory' AND object_status = 'active'
                       AND candidate_key = :1
                     ORDER BY created_at DESC, derived_object_id DESC FETCH FIRST 1 ROWS ONLY
                 ) FOR UPDATE",
                &[&caller_key],
                "find memory by candidate key",
            )?;
            if let Some(row) = existing {
                let (id, artifact_id, origin_kind) = (|| {
                    Ok((
                        row.get::<String>(0)?,
                        row.get::<String>(1)?,
                        row.get::<String>(2)?,
                    ))
                })()
                .map_err(|source| derivation_db_error("read memory by candidate key", source))?;
                if origin_kind == "inferred" {
                    action = WritebackAction::Updated;
                    predecessor = Some(id);
                } else {
                    let object_json = memory_json(memory, &artifact_id);
                    conn.execute(
                        "UPDATE oa_derived_object
                         SET title = :1, body_text = :2, object_json = :3,
                             valid_from = COALESCE(TO_TIMESTAMP_TZ(:4, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM'), valid_from),
                             valid_to = COALESCE(TO_TIMESTAMP_TZ(:5, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM'), valid_to)
                         WHERE derived_object_id = :6",
                        &[&memory.title, &memory.body_text, &object_json, &valid_from, &valid_to, &id],
                    )
                    .map_err(|source| derivation_db_error("update agent memory", source))?;
                    attach_memory_support(conn, memory, &id, Some(&artifact_id))?;
                    return finish_memory_write(
                        conn,
                        memory,
                        options,
                        WritebackAction::Updated,
                        id,
                        artifact_id,
                    );
                }
            }
        }
    }

    let artifact_id = match &memory.artifact_id {
        Some(id) => id.clone(),
        None => resolve_or_create_live_artifact(conn, memory)?,
    };
    let id = &memory.derived_object_id;
    let run_id = new_id("agentrun");
    insert_agent_run(conn, &run_id, Some(&artifact_id), &memory.contributed_by)?;
    conn.execute_named(
        "INSERT INTO oa_derived_object
         (derived_object_id, artifact_id, derivation_run_id, derived_object_type, origin_kind,
          object_status, scope_type, scope_id, title, body_text, object_json, valid_from, valid_to)
         VALUES (:object_id, :artifact_id, :run_id, 'memory', 'agent_contributed',
                 'active', 'artifact', :artifact_id, :title, :body, :object_json,
                 TO_TIMESTAMP_TZ(:valid_from, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM'),
                 TO_TIMESTAMP_TZ(:valid_to, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM'))",
        &[
            ("object_id", id),
            ("artifact_id", &artifact_id),
            ("run_id", &run_id),
            ("title", &memory.title),
            ("body", &memory.body_text),
            ("object_json", &memory_json(memory, &artifact_id)),
            ("valid_from", &valid_from),
            ("valid_to", &valid_to),
        ],
    )
    .map_err(|source| StorageError::InsertDerivedObject {
        derived_object_id: id.clone(),
        artifact_id: artifact_id.clone(),
        source: Box::new(source),
    })?;

    if let Some(predecessor) = predecessor {
        set_status(conn, &predecessor, ObjectStatus::Superseded)?;
        let rationale = if action == WritebackAction::Updated {
            "Inferred memory superseded by agent-contributed update"
        } else {
            "Explicitly superseded via agent writeback"
        };
        upsert_link(
            conn,
            &supersedes_link(
                id,
                &predecessor,
                rationale,
                &memory.contributed_by,
                memory.valid_from.clone(),
            ),
        )?;
    }

    finish_memory_write(conn, memory, options, action, id.clone(), artifact_id)
}

fn finish_memory_write(
    conn: &Connection,
    memory: &ResolvedAgentMemory,
    options: WritebackOptions,
    action: WritebackAction,
    id: String,
    artifact_id: String,
) -> StorageResult<WritebackResult> {
    let (queued_embed_job_id, queued_reconcile_job_id) = enqueue_writeback_jobs(
        conn,
        &WritebackJobTarget {
            derived_object_id: &id,
            artifact_id: Some(&artifact_id),
            scope_type: ScopeType::Artifact,
            derived_object_type: DerivedObjectType::Memory,
            title: &memory.title,
            body_text: &memory.body_text,
        },
        options,
    )?;
    if queued_embed_job_id.is_some() || queued_reconcile_job_id.is_some() {
        job::recompute_artifact_enrichment_status(conn, &artifact_id)?;
    }
    Ok(WritebackResult {
        action,
        derived_object_id: id,
        artifact_id: Some(artifact_id),
        queued_embed_job_id,
        queued_reconcile_job_id,
    })
}

fn memory_json(memory: &ResolvedAgentMemory, artifact_id: &str) -> String {
    serde_json::json!({
        "memory_type": memory.memory_type,
        "candidate_key": memory.candidate_key,
        "content_fingerprint": memory.content_fingerprint,
        "memory_scope": "artifact",
        "memory_scope_value": artifact_id,
    })
    .to_string()
}

fn lock_memory_keys(conn: &Connection, memory: &ResolvedAgentMemory) -> StorageResult<()> {
    // Row locks serialize gating even before a matching memory exists. Fixed hash
    // buckets bound table growth and sorted acquisition avoids lock-order inversions.
    let mut buckets = vec![memory_lock_bucket(
        "fingerprint",
        &memory.content_fingerprint,
    )];
    if let Some(key) = memory.caller_candidate_key.as_deref() {
        buckets.push(memory_lock_bucket("candidate", key));
    }
    buckets.sort_unstable();
    buckets.dedup();
    for bucket in buckets {
        let lock = || {
            super::read_statement(
                conn,
                "SELECT lock_bucket FROM oa_memory_writeback_lock WHERE lock_bucket = :1 FOR UPDATE",
            )
            .and_then(|statement| statement.query_row(&[&bucket]))
        };
        match lock() {
            Ok(_) => {}
            Err(source) if matches!(source.kind(), ErrorKind::NoDataFound) => {
                match conn.execute(
                    "INSERT INTO oa_memory_writeback_lock (lock_bucket) VALUES (:1)",
                    &[&bucket],
                ) {
                    Ok(_) => {}
                    Err(source) if source.db_error_code() == Some(1) => {
                        lock().map_err(|source| {
                            derivation_db_error("lock concurrent memory key", source)
                        })?;
                    }
                    Err(source) => {
                        return Err(derivation_db_error("insert memory key lock", source))
                    }
                }
            }
            Err(source) => return Err(derivation_db_error("lock memory key", source)),
        }
    }
    Ok(())
}

fn memory_lock_bucket(namespace: &str, key: &str) -> u16 {
    let hash = Sha256::new()
        .chain_update(namespace)
        .chain_update(key)
        .finalize();
    u16::from_be_bytes([hash[0], hash[1]])
}

fn resolve_or_create_live_artifact(
    conn: &Connection,
    memory: &ResolvedAgentMemory,
) -> StorageResult<String> {
    let lookup = || {
        optional_row(
            conn,
            "SELECT artifact_id FROM oa_artifact WHERE session_key = :1",
            &[&memory.session_key],
            "find live artifact",
        )?
        .map(|row| {
            row.get(0)
                .map_err(|source| derivation_db_error("read live artifact ID", source))
        })
        .transpose()
    };
    if let Some(id) = lookup()? {
        return Ok(id);
    }
    let artifact_id = new_id("art-live");
    let session_hash = format!("{:x}", Sha256::digest(memory.session_key.as_bytes()));
    match conn.execute_named(
        "INSERT INTO oa_artifact
         (artifact_id, import_id, artifact_class, source_type, artifact_status, enrichment_status,
          source_conversation_key, source_conversation_hash, session_key, title,
          started_at, ended_at, content_hash_version, content_facets_json, normalization_version)
         VALUES (:artifact_id, NULL, 'conversation', 'mcp_live', 'normalized', 'completed',
                 :session_key, :session_hash, :session_key, :title,
                 SYSTIMESTAMP, SYSTIMESTAMP, 'live-v1', '[\"writeback\"]', 'live-v1')",
        &[
            ("artifact_id", &artifact_id),
            ("session_key", &memory.session_key),
            ("session_hash", &session_hash),
            ("title", &memory.session_title),
        ],
    ) {
        Ok(_) => Ok(artifact_id),
        Err(source) if source.db_error_code() == Some(1) => {
            lookup()?.ok_or_else(|| derivation_db_error("create live artifact", source))
        }
        Err(source) => Err(derivation_db_error("create live artifact", source)),
    }
}

fn store_entity(
    conn: &Connection,
    entity: &ResolvedAgentEntity,
    options: WritebackOptions,
) -> StorageResult<WritebackResult> {
    let support = entity.support_artifact_id.as_deref();
    if let Some(artifact_id) = support {
        ensure_artifact_exists(conn, artifact_id)?;
    }
    let lookup = || {
        optional_row(
            conn,
            "SELECT derived_object_id, title, body_text FROM oa_derived_object
             WHERE derived_object_type = 'entity' AND scope_type = 'global'
               AND object_status = 'active' AND candidate_key = :1
             FOR UPDATE",
            &[&entity.candidate_key],
            "lock active canonical entity",
        )
    };
    let object_json = serde_json::json!({
        "entity_type": entity.entity_type,
        "candidate_key": entity.candidate_key,
        "content_fingerprint": entity.content_fingerprint,
    })
    .to_string();
    let run_id = new_id("agentrun");
    let (action, id) = if let Some(row) = lookup()? {
        let (id, title, body) = (|| {
            Ok((
                row.get::<String>(0)?,
                row.get::<Option<String>>(1)?,
                row.get::<Option<String>>(2)?,
            ))
        })()
        .map_err(|source| derivation_db_error("read canonical entity", source))?;
        if matches_description(title.as_deref(), &entity.title)
            && matches_description(body.as_deref(), &entity.body_text)
        {
            (WritebackAction::Noop, id)
        } else {
            conn.execute(
                "UPDATE oa_derived_object SET title = :1, body_text = :2, object_json = :3
                 WHERE derived_object_id = :4",
                &[&entity.title, &entity.body_text, &object_json, &id],
            )
            .map_err(|source| derivation_db_error("update canonical entity", source))?;
            (WritebackAction::Updated, id)
        }
    } else {
        conn.execute("SAVEPOINT insert_canonical_entity", &[])
            .map_err(|source| derivation_db_error("save canonical entity insert point", source))?;
        insert_agent_run(conn, &run_id, support, &entity.contributed_by)?;
        match conn.execute(
            "INSERT INTO oa_derived_object
             (derived_object_id, artifact_id, derivation_run_id, derived_object_type,
              origin_kind, object_status, scope_type, scope_id, title, body_text, object_json)
             VALUES (:1, NULL, :2, 'entity', 'agent_contributed', 'active', 'global', :3, :4, :5, :6)",
            &[&entity.derived_object_id, &run_id, &entity.candidate_key,
              &entity.title, &entity.body_text, &object_json],
        ) {
            Ok(_) => (WritebackAction::Added, entity.derived_object_id.clone()),
            Err(source) if source.db_error_code() == Some(1) => {
                // Discard the unused run before attaching support to the winning entity.
                conn.execute("ROLLBACK TO SAVEPOINT insert_canonical_entity", &[])
                    .map_err(|source| derivation_db_error("discard concurrent canonical entity insert", source))?;
                let winner = lookup()?.ok_or_else(|| derivation_db_error("insert canonical entity", source))?;
                let id = winner.get(0)
                    .map_err(|source| derivation_db_error("read winning canonical entity ID", source))?;
                (WritebackAction::Noop, id)
            }
            Err(source) => return Err(derivation_db_error("insert canonical entity", source)),
        }
    };

    if let Some(artifact_id) = support {
        if action != WritebackAction::Added {
            insert_agent_run(conn, &run_id, support, &entity.contributed_by)?;
        }
        upsert_support(conn, &id, artifact_id, &run_id)?;
    }
    let (queued_embed_job_id, queued_reconcile_job_id) = if action == WritebackAction::Noop {
        (None, None)
    } else {
        enqueue_writeback_jobs(
            conn,
            &WritebackJobTarget {
                derived_object_id: &id,
                artifact_id: None,
                scope_type: ScopeType::Global,
                derived_object_type: DerivedObjectType::Entity,
                title: &entity.title,
                body_text: &entity.body_text,
            },
            WritebackOptions {
                enqueue_embed: options.enqueue_embed,
                enqueue_reconcile: options.enqueue_reconcile && action == WritebackAction::Added,
            },
        )?
    };
    Ok(WritebackResult {
        action,
        derived_object_id: id,
        artifact_id: entity.support_artifact_id.clone(),
        queued_embed_job_id,
        queued_reconcile_job_id,
    })
}

fn matches_description(existing: Option<&str>, incoming: &str) -> bool {
    existing
        .unwrap_or_default()
        .trim()
        .eq_ignore_ascii_case(incoming.trim())
}

fn insert_agent_run(
    conn: &Connection,
    run_id: &str,
    artifact_id: Option<&str>,
    contributed_by: &Option<String>,
) -> StorageResult<()> {
    let now = SourceTimestamp::from(chrono::Utc::now());
    derivation::insert_derivation_run(
        conn,
        &NewDerivationRun {
            derivation_run_id: run_id.to_string(),
            artifact_id: artifact_id.map(str::to_string),
            job_id: None,
            run_type: DerivationRunType::AgentContributed,
            pipeline_name: "agent_writeback".to_string(),
            pipeline_version: "2.0".to_string(),
            provider_name: contributed_by.clone(),
            model_name: None,
            prompt_version: None,
            run_status: DerivationRunStatus::Completed,
            input_scope_type: InputScopeType::Artifact,
            input_scope_json: "{}".to_string(),
            started_at: now.clone(),
            completed_at: Some(now),
            error_message: None,
        },
    )
}

fn attach_memory_support(
    conn: &Connection,
    memory: &ResolvedAgentMemory,
    id: &str,
    existing_artifact_id: Option<&str>,
) -> StorageResult<()> {
    if let Some(artifact_id) = memory
        .artifact_id
        .as_deref()
        .filter(|id| Some(*id) != existing_artifact_id)
    {
        let run_id = new_id("agentrun");
        insert_agent_run(conn, &run_id, Some(artifact_id), &memory.contributed_by)?;
        upsert_support(conn, id, artifact_id, &run_id)?;
    }
    Ok(())
}

fn upsert_support(
    conn: &Connection,
    id: &str,
    artifact_id: &str,
    run_id: &str,
) -> StorageResult<()> {
    derivation::upsert_object_support(
        conn,
        &NewObjectSupport {
            support_id: new_id("sup"),
            derived_object_id: id.to_string(),
            artifact_id: artifact_id.to_string(),
            derivation_run_id: run_id.to_string(),
            segment_id: None,
            origin_kind: OriginKind::AgentContributed,
        },
        id,
    )
}

fn ensure_artifact_exists(conn: &Connection, artifact_id: &str) -> StorageResult<()> {
    optional_row(
        conn,
        "SELECT artifact_id FROM oa_artifact WHERE artifact_id = :1",
        &[&artifact_id],
        "validate writeback artifact",
    )?
    .map(|_| ())
    .ok_or_else(|| invalid_write(format!("artifact {artifact_id} does not exist")))
}

fn lock_active_endpoints(conn: &Connection, source: &str, target: &str) -> StorageResult<String> {
    if source == target {
        return Err(invalid_write("archive link source and target must differ"));
    }
    // Lock endpoints in the same order for concurrently submitted reverse links.
    if source < target {
        lock_active_object(conn, source, "source")?;
        lock_active_object(conn, target, "target")
    } else {
        let target_type = lock_active_object(conn, target, "target")?;
        lock_active_object(conn, source, "source")?;
        Ok(target_type)
    }
}

fn lock_active_object(conn: &Connection, id: &str, role: &str) -> StorageResult<String> {
    optional_row(
        conn,
        "SELECT derived_object_type FROM oa_derived_object
         WHERE derived_object_id = :1 AND object_status = 'active' FOR UPDATE",
        &[&id],
        "lock active derived object",
    )?
    .ok_or_else(|| invalid_write(format!("no active {role} object found with id {id}")))?
    .get(0)
    .map_err(|source| derivation_db_error("read active derived object type", source))
}

fn validate_supersession(
    conn: &Connection,
    source: &str,
    target: &str,
    target_type: &str,
) -> StorageResult<()> {
    if target_type == "entity" {
        return Err(invalid_write(format!(
            "canonical entity {target} cannot be superseded"
        )));
    }
    if optional_row(
        conn,
        "SELECT archive_link_id FROM oa_archive_link
         WHERE source_object_id = :1 AND target_object_id = :2
           AND link_type = 'supersedes' AND invalidated_at IS NULL",
        &[&target, &source],
        "check reverse supersession link",
    )?
    .is_some()
    {
        return Err(invalid_write(format!(
            "supersession cycle rejected between {source} and {target}"
        )));
    }
    Ok(())
}

fn set_status(conn: &Connection, id: &str, status: ObjectStatus) -> StorageResult<()> {
    let status = status.as_str();
    let rows = conn
        .execute_named(
            "UPDATE oa_derived_object SET object_status = :status
         WHERE derived_object_id = :id AND object_status = 'active'
           AND (:status <> 'superseded' OR derived_object_type <> 'entity')",
            &[("status", &status), ("id", &id)],
        )
        .map_err(|source| derivation_db_error("update derived object status", source))?
        .rows_affected();
    if rows != 1 {
        return Err(invalid_write(format!(
            "could not set active derived object {id} to {status}"
        )));
    }
    Ok(())
}

fn supersedes_link(
    replacement: &str,
    predecessor: &str,
    rationale: &str,
    contributed_by: &Option<String>,
    valid_from: Option<SourceTimestamp>,
) -> NewArchiveLink {
    NewArchiveLink {
        archive_link_id: new_id("alink"),
        source_object_id: replacement.to_string(),
        target_object_id: predecessor.to_string(),
        link_type: ArchiveLinkType::Supersedes,
        predicate: Some("supersedes".to_string()),
        confidence_score: Some(1.0),
        rationale: Some(rationale.to_string()),
        contributed_by: contributed_by.clone(),
        valid_from,
        valid_to: None,
    }
}

fn upsert_link(conn: &Connection, link: &NewArchiveLink) -> StorageResult<String> {
    let persisted_id = derivation::insert_archive_link(conn, link, OriginKind::AgentContributed)?;
    sync_reconcile_links_for_archive_links(conn, std::slice::from_ref(link))?;
    Ok(persisted_id)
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
    conn: &Connection,
    target: &WritebackJobTarget<'_>,
    options: WritebackOptions,
) -> StorageResult<(Option<String>, Option<String>)> {
    let mut embed_job_id = None;
    let mut reconcile_job_id = None;

    if options.enqueue_embed {
        let job_id = new_id("job");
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
        job::insert_job(conn, &new_job)?;
        embed_job_id = Some(job_id);
    }

    if options.enqueue_reconcile {
        let job_id = new_id("job");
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
        job::insert_job(conn, &new_job)?;
        reconcile_job_id = Some(job_id);
    }

    Ok((embed_job_id, reconcile_job_id))
}
