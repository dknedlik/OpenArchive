use std::collections::HashSet;

use postgres::Client;

use crate::domain::SourceTimestamp;
use crate::error::{DbError, StorageError, StorageResult};
use crate::storage::derivation_store::WriteDerivationAttempt;
use crate::storage::types::{NewDerivedObject, NewObjectSupport, ScopeType};
use crate::storage::writeback_store::NewArchiveLink;

fn pg_error(connection_string: &str, source: postgres::Error) -> StorageError {
    StorageError::Db(DbError::ConnectPostgres {
        connection_string: connection_string.to_string(),
        source: Box::new(source),
    })
}

pub fn insert_derivation_run(
    client: &mut Client,
    connection_string: &str,
    run: &crate::storage::types::NewDerivationRun,
) -> StorageResult<()> {
    client
        .execute(
            "INSERT INTO oa_derivation_run \
             (derivation_run_id, artifact_id, job_id, run_type, pipeline_name, pipeline_version, \
              provider_name, model_name, prompt_version, run_status, input_scope_type, \
              input_scope_json, started_at, completed_at, error_message) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::text::jsonb, \
                     $13::text::timestamptz, $14::text::timestamptz, $15)",
            &[
                &run.derivation_run_id,
                &run.artifact_id,
                &run.job_id,
                &run.run_type.as_str(),
                &run.pipeline_name,
                &run.pipeline_version,
                &run.provider_name,
                &run.model_name,
                &run.prompt_version,
                &run.run_status.as_str(),
                &run.input_scope_type.as_str(),
                &run.input_scope_json,
                &run.started_at.as_str(),
                &run.completed_at.as_ref().map(SourceTimestamp::as_str),
                &run.error_message,
            ],
        )
        .map_err(|source| pg_error(connection_string, source))?;

    Ok(())
}

pub fn find_active_global_entity_by_key(
    client: &mut Client,
    connection_string: &str,
    candidate_key: &str,
) -> StorageResult<Option<String>> {
    let row = client
        .query_opt(
            "SELECT derived_object_id
             FROM oa_derived_object
             WHERE derived_object_type = 'entity'
               AND scope_type = 'global'
               AND object_status = 'active'
               AND candidate_key = $1
             LIMIT 1",
            &[&candidate_key],
        )
        .map_err(|source| pg_error(connection_string, source))?;
    Ok(row.map(|row| row.get::<_, String>(0)))
}

pub fn insert_derived_object(
    client: &mut Client,
    connection_string: &str,
    object: &crate::storage::types::NewDerivedObject,
) -> StorageResult<()> {
    let valid_from = object.valid_from.as_ref().map(SourceTimestamp::as_str);
    let valid_to = object.valid_to.as_ref().map(SourceTimestamp::as_str);
    client
        .execute(
            "INSERT INTO oa_derived_object \
             (derived_object_id, artifact_id, derivation_run_id, derived_object_type, origin_kind, \
              object_status, confidence_score, confidence_label, scope_type, scope_id, title, \
              body_text, object_json, valid_from, valid_to) \
             VALUES ($1, $2, $3, $4, $5, $6, $7::double precision, $8, $9, $10, $11, $12, \
                     $13::text::jsonb, $14::text::timestamptz, $15::text::timestamptz)",
            &[
                &object.derived_object_id,
                &object.artifact_id,
                &object.derivation_run_id,
                &object.payload.derived_object_type().as_str(),
                &object.origin_kind.as_str(),
                &object.object_status.as_str(),
                &object.confidence_score,
                &object.confidence_label,
                &object.scope_type.as_str(),
                &object.scope_id,
                &object.payload.title(),
                &object.payload.body_text(),
                &object.payload.object_json(),
                &valid_from,
                &valid_to,
            ],
        )
        .map_err(|source| pg_error(connection_string, source))?;

    Ok(())
}

/// Lock an artifact row `FOR UPDATE` so concurrent derivation attempts for the
/// same artifact serialize cleanly before retiring objects or withdrawing support.
pub fn lock_artifact_for_derivation(
    client: &mut Client,
    connection_string: &str,
    artifact_id: &str,
) -> StorageResult<()> {
    let row = client
        .query_opt(
            "SELECT artifact_id FROM oa_artifact WHERE artifact_id = $1 FOR UPDATE",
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

/// Acquire a transaction-scoped advisory lock keyed by logical string to
/// serialize concurrent first-time canonical entity inserts or writeback gates.
pub fn acquire_xact_advisory_lock(
    client: &mut Client,
    connection_string: &str,
    lock_key: &str,
) -> StorageResult<()> {
    client
        .execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            &[&lock_key],
        )
        .map_err(|source| pg_error(connection_string, source))?;
    Ok(())
}

/// Supersede only pipeline-owned (`inferred`) derived objects for an artifact and
/// return previously supported inferred link IDs whose support was withdrawn.
pub fn supersede_active_inferred_derived_objects(
    client: &mut Client,
    connection_string: &str,
    artifact_id: &str,
) -> StorageResult<Vec<String>> {
    client
        .execute(
            "UPDATE oa_derived_object \
             SET object_status = 'superseded' \
             WHERE artifact_id = $1 \
               AND object_status = 'active' \
               AND origin_kind = 'inferred'",
            &[&artifact_id],
        )
        .map_err(|source| pg_error(connection_string, source))?;
    client
        .execute(
            "DELETE FROM oa_object_support \
             WHERE artifact_id = $1 \
               AND origin_kind = 'inferred'
               AND NOT EXISTS (
                   SELECT 1 FROM oa_derivation_run r
                   WHERE r.derivation_run_id = oa_object_support.derivation_run_id
                     AND r.run_type = 'entity_consolidation'
               )",
            &[&artifact_id],
        )
        .map_err(|source| pg_error(connection_string, source))?;

    let prev_link_rows = client
        .query(
            "SELECT archive_link_id \
             FROM oa_link_support \
             WHERE artifact_id = $1 \
               AND origin_kind = 'inferred'",
            &[&artifact_id],
        )
        .map_err(|source| pg_error(connection_string, source))?;
    let prev_link_ids = prev_link_rows
        .into_iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>();
    client
        .execute(
            "DELETE FROM oa_link_support \
             WHERE artifact_id = $1 \
               AND origin_kind = 'inferred'",
            &[&artifact_id],
        )
        .map_err(|source| pg_error(connection_string, source))?;

    Ok(prev_link_ids)
}

/// Pipeline reconciliation may only retire active pipeline-owned non-entity rows.
pub fn supersede_derived_object_by_id(
    client: &mut Client,
    connection_string: &str,
    derived_object_id: &str,
) -> StorageResult<bool> {
    let rows = client
        .execute(
            "UPDATE oa_derived_object \
             SET object_status = 'superseded' \
             WHERE derived_object_id = $1 \
               AND object_status = 'active' \
               AND origin_kind = 'inferred' \
               AND derived_object_type <> 'entity' \
               AND NOT (derived_object_type = 'summary' AND scope_type = 'global')",
            &[&derived_object_id],
        )
        .map_err(|source| pg_error(connection_string, source))?;
    Ok(rows > 0)
}

pub fn upsert_object_support(
    client: &mut Client,
    connection_string: &str,
    support: &NewObjectSupport,
    resolved_object_id: &str,
) -> StorageResult<()> {
    client
        .execute(
            "INSERT INTO oa_object_support \
             (support_id, derived_object_id, artifact_id, derivation_run_id, segment_id, origin_kind) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (derived_object_id, artifact_id, origin_kind) DO UPDATE \
             SET derivation_run_id = EXCLUDED.derivation_run_id, \
                 segment_id = COALESCE(EXCLUDED.segment_id, oa_object_support.segment_id)",
            &[
                &support.support_id,
                &resolved_object_id,
                &support.artifact_id,
                &support.derivation_run_id,
                &support.segment_id,
                &support.origin_kind.as_str(),
            ],
        )
        .map_err(|source| pg_error(connection_string, source))?;
    Ok(())
}

pub fn insert_archive_link(
    client: &mut Client,
    connection_string: &str,
    link: &NewArchiveLink,
) -> StorageResult<String> {
    let link_type = link.link_type.as_str();
    let valid_from = link.valid_from.as_ref().map(SourceTimestamp::as_str);
    let valid_to = link.valid_to.as_ref().map(SourceTimestamp::as_str);
    let row = client
        .query_one(
            "INSERT INTO oa_archive_link \
             (archive_link_id, source_object_id, target_object_id, link_type, predicate, \
              confidence_score, rationale, origin_kind, contributed_by, valid_from, valid_to) \
             VALUES ($1, $2, $3, $4, $5, $6::double precision, $7, 'inferred', $8, \
                     $9::text::timestamptz, $10::text::timestamptz) \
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
                &link.contributed_by,
                &valid_from,
                &valid_to,
            ],
        )
        .map_err(|source| pg_error(connection_string, source))?;

    Ok(row.get(0))
}

pub fn upsert_inferred_link_support(
    client: &mut Client,
    connection_string: &str,
    link_support_id: &str,
    archive_link_id: &str,
    artifact_id: &str,
    derivation_run_id: &str,
) -> StorageResult<()> {
    client
        .execute(
            "INSERT INTO oa_link_support \
             (link_support_id, archive_link_id, artifact_id, derivation_run_id, origin_kind) \
             VALUES ($1, $2, $3, $4, 'inferred') \
             ON CONFLICT (archive_link_id, artifact_id, origin_kind) DO UPDATE \
             SET derivation_run_id = EXCLUDED.derivation_run_id",
            &[
                &link_support_id,
                &archive_link_id,
                &artifact_id,
                &derivation_run_id,
            ],
        )
        .map_err(|source| pg_error(connection_string, source))?;
    Ok(())
}

pub fn retire_unsupported_inferred_links(
    client: &mut Client,
    connection_string: &str,
    candidate_link_ids: &[String],
) -> StorageResult<()> {
    for link_id in candidate_link_ids {
        client
            .execute(
                "UPDATE oa_archive_link \
                 SET invalidated_at = NOW() \
                 WHERE archive_link_id = $1 \
                   AND origin_kind = 'inferred' \
                   AND link_type <> 'supersedes' \
                   AND invalidated_at IS NULL \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM oa_link_support s \
                       WHERE s.archive_link_id = oa_archive_link.archive_link_id \
                   )",
                &[link_id],
            )
            .map_err(|source| pg_error(connection_string, source))?;
    }
    Ok(())
}

pub fn validate_derivation_attempt(
    client: &mut Client,
    connection_string: &str,
    attempt: &WriteDerivationAttempt,
) -> StorageResult<()> {
    crate::storage::derivation_store::validate_derivation_attempt_structure(attempt)?;

    if let Some(artifact_id) = attempt.run.artifact_id.as_deref() {
        if !artifact_exists(client, connection_string, artifact_id)? {
            return Err(StorageError::InvalidDerivationWrite {
                detail: format!("artifact {artifact_id} does not exist"),
            });
        }
    }

    let valid_new_object_ids = attempt
        .objects
        .iter()
        .map(|object_write| object_write.object.derived_object_id.as_str())
        .collect::<HashSet<_>>();
    for object_write in &attempt.objects {
        let object = &object_write.object;
        validate_scope(
            client,
            connection_string,
            attempt.run.artifact_id.as_deref(),
            object,
        )?;
    }
    for support in &attempt.supports {
        if let Some(seg_id) = support.segment_id.as_deref() {
            let scope_artifact_id = load_segment_artifact_id(client, connection_string, seg_id)?;
            if scope_artifact_id.as_deref() != Some(support.artifact_id.as_str()) {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "support segment {seg_id} does not belong to artifact {}",
                        support.artifact_id
                    ),
                });
            }
        }
    }

    for link in &attempt.archive_links {
        if !valid_new_object_ids.contains(link.source_object_id.as_str())
            && !derived_object_exists(client, connection_string, &link.source_object_id)?
        {
            return Err(StorageError::InvalidDerivationWrite {
                detail: format!(
                    "archive link {} references missing source object {}",
                    link.archive_link_id, link.source_object_id
                ),
            });
        }
        if !valid_new_object_ids.contains(link.target_object_id.as_str())
            && !derived_object_exists(client, connection_string, &link.target_object_id)?
        {
            return Err(StorageError::InvalidDerivationWrite {
                detail: format!(
                    "archive link {} references missing target object {}",
                    link.archive_link_id, link.target_object_id
                ),
            });
        }
    }

    Ok(())
}

fn validate_scope(
    client: &mut Client,
    connection_string: &str,
    run_artifact_id: Option<&str>,
    object: &NewDerivedObject,
) -> StorageResult<()> {
    match object.scope_type {
        ScopeType::Global => {
            if object.artifact_id.is_some() {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "global object {} must have artifact_id = None",
                        object.derived_object_id
                    ),
                });
            }
        }
        ScopeType::Artifact => {
            let Some(artifact_id) = object.artifact_id.as_deref() else {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "artifact-scoped object {} requires artifact_id",
                        object.derived_object_id
                    ),
                });
            };
            if let Some(run_art) = run_artifact_id {
                if artifact_id != run_art {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!(
                            "derived object {} belongs to artifact {} but attempt run artifact is {}",
                            object.derived_object_id, artifact_id, run_art
                        ),
                    });
                }
            }
            if object.scope_id != artifact_id {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "artifact-scoped object {} must use scope_id {} but found {}",
                        object.derived_object_id, artifact_id, object.scope_id
                    ),
                });
            }
        }
        ScopeType::Segment => {
            let Some(artifact_id) = object.artifact_id.as_deref() else {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "segment-scoped object {} requires artifact_id",
                        object.derived_object_id
                    ),
                });
            };
            let scope_artifact_id =
                load_segment_artifact_id(client, connection_string, &object.scope_id)?;
            if scope_artifact_id.as_deref() != Some(artifact_id) {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "segment-scoped object {} references segment {} outside artifact {}",
                        object.derived_object_id, object.scope_id, artifact_id
                    ),
                });
            }
        }
    }

    Ok(())
}

fn artifact_exists(
    client: &mut Client,
    connection_string: &str,
    artifact_id: &str,
) -> StorageResult<bool> {
    let row = client
        .query_opt(
            "SELECT artifact_id FROM oa_artifact WHERE artifact_id = $1",
            &[&artifact_id],
        )
        .map_err(|source| pg_error(connection_string, source))?;

    Ok(row.map(|row| row.get::<_, String>(0)).as_deref() == Some(artifact_id))
}

fn derived_object_exists(
    client: &mut Client,
    connection_string: &str,
    derived_object_id: &str,
) -> StorageResult<bool> {
    let row = client
        .query_opt(
            "SELECT derived_object_id FROM oa_derived_object WHERE derived_object_id = $1",
            &[&derived_object_id],
        )
        .map_err(|source| pg_error(connection_string, source))?;

    Ok(row.map(|row| row.get::<_, String>(0)).as_deref() == Some(derived_object_id))
}

fn load_segment_artifact_id(
    client: &mut Client,
    connection_string: &str,
    segment_id: &str,
) -> StorageResult<Option<String>> {
    let row = client
        .query_opt(
            "SELECT artifact_id FROM oa_segment WHERE segment_id = $1",
            &[&segment_id],
        )
        .map_err(|source| pg_error(connection_string, source))?;

    Ok(row.map(|row| row.get::<_, String>(0)))
}
