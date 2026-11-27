use std::collections::HashSet;

use oracledb::{Connection, ErrorKind};

use crate::error::{StorageError, StorageResult};
use crate::storage::derivation_store::WriteDerivationAttempt;
use crate::storage::types::{
    DerivedObjectPayload, NewDerivationRun, NewDerivedObject, NewObjectSupport, OriginKind,
    ScopeType,
};
use crate::storage::writeback_store::NewArchiveLink;
use crate::SourceTimestamp;

pub fn insert_derivation_run(conn: &Connection, run: &NewDerivationRun) -> StorageResult<()> {
    let run_type = run.run_type.as_str();
    let run_status = run.run_status.as_str();
    let input_scope_type = run.input_scope_type.as_str();
    let started_at = run.started_at.as_str();
    let completed_at = run.completed_at.as_ref().map(|ts| ts.as_str());

    conn.execute(
        "INSERT INTO oa_derivation_run \
         (derivation_run_id, artifact_id, job_id, run_type, pipeline_name, pipeline_version, \
          provider_name, model_name, prompt_version, run_status, input_scope_type, \
          input_scope_json, started_at, completed_at, error_message) \
         VALUES (:1, :2, :3, :4, :5, :6, :7, :8, :9, :10, :11, :12, \
                 TO_TIMESTAMP_TZ(:13, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM'), \
                 TO_TIMESTAMP_TZ(:14, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM'), :15)",
        &[
            &run.derivation_run_id,
            &run.artifact_id,
            &run.job_id,
            &run_type,
            &run.pipeline_name,
            &run.pipeline_version,
            &run.provider_name,
            &run.model_name,
            &run.prompt_version,
            &run_status,
            &input_scope_type,
            &run.input_scope_json,
            &started_at,
            &completed_at,
            &run.error_message,
        ],
    )
    .map_err(|source| StorageError::InsertDerivationRun {
        derivation_run_id: run.derivation_run_id.clone(),
        artifact_id: run.artifact_id.clone().unwrap_or_default(),
        source: Box::new(source),
    })?;

    Ok(())
}

pub fn insert_derived_object(conn: &Connection, object: &NewDerivedObject) -> StorageResult<()> {
    let derived_object_type = object.payload.derived_object_type().as_str();
    let origin_kind = object.origin_kind.as_str();
    let object_status = object.object_status.as_str();
    let scope_type = object.scope_type.as_str();
    let title = object.payload.title();
    let body_text = object.payload.body_text();
    let object_json = object.payload.object_json();
    let valid_from = object.valid_from.as_ref().map(SourceTimestamp::as_str);
    let valid_to = object.valid_to.as_ref().map(SourceTimestamp::as_str);

    conn.execute(
        "INSERT INTO oa_derived_object \
         (derived_object_id, artifact_id, derivation_run_id, derived_object_type, origin_kind, \
          object_status, confidence_score, confidence_label, scope_type, scope_id, title, \
          body_text, object_json, valid_from, valid_to)
         VALUES (:1, :2, :3, :4, :5, :6, :7, :8, :9, :10, :11, :12, :13,
                 TO_TIMESTAMP_TZ(:14, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM'),
                 TO_TIMESTAMP_TZ(:15, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM'))",
        &[
            &object.derived_object_id,
            &object.artifact_id,
            &object.derivation_run_id,
            &derived_object_type,
            &origin_kind,
            &object_status,
            &object.confidence_score,
            &object.confidence_label,
            &scope_type,
            &object.scope_id,
            &title,
            &body_text,
            &object_json,
            &valid_from,
            &valid_to,
        ],
    )
    .map_err(|source| StorageError::InsertDerivedObject {
        derived_object_id: object.derived_object_id.clone(),
        artifact_id: object.artifact_id.clone().unwrap_or_default(),
        source: Box::new(source),
    })?;

    Ok(())
}

pub(super) fn lock_artifact_for_derivation(
    conn: &Connection,
    artifact_id: &str,
) -> StorageResult<()> {
    match super::read_statement(
        conn,
        "SELECT artifact_id FROM oa_artifact WHERE artifact_id = :1 FOR UPDATE",
    )
    .and_then(|statement| statement.query_row(&[&artifact_id]))
    {
        Ok(_) => Ok(()),
        Err(source) if matches!(source.kind(), ErrorKind::NoDataFound) => {
            Err(StorageError::InvalidDerivationWrite {
                detail: format!("artifact {artifact_id} does not exist"),
            })
        }
        Err(source) => Err(StorageError::ValidateArtifactOwnership {
            artifact_id: artifact_id.to_string(),
            source: Box::new(source),
        }),
    }
}

pub(super) fn resolve_derived_object(
    conn: &Connection,
    object: &NewDerivedObject,
) -> StorageResult<String> {
    if let DerivedObjectPayload::Entity { object_json, .. } = &object.payload {
        let candidate_key = &object_json.candidate_key;
        if !candidate_key.is_empty() {
            if let Some(id) = find_active_global_entity(conn, candidate_key)? {
                return Ok(id);
            }
            match insert_derived_object(conn, object) {
                Err(error) if matches!(&error, StorageError::InsertDerivedObject { source, .. } if source.db_error_code() == Some(1)) =>
                {
                    // A competing insert may have committed while Oracle checked the unique index.
                    return find_active_global_entity(conn, candidate_key)?.ok_or(error);
                }
                result => result?,
            }
            return Ok(object.derived_object_id.clone());
        }
    }
    insert_derived_object(conn, object)?;
    Ok(object.derived_object_id.clone())
}

fn find_active_global_entity(
    conn: &Connection,
    candidate_key: &str,
) -> StorageResult<Option<String>> {
    match super::read_statement(
        conn,
        "SELECT derived_object_id FROM oa_derived_object
         WHERE candidate_key = :1 AND derived_object_type = 'entity'
           AND scope_type = 'global' AND object_status = 'active'",
    )
    .and_then(|statement| statement.query_row(&[&candidate_key]))
    .and_then(|row| row.get(0))
    {
        Ok(id) => Ok(Some(id)),
        Err(source) if matches!(source.kind(), ErrorKind::NoDataFound) => Ok(None),
        Err(source) => Err(derivation_db_error("find active global entity", source)),
    }
}

pub(super) fn supersede_active_inferred_derived_objects(
    conn: &Connection,
    artifact_id: &str,
) -> StorageResult<Vec<String>> {
    conn.execute(
        "UPDATE oa_derived_object
         SET object_status = 'superseded'
         WHERE artifact_id = :1 AND object_status = 'active' AND origin_kind = 'inferred'",
        &[&artifact_id],
    )
    .map_err(|source| StorageError::UpdateDerivedObjectStatus {
        artifact_id: artifact_id.to_string(),
        source: Box::new(source),
    })?;
    conn.execute(
        "DELETE FROM oa_object_support WHERE artifact_id = :1 AND origin_kind = 'inferred'
               AND NOT EXISTS (
                   SELECT 1 FROM oa_derivation_run r
                   WHERE r.derivation_run_id = oa_object_support.derivation_run_id
                     AND r.run_type = 'entity_consolidation'
               )",
        &[&artifact_id],
    )
    .map_err(|source| derivation_db_error("withdraw inferred object support", source))?;

    let link_ids = super::read_statement(
        conn,
        "SELECT archive_link_id FROM oa_link_support
         WHERE artifact_id = :1 AND origin_kind = 'inferred'
         ORDER BY archive_link_id",
    )
    .and_then(|statement| statement.query(&[&artifact_id]))
    .and_then(|rows| rows.map(|row| row?.get(0)).collect::<Result<Vec<_>, _>>())
    .map_err(|source| derivation_db_error("load previous inferred link support", source))?;
    conn.execute(
        "DELETE FROM oa_link_support WHERE artifact_id = :1 AND origin_kind = 'inferred'",
        &[&artifact_id],
    )
    .map_err(|source| derivation_db_error("withdraw inferred link support", source))?;
    Ok(link_ids)
}

pub(super) fn supersede_derived_object_by_id(
    conn: &Connection,
    object_id: &str,
) -> StorageResult<bool> {
    conn.execute(
        "UPDATE oa_derived_object
         SET object_status = 'superseded'
         WHERE derived_object_id = :1 AND object_status = 'active'
           AND origin_kind = 'inferred' AND derived_object_type <> 'entity'
               AND NOT (derived_object_type = 'summary' AND scope_type = 'global')",
        &[&object_id],
    )
    .map(|result| result.rows_affected() != 0)
    .map_err(|source| derivation_db_error("supersede inferred derived object", source))
}

pub(super) fn upsert_object_support(
    conn: &Connection,
    support: &NewObjectSupport,
    resolved_id: &str,
) -> StorageResult<()> {
    conn.execute(
        "MERGE INTO oa_object_support t
         USING (SELECT :1 support_id, :2 derived_object_id, :3 artifact_id,
                       :4 derivation_run_id, :5 segment_id, :6 origin_kind FROM dual) s
         ON (t.derived_object_id = s.derived_object_id AND t.artifact_id = s.artifact_id
             AND t.origin_kind = s.origin_kind)
         WHEN MATCHED THEN UPDATE SET
             t.derivation_run_id = s.derivation_run_id,
             t.segment_id = COALESCE(s.segment_id, t.segment_id)
         WHEN NOT MATCHED THEN INSERT
             (support_id, derived_object_id, artifact_id, derivation_run_id, segment_id, origin_kind)
             VALUES (s.support_id, s.derived_object_id, s.artifact_id, s.derivation_run_id,
                     s.segment_id, s.origin_kind)",
        &[&support.support_id, &resolved_id, &support.artifact_id, &support.derivation_run_id,
          &support.segment_id, &support.origin_kind.as_str()],
    )
    .map_err(|source| derivation_db_error("upsert object support", source))?;
    Ok(())
}

pub(super) fn insert_archive_link(
    conn: &Connection,
    link: &NewArchiveLink,
    origin_kind: OriginKind,
) -> StorageResult<String> {
    let link_type = link.link_type.as_str();
    let valid_from = link.valid_from.as_ref().map(SourceTimestamp::as_str);
    let valid_to = link.valid_to.as_ref().map(SourceTimestamp::as_str);
    let lookup = || {
        super::read_statement(
            conn,
            "SELECT archive_link_id FROM oa_archive_link
             WHERE source_object_id = :1 AND target_object_id = :2 AND link_type = :3
               AND invalidated_at IS NULL",
        )
        .and_then(|statement| {
            statement.query_row(&[&link.source_object_id, &link.target_object_id, &link_type])
        })
        .and_then(|row| row.get::<String>(0))
    };
    let merge = || {
        conn.execute(
            "MERGE INTO oa_archive_link t
             USING (
                 SELECT :1 archive_link_id, :2 source_object_id, :3 target_object_id,
                        :4 link_type, :5 predicate, :6 confidence_score,
                        :7 contributed_by, :8 origin_kind,
                        TO_TIMESTAMP_TZ(:9, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM') valid_from,
                        TO_TIMESTAMP_TZ(:10, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM') valid_to
                 FROM dual
             ) s
             ON (t.source_object_id = s.source_object_id AND t.target_object_id = s.target_object_id
                 AND t.link_type = s.link_type AND t.invalidated_at IS NULL)
             WHEN MATCHED THEN UPDATE SET
                 t.predicate = COALESCE(s.predicate, t.predicate),
                 t.confidence_score = COALESCE(s.confidence_score, t.confidence_score),
                 t.contributed_by = COALESCE(s.contributed_by, t.contributed_by),
                 t.valid_from = COALESCE(s.valid_from, t.valid_from),
                 t.valid_to = COALESCE(s.valid_to, t.valid_to)
             WHEN NOT MATCHED THEN INSERT
                 (archive_link_id, source_object_id, target_object_id, link_type, predicate,
                  confidence_score, origin_kind, contributed_by, valid_from, valid_to)
                 VALUES (s.archive_link_id, s.source_object_id, s.target_object_id, s.link_type, s.predicate,
                         s.confidence_score, s.origin_kind, s.contributed_by, s.valid_from, s.valid_to)",
            &[&link.archive_link_id, &link.source_object_id, &link.target_object_id, &link_type,
              &link.predicate, &link.confidence_score, &link.contributed_by,
              &origin_kind.as_str(), &valid_from, &valid_to],
        )
    };
    if let Err(source) = merge() {
        if source.db_error_code() != Some(1) {
            return Err(derivation_db_error("upsert archive link", source));
        }
        match lookup() {
            Ok(_) => {
                merge().map_err(|source| {
                    derivation_db_error("update concurrent archive link", source)
                })?;
            }
            Err(error) if matches!(error.kind(), ErrorKind::NoDataFound) => {
                return Err(derivation_db_error("upsert archive link", source));
            }
            Err(error) => return Err(derivation_db_error("find concurrent archive link", error)),
        }
    }
    let persisted_id =
        lookup().map_err(|source| derivation_db_error("load persisted archive link ID", source))?;
    if let Some(rationale) = link.rationale.as_deref() {
        // A direct LOB assignment supports strings that exceed the SQL VARCHAR2 limit.
        conn.execute(
            "UPDATE oa_archive_link SET rationale = :1 WHERE archive_link_id = :2",
            &[&rationale, &persisted_id],
        )
        .map_err(|source| derivation_db_error("update archive link rationale", source))?;
    }
    Ok(persisted_id)
}

pub(super) fn upsert_inferred_link_support(
    conn: &Connection,
    support_id: &str,
    archive_link_id: &str,
    artifact_id: &str,
    run_id: &str,
) -> StorageResult<()> {
    conn.execute(
        "MERGE INTO oa_link_support t
         USING (SELECT :1 link_support_id, :2 archive_link_id, :3 artifact_id,
                       :4 derivation_run_id FROM dual) s
         ON (t.archive_link_id = s.archive_link_id AND t.artifact_id = s.artifact_id
             AND t.origin_kind = 'inferred')
         WHEN MATCHED THEN UPDATE SET t.derivation_run_id = s.derivation_run_id
         WHEN NOT MATCHED THEN INSERT
             (link_support_id, archive_link_id, artifact_id, derivation_run_id, origin_kind)
             VALUES (s.link_support_id, s.archive_link_id, s.artifact_id, s.derivation_run_id, 'inferred')",
        &[&support_id, &archive_link_id, &artifact_id, &run_id],
    )
    .map_err(|source| derivation_db_error("upsert inferred link support", source))?;
    Ok(())
}

pub(super) fn retire_unsupported_inferred_links(
    conn: &Connection,
    previous_link_ids: &[String],
) -> StorageResult<()> {
    for link_id in previous_link_ids {
        // Take the same row lock as the link upsert before checking current support.
        match super::read_statement(
            conn,
            "SELECT archive_link_id FROM oa_archive_link WHERE archive_link_id = :1 FOR UPDATE",
        )
        .and_then(|statement| statement.query_row(&[link_id]))
        {
            Ok(_) => {}
            Err(source) if matches!(source.kind(), ErrorKind::NoDataFound) => continue,
            Err(source) => {
                return Err(derivation_db_error(
                    "lock previously supported archive link",
                    source,
                ))
            }
        }
        conn.execute(
            "UPDATE oa_archive_link t SET invalidated_at = SYSTIMESTAMP
             WHERE archive_link_id = :1 AND origin_kind = 'inferred'
               AND link_type <> 'supersedes' AND invalidated_at IS NULL
               AND NOT EXISTS (
                   SELECT 1 FROM oa_link_support s WHERE s.archive_link_id = t.archive_link_id
               )",
            &[link_id],
        )
        .map_err(|source| derivation_db_error("retire unsupported archive link", source))?;
    }
    Ok(())
}

pub(super) fn derivation_db_error(
    operation: &'static str,
    source: oracledb::Error,
) -> StorageError {
    StorageError::OracleDerivation {
        operation,
        source: Box::new(source),
    }
}

pub(super) fn validate_derivation_attempt(
    conn: &Connection,
    attempt: &WriteDerivationAttempt,
) -> StorageResult<()> {
    crate::storage::validate_derivation_attempt_structure(attempt)?;

    let valid_new_object_ids = attempt
        .objects
        .iter()
        .map(|object_write| object_write.object.derived_object_id.as_str())
        .collect::<HashSet<_>>();
    for object_write in &attempt.objects {
        let object = &object_write.object;
        validate_scope(conn, object)?;
    }
    for support in &attempt.supports {
        if let Some(seg_id) = support.segment_id.as_deref() {
            let scope_artifact_id = load_segment_artifact_id(conn, seg_id)?;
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
            && !derived_object_exists(conn, &link.source_object_id)?
        {
            return Err(StorageError::InvalidDerivationWrite {
                detail: format!(
                    "archive link {} references missing source object {}",
                    link.archive_link_id, link.source_object_id
                ),
            });
        }
        if !valid_new_object_ids.contains(link.target_object_id.as_str())
            && !derived_object_exists(conn, &link.target_object_id)?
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

fn validate_scope(conn: &Connection, object: &NewDerivedObject) -> StorageResult<()> {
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
            let scope_artifact_id = load_segment_artifact_id(conn, &object.scope_id)?;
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

fn derived_object_exists(conn: &Connection, derived_object_id: &str) -> StorageResult<bool> {
    super::read_statement(
        conn,
        "SELECT derived_object_id FROM oa_derived_object WHERE derived_object_id = :1",
    )
    .and_then(|statement| statement.query_row(&[&derived_object_id]))
    .and_then(|row| row.get::<String>(0))
    .map(|found_derived_object_id| found_derived_object_id == derived_object_id)
    .or_else(|source| match source.kind() {
        oracledb::ErrorKind::NoDataFound => Ok(false),
        _ => Err(derivation_db_error(
            "validate archive link endpoint",
            source,
        )),
    })
}

fn load_segment_artifact_id(conn: &Connection, segment_id: &str) -> StorageResult<Option<String>> {
    super::read_statement(
        conn,
        "SELECT artifact_id FROM oa_segment WHERE segment_id = :1",
    )
    .and_then(|statement| statement.query_row(&[&segment_id]))
    .and_then(|row| row.get::<String>(0))
    .map(Some)
    .or_else(|source| match source.kind() {
        oracledb::ErrorKind::NoDataFound => Ok(None),
        _ => Err(StorageError::ValidateSegmentOwnership {
            segment_id: segment_id.to_string(),
            source: Box::new(source),
        }),
    })
}
