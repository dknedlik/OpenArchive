use crate::error::{StorageError, StorageResult};
use oracledb::{Connection, ErrorKind, Row, ToDbValue};

use super::tx::commit_connection;

use crate::storage::types::{
    ClaimedJob, EnrichmentStatus, EnrichmentTier, JobStatus, JobType, NewEnrichmentBatch,
    NewEnrichmentJob, PersistedEnrichmentBatch, RetryOutcome,
};

// ---------------------------------------------------------------------------
// Insert (used during import write path)
// ---------------------------------------------------------------------------

pub fn insert_job(conn: &Connection, j: &NewEnrichmentJob) -> StorageResult<()> {
    let job_type = j.job_type.as_str();
    let enrichment_tier = j.enrichment_tier.as_str();
    let job_status = j.job_status.as_str();
    let required_capabilities = serde_json::to_string(&j.required_capabilities)
        .expect("required capabilities serializable");
    conn.execute(
        "INSERT INTO oa_enrichment_job \
         (job_id, artifact_id, job_type, enrichment_tier, spawned_by_job_id, job_status, \
          max_attempts, priority_no, required_capabilities, payload_json) \
         VALUES (:1, :2, :3, :4, :5, :6, :7, :8, :9, :10)",
        &[
            &j.job_id,
            &j.artifact_id,
            &job_type,
            &enrichment_tier,
            &j.spawned_by_job_id,
            &job_status,
            &j.max_attempts,
            &j.priority_no,
            &required_capabilities,
            &j.payload_json,
        ],
    )
    .map_err(|source| StorageError::InsertJob {
        job_id: j.job_id.clone(),
        artifact_id: j.artifact_id.clone().unwrap_or_default(),
        source: Box::new(source),
    })?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Worker lifecycle operations
// ---------------------------------------------------------------------------

pub fn claim_next_job(conn: &Connection, worker_id: &str) -> StorageResult<Option<ClaimedJob>> {
    Ok(claim_jobs(conn, worker_id, "", &[], 1)?.pop())
}

pub fn claim_matching_jobs(
    conn: &Connection,
    worker_id: &str,
    template: &ClaimedJob,
    limit: usize,
) -> StorageResult<Vec<ClaimedJob>> {
    let capabilities = serde_json::to_string(&template.required_capabilities)
        .expect("required capabilities serializable");
    claim_jobs(
        conn,
        worker_id,
        "AND job_type = :1 AND enrichment_tier = :2 AND required_capabilities = :3",
        &[
            &template.job_type.as_str(),
            &template.enrichment_tier.as_str(),
            &capabilities,
        ],
        limit,
    )
}

pub fn claim_jobs_by_type(
    conn: &Connection,
    worker_id: &str,
    job_type: JobType,
    tier: Option<EnrichmentTier>,
    limit: usize,
) -> StorageResult<Vec<ClaimedJob>> {
    match tier {
        Some(tier) => claim_jobs(
            conn,
            worker_id,
            "AND job_type = :1 AND enrichment_tier = :2",
            &[&job_type.as_str(), &tier.as_str()],
            limit,
        ),
        None => claim_jobs(
            conn,
            worker_id,
            "AND job_type = :1",
            &[&job_type.as_str()],
            limit,
        ),
    }
}

fn claim_jobs(
    conn: &Connection,
    worker_id: &str,
    filter: &str,
    params: &[&dyn ToDbValue],
    limit: usize,
) -> StorageResult<Vec<ClaimedJob>> {
    let sql = format!(
        "SELECT job_id, artifact_id, job_type, enrichment_tier, spawned_by_job_id,
                attempt_count, max_attempts, required_capabilities, payload_json
         FROM oa_enrichment_job
         WHERE job_status IN ('pending', 'retryable') AND available_at <= SYSTIMESTAMP {filter}
         ORDER BY priority_no, available_at, job_id
         FOR UPDATE SKIP LOCKED",
    );
    let mut claimed = Vec::new();
    for _ in 0..limit {
        // Fetch one row so we only lock the job this iteration will claim.
        let row = conn
            .statement(&sql)
            .and_then(|builder| {
                builder
                    .prefetch_rows(1)
                    .fetch_array_size(1)
                    .exclude_from_cache()
                    .build()
            })
            .and_then(|statement| statement.query(params))
            .and_then(|mut rows| rows.next().transpose())
            .map_err(claim_error)?;
        let Some(row) = row else { break };
        let mut job = decode_job(&row, 0)?;
        conn.execute(
            "UPDATE oa_enrichment_job
             SET job_status = 'running', claimed_by = :1,
                 claimed_at = SYSTIMESTAMP, attempt_count = attempt_count + 1
             WHERE job_id = :2",
            &[&worker_id, &job.job_id],
        )
        .map_err(|source| StorageError::UpdateJobStatus {
            job_id: job.job_id.clone(),
            source: Box::new(source),
        })?;
        if let Some(artifact_id) = job.artifact_id.as_deref() {
            recompute_artifact_enrichment_status(conn, artifact_id)?;
        }
        job.attempt_count += 1;
        claimed.push(job);
    }
    if !claimed.is_empty() {
        commit_connection(conn, "claim enrichment jobs")?;
    }
    Ok(claimed)
}

fn decode_job(row: &Row, start: usize) -> StorageResult<ClaimedJob> {
    let job_id: String = row.get(start).map_err(claim_error)?;
    let job_type_raw: String = row.get(start + 2).map_err(claim_error)?;
    let tier_raw: String = row.get(start + 3).map_err(claim_error)?;
    let capabilities: String = row.get(start + 7).map_err(claim_error)?;
    let job_type = JobType::parse(&job_type_raw).ok_or_else(|| StorageError::InvalidJobType {
        job_id: job_id.clone(),
        job_type: job_type_raw,
    })?;
    let enrichment_tier =
        EnrichmentTier::parse(&tier_raw).ok_or_else(|| StorageError::InvalidEnrichmentTier {
            job_id: job_id.clone(),
            value: tier_raw,
        })?;
    let required_capabilities = serde_json::from_str(&capabilities).map_err(|error| {
        StorageError::InvalidJobCapabilities {
            job_id: job_id.clone(),
            detail: error.to_string(),
        }
    })?;
    Ok(ClaimedJob {
        job_id,
        artifact_id: row.get(start + 1).map_err(claim_error)?,
        job_type,
        enrichment_tier,
        spawned_by_job_id: row.get(start + 4).map_err(claim_error)?,
        attempt_count: row.get(start + 5).map_err(claim_error)?,
        max_attempts: row.get(start + 6).map_err(claim_error)?,
        required_capabilities,
        payload_json: row.get(start + 8).map_err(claim_error)?,
    })
}

fn claim_error(source: oracledb::Error) -> StorageError {
    StorageError::ClaimJob {
        source: Box::new(source),
    }
}

/// Mark a running job as successfully completed.
pub fn complete_job(conn: &Connection, worker_id: &str, job_id: &str) -> StorageResult<()> {
    let (artifact_id, _, _) = lock_owned_running_job(conn, worker_id, job_id)?;

    let completed = JobStatus::Completed.as_str();
    conn.execute(
        "UPDATE oa_enrichment_job \
         SET job_status = :1, \
             completed_at = SYSTIMESTAMP, \
             claimed_by = NULL, \
             claimed_at = NULL \
         WHERE job_id = :2 AND job_status = 'running' AND claimed_by = :3",
        &[&completed, &job_id, &worker_id],
    )
    .map_err(|source| StorageError::UpdateJobStatus {
        job_id: job_id.to_string(),
        source: Box::new(source),
    })?;

    if let Some(artifact_id) = artifact_id.as_deref() {
        recompute_artifact_enrichment_status(conn, artifact_id)?;
    }
    conn.commit().map_err(|source| StorageError::Commit {
        operation: "complete enrichment job",
        source: Box::new(source),
    })?;

    Ok(())
}

/// Mark a running job as terminally failed.
pub fn fail_job(
    conn: &Connection,
    worker_id: &str,
    job_id: &str,
    error_message: &str,
) -> StorageResult<()> {
    let (artifact_id, _, _) = lock_owned_running_job(conn, worker_id, job_id)?;

    let failed = JobStatus::Failed.as_str();
    conn.execute(
        "UPDATE oa_enrichment_job \
         SET job_status = :1, \
             last_error_message = :2, \
             claimed_by = NULL, \
             claimed_at = NULL \
         WHERE job_id = :3 AND job_status = 'running' AND claimed_by = :4",
        &[&failed, &error_message, &job_id, &worker_id],
    )
    .map_err(|source| StorageError::UpdateJobStatus {
        job_id: job_id.to_string(),
        source: Box::new(source),
    })?;

    if let Some(artifact_id) = artifact_id.as_deref() {
        recompute_artifact_enrichment_status(conn, artifact_id)?;
    }
    conn.commit().map_err(|source| StorageError::Commit {
        operation: "fail enrichment job",
        source: Box::new(source),
    })?;

    Ok(())
}

/// Attempt to mark a running job as retryable. If attempt_count >= max_attempts,
/// terminally fail it instead.
pub fn mark_job_retryable(
    conn: &Connection,
    worker_id: &str,
    job_id: &str,
    error_message: &str,
    retry_after_seconds: i64,
) -> StorageResult<RetryOutcome> {
    let (artifact_id, attempt_count, max_attempts) =
        lock_owned_running_job(conn, worker_id, job_id)?;

    if attempt_count >= max_attempts {
        // Exhausted: terminal failure.
        let failed = JobStatus::Failed.as_str();
        conn.execute(
            "UPDATE oa_enrichment_job \
             SET job_status = :1, \
                 last_error_message = :2, \
                 claimed_by = NULL, \
                 claimed_at = NULL \
             WHERE job_id = :3 AND claimed_by = :4",
            &[&failed, &error_message, &job_id, &worker_id],
        )
        .map_err(|source| StorageError::UpdateJobStatus {
            job_id: job_id.to_string(),
            source: Box::new(source),
        })?;

        if let Some(artifact_id) = artifact_id.as_deref() {
            recompute_artifact_enrichment_status(conn, artifact_id)?;
        }
        conn.commit().map_err(|source| StorageError::Commit {
            operation: "fail exhausted enrichment job",
            source: Box::new(source),
        })?;

        return Ok(RetryOutcome::RetriesExhausted);
    }

    // Retryable: schedule for re-claim after the delay.
    let retryable = JobStatus::Retryable.as_str();
    conn.execute(
        "UPDATE oa_enrichment_job \
         SET job_status = :1, \
             last_error_message = :2, \
             available_at = SYSTIMESTAMP + NUMTODSINTERVAL(:3, 'SECOND'), \
             claimed_by = NULL, \
             claimed_at = NULL \
         WHERE job_id = :4 AND claimed_by = :5",
        &[
            &retryable,
            &error_message,
            &retry_after_seconds,
            &job_id,
            &worker_id,
        ],
    )
    .map_err(|source| StorageError::UpdateJobStatus {
        job_id: job_id.to_string(),
        source: Box::new(source),
    })?;

    if let Some(artifact_id) = artifact_id.as_deref() {
        recompute_artifact_enrichment_status(conn, artifact_id)?;
    }
    conn.commit().map_err(|source| StorageError::Commit {
        operation: "mark enrichment job retryable",
        source: Box::new(source),
    })?;

    Ok(RetryOutcome::Retried)
}

pub fn reschedule_running_job(
    conn: &Connection,
    worker_id: &str,
    job_id: &str,
    message: &str,
    retry_after_seconds: i64,
) -> StorageResult<()> {
    let (artifact_id, _, _) = lock_owned_running_job(conn, worker_id, job_id)?;

    let retryable = JobStatus::Retryable.as_str();
    conn.execute(
        "UPDATE oa_enrichment_job \
         SET job_status = :1, \
             last_error_message = :2, \
             available_at = SYSTIMESTAMP + NUMTODSINTERVAL(:3, 'SECOND'), \
             claimed_by = NULL, \
             claimed_at = NULL \
         WHERE job_id = :4 AND claimed_by = :5",
        &[
            &retryable,
            &message,
            &retry_after_seconds,
            &job_id,
            &worker_id,
        ],
    )
    .map_err(|source| StorageError::UpdateJobStatus {
        job_id: job_id.to_string(),
        source: Box::new(source),
    })?;

    if let Some(artifact_id) = artifact_id.as_deref() {
        recompute_artifact_enrichment_status(conn, artifact_id)?;
    }
    conn.commit().map_err(|source| StorageError::Commit {
        operation: "reschedule enrichment job",
        source: Box::new(source),
    })?;
    Ok(())
}

fn lock_owned_running_job(
    conn: &Connection,
    worker_id: &str,
    job_id: &str,
) -> StorageResult<(Option<String>, i32, i32)> {
    match super::read_statement(
        conn,
        "SELECT artifact_id, attempt_count, max_attempts FROM oa_enrichment_job \
         WHERE job_id = :1 AND job_status = 'running' AND claimed_by = :2 \
         FOR UPDATE",
    )
    .and_then(|statement| statement.query_row(&[&job_id, &worker_id]))
    .and_then(|row| {
        Ok((
            row.get::<Option<String>>(0)?,
            row.get::<i32>(1)?,
            row.get::<i32>(2)?,
        ))
    }) {
        Ok(tuple) => Ok(tuple),
        Err(source) if matches!(source.kind(), ErrorKind::NoDataFound) => {
            Err(StorageError::JobNotClaimed {
                job_id: job_id.to_string(),
                worker_id: worker_id.to_string(),
            })
        }
        Err(source) => Err(StorageError::UpdateJobStatus {
            job_id: job_id.to_string(),
            source: Box::new(source),
        }),
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct ArtifactEnrichmentSnapshot {
    pending_jobs: i64,
    running_jobs: i64,
    retryable_jobs: i64,
    completed_jobs: i64,
    failed_jobs: i64,
    extraction_results: i64,
    reconciliation_decisions: i64,
    completed_derivation_runs: i64,
}

pub(super) fn recompute_artifact_enrichment_status(
    conn: &Connection,
    artifact_id: &str,
) -> StorageResult<()> {
    let source_type = match super::read_statement(
        conn,
        "SELECT source_type FROM oa_artifact WHERE artifact_id = :1",
    )
    .and_then(|statement| statement.query_row(&[&artifact_id]))
    .and_then(|row| row.get::<String>(0))
    {
        Ok(value) => value,
        Err(source) if matches!(source.kind(), ErrorKind::NoDataFound) => return Ok(()),
        Err(source) => {
            return Err(super::derivation::derivation_db_error(
                "load artifact source_type for status recompute",
                source,
            ))
        }
    };
    if source_type == "mcp_live" {
        return Ok(());
    }
    let snapshot = load_artifact_enrichment_snapshot(conn, artifact_id)?;
    let next_status = derive_artifact_enrichment_status(snapshot);
    conn.execute(
        "UPDATE oa_artifact SET enrichment_status = :1 WHERE artifact_id = :2",
        &[&next_status.as_str(), &artifact_id],
    )
    .map_err(|source| {
        super::derivation::derivation_db_error("update artifact enrichment status", source)
    })?;
    Ok(())
}

fn load_artifact_enrichment_snapshot(
    conn: &Connection,
    artifact_id: &str,
) -> StorageResult<ArtifactEnrichmentSnapshot> {
    let row = super::read_statement(
        conn,
        "SELECT
            (SELECT COUNT(*) FROM oa_enrichment_job WHERE artifact_id = :1 AND job_status = 'pending'),
            (SELECT COUNT(*) FROM oa_enrichment_job WHERE artifact_id = :1 AND job_status = 'running'),
            (SELECT COUNT(*) FROM oa_enrichment_job WHERE artifact_id = :1 AND job_status = 'retryable'),
            (SELECT COUNT(*) FROM oa_enrichment_job WHERE artifact_id = :1 AND job_status = 'completed'),
            (SELECT COUNT(*) FROM oa_enrichment_job WHERE artifact_id = :1 AND job_status = 'failed'),
            (SELECT COUNT(*) FROM oa_artifact_extraction_result WHERE artifact_id = :1),
            (SELECT COUNT(*) FROM oa_reconciliation_decision WHERE artifact_id = :1),
            (SELECT COUNT(*) FROM oa_derivation_run WHERE artifact_id = :1 AND run_status = 'completed')
         FROM dual",
    )
    .and_then(|statement| statement.query_row_named(&[("1", &artifact_id)]))
    .and_then(|row| {
        Ok((
            row.get::<i64>(0)?,
            row.get::<i64>(1)?,
            row.get::<i64>(2)?,
            row.get::<i64>(3)?,
            row.get::<i64>(4)?,
            row.get::<i64>(5)?,
            row.get::<i64>(6)?,
            row.get::<i64>(7)?,
        ))
    })
    .map_err(|source| {
        super::derivation::derivation_db_error("load artifact enrichment snapshot", source)
    })?;
    Ok(ArtifactEnrichmentSnapshot {
        pending_jobs: row.0,
        running_jobs: row.1,
        retryable_jobs: row.2,
        completed_jobs: row.3,
        failed_jobs: row.4,
        extraction_results: row.5,
        reconciliation_decisions: row.6,
        completed_derivation_runs: row.7,
    })
}

fn derive_artifact_enrichment_status(snapshot: ArtifactEnrichmentSnapshot) -> EnrichmentStatus {
    let has_running = snapshot.running_jobs > 0 || snapshot.retryable_jobs > 0;
    let has_pending = snapshot.pending_jobs > 0;
    let has_failed = snapshot.failed_jobs > 0;
    let has_completed_jobs = snapshot.completed_jobs > 0;
    let has_durable_outputs = snapshot.extraction_results > 0
        || snapshot.reconciliation_decisions > 0
        || snapshot.completed_derivation_runs > 0;
    let is_fully_derived = snapshot.completed_derivation_runs > 0;

    if is_fully_derived && !has_running && !has_pending {
        return EnrichmentStatus::Completed;
    }
    if has_running {
        return if has_durable_outputs {
            EnrichmentStatus::Partial
        } else {
            EnrichmentStatus::Running
        };
    }
    if has_pending {
        return if has_durable_outputs {
            EnrichmentStatus::Partial
        } else if has_completed_jobs {
            EnrichmentStatus::Running
        } else {
            EnrichmentStatus::Pending
        };
    }
    if has_failed {
        return if has_durable_outputs {
            EnrichmentStatus::Partial
        } else {
            EnrichmentStatus::Failed
        };
    }
    if has_durable_outputs {
        return EnrichmentStatus::Partial;
    }
    if has_completed_jobs {
        return EnrichmentStatus::Running;
    }
    EnrichmentStatus::Pending
}

pub(super) fn insert_batch(
    conn: &Connection,
    batch: &NewEnrichmentBatch,
    jobs: &[ClaimedJob],
) -> StorageResult<()> {
    conn.execute(
        "INSERT INTO oa_enrichment_batch
         (provider_batch_id, provider_name, stage_name, phase_name, owner_worker_id, context_json)
         VALUES (:1, :2, :3, :4, :5, :6)",
        &[
            &batch.provider_batch_id,
            &batch.provider_name,
            &batch.stage_name,
            &batch.phase_name,
            &batch.owner_worker_id,
            &batch.context_json,
        ],
    )
    .map_err(|source| batch_error("insert enrichment batch", source))?;
    for (job_order, job) in jobs.iter().enumerate() {
        conn.execute(
            "INSERT INTO oa_enrichment_batch_job (provider_batch_id, job_id, job_order)
             VALUES (:1, :2, :3)",
            &[&batch.provider_batch_id, &job.job_id, &job_order],
        )
        .map_err(|source| batch_error("associate enrichment batch job", source))?;
    }
    Ok(())
}

pub(super) fn finish_batch(
    conn: &Connection,
    provider_batch_id: &str,
    error_message: Option<&str>,
) -> StorageResult<()> {
    // Bind error_message directly to the CLOB column so >4 KB errors avoid TO_CLOB/LONG limits.
    if let Some(error_message) = error_message {
        conn.execute(
            "UPDATE oa_enrichment_batch
             SET batch_status = 'failed', completed_at = SYSTIMESTAMP,
                 last_error_message = :1
             WHERE provider_batch_id = :2 AND batch_status = 'running'",
            &[&error_message, &provider_batch_id],
        )
        .map_err(|source| batch_error("finish enrichment batch", source))?;
    } else {
        conn.execute(
            "UPDATE oa_enrichment_batch
             SET batch_status = 'completed', completed_at = SYSTIMESTAMP
             WHERE provider_batch_id = :1 AND batch_status = 'running'",
            &[&provider_batch_id],
        )
        .map_err(|source| batch_error("finish enrichment batch", source))?;
    }
    Ok(())
}

pub(super) fn load_running_batches(
    conn: &Connection,
    stage_name: &str,
) -> StorageResult<Vec<PersistedEnrichmentBatch>> {
    let map_error = |source| batch_error("load running enrichment batches", source);
    let rows = super::read_statement(
        conn,
        "SELECT b.provider_batch_id, b.provider_name, b.stage_name, b.phase_name,
                b.owner_worker_id, b.context_json, j.job_id, j.artifact_id, j.job_type,
                j.enrichment_tier, j.spawned_by_job_id, j.attempt_count, j.max_attempts,
                j.required_capabilities, j.payload_json
         FROM oa_enrichment_batch b
         JOIN oa_enrichment_batch_job bj ON bj.provider_batch_id = b.provider_batch_id
         JOIN oa_enrichment_job j ON j.job_id = bj.job_id
         WHERE b.stage_name = :1 AND b.batch_status = 'running' AND j.job_status = 'running'
         ORDER BY b.submitted_at, b.provider_batch_id, bj.job_order",
    )
    .and_then(|statement| statement.query(&[&stage_name]))
    .map_err(map_error)?;
    let mut batches = Vec::<PersistedEnrichmentBatch>::new();
    for row in rows {
        let row = row.map_err(map_error)?;
        let batch_id: String = row.get(0).map_err(map_error)?;
        let job = decode_job(&row, 6)?;
        if let Some(batch) = batches
            .last_mut()
            .filter(|batch| batch.provider_batch_id == batch_id)
        {
            batch.jobs.push(job);
        } else {
            batches.push(PersistedEnrichmentBatch {
                provider_batch_id: batch_id,
                provider_name: row.get(1).map_err(map_error)?,
                stage_name: row.get(2).map_err(map_error)?,
                phase_name: row.get(3).map_err(map_error)?,
                owner_worker_id: row.get(4).map_err(map_error)?,
                context_json: row.get(5).map_err(map_error)?,
                jobs: vec![job],
            });
        }
    }
    Ok(batches)
}

pub(super) fn reconcile_stale_running_batches(
    conn: &Connection,
    stage_name: &str,
) -> StorageResult<usize> {
    let map_error = |source| batch_error("reconcile stale enrichment batches", source);
    let rows = super::read_statement(
        conn,
        "SELECT b.provider_batch_id, j.job_status, j.last_error_message
         FROM oa_enrichment_batch b
         LEFT JOIN oa_enrichment_batch_job bj ON bj.provider_batch_id = b.provider_batch_id
         LEFT JOIN oa_enrichment_job j ON j.job_id = bj.job_id
             AND j.job_status IN ('failed', 'retryable')
         WHERE b.stage_name = :1 AND b.batch_status = 'running'
           AND NOT EXISTS (
               SELECT 1 FROM oa_enrichment_batch_job active_bj
               JOIN oa_enrichment_job active_j ON active_j.job_id = active_bj.job_id
               WHERE active_bj.provider_batch_id = b.provider_batch_id AND active_j.job_status = 'running'
           )
         ORDER BY b.provider_batch_id, bj.job_order",
    )
    .and_then(|statement| statement.query(&[&stage_name]))
    .map_err(map_error)?;
    let mut batches = std::collections::BTreeMap::<String, Vec<String>>::new();
    for row in rows {
        let row = row.map_err(map_error)?;
        let errors = batches.entry(row.get(0).map_err(map_error)?).or_default();
        if let Some(status) = row.get::<Option<String>>(1).map_err(map_error)? {
            let message = row
                .get::<Option<String>>(2)
                .map_err(map_error)?
                .unwrap_or(status);
            errors.push(message.chars().take(200).collect());
        }
    }
    for (batch_id, errors) in &batches {
        let error_message = (!errors.is_empty()).then(|| errors.join(" | "));
        finish_batch(conn, batch_id, error_message.as_deref())?;
    }
    Ok(batches.len())
}

pub(super) fn reconcile_stale_running_jobs(
    conn: &Connection,
    stage_name: &str,
) -> StorageResult<usize> {
    conn.execute_named(
        "UPDATE oa_enrichment_job j
         SET job_status = 'retryable', available_at = SYSTIMESTAMP,
             claimed_by = NULL, claimed_at = NULL,
             last_error_message = COALESCE(j.last_error_message,
                  TO_CLOB('Recovered stale running job after poller restart'))
         WHERE j.job_status = 'running'
           AND j.claimed_by LIKE ('enrichment:%:' || :stage || ':%')
           AND j.job_type = CASE :stage
                 WHEN 'extract' THEN 'artifact_extract'
                 WHEN 'reconcile' THEN 'artifact_reconcile'
                 WHEN 'object_reconcile' THEN 'object_reconcile'
                 WHEN 'embed' THEN 'derived_object_embed'
                 ELSE j.job_type
             END
           AND NOT EXISTS (
               SELECT 1 FROM oa_enrichment_batch_job bj
               JOIN oa_enrichment_batch b ON b.provider_batch_id = bj.provider_batch_id
               WHERE bj.job_id = j.job_id AND b.batch_status = 'running'
           )",
        &[("stage", &stage_name)],
    )
    .map(|result| result.rows_affected() as usize)
    .map_err(|source| batch_error("recover stale running enrichment jobs", source))
}

fn batch_error(operation: &'static str, source: oracledb::Error) -> StorageError {
    StorageError::OracleBatch {
        operation,
        source: Box::new(source),
    }
}
