use crate::config::OracleConfig;
use crate::db;
use crate::error::StorageResult;
use crate::storage::job_store::EnrichmentJobLifecycleStore;
use crate::storage::types::{
    ClaimedJob, EnrichmentTier, JobType, NewEnrichmentBatch, NewEnrichmentJob,
    PersistedEnrichmentBatch, RetryOutcome,
};

use super::job;
use super::tx::in_transaction;

pub struct OracleEnrichmentJobStore {
    config: OracleConfig,
}

impl OracleEnrichmentJobStore {
    pub fn new(config: OracleConfig) -> Self {
        Self { config }
    }
}

impl EnrichmentJobLifecycleStore for OracleEnrichmentJobStore {
    fn enqueue_jobs(&self, jobs: &[NewEnrichmentJob]) -> StorageResult<()> {
        in_transaction(&self.config, "enqueue enrichment jobs", |conn| {
            for job in jobs {
                job::insert_job(conn, job)?;
            }
            Ok(())
        })
    }

    fn claim_next_job(&self, worker_id: &str) -> StorageResult<Option<ClaimedJob>> {
        let conn = db::connect(&self.config)?;
        job::claim_next_job(&conn, worker_id)
    }

    fn claim_matching_jobs(
        &self,
        worker_id: &str,
        template_job: &ClaimedJob,
        limit: usize,
    ) -> StorageResult<Vec<ClaimedJob>> {
        let conn = db::connect(&self.config)?;
        job::claim_matching_jobs(&conn, worker_id, template_job, limit)
    }

    fn claim_jobs_by_type(
        &self,
        worker_id: &str,
        job_type: JobType,
        enrichment_tier: Option<EnrichmentTier>,
        limit: usize,
    ) -> StorageResult<Vec<ClaimedJob>> {
        let conn = db::connect(&self.config)?;
        job::claim_jobs_by_type(&conn, worker_id, job_type, enrichment_tier, limit)
    }

    fn complete_job(&self, worker_id: &str, job_id: &str) -> StorageResult<()> {
        let conn = db::connect(&self.config)?;
        job::complete_job(&conn, worker_id, job_id)
    }

    fn fail_job(&self, worker_id: &str, job_id: &str, error_message: &str) -> StorageResult<()> {
        let conn = db::connect(&self.config)?;
        job::fail_job(&conn, worker_id, job_id, error_message)
    }

    fn mark_job_retryable(
        &self,
        worker_id: &str,
        job_id: &str,
        error_message: &str,
        retry_after_seconds: i64,
    ) -> StorageResult<RetryOutcome> {
        let conn = db::connect(&self.config)?;
        job::mark_job_retryable(&conn, worker_id, job_id, error_message, retry_after_seconds)
    }

    fn reschedule_running_job(
        &self,
        worker_id: &str,
        job_id: &str,
        message: &str,
        retry_after_seconds: i64,
    ) -> StorageResult<()> {
        let conn = db::connect(&self.config)?;
        job::reschedule_running_job(&conn, worker_id, job_id, message, retry_after_seconds)
    }

    fn record_batch_submission(
        &self,
        batch: &NewEnrichmentBatch,
        jobs: &[ClaimedJob],
    ) -> StorageResult<()> {
        in_transaction(&self.config, "record enrichment batch", |conn| {
            job::insert_batch(conn, batch, jobs)
        })
    }

    fn transition_batch_submission(
        &self,
        completed_provider_batch_id: &str,
        next_batch: &NewEnrichmentBatch,
        jobs: &[ClaimedJob],
    ) -> StorageResult<()> {
        in_transaction(&self.config, "transition enrichment batch", |conn| {
            job::finish_batch(conn, completed_provider_batch_id, None)?;
            job::insert_batch(conn, next_batch, jobs)
        })
    }

    fn complete_batch(&self, provider_batch_id: &str) -> StorageResult<()> {
        in_transaction(&self.config, "complete enrichment batch", |conn| {
            job::finish_batch(conn, provider_batch_id, None)
        })
    }

    fn fail_batch_record(&self, provider_batch_id: &str, error_message: &str) -> StorageResult<()> {
        in_transaction(&self.config, "fail enrichment batch", |conn| {
            job::finish_batch(conn, provider_batch_id, Some(error_message))
        })
    }

    fn load_running_batches(
        &self,
        stage_name: &str,
    ) -> StorageResult<Vec<PersistedEnrichmentBatch>> {
        let conn = db::connect(&self.config)?;
        job::load_running_batches(&conn, stage_name)
    }

    fn reconcile_stale_running_batches(&self, stage_name: &str) -> StorageResult<usize> {
        in_transaction(&self.config, "reconcile stale enrichment batches", |conn| {
            job::reconcile_stale_running_batches(conn, stage_name)
        })
    }

    fn reconcile_stale_running_jobs(&self, stage_name: &str) -> StorageResult<usize> {
        in_transaction(&self.config, "reconcile stale enrichment jobs", |conn| {
            job::reconcile_stale_running_jobs(conn, stage_name)
        })
    }
}
