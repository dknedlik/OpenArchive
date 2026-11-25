#![deny(warnings)]

#[path = "support/contracts.rs"]
mod contracts;
#[path = "support/fixtures.rs"]
mod fixtures;
#[path = "support/harness.rs"]
mod harness;

use harness::{ImportRecord, JobRecord, ProviderHarness};
use open_archive::config::OracleConfig;
use open_archive::migrations;
use open_archive::storage::{EnrichmentJobLifecycleStore, ImportWriteStore};
use std::sync::OnceLock;

fn oracle_config() -> Option<OracleConfig> {
    if std::env::var("OA_ORACLE_INTEGRATION_TESTS").is_err() {
        return None;
    }

    let mut config = OracleConfig::from_env().ok()?;
    if let Ok(value) = std::env::var("OA_TEST_ORACLE_USERNAME") {
        config.username = value;
    }
    if let Ok(value) = std::env::var("OA_TEST_ORACLE_PASSWORD") {
        config.password = value;
    }
    if let Ok(value) = std::env::var("OA_TEST_ORACLE_CONNECT_STRING") {
        config.connect_string = value;
    }
    Some(config)
}

fn harness() -> Option<OracleHarness> {
    static CONFIG: OnceLock<Option<OracleConfig>> = OnceLock::new();
    CONFIG.get_or_init(oracle_config).clone().map(OracleHarness)
}

struct OracleHarness(OracleConfig);

impl ProviderHarness for OracleHarness {
    fn reset_schema(&self) {
        assert_eq!(
            std::env::var("OA_ALLOW_SCHEMA_RESET").as_deref(),
            Ok("1"),
            "refusing to reset integration schema without OA_ALLOW_SCHEMA_RESET=1"
        );
        migrations::oracle::reset(&self.0)
            .and_then(|_| migrations::oracle::migrate(&self.0))
            .expect("oracle schema reset should succeed");
    }

    fn import_store(&self) -> Box<dyn ImportWriteStore> {
        Box::new(open_archive::storage::OracleImportWriteStore::new(
            self.0.clone(),
        ))
    }

    fn job_store(&self) -> Box<dyn EnrichmentJobLifecycleStore> {
        Box::new(open_archive::storage::OracleEnrichmentJobStore::new(
            self.0.clone(),
        ))
    }

    fn seed_existing_artifact(&self, _import_set: &open_archive::storage::WriteImportSet) {
        unreachable!("job harness does not seed duplicate artifact rows directly")
    }

    fn fetch_import_record(&self, _import_id: &str) -> ImportRecord {
        unreachable!("job harness does not verify import rows")
    }

    fn fetch_job_record(&self, job_id: &str) -> JobRecord {
        let conn = open_archive::db::connect(&self.0).expect("connect");
        let row = conn
            .query_row(
                "SELECT job_status, attempt_count, claimed_by, last_error_message \
                 FROM oa_enrichment_job WHERE job_id = :1",
                &[&job_id],
            )
            .and_then(|row| {
                Ok((
                    row.get::<String>(0)?,
                    row.get::<i32>(1)?,
                    row.get::<Option<String>>(2)?,
                    row.get::<Option<String>>(3)?,
                ))
            })
            .expect("job row should exist");
        JobRecord {
            status: row.0,
            attempt_count: row.1,
            claimed_by: row.2,
            error_message: row.3,
        }
    }

    fn count_payload_objects_by_sha256(&self, _payload_sha256: &str) -> i64 {
        unreachable!("job harness does not verify payload rows")
    }

    fn count_artifacts_by_import_id(&self, _import_id: &str) -> i64 {
        unreachable!("job harness does not verify import artifacts")
    }

    fn count_artifacts_by_source_hash(&self, _source_conversation_hash: &str) -> i64 {
        unreachable!("job harness does not verify artifact hashes")
    }

    fn count_segments_by_artifact_id(&self, _artifact_id: &str) -> i64 {
        unreachable!("job harness does not verify segments")
    }

    fn count_participants_by_artifact_id(&self, _artifact_id: &str) -> i64 {
        unreachable!("job harness does not verify participants")
    }

    fn count_jobs_by_artifact_id(&self, _artifact_id: &str) -> i64 {
        unreachable!("job harness does not verify job counts")
    }
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn test_claim_complete_happy_path() {
    let Some(harness) = harness() else { return };
    contracts::contract_claim_complete_happy_path(&harness);
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn test_claim_fail_terminal() {
    let Some(harness) = harness() else { return };
    contracts::contract_claim_fail_terminal(&harness);
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn test_claim_retryable_reclaim_complete() {
    let Some(harness) = harness() else { return };
    contracts::contract_claim_retryable_reclaim_complete(&harness);
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn test_retryable_exhausted_becomes_terminal() {
    let Some(harness) = harness() else { return };
    contracts::contract_retryable_exhausted_becomes_terminal(&harness);
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn test_claim_returns_none_when_empty() {
    let Some(harness) = harness() else { return };
    contracts::contract_claim_returns_none_when_empty(&harness);
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn test_concurrent_claim_protection() {
    let Some(harness) = harness() else { return };
    contracts::contract_concurrent_claim_protection(&harness);
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn test_payload_matches_documented_schema() {
    let Some(harness) = harness() else { return };
    contracts::contract_payload_matches_documented_schema(&harness);
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn test_claim_skips_future_available_at() {
    let Some(harness) = harness() else { return };
    contracts::contract_claim_skips_future_available_at(&harness);
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn test_non_claiming_worker_cannot_complete_job() {
    let Some(harness) = harness() else { return };
    contracts::contract_non_claiming_worker_cannot_complete_job(&harness);
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn global_object_reconcile_jobs_persist_batch_lifecycle() {
    use open_archive::storage::{
        EnrichmentTier, JobStatus, JobType, NewEnrichmentBatch, NewEnrichmentJob,
    };

    let Some(harness) = harness() else { return };
    let _guard = fixtures::lock_live_test();
    harness.reset_schema();
    let store = harness.job_store();
    let worker_id = "enrichment:test:object_reconcile:worker";
    store
        .enqueue_jobs(&[NewEnrichmentJob {
            job_id: "global-reconcile".to_string(),
            artifact_id: None,
            job_type: JobType::ObjectReconcile,
            enrichment_tier: EnrichmentTier::Default,
            spawned_by_job_id: None,
            job_status: JobStatus::Pending,
            max_attempts: 3,
            priority_no: 100,
            required_capabilities: vec!["text".to_string()],
            payload_json: "{}".to_string(),
        }])
        .unwrap();
    let claimed = store
        .claim_jobs_by_type(worker_id, JobType::ObjectReconcile, None, 1)
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].artifact_id, None);

    let batch = NewEnrichmentBatch {
        provider_batch_id: "initial-batch".to_string(),
        provider_name: "test".to_string(),
        stage_name: "object_reconcile".to_string(),
        phase_name: "initial".to_string(),
        owner_worker_id: worker_id.to_string(),
        context_json: Some("{\"phase\":1}".to_string()),
    };
    store.record_batch_submission(&batch, &claimed).unwrap();
    let running = store.load_running_batches(&batch.stage_name).unwrap();
    assert_eq!(running.len(), 1);
    assert_eq!(running[0].jobs, claimed);

    let next = NewEnrichmentBatch {
        provider_batch_id: "next-batch".to_string(),
        phase_name: "next".to_string(),
        ..batch.clone()
    };
    store
        .transition_batch_submission(&batch.provider_batch_id, &next, &claimed)
        .unwrap();
    let running = store.load_running_batches(&batch.stage_name).unwrap();
    assert_eq!(running.len(), 1);
    assert_eq!(running[0].provider_batch_id, next.provider_batch_id);
    assert_eq!(
        store
            .reconcile_stale_running_jobs(&batch.stage_name)
            .unwrap(),
        0
    );

    store
        .fail_job(worker_id, &claimed[0].job_id, "provider failed")
        .unwrap();
    assert_eq!(
        store
            .reconcile_stale_running_batches(&batch.stage_name)
            .unwrap(),
        1
    );
    assert!(store
        .load_running_batches(&batch.stage_name)
        .unwrap()
        .is_empty());

    let conn = open_archive::db::connect(&harness.0).unwrap();
    let row = conn.query_row(
        "SELECT batch_status, last_error_message FROM oa_enrichment_batch WHERE provider_batch_id = :1",
        &[&next.provider_batch_id],
    ).unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "failed");
    assert_eq!(row.get::<String>(1).unwrap(), "provider failed");
}
