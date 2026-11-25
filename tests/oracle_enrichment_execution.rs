#![deny(warnings)]

#[path = "support/fixtures.rs"]
mod fixtures;

use open_archive::app::retrieval::{ArchiveRetrievalService, ArchiveRetrievalServiceApi};
use open_archive::config::{HttpConfig, OracleConfig};
use open_archive::enrichment_worker::start_enrichment_workers;
use open_archive::migrations;
use open_archive::shutdown::ShutdownToken;
use open_archive::storage::{
    ArtifactReadStore, DerivedMetadataWriteStore, EnrichmentJobLifecycleStore,
    EnrichmentStateStore, ImportWriteStore, OracleArchiveRetrievalStore, OracleArtifactReadStore,
    OracleDerivedMetadataStore, OracleEnrichmentJobStore, OracleImportWriteStore,
};
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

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

impl OracleHarness {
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

    fn import_store(&self) -> Arc<dyn ImportWriteStore> {
        Arc::new(OracleImportWriteStore::new(self.0.clone()))
    }

    fn read_store(&self) -> Arc<dyn ArtifactReadStore> {
        Arc::new(OracleArtifactReadStore::new(self.0.clone()))
    }

    fn job_store(&self) -> Arc<dyn EnrichmentJobLifecycleStore> {
        Arc::new(OracleEnrichmentJobStore::new(self.0.clone()))
    }

    fn derived_store(&self) -> Arc<dyn DerivedMetadataWriteStore> {
        Arc::new(OracleDerivedMetadataStore::new(self.0.clone()))
    }

    fn retrieval_store(&self) -> Arc<dyn ArchiveRetrievalServiceApi> {
        Arc::new(ArchiveRetrievalService::new(Arc::new(
            OracleArchiveRetrievalStore::new(self.0.clone()),
        )))
    }

    fn state_store(&self) -> Arc<dyn EnrichmentStateStore> {
        Arc::new(OracleDerivedMetadataStore::new(self.0.clone()))
    }
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn test_stub_worker_persists_derivations_and_completes_job() {
    let Some(harness) = harness() else { return };
    let _guard = fixtures::lock_live_test();
    harness.reset_schema();

    let fixture = fixtures::make_test_import_fixture(&fixtures::unique_suffix("wrkor"));
    let job_id = fixture.job_id.clone();
    let artifact_id = fixture.artifact_id.clone();
    harness
        .import_store()
        .write_import(fixture.write_set)
        .expect("seed import should succeed");

    let reader = harness.read_store();
    for _ in 0..2 {
        let artifact = reader
            .load_artifact_for_enrichment(&artifact_id)
            .expect("load imported artifact")
            .expect("imported artifact exists");
        assert!(!artifact.segments.is_empty());
    }

    let shutdown = ShutdownToken::new();
    let workers = start_enrichment_workers(
        &HttpConfig {
            bind_addr: "127.0.0.1:3000".to_string(),
            request_worker_count: 1,
            enrichment_worker_count: 1,
            enrichment_poll_interval_ms: 10,
        },
        harness.job_store(),
        harness.read_store(),
        harness.retrieval_store(),
        harness.state_store(),
        harness.derived_store(),
        shutdown.clone(),
    )
    .expect("worker should start");

    let conn = open_archive::db::connect(&harness.0).expect("connect");
    let deadline = Instant::now() + Duration::from_secs(10);
    let reconciliation_status = loop {
        let status = conn
            .query_row(
                "SELECT MAX(job_status) FROM oa_enrichment_job
             WHERE spawned_by_job_id = :1 AND job_type = 'artifact_reconcile'",
                &[&job_id],
            )
            .and_then(|row| row.get::<Option<String>>(0))
            .expect("reconciliation job status");
        if matches!(status.as_deref(), Some("completed" | "failed")) || Instant::now() >= deadline {
            break status;
        }
        std::thread::sleep(Duration::from_millis(25));
    };
    shutdown.signal();
    for worker in workers {
        worker.join().expect("worker should join cleanly");
    }
    assert_eq!(reconciliation_status.as_deref(), Some("completed"));

    let status: String = conn
        .query_row(
            "SELECT job_status FROM oa_enrichment_job WHERE job_id = :1",
            &[&job_id],
        )
        .and_then(|row| row.get(0))
        .expect("job row should exist");
    assert_eq!(status, "completed");

    let run_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM oa_derivation_run r
             JOIN oa_enrichment_job j ON j.job_id = r.job_id
             WHERE j.spawned_by_job_id = :1 AND r.run_type = 'artifact_reconciliation'",
            &[&job_id],
        )
        .and_then(|row| row.get(0))
        .expect("run count");
    assert_eq!(run_count, 1);

    let object_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) \
             FROM oa_derived_object o \
             JOIN oa_derivation_run r ON r.derivation_run_id = o.derivation_run_id \
             JOIN oa_enrichment_job j ON j.job_id = r.job_id \
             WHERE j.spawned_by_job_id = :1",
            &[&job_id],
        )
        .and_then(|row| row.get(0))
        .expect("object count");
    assert!(object_count >= 3);
}
