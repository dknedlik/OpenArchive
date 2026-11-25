#![deny(warnings)]

#[path = "support/contracts.rs"]
mod contracts;
#[path = "support/fixtures.rs"]
mod fixtures;
#[path = "support/harness.rs"]
mod harness;

use fixtures::TestImportFixture;
use harness::{DerivationRunRecord, DerivedMetadataHarness};
use open_archive::config::OracleConfig;
use open_archive::migrations;
use open_archive::storage::{
    DerivedMetadataWriteStore, ImportWriteStore, OracleDerivedMetadataStore, OracleImportWriteStore,
};
use serde_json::Value;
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

impl DerivedMetadataHarness for OracleHarness {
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

    fn derivation_store(&self) -> Box<dyn DerivedMetadataWriteStore> {
        Box::new(OracleDerivedMetadataStore::new(self.0.clone()))
    }

    fn seed_artifact(&self, fixture: &TestImportFixture) {
        OracleImportWriteStore::new(self.0.clone())
            .write_import(open_archive::storage::WriteImportSet {
                payload_object: open_archive::storage::NewImportObjectRef {
                    object_id: fixture.write_set.payload_object.object_id.clone(),
                    payload_format: fixture.write_set.payload_object.payload_format,
                    mime_type: fixture.write_set.payload_object.mime_type.clone(),
                    size_bytes: fixture.write_set.payload_object.size_bytes,
                    sha256: fixture.write_set.payload_object.sha256.clone(),
                    stored_object: fixture.write_set.payload_object.stored_object.clone(),
                },
                import: open_archive::storage::NewImport {
                    import_id: fixture.write_set.import.import_id.clone(),
                    source_type: fixture.write_set.import.source_type,
                    import_status: fixture.write_set.import.import_status,
                    payload_object_id: fixture.write_set.import.payload_object_id.clone(),
                    source_filename: fixture.write_set.import.source_filename.clone(),
                    source_content_hash: fixture.write_set.import.source_content_hash.clone(),
                    conversation_count_detected: fixture
                        .write_set
                        .import
                        .conversation_count_detected,
                },
                artifact_sets: vec![open_archive::storage::WriteArtifactSet {
                    artifact: open_archive::storage::NewArtifact {
                        artifact_id: fixture.write_set.artifact_sets[0]
                            .artifact
                            .artifact_id
                            .clone(),
                        import_id: fixture.write_set.artifact_sets[0]
                            .artifact
                            .import_id
                            .clone(),
                        artifact_class: fixture.write_set.artifact_sets[0].artifact.artifact_class,
                        source_type: fixture.write_set.artifact_sets[0].artifact.source_type,
                        artifact_status: fixture.write_set.artifact_sets[0]
                            .artifact
                            .artifact_status,
                        enrichment_status: fixture.write_set.artifact_sets[0]
                            .artifact
                            .enrichment_status,
                        source_conversation_key: fixture.write_set.artifact_sets[0]
                            .artifact
                            .source_conversation_key
                            .clone(),
                        source_conversation_hash: fixture.write_set.artifact_sets[0]
                            .artifact
                            .source_conversation_hash
                            .clone(),
                        title: fixture.write_set.artifact_sets[0].artifact.title.clone(),
                        created_at_source: fixture.write_set.artifact_sets[0]
                            .artifact
                            .created_at_source
                            .clone(),
                        started_at: fixture.write_set.artifact_sets[0]
                            .artifact
                            .started_at
                            .clone(),
                        ended_at: fixture.write_set.artifact_sets[0].artifact.ended_at.clone(),
                        primary_language: fixture.write_set.artifact_sets[0]
                            .artifact
                            .primary_language
                            .clone(),
                        content_hash_version: fixture.write_set.artifact_sets[0]
                            .artifact
                            .content_hash_version
                            .clone(),
                        content_facets_json: fixture.write_set.artifact_sets[0]
                            .artifact
                            .content_facets_json
                            .clone(),
                        normalization_version: fixture.write_set.artifact_sets[0]
                            .artifact
                            .normalization_version
                            .clone(),
                    },
                    imported_note_metadata: fixture.write_set.artifact_sets[0]
                        .imported_note_metadata
                        .clone(),
                    participants: fixture.write_set.artifact_sets[0]
                        .participants
                        .iter()
                        .map(|p| open_archive::storage::NewParticipant {
                            participant_id: p.participant_id.clone(),
                            artifact_id: p.artifact_id.clone(),
                            participant_role: p.participant_role,
                            display_name: p.display_name.clone(),
                            provider_name: p.provider_name.clone(),
                            model_name: p.model_name.clone(),
                            source_participant_key: p.source_participant_key.clone(),
                            sequence_no: p.sequence_no,
                        })
                        .collect(),
                    segments: fixture.write_set.artifact_sets[0]
                        .segments
                        .iter()
                        .map(|s| open_archive::storage::NewSegment {
                            segment_id: s.segment_id.clone(),
                            artifact_id: s.artifact_id.clone(),
                            participant_id: s.participant_id.clone(),
                            segment_type: s.segment_type,
                            source_segment_key: s.source_segment_key.clone(),
                            parent_segment_id: s.parent_segment_id.clone(),
                            sequence_no: s.sequence_no,
                            created_at_source: s.created_at_source.clone(),
                            text_content: s.text_content.clone(),
                            text_content_hash: s.text_content_hash.clone(),
                            locator_json: s.locator_json.clone(),
                            visibility_status: s.visibility_status,
                            unsupported_content_json: s.unsupported_content_json.clone(),
                        })
                        .collect(),
                    job: open_archive::storage::NewEnrichmentJob {
                        job_id: fixture.write_set.artifact_sets[0].job.job_id.clone(),
                        artifact_id: fixture.write_set.artifact_sets[0].job.artifact_id.clone(),
                        job_type: fixture.write_set.artifact_sets[0].job.job_type,
                        enrichment_tier: fixture.write_set.artifact_sets[0].job.enrichment_tier,
                        spawned_by_job_id: fixture.write_set.artifact_sets[0]
                            .job
                            .spawned_by_job_id
                            .clone(),
                        job_status: fixture.write_set.artifact_sets[0].job.job_status,
                        max_attempts: fixture.write_set.artifact_sets[0].job.max_attempts,
                        priority_no: fixture.write_set.artifact_sets[0].job.priority_no,
                        required_capabilities: fixture.write_set.artifact_sets[0]
                            .job
                            .required_capabilities
                            .clone(),
                        payload_json: fixture.write_set.artifact_sets[0].job.payload_json.clone(),
                    },
                }],
            })
            .expect("seed import should succeed");
    }

    fn fetch_derivation_run_record(&self, derivation_run_id: &str) -> DerivationRunRecord {
        let conn = open_archive::db::connect(&self.0).expect("connect");
        let row = conn
            .query_row(
                "SELECT artifact_id, run_type, run_status FROM oa_derivation_run WHERE derivation_run_id = :1",
                &[&derivation_run_id],
            ).and_then(|row| Ok((row.get::<String>(0)?, row.get::<String>(1)?, row.get::<String>(2)?, )))
            .expect("select derivation run");
        DerivationRunRecord {
            artifact_id: row.0,
            run_type: row.1,
            run_status: row.2,
        }
    }

    fn count_derived_objects_for_run(&self, derivation_run_id: &str) -> i64 {
        let conn = open_archive::db::connect(&self.0).expect("connect");
        conn.query_row(
            "SELECT COUNT(*) FROM oa_derived_object WHERE derivation_run_id = :1",
            &[&derivation_run_id],
        )
        .and_then(|row| row.get::<i64>(0))
        .expect("derived count")
    }

    fn count_derived_objects_for_run_with_status(
        &self,
        derivation_run_id: &str,
        status: &str,
    ) -> i64 {
        let conn = open_archive::db::connect(&self.0).expect("connect");
        conn.query_row(
            "SELECT COUNT(*) FROM oa_derived_object WHERE derivation_run_id = :1 AND object_status = :2",
            &[&derivation_run_id, &status],
        ).and_then(|row| row.get::<i64>(0)).expect("derived count with status")
    }

    fn fetch_object_json(&self, derived_object_id: &str) -> Value {
        use open_archive::storage::{
            ArtifactListFilters, ArtifactReadStore, OracleArtifactReadStore, SourceType,
            TimelineFilters,
        };
        let reader = OracleArtifactReadStore::new(self.0.clone());
        let items = reader
            .list_artifacts_filtered(
                &ArtifactListFilters {
                    source_type: Some(SourceType::ChatGptExport),
                    captured_after: Some("2000-01-01T00:00:00Z".to_string()),
                    ..ArtifactListFilters::default()
                },
                10,
                0,
            )
            .unwrap();
        assert_eq!(items.len(), 1);
        let timeline = reader
            .get_timeline(&TimelineFilters::default(), 1, 0)
            .unwrap();
        assert_eq!(timeline.len(), 1);
        assert_eq!(timeline[0].artifact_id, items[0].artifact_id);
        assert!(timeline[0].summary_snippet.is_some());

        let conn = open_archive::db::connect(&self.0).expect("connect");
        let payload: String = conn
            .query_row(
                "SELECT object_json FROM oa_derived_object WHERE derived_object_id = :1",
                &[&derived_object_id],
            )
            .and_then(|row| row.get::<String>(0))
            .expect("object payload");
        serde_json::from_str(&payload).expect("json payload")
    }

    fn count_derivation_run_by_id(&self, derivation_run_id: &str) -> i64 {
        let conn = open_archive::db::connect(&self.0).expect("connect");
        conn.query_row(
            "SELECT COUNT(*) FROM oa_derivation_run WHERE derivation_run_id = :1",
            &[&derivation_run_id],
        )
        .and_then(|row| row.get::<i64>(0))
        .expect("run count")
    }

    fn count_derived_object_by_id(&self, derived_object_id: &str) -> i64 {
        let conn = open_archive::db::connect(&self.0).expect("connect");
        conn.query_row(
            "SELECT COUNT(*) FROM oa_derived_object WHERE derived_object_id = :1",
            &[&derived_object_id],
        )
        .and_then(|row| row.get::<i64>(0))
        .expect("object count")
    }

    fn count_derived_objects_for_artifact_with_status(
        &self,
        artifact_id: &str,
        status: &str,
    ) -> i64 {
        let conn = open_archive::db::connect(&self.0).expect("connect");
        conn.query_row(
            "SELECT COUNT(*) FROM oa_derived_object WHERE artifact_id = :1 AND object_status = :2",
            &[&artifact_id, &status],
        )
        .and_then(|row| row.get::<i64>(0))
        .expect("artifact derived count with status")
    }
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn writes_summary_classification_and_memory() {
    let Some(harness) = harness() else { return };
    contracts::contract_writes_summary_classification_and_memory(&harness);
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn rerun_supersedes_previous_active_objects() {
    let Some(harness) = harness() else { return };
    contracts::contract_rerun_supersedes_previous_active_objects(&harness);
}

#[test]
#[ignore = "requires local Oracle; set OA_ORACLE_INTEGRATION_TESTS=1 and OA_ALLOW_SCHEMA_RESET=1"]
fn canonical_entities_and_inferred_link_support_survive_until_last_artifact_reruns() {
    use open_archive::storage::{
        ArchiveLinkType, DerivedObjectPayload, EntityObjectJson, NewArchiveLink, NewDerivedObject,
        NewObjectSupport, ObjectStatus, OriginKind, ScopeType, WriteDerivedObject,
    };

    let Some(harness) = harness() else { return };
    let _guard = fixtures::lock_live_test();
    harness.reset_schema();
    let a = fixtures::make_test_import_fixture("oracle-v2-a");
    let b = fixtures::make_test_import_fixture("oracle-v2-b");
    harness.seed_artifact(&a);
    harness.seed_artifact(&b);

    let make_attempt = |fixture: &TestImportFixture, run: &str, with_entities: bool| {
        let mut attempt = fixtures::fixture_derivation_attempt(
            fixture,
            fixtures::FixtureDerivationAttemptSpec {
                run_id: run,
                summary_id: &format!("{run}-summary"),
                memory_id: &format!("{run}-memory"),
                pipeline_version: "1",
                provider_name: "fixture",
                model_name: "stub",
                prompt_version: "1",
            },
        );
        attempt.objects.clear();
        if with_entities {
            for name in ["alice", "bob"] {
                let id = format!("{run}-{name}");
                attempt.objects.push(WriteDerivedObject {
                    object: NewDerivedObject {
                        derived_object_id: id.clone(),
                        artifact_id: None,
                        derivation_run_id: run.to_string(),
                        origin_kind: OriginKind::Inferred,
                        object_status: ObjectStatus::Active,
                        confidence_score: None,
                        confidence_label: None,
                        scope_type: ScopeType::Global,
                        scope_id: "global".to_string(),
                        valid_from: None,
                        valid_to: None,
                        payload: DerivedObjectPayload::Entity {
                            title: Some(name.to_string()),
                            body_text: name.to_string(),
                            object_json: EntityObjectJson {
                                entity_type: "person".to_string(),
                                candidate_key: format!("person:{name}"),
                            },
                        },
                    },
                });
                attempt.supports.push(NewObjectSupport {
                    support_id: format!("{id}-support"),
                    derived_object_id: id,
                    artifact_id: fixture.artifact_id.clone(),
                    derivation_run_id: run.to_string(),
                    segment_id: None,
                    origin_kind: OriginKind::Inferred,
                });
            }
            attempt.archive_links.push(NewArchiveLink {
                archive_link_id: format!("{run}-link"),
                source_object_id: format!("{run}-alice"),
                target_object_id: format!("{run}-bob"),
                link_type: ArchiveLinkType::RelatedTo,
                predicate: Some("knows".to_string()),
                confidence_score: Some(0.8),
                rationale: Some("Initially supported by both artifacts".to_string()),
                contributed_by: None,
                valid_from: None,
                valid_to: None,
            });
        }
        attempt
    };

    let store = harness.derivation_store();
    let first = store
        .write_derivation_attempt(make_attempt(&a, "first", true))
        .unwrap();
    let second = store
        .write_derivation_attempt(make_attempt(&b, "second", true))
        .unwrap();
    assert_eq!(first.derived_object_ids, ["first-alice", "first-bob"]);
    assert_eq!(first.derived_object_ids, second.derived_object_ids);

    let conn = open_archive::db::connect(&harness.0).unwrap();
    let active_link_support = || {
        conn.query_row(
            "SELECT COUNT(*) FROM oa_link_support s JOIN oa_archive_link l
             ON l.archive_link_id = s.archive_link_id
             WHERE l.archive_link_id = 'first-link' AND l.invalidated_at IS NULL",
            &[],
        )
        .and_then(|row| row.get::<i64>(0))
        .unwrap()
    };
    assert_eq!(active_link_support(), 2);
    store
        .write_derivation_attempt(make_attempt(&a, "third", false))
        .unwrap();
    assert_eq!(active_link_support(), 1);
    store
        .write_derivation_attempt(make_attempt(&b, "fourth", false))
        .unwrap();
    assert_eq!(active_link_support(), 0);
    let retired = conn
        .query_row(
            "SELECT COUNT(*) FROM oa_archive_link
         WHERE archive_link_id = 'first-link' AND invalidated_at IS NOT NULL",
            &[],
        )
        .and_then(|row| row.get::<i64>(0))
        .unwrap();
    assert_eq!(retired, 1);
}
