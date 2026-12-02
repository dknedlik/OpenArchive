use std::io::{self, Cursor};
use std::sync::Arc;

use serde_json::{json, Value};

use super::*;
use crate::app::artifact_detail::ArtifactDetailService;
use crate::app::context_pack::ContextPackService;
use crate::app::retrieval::ArchiveRetrievalService;
use crate::app::review::ReviewService;
use crate::app::search::ArchiveSearchService;
use crate::app::ArchiveApplication;
use crate::storage::{ArchiveRetrievalStore, RetrievalIntent, RetrievedContextItem};

fn test_app() -> ArchiveApplication {
    test_app_with_object_search(Arc::new(MockObjectSearchStore))
}

fn test_app_with_object_search(
    object_search_store: Arc<dyn crate::storage::DerivedObjectSearchStore>,
) -> ArchiveApplication {
    let search = Some(ArchiveSearchService::new(Arc::new(MockSearchReadStore)));
    let artifact_detail = Some(ArtifactDetailService::new(Arc::new(
        MockArtifactDetailStore,
    )));
    let context_pack = Some(ContextPackService::new(Arc::new(MockContextPackStore)));
    let object_search = Some(crate::app::search::ObjectSearchService::new(
        object_search_store.clone(),
        None,
    ));
    let subject_context = Some(crate::app::subject_context::SubjectContextService::new(
        object_search_store,
        None,
    ));
    let writeback = Some(crate::app::writeback::WritebackService::new(Arc::new(
        MockWritebackStore,
    )));
    let review = Some(ReviewService::new(Arc::new(MockReviewStore)));
    ArchiveApplication {
        operator_store: None,
        artifacts: crate::app::artifacts::ArtifactQueryService::new(Arc::new(
            MockArtifactReadStore,
        )),
        imports: crate::app::imports::ImportApplicationService::new(
            Arc::new(MockImportWriteStore),
            Arc::new(MockObjectStore),
        ),
        retrieval: Arc::new(ArchiveRetrievalService::new(Arc::new(MockRetrievalStore))),
        search,
        artifact_detail,
        context_pack,
        object_search,
        subject_context,
        review,
        writeback,
    }
}

#[test]
fn subject_context_tools_validate_inputs_and_return_not_found() {
    let app = test_app();
    let listed = call_tool(&app, json!({"name":"tools/list"}));
    let _ = listed;
    let missing = call_tool(&app, json!({"name":"get_entity_context","arguments":{}}));
    assert_eq!(missing["isError"], true);
    let not_found = call_tool(
        &app,
        json!({"name":"get_entity_context","arguments":{"derived_object_id":"missing"}}),
    );
    assert_eq!(not_found["structuredContent"]["found"], false);
    let blank = call_tool(
        &app,
        json!({"name":"get_topic_context","arguments":{"topic":"  "}}),
    );
    assert_eq!(blank["isError"], true);
}

#[test]
fn tools_call_returns_found_false_for_missing_artifact() {
    let response = call_tool(
        &test_app(),
        json!({
            "name": "get_artifact",
            "arguments": {
                "artifact_id": "missing"
            }
        }),
    );

    assert_eq!(response["isError"], Value::Bool(false));
    assert_eq!(
        response["structuredContent"],
        json!({
            "found": false
        })
    );
}

#[test]
fn search_archive_clamps_limit() {
    let response = call_tool(
        &test_app(),
        json!({
            "name": "search_archive",
            "arguments": {
                "query": "abc",
                "limit": 999
            }
        }),
    );

    assert_eq!(response["isError"], Value::Bool(false));
    assert!(response["structuredContent"]["hits"].is_array());
}

#[test]
fn store_memory_accepts_standalone_live_memory_and_validates_type() {
    let ok_response = call_tool(
        &test_app(),
        json!({
            "name": "store_memory",
            "arguments": {
                "title": "Memory",
                "body_text": "Remember this",
                "memory_type": "decision"
            }
        }),
    );
    assert_eq!(ok_response["isError"], Value::Bool(false));
    assert_eq!(
        ok_response["structuredContent"]["stored"],
        Value::Bool(true)
    );
    assert_eq!(ok_response["structuredContent"]["action"], "added");

    let bad_response = call_tool(
        &test_app(),
        json!({
            "name": "store_memory",
            "arguments": {
                "title": "Memory",
                "body_text": "Remember this",
                "memory_type": "not_a_real_type"
            }
        }),
    );
    assert_eq!(bad_response["isError"], Value::Bool(true));
    assert_eq!(bad_response["structuredContent"]["code"], "invalid_params");
}

#[test]
fn link_objects_rejects_self_links() {
    let response = call_tool(
        &test_app(),
        json!({
            "name": "link_objects",
            "arguments": {
                "source_object_id": "dobj-1",
                "target_object_id": "dobj-1",
                "link_type": "supports"
            }
        }),
    );

    assert_eq!(response["isError"], Value::Bool(true));
    assert_eq!(
        response["structuredContent"]["message"],
        "link_objects: source and target must be different objects"
    );
}

#[test]
fn read_jsonrpc_message_accepts_newline_delimited_json() {
    let mut reader = Cursor::new(
        br#"{"jsonrpc":"2.0","id":0,"method":"initialize","params":{}}
"#
        .to_vec(),
    );

    let request = read_jsonrpc_message(&mut reader)
        .expect("line-delimited request should parse")
        .expect("request should be present");

    assert_eq!(request.method, "initialize");
    assert_eq!(request.id, Some(json!(0)));
}

#[test]
fn read_jsonrpc_message_rejects_header_framed_input() {
    let payload = br#"{"jsonrpc":"2.0","id":0,"method":"initialize"}"#;
    let framed = format!("Content-Length: {}\r\n\r\n", payload.len()).into_bytes();
    let mut bytes = framed;
    bytes.extend_from_slice(payload);
    let mut reader = Cursor::new(bytes);

    let err = read_jsonrpc_message(&mut reader).expect_err("header framing should be rejected");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(err.to_string().contains("newline-delimited JSON-RPC input"));
}

#[test]
fn tool_success_uses_compact_summary_text() {
    let response = tool_success(json!({
        "results": [
            { "id": 1 },
            { "id": 2 }
        ]
    }));

    let text = response["content"][0]["text"]
        .as_str()
        .expect("text response");
    assert!(text.starts_with("2 results\n{"));
    assert!(text.contains("\"results\""));
    assert_eq!(
        response["structuredContent"]["results"]
            .as_array()
            .map(Vec::len),
        Some(2)
    );
}

#[test]
fn tool_success_drops_inline_payload_text_when_too_large() {
    // Build a single oversized "related" entry well above the 32 KB cap. The
    // text channel should fall back to the summary only — `structuredContent`
    // still carries the full payload so MCP clients can read it without the
    // JSON-RPC frame doubling in size.
    let big_body = "x".repeat(64 * 1024);
    let response = tool_success(json!({
        "related": [
            {
                "derived_object_id": "n1",
                "body_text": big_body,
            }
        ]
    }));

    let text = response["content"][0]["text"]
        .as_str()
        .expect("text response");
    assert_eq!(text, "1 related objects");
    assert!(
        !text.contains("\"related\""),
        "oversized payload should not be inlined into the text channel"
    );
    assert_eq!(
        response["structuredContent"]["related"][0]["body_text"]
            .as_str()
            .map(str::len),
        Some(64 * 1024),
        "structuredContent should preserve the full body so callers can read it"
    );
}

#[test]
fn get_artifact_summary_text_prefers_payload_shape_over_found_flag() {
    let response = call_tool(
        &test_app(),
        json!({
            "name": "get_artifact",
            "arguments": {
                "artifact_id": "artifact-1"
            }
        }),
    );

    assert_ne!(
        response["content"][0]["text"],
        Value::String("found".to_string())
    );
    let text = response["content"][0]["text"]
        .as_str()
        .expect("artifact text");
    assert!(text.starts_with("artifact: 1 summaries, 1 entities, 1 memories, 0 segments"));
    assert!(text.contains("\"artifact_id\": \"artifact-1\""));
    assert!(response["structuredContent"]["artifact"]["segments"].is_null());
    assert!(response["structuredContent"]["artifact"]["returned_segment_count"].is_null());
}

#[test]
fn get_context_pack_summary_text_prefers_payload_shape_over_found_flag() {
    let response = call_tool(
        &test_app(),
        json!({
            "name": "get_context_pack",
            "arguments": {
                "artifact_id": "artifact-1"
            }
        }),
    );

    assert_ne!(
        response["content"][0]["text"],
        Value::String("found".to_string())
    );
    let text = response["content"][0]["text"]
        .as_str()
        .expect("context pack text");
    assert!(
        text.starts_with("context pack: 0 summaries, 0 classifications, 0 memories, 0 entities")
    );
    assert!(text.contains("\"context_pack\""));
}

#[test]
fn get_note_metadata_returns_note_focused_payload() {
    let response = call_tool(
        &test_app(),
        json!({
            "name": "get_note_metadata",
            "arguments": {
                "artifact_id": "artifact-1"
            }
        }),
    );

    assert_eq!(response["isError"], Value::Bool(false));
    let text = response["content"][0]["text"].as_str().expect("note text");
    assert!(text
        .starts_with("note: 1 properties, 1 tags, 1 aliases, 1 outbound links, 1 inbound links, 1 artifact links"));
    assert!(text.contains("\"note_path\": \"Inbox.md\""));
    assert_eq!(
        response["structuredContent"]["note"]["note_path"],
        Value::String("Inbox.md".to_string())
    );
    assert_eq!(
        response["structuredContent"]["note"]["imported_note_metadata"]["tags"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );
    assert_eq!(
        response["structuredContent"]["note"]["inbound_note_links"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );
    assert_eq!(
        response["structuredContent"]["note"]["artifact_links"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );
}

#[test]
fn list_review_items_includes_visible_payload_text() {
    let response = call_tool(
        &test_app(),
        json!({
            "name": "list_review_items",
            "arguments": {
                "kinds": ["artifact_needs_attention"],
                "limit": 10
            }
        }),
    );

    assert_eq!(response["isError"], Value::Bool(false));
    let text = response["content"][0]["text"]
        .as_str()
        .expect("review queue text");
    assert!(text.starts_with("1 review items\n{"));
    assert!(text.contains("\"items\""));
    assert!(text.contains("\"candidate_key\""));
    assert_eq!(
        response["structuredContent"]["items"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );
}

#[test]
fn record_review_decision_surfaces_invalid_params() {
    let response = call_tool(
        &test_app(),
        json!({
            "name": "record_review_decision",
            "arguments": {
                "kind": "artifact_needs_attention",
                "artifact_id": "artifact-1",
                "decision_status": "noted"
            }
        }),
    );

    assert_eq!(response["isError"], Value::Bool(true));
    assert_eq!(
        response["structuredContent"]["message"],
        "review notes require non-empty note_text"
    );
}

#[test]
fn retry_artifact_enrichment_returns_job_id() {
    let response = call_tool(
        &test_app(),
        json!({
            "name": "retry_artifact_enrichment",
            "arguments": {
                "artifact_id": "artifact-9"
            }
        }),
    );

    assert_eq!(response["isError"], Value::Bool(false));
    assert_eq!(
        response["structuredContent"],
        json!({
            "queued": true,
            "job_id": "job-retry-artifact-9"
        })
    );
    assert_eq!(response["content"][0]["text"], "queued");
}

struct MockSearchReadStore;

impl crate::storage::ArchiveSearchReadStore for MockSearchReadStore {
    fn search_candidates(
        &self,
        _query_text: &str,
        _limit: usize,
        _filters: &crate::storage::SearchFilters,
    ) -> crate::error::StorageResult<Vec<crate::storage::ArchiveSearchCandidate>> {
        Ok(vec![crate::storage::ArchiveSearchCandidate {
            artifact_id: Some("artifact-1".to_string()),
            match_record_id: "artifact-1".to_string(),
            match_kind: crate::storage::SearchCandidateKind::ArtifactTitle,
            snippet: "title".to_string(),
            score_hint: 300,
            started_at: None,
            ended_at: None,
        }])
    }
}

struct MockRetrievalStore;

impl ArchiveRetrievalStore for MockRetrievalStore {
    fn retrieve_for_intents(
        &self,
        _artifact_id: &str,
        _intents: &[RetrievalIntent],
        _limit_per_intent: usize,
    ) -> crate::error::StorageResult<Vec<RetrievedContextItem>> {
        Ok(Vec::new())
    }
}

struct MockArtifactDetailStore;

impl crate::storage::ArtifactDetailReadStore for MockArtifactDetailStore {
    fn load_artifact_detail(
        &self,
        artifact_id: &str,
        _include_segments: bool,
    ) -> crate::error::StorageResult<Option<crate::storage::ArtifactDetailView>> {
        if artifact_id == "missing" {
            return Ok(None);
        }
        Ok(Some(crate::storage::ArtifactDetailView {
            artifact: crate::storage::ArtifactDetailRecord {
                artifact_id: artifact_id.to_string(),
                title: Some("Artifact".to_string()),
                source_type: crate::storage::SourceType::ObsidianVault,
                enrichment_status: crate::storage::EnrichmentStatus::Completed,
                note_path: Some("Inbox.md".to_string()),
                started_at: None,
                ended_at: None,
            },
            segment_count: 1,
            segments: vec![crate::storage::ArtifactDetailSegment {
                segment_id: "seg-1".to_string(),
                participant_id: None,
                participant_role: None,
                sequence_no: 1,
                text_content: "hello".to_string(),
                created_at_source: None,
            }],
            derived_objects: vec![
                crate::storage::ArtifactDetailDerivedObject {
                    derived_object_id: "sum-1".to_string(),
                    derived_object_type: crate::storage::DerivedObjectType::Summary,
                    origin_kind: crate::storage::OriginKind::Inferred,
                    title: Some("Summary".to_string()),
                    body_text: Some("Summary body".to_string()),
                    confidence_score: None,
                    scope_id: artifact_id.to_string(),
                    scope_type: crate::storage::ScopeType::Artifact,
                    candidate_key: None,
                    classifications: Vec::new(),
                    created_at: None,
                    valid_from: None,
                    valid_to: None,
                },
                crate::storage::ArtifactDetailDerivedObject {
                    derived_object_id: "ent-1".to_string(),
                    derived_object_type: crate::storage::DerivedObjectType::Entity,
                    origin_kind: crate::storage::OriginKind::Inferred,
                    title: Some("Entity".to_string()),
                    body_text: Some("Entity body".to_string()),
                    confidence_score: None,
                    scope_id: "entity:entity:other".to_string(),
                    scope_type: crate::storage::ScopeType::Global,
                    candidate_key: Some("entity:entity:other".to_string()),
                    classifications: Vec::new(),
                    created_at: None,
                    valid_from: None,
                    valid_to: None,
                },
                crate::storage::ArtifactDetailDerivedObject {
                    derived_object_id: "mem-1".to_string(),
                    derived_object_type: crate::storage::DerivedObjectType::Memory,
                    origin_kind: crate::storage::OriginKind::Inferred,
                    title: Some("Memory".to_string()),
                    body_text: Some("Memory body".to_string()),
                    confidence_score: None,
                    scope_id: artifact_id.to_string(),
                    scope_type: crate::storage::ScopeType::Artifact,
                    candidate_key: None,
                    classifications: Vec::new(),
                    created_at: None,
                    valid_from: None,
                    valid_to: None,
                },
            ],
            imported_note_metadata: crate::storage::ImportedNoteMetadata {
                note_path: Some("Inbox.md".to_string()),
                properties: vec![crate::storage::ImportedNotePropertyRecord {
                    property_key: "status".to_string(),
                    value_kind: crate::storage::ImportedNotePropertyValueKind::String,
                    value_text: Some("open".to_string()),
                    value_json: serde_json::json!("open"),
                }],
                tags: vec![crate::storage::ImportedNoteTagRecord {
                    raw_tag: "#inbox".to_string(),
                    normalized_tag: "inbox".to_string(),
                    tag_path: "inbox".to_string(),
                    source_kind: crate::storage::ImportedNoteTagSourceKind::Inline,
                }],
                aliases: vec![crate::storage::ImportedNoteAliasRecord {
                    alias_text: "OA Inbox".to_string(),
                    normalized_alias: "oa inbox".to_string(),
                }],
                outbound_links: vec![crate::storage::ImportedNoteLinkRecord {
                    imported_note_link_id: "out-1".to_string(),
                    source_segment_id: Some("seg-1".to_string()),
                    link_kind: crate::storage::ImportedNoteLinkKind::Link,
                    target_kind: crate::storage::ImportedNoteLinkTargetKind::Note,
                    raw_target: "Projects/Acme".to_string(),
                    normalized_target: Some("projects/acme".to_string()),
                    display_text: Some("Acme".to_string()),
                    target_path: Some("Projects/Acme.md".to_string()),
                    target_heading: None,
                    target_block: None,
                    external_url: None,
                    resolved_artifact_id: Some("artifact-2".to_string()),
                    resolution_status: crate::storage::ImportedNoteLinkResolutionStatus::Resolved,
                    locator_json: None,
                }],
            },
            inbound_note_links: vec![crate::storage::ImportedNoteLinkRecord {
                imported_note_link_id: "in-1".to_string(),
                source_segment_id: None,
                link_kind: crate::storage::ImportedNoteLinkKind::Link,
                target_kind: crate::storage::ImportedNoteLinkTargetKind::Note,
                raw_target: "Inbox".to_string(),
                normalized_target: Some("inbox".to_string()),
                display_text: Some("Inbox".to_string()),
                target_path: Some("Inbox.md".to_string()),
                target_heading: None,
                target_block: None,
                external_url: None,
                resolved_artifact_id: Some(artifact_id.to_string()),
                resolution_status: crate::storage::ImportedNoteLinkResolutionStatus::Resolved,
                locator_json: None,
            }],
            artifact_links: vec![crate::storage::ArtifactLinkRecord {
                artifact_link_id: "artlink-1".to_string(),
                source_artifact_id: artifact_id.to_string(),
                source_title: Some("Artifact".to_string()),
                source_note_path: Some("Inbox.md".to_string()),
                target_artifact_id: "artifact-2".to_string(),
                target_title: Some("Acme".to_string()),
                target_note_path: Some("Projects/Acme.md".to_string()),
                link_type: crate::storage::ArtifactLinkType::Wikilink,
                link_value: "Projects/Acme.md".to_string(),
            }],
        }))
    }
}

struct MockContextPackStore;

impl crate::storage::ArtifactDetailReadStore for MockContextPackStore {
    fn load_artifact_detail(
        &self,
        artifact_id: &str,
        _include_segments: bool,
    ) -> crate::error::StorageResult<Option<crate::storage::ArtifactDetailView>> {
        if artifact_id == "missing" {
            return Ok(None);
        }
        Ok(Some(crate::storage::ArtifactDetailView {
            artifact: crate::storage::ArtifactDetailRecord {
                artifact_id: artifact_id.to_string(),
                title: Some("Artifact".to_string()),
                source_type: crate::storage::SourceType::ObsidianVault,
                enrichment_status: crate::storage::EnrichmentStatus::Completed,
                note_path: Some("Inbox.md".to_string()),
                started_at: None,
                ended_at: None,
            },
            segment_count: 0,
            segments: vec![],
            imported_note_metadata: crate::storage::ImportedNoteMetadata {
                note_path: Some("Inbox.md".to_string()),
                properties: vec![],
                tags: vec![crate::storage::ImportedNoteTagRecord {
                    raw_tag: "#inbox".to_string(),
                    normalized_tag: "inbox".to_string(),
                    tag_path: "inbox".to_string(),
                    source_kind: crate::storage::ImportedNoteTagSourceKind::Inline,
                }],
                aliases: vec![],
                outbound_links: vec![],
            },
            inbound_note_links: vec![crate::storage::ImportedNoteLinkRecord {
                imported_note_link_id: "in-1".to_string(),
                source_segment_id: None,
                link_kind: crate::storage::ImportedNoteLinkKind::Link,
                target_kind: crate::storage::ImportedNoteLinkTargetKind::Note,
                raw_target: "Inbox".to_string(),
                normalized_target: Some("inbox".to_string()),
                display_text: Some("Inbox".to_string()),
                target_path: Some("Inbox.md".to_string()),
                target_heading: None,
                target_block: None,
                external_url: None,
                resolved_artifact_id: Some(artifact_id.to_string()),
                resolution_status: crate::storage::ImportedNoteLinkResolutionStatus::Resolved,
                locator_json: None,
            }],
            artifact_links: vec![crate::storage::ArtifactLinkRecord {
                artifact_link_id: "artlink-1".to_string(),
                source_artifact_id: artifact_id.to_string(),
                source_title: Some("Artifact".to_string()),
                source_note_path: Some("Inbox.md".to_string()),
                target_artifact_id: "artifact-2".to_string(),
                target_title: Some("Acme".to_string()),
                target_note_path: Some("Projects/Acme.md".to_string()),
                link_type: crate::storage::ArtifactLinkType::SharedTag,
                link_value: "inbox".to_string(),
            }],
            derived_objects: vec![],
        }))
    }
}

struct MockObjectSearchStore;

impl crate::storage::DerivedObjectSearchStore for MockObjectSearchStore {
    fn search_objects(
        &self,
        _filters: &crate::storage::ObjectSearchFilters,
        _limit: usize,
    ) -> crate::error::StorageResult<Vec<crate::storage::DerivedObjectSearchResult>> {
        Ok(vec![])
    }

    fn search_objects_by_embedding(
        &self,
        _filters: &crate::storage::ObjectSearchFilters,
        _query_embedding: &[f32],
        _limit: usize,
    ) -> crate::error::StorageResult<Vec<crate::storage::DerivedObjectSearchResult>> {
        Ok(vec![])
    }

    fn get_related_objects(
        &self,
        _derived_object_id: &str,
        _include_inactive: bool,
        _limit: usize,
    ) -> crate::error::StorageResult<Vec<crate::storage::GraphRelatedEntry>> {
        Ok(vec![])
    }
}

struct MockArtifactReadStore;

impl crate::storage::ArtifactReadStore for MockArtifactReadStore {
    fn list_artifacts(&self) -> crate::error::StorageResult<Vec<crate::storage::ArtifactListItem>> {
        Ok(vec![])
    }

    fn list_artifacts_filtered(
        &self,
        _filters: &crate::storage::ArtifactListFilters,
        _limit: usize,
        _offset: usize,
    ) -> crate::error::StorageResult<Vec<crate::storage::ArtifactListItem>> {
        Ok(vec![])
    }

    fn get_timeline(
        &self,
        _filters: &crate::storage::TimelineFilters,
        _limit: usize,
        _offset: usize,
    ) -> crate::error::StorageResult<Vec<crate::storage::TimelineEntry>> {
        Ok(vec![])
    }

    fn load_artifact_for_enrichment(
        &self,
        _artifact_id: &str,
    ) -> crate::error::StorageResult<Option<crate::storage::LoadedArtifactForEnrichment>> {
        Ok(None)
    }
}

struct MockImportWriteStore;

impl crate::storage::ImportWriteStore for MockImportWriteStore {
    fn write_import(
        &self,
        _import_set: crate::storage::WriteImportSet,
    ) -> crate::error::StorageResult<crate::storage::ImportWriteResult> {
        unreachable!()
    }
}

struct MockObjectStore;

impl crate::object_store::ObjectStore for MockObjectStore {
    fn put_object(
        &self,
        _object: crate::object_store::NewObject,
    ) -> crate::error::ObjectStoreResult<crate::object_store::PutObjectResult> {
        unreachable!()
    }

    fn get_object_bytes(
        &self,
        _object: &crate::object_store::StoredObject,
    ) -> crate::error::ObjectStoreResult<Vec<u8>> {
        unreachable!()
    }

    fn delete_object(
        &self,
        _object: &crate::object_store::StoredObject,
    ) -> crate::error::ObjectStoreResult<()> {
        unreachable!()
    }
}

struct MockWritebackStore;

impl crate::storage::WritebackStore for MockWritebackStore {
    fn store_agent_memory(
        &self,
        memory: &crate::storage::ResolvedAgentMemory,
        _options: crate::storage::WritebackOptions,
    ) -> crate::error::StorageResult<crate::storage::WritebackResult> {
        Ok(crate::storage::WritebackResult {
            action: crate::storage::WritebackAction::Added,
            derived_object_id: memory.derived_object_id.clone(),
            artifact_id: Some(
                memory
                    .artifact_id
                    .clone()
                    .unwrap_or_else(|| "live-art-1".to_string()),
            ),
            queued_embed_job_id: None,
            queued_reconcile_job_id: None,
        })
    }

    fn store_archive_link(
        &self,
        link: &crate::storage::NewArchiveLink,
    ) -> crate::error::StorageResult<String> {
        Ok(link.archive_link_id.clone())
    }

    fn invalidate_archive_link(&self, _archive_link_id: &str) -> crate::error::StorageResult<()> {
        Ok(())
    }

    fn update_object_status(
        &self,
        _update: &crate::storage::UpdateObjectStatus,
    ) -> crate::error::StorageResult<()> {
        Ok(())
    }

    fn store_agent_entity(
        &self,
        entity: &crate::storage::ResolvedAgentEntity,
        _options: crate::storage::WritebackOptions,
    ) -> crate::error::StorageResult<crate::storage::WritebackResult> {
        Ok(crate::storage::WritebackResult {
            action: crate::storage::WritebackAction::Added,
            derived_object_id: entity.derived_object_id.clone(),
            artifact_id: entity.support_artifact_id.clone(),
            queued_embed_job_id: None,
            queued_reconcile_job_id: None,
        })
    }
}

struct MockReviewStore;

impl crate::storage::ReviewReadStore for MockReviewStore {
    fn list_review_candidates(
        &self,
        filters: &crate::storage::ReviewQueueFilters,
        limit: usize,
    ) -> crate::error::StorageResult<Vec<crate::storage::ReviewCandidate>> {
        let mut items = vec![
            crate::storage::ReviewCandidate {
                kind: crate::storage::ReviewItemKind::ArtifactNeedsAttention,
                artifact_id: "artifact-1".to_string(),
                derived_object_id: None,
                source_type: crate::storage::SourceType::ChatGptExport,
                captured_at: "2026-03-24T10:00:00.000000+00".to_string(),
                title: Some("Artifact failed".to_string()),
                body_text: None,
                derived_object_type: None,
                candidate_key: None,
                enrichment_status: Some(crate::storage::EnrichmentStatus::Failed),
                confidence_score: None,
                related_artifact_count: None,
            },
            crate::storage::ReviewCandidate {
                kind: crate::storage::ReviewItemKind::ObjectLowConfidence,
                artifact_id: "artifact-2".to_string(),
                derived_object_id: Some("obj-2".to_string()),
                source_type: crate::storage::SourceType::ClaudeExport,
                captured_at: "2026-03-23T10:00:00.000000+00".to_string(),
                title: Some("Weak object".to_string()),
                body_text: Some("body".to_string()),
                derived_object_type: Some(crate::storage::DerivedObjectType::Memory),
                candidate_key: None,
                enrichment_status: None,
                confidence_score: Some(0.42),
                related_artifact_count: None,
            },
        ];
        if let Some(kinds) = filters.kinds.as_ref() {
            items.retain(|item| kinds.contains(&item.kind));
        }
        items.truncate(limit);
        Ok(items)
    }
}

impl crate::storage::ReviewWriteStore for MockReviewStore {
    fn record_review_decision(
        &self,
        _decision: &crate::storage::NewReviewDecision,
    ) -> crate::error::StorageResult<()> {
        Ok(())
    }

    fn retry_artifact_enrichment(&self, artifact_id: &str) -> crate::error::StorageResult<String> {
        Ok(format!("job-retry-{artifact_id}"))
    }
}

/// Object-search mock that returns N "related" entries with an oversized
/// `body_text`. Used by the regression test that pins the `get_related`
/// response size after the doubled-serialization fix.
struct FatBodyObjectSearchStore {
    count: usize,
    body_chars: usize,
}

impl crate::storage::DerivedObjectSearchStore for FatBodyObjectSearchStore {
    fn search_objects(
        &self,
        _filters: &crate::storage::ObjectSearchFilters,
        _limit: usize,
    ) -> crate::error::StorageResult<Vec<crate::storage::DerivedObjectSearchResult>> {
        Ok(vec![])
    }

    fn search_objects_by_embedding(
        &self,
        _filters: &crate::storage::ObjectSearchFilters,
        _query_embedding: &[f32],
        _limit: usize,
    ) -> crate::error::StorageResult<Vec<crate::storage::DerivedObjectSearchResult>> {
        Ok(vec![])
    }

    fn get_related_objects(
        &self,
        _derived_object_id: &str,
        _include_inactive: bool,
        _limit: usize,
    ) -> crate::error::StorageResult<Vec<crate::storage::GraphRelatedEntry>> {
        let body = "x".repeat(self.body_chars);
        Ok((0..self.count)
            .map(|i| crate::storage::GraphRelatedEntry {
                source_timestamp: None,
                canonical_living_dossier: false,
                archive_link_id: Some(format!("alink-{i}")),
                direction: Some(crate::storage::LinkDirection::Outgoing),
                derived_object_id: format!("n{i}"),
                artifact_id: Some("art-1".to_string()),
                derived_object_type: crate::storage::DerivedObjectType::Memory,
                object_status: crate::storage::ObjectStatus::Active,
                title: Some(format!("memory {i}")),
                body_text: Some(body.clone()),
                relation_kind: "archive_link".to_string(),
                link_type: Some(crate::storage::ArchiveLinkType::RelatedTo),
                predicate: None,
                confidence_score: Some(0.9),
                rationale: Some("r".to_string()),
                valid_from: None,
                valid_to: None,
                invalidated_at: None,
            })
            .collect())
    }
}

#[test]
fn get_related_response_is_bounded_for_large_body_text() {
    // 20 neighbours × ~50 KB body = ~1 MB raw. Before the fix this got
    // *doubled* into the JSON-RPC frame because `tool_success` also embedded a
    // pretty-printed copy in `content[0].text`, which presented as a hang to
    // the MCP client. Pin the wire size to something the client can stream
    // without backpressure pathologies.
    let store = Arc::new(FatBodyObjectSearchStore {
        count: 20,
        body_chars: 50_000,
    });
    let app = test_app_with_object_search(store);

    let response = call_tool(
        &app,
        json!({
            "name": "get_related",
            "arguments": {
                "derived_object_id": "source",
                "limit": 20
            }
        }),
    );

    assert_eq!(response["isError"], Value::Bool(false));

    // The text channel always starts with the summary line. After body
    // truncation the inlined pretty payload (if any) must stay well under the
    // 32 KB cap, otherwise `tool_success` would have dropped it entirely.
    let text = response["content"][0]["text"]
        .as_str()
        .expect("text response");
    assert!(text.starts_with("20 related objects"));
    assert!(
        text.len() < 32 * 1024,
        "inline text payload should stay under the tool_success cap, got {} bytes",
        text.len()
    );

    // Each neighbour's body_text must be truncated to the excerpt budget
    // (currently 512 chars + ellipsis = 513 chars) so 20 of them fit
    // comfortably under the inline-payload cap.
    let related = response["structuredContent"]["related"]
        .as_array()
        .expect("related array");
    assert_eq!(related.len(), 20);
    for entry in related {
        let body = entry["body_text"].as_str().expect("body_text string");
        assert!(
            body.chars().count() <= 513,
            "body_text should be truncated to the excerpt budget, got {} chars",
            body.chars().count()
        );
        assert!(body.ends_with('…'));
    }

    // Belt-and-braces: the entire wire response should be small enough that a
    // single JSON-RPC frame is well under a megabyte.
    let serialized = serde_json::to_string(&response).expect("serialize");
    assert!(
        serialized.len() < 64 * 1024,
        "get_related response should stay small, got {} bytes",
        serialized.len()
    );
}

#[test]
fn tools_list_includes_subject_context_tools_and_handles_structured_responses() {
    let defs = super::tools::tool_definitions();
    let names: Vec<&str> = defs
        .iter()
        .filter_map(|def| def.get("name").and_then(Value::as_str))
        .collect();
    assert!(names.contains(&"get_entity_context"));
    assert!(names.contains(&"get_topic_context"));
    let entity_def = defs
        .iter()
        .find(|def| def["name"] == "get_entity_context")
        .unwrap();
    assert_eq!(
        entity_def["inputSchema"]["anyOf"],
        json!([
            {"required": ["derived_object_id"]},
            {"required": ["entity_key"]},
            {"required": ["query"]}
        ])
    );

    struct SubjectContextMockStore;
    impl crate::storage::DerivedObjectSearchStore for SubjectContextMockStore {
        fn search_objects(
            &self,
            filters: &crate::storage::ObjectSearchFilters,
            _limit: usize,
        ) -> crate::error::StorageResult<Vec<crate::storage::DerivedObjectSearchResult>> {
            let kind = filters
                .object_type
                .unwrap_or(crate::storage::DerivedObjectType::Entity);
            let primary = crate::storage::DerivedObjectSearchResult {
                derived_object_id: format!("obj-{}", kind.as_str()),
                artifact_id: if kind == crate::storage::DerivedObjectType::Entity {
                    None
                } else {
                    Some("art-1".to_string())
                },
                derived_object_type: kind,
                origin_kind: crate::storage::OriginKind::Inferred,
                object_subtype: filters
                    .memory_type
                    .clone()
                    .or_else(|| filters.entity_type.clone()),
                scope_type: if kind == crate::storage::DerivedObjectType::Entity {
                    crate::storage::ScopeType::Global
                } else {
                    crate::storage::ScopeType::Artifact
                },
                title: Some("Rust".to_string()),
                body_text: Some("界".repeat(2000)),
                candidate_key: Some("entity:technology:rust".to_string()),
                confidence_score: Some(0.95),
                created_at: None,
                valid_from: None,
                valid_to: None,
                source_timestamp: None,
                support_count: 2,
                score: Some(1.0),
                similarity_score: None,
            };
            let mut results = vec![primary.clone()];
            if filters.query.as_deref() == Some("Rust entities") {
                results.push(crate::storage::DerivedObjectSearchResult {
                    derived_object_id: "obj-entity-2".to_string(),
                    ..primary.clone()
                });
            }
            if kind == crate::storage::DerivedObjectType::Summary {
                results.extend([
                    crate::storage::DerivedObjectSearchResult {
                        derived_object_id: "global-summary".into(),
                        scope_type: crate::storage::ScopeType::Global,
                        artifact_id: None,
                        ..primary.clone()
                    },
                    crate::storage::DerivedObjectSearchResult {
                        derived_object_id: "dossier".into(),
                        scope_type: crate::storage::ScopeType::Global,
                        artifact_id: None,
                        ..primary
                    },
                ]);
            }
            Ok(results)
        }

        fn search_objects_by_embedding(
            &self,
            _filters: &crate::storage::ObjectSearchFilters,
            _query_embedding: &[f32],
            _limit: usize,
        ) -> crate::error::StorageResult<Vec<crate::storage::DerivedObjectSearchResult>> {
            Ok(Vec::new())
        }

        fn get_related_objects(
            &self,
            _derived_object_id: &str,
            _include_inactive: bool,
            _limit: usize,
        ) -> crate::error::StorageResult<Vec<crate::storage::GraphRelatedEntry>> {
            let memory = crate::storage::GraphRelatedEntry {
                source_timestamp: None,
                canonical_living_dossier: false,
                archive_link_id: Some("link-1".to_string()),
                direction: Some(crate::storage::LinkDirection::Incoming),
                derived_object_id: "mem-long".to_string(),
                artifact_id: Some("art-1".to_string()),
                derived_object_type: crate::storage::DerivedObjectType::Memory,
                object_status: crate::storage::ObjectStatus::Active,
                title: Some("Long memory".to_string()),
                body_text: Some("🦀".repeat(2000)),
                relation_kind: "archive_link".to_string(),
                link_type: Some(crate::storage::ArchiveLinkType::About),
                predicate: Some("about".to_string()),
                confidence_score: Some(0.9),
                rationale: None,
                valid_from: None,
                valid_to: None,
                invalidated_at: None,
            };
            let dossier = crate::storage::GraphRelatedEntry {
                canonical_living_dossier: true,
                archive_link_id: Some("link-dossier".into()),
                derived_object_id: "dossier".into(),
                artifact_id: None,
                derived_object_type: crate::storage::DerivedObjectType::Summary,
                title: Some("Current Rust".into()),
                body_text: Some("🦀".repeat(4200)),
                predicate: Some("living_dossier".into()),
                ..memory.clone()
            };
            let secondary = crate::storage::GraphRelatedEntry {
                derived_object_id: "secondary-dossier".into(),
                title: Some("Secondary Rust".into()),
                ..dossier.clone()
            };
            Ok(vec![memory, dossier, secondary])
        }

        fn load_object_by_id(
            &self,
            id: &str,
        ) -> crate::error::StorageResult<Option<crate::storage::DerivedObjectSearchResult>>
        {
            if id == "obj-entity" {
                Ok(self
                    .search_objects(
                        &crate::storage::ObjectSearchFilters {
                            object_type: Some(crate::storage::DerivedObjectType::Entity),
                            ..Default::default()
                        },
                        1,
                    )?
                    .into_iter()
                    .next())
            } else {
                Ok(None)
            }
        }

        fn load_supporting_artifacts(
            &self,
            _ids: &[String],
            _limit: usize,
        ) -> crate::error::StorageResult<Vec<crate::storage::SupportingArtifactSummary>> {
            Ok(vec![crate::storage::SupportingArtifactSummary {
                artifact_id: "art-1".to_string(),
                title: Some("Rust Notes".to_string()),
                source_type: crate::storage::SourceType::MarkdownFile,
                note_path: Some("rust.md".to_string()),
                started_at: None,
                ended_at: None,
                captured_at: Some("2026-01-01T00:00:00Z".to_string()),
                supporting_object_ids: vec!["obj-entity".to_string()],
            }])
        }
    }

    let app = test_app_with_object_search(Arc::new(SubjectContextMockStore));

    let assert_excerpts = |response: &Value, summary: &str, paths: &[&str]| {
        let text = response["content"][0]["text"].as_str().unwrap();
        let (_, payload) = text.split_once(summary).unwrap();
        let (_, payload) = payload.split_once('\n').unwrap();
        let payload: Value = serde_json::from_str(payload).unwrap();
        for path in paths {
            let body = response["structuredContent"].pointer(path).unwrap();
            assert_eq!(payload.pointer(path), Some(body));
            let excerpt = body.as_str().unwrap();
            assert_eq!(excerpt.chars().count(), 513);
            assert!(excerpt.ends_with('…'));
        }
    };

    let entity_resp = call_tool(
        &app,
        json!({
            "name": "get_entity_context",
            "arguments": { "derived_object_id": "obj-entity", "limit": 10 }
        }),
    );
    assert_eq!(entity_resp["isError"], Value::Bool(false));
    assert_eq!(entity_resp["structuredContent"]["found"], Value::Bool(true));
    assert_eq!(
        entity_resp["structuredContent"]["entity"]["derived_object_id"],
        "obj-entity"
    );
    assert_eq!(
        entity_resp["structuredContent"]["supporting_artifacts"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_excerpts(
        &entity_resp,
        "Entity context for Rust",
        &["/entity/body_text", "/memories/0/body_text"],
    );

    let entity_query = call_tool(
        &app,
        json!({
            "name": "get_entity_context", "arguments": {"query": "Rust entities"}
        }),
    );
    assert_excerpts(
        &entity_query,
        "Entity context for Rust",
        &["/entity/body_text", "/alternate_entities/0/body_text"],
    );

    let topic_resp = call_tool(
        &app,
        json!({
            "name": "get_topic_context",
            "arguments": { "topic": "Rust", "limit": 10 }
        }),
    );
    assert_eq!(topic_resp["isError"], Value::Bool(false));
    assert_eq!(topic_resp["structuredContent"]["topic"], "Rust");
    assert_eq!(
        topic_resp["structuredContent"]["entities"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        topic_resp["structuredContent"]["memories"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        topic_resp["structuredContent"]["links"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_excerpts(
        &topic_resp,
        "Topic context for Rust",
        &[
            "/entities/0/body_text",
            "/memories/0/body_text",
            "/links/0/body_text",
        ],
    );

    for (response, path, prefix) in [
        (
            &entity_resp,
            "/living_dossier/body_text",
            "Living dossier — Current Rust\n",
        ),
        (
            &topic_resp,
            "/living_dossiers/0/body_text",
            "Living dossiers\n\nLiving dossier — Current Rust\n",
        ),
    ] {
        let body = response["structuredContent"]
            .pointer(path)
            .unwrap()
            .as_str()
            .unwrap();
        assert_eq!(body, format!("{}…", "🦀".repeat(4096)));
        assert!(response["content"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with(&format!("{prefix}{body}")));
    }
    assert_eq!(
        topic_resp["structuredContent"]["living_dossiers"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let secondary = topic_resp["structuredContent"]["living_dossiers"][1]["body_text"]
        .as_str()
        .unwrap();
    assert_eq!(secondary, format!("{}…", "🦀".repeat(1024)));
    assert!(topic_resp["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains(secondary));
    let summaries = topic_resp["structuredContent"]["summaries"]
        .as_array()
        .unwrap();
    assert_eq!(summaries.len(), 2);
    for summary in summaries {
        let expected = if summary["scope_type"] == "global" {
            1025
        } else {
            513
        };
        assert_eq!(
            summary["body_text"].as_str().unwrap().chars().count(),
            expected
        );
    }

    for (arguments, kind, subtype) in [
        (json!({"memory_type":"pref"}), "memory", "preference"),
        (
            json!({"entity_type":"tool", "scope_type":"global"}),
            "entity",
            "technology",
        ),
    ] {
        let result = call_tool(&app, json!({"name":"search_objects","arguments":arguments}));
        let first = &result["structuredContent"]["results"][0];
        assert_eq!(first["derived_object_type"], kind);
        assert_eq!(first["object_subtype"], subtype);
        assert_eq!(first["body_text"].as_str().unwrap().chars().count(), 2000);
    }
    let summaries = call_tool(
        &app,
        json!({"name":"search_objects","arguments":{"object_type":"summary"}}),
    );
    assert!(summaries["structuredContent"]["results"][0]
        .get("object_subtype")
        .is_none());
}

#[test]
fn search_objects_schema_and_validation_cover_structured_filters() {
    let defs = super::tools::tool_definitions();
    let search = defs
        .iter()
        .find(|def| def["name"] == "search_objects")
        .unwrap();
    let properties = &search["inputSchema"]["properties"];
    assert_eq!(
        properties["scope_type"]["enum"],
        json!(["artifact", "segment", "global"])
    );
    assert_eq!(
        properties["memory_type"]["enum"],
        json!(crate::storage::CANONICAL_MEMORY_TYPES)
    );
    assert_eq!(
        properties["entity_type"]["enum"],
        json!(crate::storage::CANONICAL_ENTITY_TYPES)
    );
    let app = test_app();
    for arguments in [
        json!({"scope_type":"unknown"}),
        json!({"scope_type":true}),
        json!({"memory_type":"decision", "object_type":false}),
        json!({"memory_type":"unknown"}),
        json!({"entity_type":"unknown"}),
        json!({"memory_type":"decision", "entity_type":"person"}),
        json!({"memory_type":"decision", "object_type":"summary"}),
        json!({"entity_type":"person", "object_type":"memory"}),
    ] {
        let result = call_tool(&app, json!({"name":"search_objects","arguments":arguments}));
        assert_eq!(
            result["structuredContent"]["code"], "invalid_params",
            "{arguments}"
        );
    }
}

#[test]
fn initialize_advertises_retrieval_and_writeback_guidance_on_supported_versions() {
    let app = test_app();
    for version in super::server::SUPPORTED_VERSIONS {
        let response = super::server::dispatch(&app, json!(1), "initialize", None, version);
        assert_eq!(response["result"]["protocolVersion"], *version);
        let instructions = response["result"]["instructions"].as_str().unwrap();
        for term in [
            "get_entity_context",
            "get_topic_context",
            "search_objects",
            "scope_type",
            "memory_type",
            "entity_type",
            "get_artifact",
            "include_segments",
            "search_archive",
            "store_memory",
            "store_entity",
            "link_objects",
            "update_object",
            "supersedes_object_id",
        ] {
            assert!(instructions.contains(term), "missing {term} for {version}");
        }
    }
}

#[test]
fn archive_status_exposes_sqlite_source_coverage_and_read_scope() {
    use crate::storage::{OperatorStore, SqliteOperatorStore};
    let path = std::env::temp_dir().join(format!(
        "oa-watermarks-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let config = crate::config::SqliteConfig {
        path: path.clone(),
        busy_timeout: std::time::Duration::from_secs(5),
    };
    crate::migrations::sqlite::migrate(&config).unwrap();
    let connection = rusqlite::Connection::open(&path).unwrap();
    let captured = "2026-12-01T12:00:00Z";
    for (id, source, start, end, created, capture) in [
        (
            "chat-old",
            "chatgpt_export",
            Some("2026-11-01T10:00:00Z"),
            Some("2026-11-02T10:00:00Z"),
            Some("2026-10-01T10:00:00Z"),
            captured,
        ),
        (
            "chat-new",
            "chatgpt_export",
            Some("2026-11-23T10:00:00Z"),
            Some("2026-11-24T10:00:00Z"),
            None,
            "2026-11-30T12:00:00Z",
        ),
        ("live", "mcp_live", None, None, None, captured),
        (
            "created",
            "text_file",
            None,
            None,
            Some("2026-10-02T10:00:00Z"),
            captured,
        ),
        (
            "end-only",
            "claude_export",
            None,
            Some("2026-10-03T10:00:00Z"),
            None,
            captured,
        ),
        (
            "start-only",
            "gemini_takeout",
            Some("2026-10-04T10:00:00Z"),
            None,
            None,
            captured,
        ),
    ] {
        connection.execute(
            "INSERT INTO oa_artifact (artifact_id, artifact_class, source_type, artifact_status,
             enrichment_status, source_conversation_hash, content_hash_version, content_facets_json,
             normalization_version, started_at, ended_at, created_at_source, captured_at)
             VALUES (?1, 'conversation', ?2, 'captured', 'pending', ?1, 'v1', '{}', 'v1', ?3, ?4, ?5, ?6)",
            rusqlite::params![id, source, start, end, created, capture],
        ).unwrap();
    }
    let store = Arc::new(SqliteOperatorStore::new(config));
    let snapshot = store.load_archive_status().unwrap();
    assert_eq!(snapshot.artifact_count, 6);
    let expected = [
        (
            "chatgpt_export",
            2,
            "2026-11-01T10:00:00Z",
            "2026-11-24T10:00:00Z",
        ),
        (
            "claude_export",
            1,
            "2026-10-03T10:00:00Z",
            "2026-10-03T10:00:00Z",
        ),
        (
            "gemini_takeout",
            1,
            "2026-10-04T10:00:00Z",
            "2026-10-04T10:00:00Z",
        ),
        ("mcp_live", 1, captured, captured),
        (
            "text_file",
            1,
            "2026-10-02T10:00:00Z",
            "2026-10-02T10:00:00Z",
        ),
    ];
    for (source, count, earliest, latest) in expected {
        let row = snapshot
            .artifacts_by_source
            .iter()
            .find(|row| row.source_type.as_str() == source)
            .unwrap();
        assert_eq!(row.count, count);
        assert_eq!(row.earliest_at.as_deref(), Some(earliest));
        assert_eq!(row.latest_at.as_deref(), Some(latest));
        assert_eq!(row.latest_captured_at.as_deref(), Some(captured));
    }
    let mut app = test_app();
    app.operator_store = Some(store);
    let listed = super::server::dispatch(&app, json!(1), "tools/list", None, "2025-11-25");
    let definition = listed["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "get_archive_status")
        .unwrap();
    assert_eq!(
        definition["inputSchema"],
        json!({"type":"object","properties":{},"additionalProperties":false})
    );
    assert_eq!(super::server::tool_scope(Some(definition)), "mcp:read");
    let response = super::server::dispatch(
        &app,
        json!(2),
        "tools/call",
        Some(json!({"name":"get_archive_status","arguments":{}})),
        "2025-11-25",
    );
    assert_eq!(response["result"]["isError"], false);
    let payload = &response["result"]["structuredContent"];
    assert!(response["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("2026-11-24T10:00:00Z"));
    assert_eq!(payload["artifact_count"], 6);
    for (source, count, earliest, latest) in expected {
        let row = payload["sources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["source_type"] == source)
            .unwrap();
        assert_eq!(
            row,
            &json!({"source_type":source,"count":count,"earliest_at":earliest,"latest_at":latest,"latest_captured_at":captured})
        );
    }
    assert_eq!(
        payload["artifacts_by_enrichment_status"],
        json!([{"enrichment_status":"pending","count":6}])
    );
    assert_eq!(payload["jobs_by_status"], json!([]));
    drop(connection);
    drop(app);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn archive_status_reports_unavailable_operator_store() {
    let result = call_tool(
        &test_app(),
        json!({"name":"get_archive_status","arguments":{}}),
    );
    assert_eq!(result["isError"], true);
}

#[test]
fn archive_status_serializes_optional_watermarks_and_job_status() {
    use crate::storage::{
        ArchiveStatusSnapshot, ArtifactSourceCount, EnrichmentJobCount, JobStatus, SourceType,
    };
    let snapshot = ArchiveStatusSnapshot {
        artifact_count: 1,
        artifacts_by_source: vec![ArtifactSourceCount {
            source_type: SourceType::ChatGptExport,
            count: 1,
            earliest_at: None,
            latest_at: None,
            latest_captured_at: None,
        }],
        artifacts_by_enrichment_status: vec![],
        jobs_by_status: vec![EnrichmentJobCount {
            job_status: JobStatus::Retryable,
            count: 3,
        }],
    };
    let value = serde_json::to_value(snapshot).unwrap();
    assert_eq!(
        value["artifacts_by_source"],
        json!([{"source_type":"chatgpt_export","count":1}])
    );
    assert_eq!(
        value["jobs_by_status"],
        json!([{"job_status":"retryable","count":3}])
    );
}
