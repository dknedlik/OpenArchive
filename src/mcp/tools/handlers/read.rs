use serde_json::{json, Value};

use crate::app::subject_context::{EntityContextRequest, TopicContextRequest};
use crate::app::{artifact_detail, context_pack, search, ArchiveApplication};
use crate::storage::types::{ArtifactListFilters, TimelineFilters};
use crate::storage::{
    normalize_entity_type, normalize_memory_type, DerivedObjectType, EnrichmentStatus,
    GraphRelatedEntry, ObjectSearchFilters, ScopeType, SearchFilters, SourceType,
};

use super::super::parse::parse_optional_enum;
use super::super::result::{tool_error, tool_storage_error, tool_success};
use super::super::SEARCH_LIMIT_CAP;

pub(in crate::mcp::tools) fn handle_search_archive(
    app: &ArchiveApplication,
    arguments: &Value,
) -> Value {
    let service = match app.require_search() {
        Ok(s) => s,
        Err(err) => return tool_storage_error(&err),
    };
    let query = match arguments.get("query").and_then(Value::as_str) {
        Some(q) => q,
        None => return tool_error("invalid_params", "search_archive requires a string query"),
    };
    let limit = arguments
        .get("limit")
        .and_then(Value::as_u64)
        .map(|value| value as usize)
        .unwrap_or(10)
        .clamp(1, SEARCH_LIMIT_CAP);
    let object_type = match parse_optional_enum(arguments, "object_type", DerivedObjectType::parse)
    {
        Ok(v) => v,
        Err(e) => return e,
    };
    let source_type = match parse_optional_enum(arguments, "source_type", SourceType::parse) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let tag = arguments
        .get("tag")
        .and_then(Value::as_str)
        .map(|value| value.to_lowercase());
    let alias = arguments
        .get("alias")
        .and_then(Value::as_str)
        .map(|value| value.to_lowercase());
    let path_prefix = arguments
        .get("path_prefix")
        .and_then(Value::as_str)
        .map(|value| value.to_lowercase());
    match service.search(search::ArchiveSearchRequest {
        query_text: query.to_string(),
        limit,
        filters: SearchFilters {
            object_type,
            source_type,
            tag,
            alias,
            path_prefix,
        },
    }) {
        Ok(response) => {
            tool_success(serde_json::to_value(response).expect("search response serializable"))
        }
        Err(err) => tool_error("internal_error", &err.to_string()),
    }
}

pub(in crate::mcp::tools) fn handle_get_entity_context(
    app: &ArchiveApplication,
    args: &Value,
) -> Value {
    let id = args
        .get("derived_object_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let key = args
        .get("entity_key")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let query = args.get("query").and_then(Value::as_str).map(str::to_owned);
    if ![id.as_deref(), key.as_deref(), query.as_deref()]
        .iter()
        .any(|v| v.is_some_and(|s| !s.trim().is_empty()))
    {
        return tool_error(
            "invalid_params",
            "get_entity_context requires derived_object_id, entity_key, or query",
        );
    }
    let service = match app.require_subject_context() {
        Ok(s) => s,
        Err(e) => return tool_storage_error(&e),
    };
    let request = EntityContextRequest {
        derived_object_id: id,
        entity_key: key,
        query,
        include_history: args
            .get("include_history")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        limit: args
            .get("limit")
            .and_then(Value::as_u64)
            .map(|v| v as usize)
            .unwrap_or(20)
            .clamp(1, 50),
    };
    match service.get_entity_context(request) {
        Ok(mut response) => {
            for body in response
                .entity
                .iter_mut()
                .chain(&mut response.alternate_entities)
                .filter_map(|entity| entity.body_text.as_mut())
            {
                truncate_body_excerpt(body, MAX_RELATED_BODY_EXCERPT_CHARS);
            }
            for e in response
                .memories
                .iter_mut()
                .chain(&mut response.summaries)
                .chain(&mut response.related_entities)
            {
                if let Some(body) = e.body_text.as_mut() {
                    truncate_body_excerpt(body, MAX_RELATED_BODY_EXCERPT_CHARS)
                }
            }
            let heading = response.living_dossier.as_mut().map(render_living_dossier);
            let mut result =
                tool_success(serde_json::to_value(response).expect("entity context serializable"));
            if let (Some(heading), Some(text)) = (heading, result["content"][0]["text"].as_str()) {
                result["content"][0]["text"] = format!("{heading}\n\n{text}").into();
            }
            result
        }
        Err(e) => tool_error("internal_error", &e.to_string()),
    }
}
pub(in crate::mcp::tools) fn handle_get_topic_context(
    app: &ArchiveApplication,
    args: &Value,
) -> Value {
    let topic = match args.get("topic").and_then(Value::as_str) {
        Some(t) if !t.trim().is_empty() => t.to_string(),
        _ => {
            return tool_error(
                "invalid_params",
                "get_topic_context requires a non-blank topic",
            )
        }
    };
    let service = match app.require_subject_context() {
        Ok(s) => s,
        Err(e) => return tool_storage_error(&e),
    };
    let request = TopicContextRequest {
        topic,
        limit: args
            .get("limit")
            .and_then(Value::as_u64)
            .map(|v| v as usize)
            .unwrap_or(20)
            .clamp(1, 50),
    };
    match service.get_topic_context(request) {
        Ok(mut response) => {
            for body in response
                .entities
                .iter_mut()
                .chain(&mut response.memories)
                .filter_map(|object| object.body_text.as_mut())
                .chain(
                    response
                        .links
                        .iter_mut()
                        .filter_map(|link| link.body_text.as_mut()),
                )
            {
                truncate_body_excerpt(body, MAX_RELATED_BODY_EXCERPT_CHARS);
            }
            for summary in &mut response.summaries {
                if let Some(body) = &mut summary.body_text {
                    let max_chars = match summary.scope_type {
                        ScopeType::Global => MAX_SECONDARY_LIVING_DOSSIER_CHARS,
                        _ => MAX_RELATED_BODY_EXCERPT_CHARS,
                    };
                    truncate_body_excerpt(body, max_chars);
                }
            }
            let dossiers = response
                .living_dossiers
                .iter_mut()
                .enumerate()
                .map(|(index, dossier)| {
                    if index > 0 {
                        if let Some(body) = &mut dossier.body_text {
                            truncate_body_excerpt(body, MAX_SECONDARY_LIVING_DOSSIER_CHARS);
                        }
                    }
                    render_living_dossier(dossier)
                })
                .collect::<Vec<_>>();
            let mut result =
                tool_success(serde_json::to_value(response).expect("topic context serializable"));
            if !dossiers.is_empty() {
                if let Some(text) = result["content"][0]["text"].as_str() {
                    result["content"][0]["text"] =
                        format!("Living dossiers\n\n{}\n\n{text}", dossiers.join("\n\n")).into();
                }
            }
            result
        }
        Err(e) => tool_error("internal_error", &e.to_string()),
    }
}

pub(in crate::mcp::tools) fn handle_get_artifact(
    app: &ArchiveApplication,
    arguments: &Value,
) -> Value {
    let service = match app.require_artifact_detail() {
        Ok(s) => s,
        Err(err) => return tool_storage_error(&err),
    };
    let artifact_id = match arguments.get("artifact_id").and_then(Value::as_str) {
        Some(id) => id,
        None => return tool_error("invalid_params", "get_artifact requires artifact_id"),
    };
    let include_segments = arguments
        .get("include_segments")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let segment_offset = arguments
        .get("segment_offset")
        .and_then(Value::as_u64)
        .map(|v| v as usize)
        .unwrap_or(0);
    let segment_limit = arguments
        .get("segment_limit")
        .and_then(Value::as_u64)
        .map(|v| v as usize)
        .unwrap_or(artifact_detail::DEFAULT_SEGMENT_LIMIT)
        .clamp(1, artifact_detail::DEFAULT_SEGMENT_LIMIT);
    match service.get(artifact_detail::ArtifactDetailRequest {
        artifact_id: artifact_id.to_string(),
        include_segments,
        segment_offset,
        segment_limit,
    }) {
        Ok(Some(response)) => {
            let mut payload = json!({ "found": true, "artifact": response });
            if !include_segments {
                if let Some(artifact) = payload.get_mut("artifact").and_then(Value::as_object_mut) {
                    artifact.remove("segments");
                    artifact.remove("segment_offset");
                    artifact.remove("segment_limit");
                    artifact.remove("returned_segment_count");
                }
            }
            tool_success(payload)
        }
        Ok(None) => tool_success(json!({ "found": false })),
        Err(err) => tool_error("internal_error", &err.to_string()),
    }
}

pub(in crate::mcp::tools) fn handle_get_context_pack(
    app: &ArchiveApplication,
    arguments: &Value,
) -> Value {
    let service = match app.require_context_pack() {
        Ok(s) => s,
        Err(err) => return tool_storage_error(&err),
    };
    let artifact_id = match arguments.get("artifact_id").and_then(Value::as_str) {
        Some(id) => id,
        None => return tool_error("invalid_params", "get_context_pack requires artifact_id"),
    };
    match service.assemble(context_pack::ContextPackRequest {
        artifact_id: artifact_id.to_string(),
    }) {
        Ok(Some(response)) => tool_success(json!({ "found": true, "context_pack": response })),
        Ok(None) => tool_success(json!({ "found": false })),
        Err(err) => tool_error("internal_error", &err.to_string()),
    }
}

pub(in crate::mcp::tools) fn handle_get_note_metadata(
    app: &ArchiveApplication,
    arguments: &Value,
) -> Value {
    let service = match app.require_artifact_detail() {
        Ok(s) => s,
        Err(err) => return tool_storage_error(&err),
    };
    let artifact_id = match arguments.get("artifact_id").and_then(Value::as_str) {
        Some(id) => id,
        None => return tool_error("invalid_params", "get_note_metadata requires artifact_id"),
    };
    match service.get(artifact_detail::ArtifactDetailRequest {
        artifact_id: artifact_id.to_string(),
        include_segments: false,
        segment_offset: 0,
        segment_limit: artifact_detail::DEFAULT_SEGMENT_LIMIT,
    }) {
        Ok(Some(response)) => tool_success(json!({
            "found": true,
            "note": {
                "artifact_id": response.artifact_id,
                "title": response.title,
                "source_type": response.source_type,
                "enrichment_status": response.enrichment_status,
                "note_path": response.note_path,
                "imported_note_metadata": response.imported_note_metadata,
                "inbound_note_links": response.inbound_note_links,
                "artifact_links": response.artifact_links
            }
        })),
        Ok(None) => tool_success(json!({ "found": false })),
        Err(err) => tool_error("internal_error", &err.to_string()),
    }
}

pub(in crate::mcp::tools) fn handle_search_objects(
    app: &ArchiveApplication,
    arguments: &Value,
) -> Value {
    let query = arguments
        .get("query")
        .and_then(Value::as_str)
        .map(|s| s.to_string());
    for field in ["object_type", "scope_type", "memory_type", "entity_type"] {
        if arguments.get(field).is_some_and(|value| !value.is_string()) {
            return tool_error("invalid_params", &format!("{field} must be a string"));
        }
    }
    let object_type = match parse_optional_enum(arguments, "object_type", DerivedObjectType::parse)
    {
        Ok(v) => v,
        Err(e) => return e,
    };
    let scope_type = match parse_optional_enum(arguments, "scope_type", ScopeType::parse) {
        Ok(value) => value,
        Err(error) => return error,
    };
    let memory_type = match parse_optional_enum(arguments, "memory_type", normalize_memory_type) {
        Ok(value) => value.map(str::to_owned),
        Err(error) => return error,
    };
    let entity_type = match parse_optional_enum(arguments, "entity_type", normalize_entity_type) {
        Ok(value) => value.map(str::to_owned),
        Err(error) => return error,
    };
    let subtype_object_type = match (&memory_type, &entity_type) {
        (Some(_), Some(_)) => {
            return tool_error(
                "invalid_params",
                "memory_type and entity_type are mutually exclusive",
            );
        }
        (Some(_), None) => Some(DerivedObjectType::Memory),
        (None, Some(_)) => Some(DerivedObjectType::Entity),
        (None, None) => None,
    };
    if let (Some(explicit), Some(required)) = (object_type, subtype_object_type) {
        if explicit != required {
            return tool_error(
                "invalid_params",
                &format!(
                    "{}_type requires object_type to be {}",
                    required.as_str(),
                    required.as_str()
                ),
            );
        }
    }
    let service = match app.require_object_search() {
        Ok(s) => s,
        Err(err) => return tool_storage_error(&err),
    };
    let candidate_key = arguments
        .get("candidate_key")
        .and_then(Value::as_str)
        .map(|s| s.to_string());
    let artifact_id = arguments
        .get("artifact_id")
        .and_then(Value::as_str)
        .map(|s| s.to_string());
    let limit = arguments
        .get("limit")
        .and_then(Value::as_u64)
        .map(|v| v as usize)
        .unwrap_or(20)
        .clamp(1, SEARCH_LIMIT_CAP);
    let filters = ObjectSearchFilters {
        query,
        object_type: object_type.or(subtype_object_type),
        candidate_key,
        artifact_id,
        scope_type,
        memory_type,
        entity_type,
    };
    match service.search(filters, limit) {
        Ok(results) => {
            let results_json: Vec<Value> = results
                .into_iter()
                .map(|r| {
                    let mut result = json!({
                        "derived_object_id": r.derived_object_id,
                        "artifact_id": r.artifact_id,
                        "derived_object_type": r.derived_object_type.as_str(),
                        "origin_kind": r.origin_kind.as_str(),
                        "scope_type": r.scope_type.as_str(),
                        "title": r.title,
                        "body_text": r.body_text,
                        "candidate_key": r.candidate_key,
                        "confidence_score": r.confidence_score,
                        "created_at": r.created_at,
                        "valid_from": r.valid_from,
                        "valid_to": r.valid_to,
                        "source_timestamp": r.source_timestamp,
                        "support_count": r.support_count,
                        "score": r.score,
                        "similarity_score": r.similarity_score,
                    });
                    if let Some(subtype) = r.object_subtype {
                        result["object_subtype"] = subtype.into();
                    }
                    result
                })
                .collect();
            tool_success(json!({ "results": results_json }))
        }
        Err(err) => tool_error("internal_error", &err.to_string()),
    }
}

pub(in crate::mcp::tools) fn handle_list_artifacts(
    app: &ArchiveApplication,
    arguments: &Value,
) -> Value {
    let source_type = match parse_optional_enum(arguments, "source_type", SourceType::parse) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let enrichment_status =
        match parse_optional_enum(arguments, "enrichment_status", EnrichmentStatus::parse) {
            Ok(v) => v,
            Err(e) => return e,
        };
    let captured_after = arguments
        .get("captured_after")
        .and_then(Value::as_str)
        .map(|s| s.to_string());
    let captured_before = arguments
        .get("captured_before")
        .and_then(Value::as_str)
        .map(|s| s.to_string());
    let limit = arguments
        .get("limit")
        .and_then(Value::as_u64)
        .map(|v| v as usize)
        .unwrap_or(20);
    let offset = arguments
        .get("offset")
        .and_then(Value::as_u64)
        .map(|v| v as usize)
        .unwrap_or(0);
    let filters = ArtifactListFilters {
        source_type,
        enrichment_status,
        tag: arguments
            .get("tag")
            .and_then(Value::as_str)
            .map(|value| value.to_lowercase()),
        alias: arguments
            .get("alias")
            .and_then(Value::as_str)
            .map(|value| value.to_lowercase()),
        path_prefix: arguments
            .get("path_prefix")
            .and_then(Value::as_str)
            .map(|value| value.to_lowercase()),
        captured_after,
        captured_before,
    };
    match app
        .artifacts
        .list_artifacts_filtered(&filters, limit, offset)
    {
        Ok(artifacts) => {
            let artifacts_json =
                serde_json::to_value(&artifacts).expect("artifact list serializable");
            tool_success(json!({ "artifacts": artifacts_json }))
        }
        Err(err) => tool_storage_error(&err),
    }
}

pub(in crate::mcp::tools) fn handle_get_related(
    app: &ArchiveApplication,
    arguments: &Value,
) -> Value {
    let service = match app.require_object_search() {
        Ok(s) => s,
        Err(err) => return tool_storage_error(&err),
    };
    let derived_object_id = match arguments.get("derived_object_id").and_then(Value::as_str) {
        Some(v) => v,
        None => return tool_error("invalid_params", "get_related requires derived_object_id"),
    };
    let include_inactive = arguments
        .get("include_inactive")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let limit = arguments
        .get("limit")
        .and_then(Value::as_u64)
        .map(|v| v as usize)
        .unwrap_or(20);
    match service.get_related(derived_object_id, include_inactive, limit) {
        Ok(mut entries) => {
            // `get_related` is a graph-traversal preview, not a full content
            // fetch. Embedding the entire `body_text` for every neighbour (as
            // SQLite happily returns) blows up the JSON-RPC response — 20
            // neighbours of 50 KB each becomes a ~1 MB single-line frame
            // before `tool_success` even doubles it. Truncate to a short
            // excerpt; callers that need the full body can issue a follow-up
            // `get_artifact` for the owning artifact.
            for entry in &mut entries {
                if let Some(body) = entry.body_text.as_mut() {
                    truncate_body_excerpt(body, MAX_RELATED_BODY_EXCERPT_CHARS);
                }
            }
            let entries_json =
                serde_json::to_value(&entries).expect("related entries serializable");
            tool_success(json!({ "related": entries_json }))
        }
        Err(err) => tool_error("internal_error", &err.to_string()),
    }
}

/// Maximum number of characters of `body_text` we return per `get_related`
/// neighbour. Long enough to be useful as a snippet, short enough that 50
/// neighbours stay well under the inline-payload cap in `tool_success`.
const MAX_RELATED_BODY_EXCERPT_CHARS: usize = 512;
const MAX_LIVING_DOSSIER_CHARS: usize = 4096;
const MAX_SECONDARY_LIVING_DOSSIER_CHARS: usize = 1024;

fn render_living_dossier(dossier: &mut GraphRelatedEntry) -> String {
    if let Some(body) = &mut dossier.body_text {
        truncate_body_excerpt(body, MAX_LIVING_DOSSIER_CHARS);
    }
    let title = dossier.title.as_deref().unwrap_or("Current summary");
    let body = dossier.body_text.as_deref().unwrap_or_default();
    format!("Living dossier — {title}\n{body}")
}

fn truncate_body_excerpt(body: &mut String, max_chars: usize) {
    // Operate on character boundaries to stay UTF-8-safe.
    if body.chars().count() <= max_chars {
        return;
    }
    let cutoff = body
        .char_indices()
        .nth(max_chars)
        .map(|(idx, _)| idx)
        .unwrap_or_else(|| body.len());
    body.truncate(cutoff);
    body.push('…');
}

pub(in crate::mcp::tools) fn handle_get_timeline(
    app: &ArchiveApplication,
    arguments: &Value,
) -> Value {
    let source_type = match parse_optional_enum(arguments, "source_type", SourceType::parse) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let keyword = arguments
        .get("keyword")
        .and_then(Value::as_str)
        .map(|s| s.to_string());
    let limit = arguments
        .get("limit")
        .and_then(Value::as_u64)
        .map(|v| v as usize)
        .unwrap_or(20);
    let offset = arguments
        .get("offset")
        .and_then(Value::as_u64)
        .map(|v| v as usize)
        .unwrap_or(0);
    let filters = TimelineFilters {
        keyword,
        source_type,
        tag: arguments
            .get("tag")
            .and_then(Value::as_str)
            .map(|value| value.to_lowercase()),
        path_prefix: arguments
            .get("path_prefix")
            .and_then(Value::as_str)
            .map(|value| value.to_lowercase()),
    };
    match app.artifacts.get_timeline(&filters, limit, offset) {
        Ok(entries) => {
            let entries_json = serde_json::to_value(&entries).expect("timeline serializable");
            tool_success(json!({ "entries": entries_json }))
        }
        Err(err) => tool_storage_error(&err),
    }
}

pub(in crate::mcp::tools) fn handle_get_archive_status(app: &ArchiveApplication) -> Value {
    let store = match app.require_operator_store() {
        Ok(store) => store,
        Err(err) => return tool_storage_error(&err),
    };
    match store.load_archive_status() {
        Ok(snapshot) => tool_success(json!({
            "artifact_count": snapshot.artifact_count,
            "sources": snapshot.artifacts_by_source,
            "artifacts_by_enrichment_status": snapshot.artifacts_by_enrichment_status,
            "jobs_by_status": snapshot.jobs_by_status,
        })),
        Err(err) => tool_storage_error(&err),
    }
}
