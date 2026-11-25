use serde_json::{json, Value};

use crate::app::ArchiveApplication;
use crate::domain::SourceTimestamp;
use crate::error::OpenArchiveError;
use crate::storage::writeback_store::{
    NewAgentEntity, NewAgentMemory, NewArchiveLink, UpdateObjectStatus,
};
use crate::storage::{ArchiveLinkType, ObjectStatus};

use super::super::parse::new_id;
use super::super::result::{tool_error, tool_storage_error, tool_success};

fn parse_optional_timestamp(
    arguments: &Value,
    field: &str,
) -> std::result::Result<Option<SourceTimestamp>, Value> {
    match arguments.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                SourceTimestamp::parse_rfc3339(trimmed)
                    .map(Some)
                    .map_err(|_| {
                        tool_error(
                            "invalid_params",
                            &format!("invalid RFC3339 timestamp for {field}: {raw}"),
                        )
                    })
            }
        }
        Some(_) => Err(tool_error(
            "invalid_params",
            &format!("{field} must be an ISO 8601 / RFC3339 string"),
        )),
    }
}

fn map_writeback_error(err: OpenArchiveError) -> Value {
    match err {
        OpenArchiveError::Invariant(message) => tool_error("invalid_params", &message),
        OpenArchiveError::Storage(storage_err) => match storage_err.as_ref() {
            crate::error::StorageError::InvalidDerivationWrite { detail } => {
                tool_error("invalid_params", detail)
            }
            _ => tool_error("internal_error", &storage_err.to_string()),
        },
        other => tool_error("internal_error", &other.to_string()),
    }
}

pub(in crate::mcp::tools) fn handle_store_memory(
    app: &ArchiveApplication,
    arguments: &Value,
) -> Value {
    let service = match app.require_writeback() {
        Ok(s) => s,
        Err(err) => return tool_storage_error(&err),
    };
    let title = match arguments.get("title").and_then(Value::as_str) {
        Some(v) => v,
        None => return tool_error("invalid_params", "store_memory requires title"),
    };
    let body_text = match arguments.get("body_text").and_then(Value::as_str) {
        Some(v) => v,
        None => return tool_error("invalid_params", "store_memory requires body_text"),
    };
    let memory_type = match arguments.get("memory_type").and_then(Value::as_str) {
        Some(v) => v,
        None => return tool_error("invalid_params", "store_memory requires memory_type"),
    };
    let artifact_id = arguments
        .get("artifact_id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let session_key = arguments
        .get("session_key")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let candidate_key = arguments
        .get("candidate_key")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let supersedes_object_id = arguments
        .get("supersedes_object_id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let valid_from = match parse_optional_timestamp(arguments, "valid_from") {
        Ok(v) => v,
        Err(err) => return err,
    };
    let valid_to = match parse_optional_timestamp(arguments, "valid_to") {
        Ok(v) => v,
        Err(err) => return err,
    };
    let contributed_by = arguments
        .get("contributed_by")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);

    let derived_object_id = new_id("dobj");
    let memory = NewAgentMemory {
        derived_object_id,
        artifact_id,
        session_key,
        title: title.to_string(),
        body_text: body_text.to_string(),
        memory_type: memory_type.to_string(),
        candidate_key,
        supersedes_object_id,
        contributed_by,
        valid_from,
        valid_to,
    };
    match service.store_memory(memory) {
        Ok(res) => tool_success(json!({
            "stored": true,
            "action": res.action,
            "derived_object_id": res.derived_object_id,
            "artifact_id": res.artifact_id,
            "queued_embed_job_id": res.queued_embed_job_id,
            "queued_reconcile_job_id": res.queued_reconcile_job_id,
        })),
        Err(err) => map_writeback_error(err),
    }
}

pub(in crate::mcp::tools) fn handle_link_objects(
    app: &ArchiveApplication,
    arguments: &Value,
) -> Value {
    let service = match app.require_writeback() {
        Ok(s) => s,
        Err(err) => return tool_storage_error(&err),
    };
    let source_object_id = match arguments.get("source_object_id").and_then(Value::as_str) {
        Some(v) => v,
        None => return tool_error("invalid_params", "link_objects requires source_object_id"),
    };
    let target_object_id = match arguments.get("target_object_id").and_then(Value::as_str) {
        Some(v) => v,
        None => return tool_error("invalid_params", "link_objects requires target_object_id"),
    };
    let link_type = match arguments.get("link_type").and_then(Value::as_str) {
        Some(v) => match ArchiveLinkType::parse(v) {
            Some(parsed) => parsed,
            None => return tool_error("invalid_params", &format!("invalid link_type: {v}")),
        },
        None => return tool_error("invalid_params", "link_objects requires link_type"),
    };
    if source_object_id == target_object_id {
        return tool_error(
            "invalid_params",
            "link_objects: source and target must be different objects",
        );
    }
    let predicate = arguments
        .get("predicate")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let rationale = arguments
        .get("rationale")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let valid_from = match parse_optional_timestamp(arguments, "valid_from") {
        Ok(v) => v,
        Err(err) => return err,
    };
    let valid_to = match parse_optional_timestamp(arguments, "valid_to") {
        Ok(v) => v,
        Err(err) => return err,
    };
    let contributed_by = arguments
        .get("contributed_by")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let archive_link_id = new_id("alink");
    let link = NewArchiveLink {
        archive_link_id,
        source_object_id: source_object_id.to_string(),
        target_object_id: target_object_id.to_string(),
        link_type,
        predicate,
        confidence_score: arguments.get("confidence_score").and_then(Value::as_f64),
        rationale,
        contributed_by,
        valid_from,
        valid_to,
    };
    match service.store_link(link) {
        Ok(id) => tool_success(json!({ "linked": true, "archive_link_id": id })),
        Err(err) => map_writeback_error(err),
    }
}

pub(in crate::mcp::tools) fn handle_update_object(
    app: &ArchiveApplication,
    arguments: &Value,
) -> Value {
    let service = match app.require_writeback() {
        Ok(s) => s,
        Err(err) => return tool_storage_error(&err),
    };
    let derived_object_id = match arguments.get("derived_object_id").and_then(Value::as_str) {
        Some(v) => v.to_string(),
        None => return tool_error("invalid_params", "update_object requires derived_object_id"),
    };
    let new_status = match arguments.get("new_status").and_then(Value::as_str) {
        Some(v) => match ObjectStatus::parse(v) {
            Some(s) => s,
            None => return tool_error("invalid_params", &format!("invalid new_status: {v}")),
        },
        None => return tool_error("invalid_params", "update_object requires new_status"),
    };
    let replacement_object_id = arguments
        .get("replacement_object_id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let contributed_by = arguments
        .get("contributed_by")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let update = UpdateObjectStatus {
        derived_object_id,
        new_status,
        replacement_object_id,
        contributed_by,
    };
    match service.update_object_status(update) {
        Ok(()) => tool_success(json!({ "updated": true })),
        Err(err) => map_writeback_error(err),
    }
}

pub(in crate::mcp::tools) fn handle_store_entity(
    app: &ArchiveApplication,
    arguments: &Value,
) -> Value {
    let service = match app.require_writeback() {
        Ok(s) => s,
        Err(err) => return tool_storage_error(&err),
    };
    let title = match arguments.get("title").and_then(Value::as_str) {
        Some(v) => v,
        None => return tool_error("invalid_params", "store_entity requires title"),
    };
    let body_text = match arguments.get("body_text").and_then(Value::as_str) {
        Some(v) => v,
        None => return tool_error("invalid_params", "store_entity requires body_text"),
    };
    let entity_type = match arguments.get("entity_type").and_then(Value::as_str) {
        Some(v) => v,
        None => return tool_error("invalid_params", "store_entity requires entity_type"),
    };
    let artifact_id = arguments
        .get("artifact_id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let candidate_key = arguments
        .get("candidate_key")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let contributed_by = arguments
        .get("contributed_by")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let derived_object_id = new_id("dobj");
    let entity = NewAgentEntity {
        derived_object_id,
        artifact_id,
        title: title.to_string(),
        body_text: body_text.to_string(),
        entity_type: entity_type.to_string(),
        candidate_key,
        contributed_by,
    };
    match service.store_entity(entity) {
        Ok(res) => tool_success(json!({
            "stored": true,
            "action": res.action,
            "derived_object_id": res.derived_object_id,
            "artifact_id": res.artifact_id,
            "queued_embed_job_id": res.queued_embed_job_id,
            "queued_reconcile_job_id": res.queued_reconcile_job_id,
        })),
        Err(err) => map_writeback_error(err),
    }
}
