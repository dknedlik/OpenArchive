use std::io::{self, Write};
use std::sync::Arc;

use log::{error, info, warn};
use serde_json::{json, Value};

use crate::app::ArchiveApplication;

use super::protocol::{
    jsonrpc_error, jsonrpc_result, read_jsonrpc_message, write_jsonrpc_message, JsonRpcRequest,
};
use super::tools::{call_tool, tool_definitions};

const MCP_PROTOCOL_VERSION: &str = "2025-11-25";
pub(crate) const SUPPORTED_VERSIONS: &[&str] = &[MCP_PROTOCOL_VERSION, "2025-06-18", "2025-03-26"];

pub fn run_stdio_server(app: Arc<ArchiveApplication>) -> io::Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = io::BufReader::new(stdin.lock());
    let mut writer = io::BufWriter::new(stdout.lock());

    info!("[open-archive-mcp] stdio loop started");

    loop {
        let request = match read_jsonrpc_message(&mut reader) {
            Ok(Some(request)) => request,
            Ok(None) => {
                info!("[open-archive-mcp] stdin closed");
                break;
            }
            Err(err) => {
                error!("[open-archive-mcp] failed to read request: {err}");
                return Err(err);
            }
        };

        info!(
            "[open-archive-mcp] received method={} id={}",
            request.method,
            request
                .id
                .as_ref()
                .map(Value::to_string)
                .unwrap_or_else(|| "null".to_string())
        );

        if let Some(response) = handle_request(app.as_ref(), request) {
            let response_id = response
                .get("id")
                .cloned()
                .unwrap_or(Value::Null)
                .to_string();
            if let Err(err) = write_jsonrpc_message(&mut writer, &response) {
                error!("[open-archive-mcp] failed to write response id={response_id}: {err}");
                return Err(err);
            }
            if let Err(err) = writer.flush() {
                error!("[open-archive-mcp] failed to flush response id={response_id}: {err}");
                return Err(err);
            }
            info!("[open-archive-mcp] responded id={response_id}");
        }
    }

    Ok(())
}

fn handle_request(app: &ArchiveApplication, request: JsonRpcRequest) -> Option<Value> {
    if request.id.is_none() {
        warn!(
            "[open-archive-mcp] ignoring notification method={}",
            request.method
        );
    }

    let id = request.id?;
    if request.method == "notifications/initialized" {
        return None;
    }

    Some(dispatch(
        app,
        id,
        &request.method,
        request.params,
        MCP_PROTOCOL_VERSION,
    ))
}

pub(crate) fn dispatch(
    app: &ArchiveApplication,
    id: Value,
    method: &str,
    params: Option<Value>,
    version: &str,
) -> Value {
    match method {
        "initialize" => jsonrpc_result(
            id,
            json!({
                "protocolVersion": version,
                "instructions": concat!(
                    "Start with get_entity_context for named people, places, projects, tools, books, or organizations. Read their Living Dossier (current synthesized state) and linked memories. ",
                    "Use get_topic_context for broad themes or multi-entity questions to find matched entities, Living Dossiers, memories, and links. ",
                    "Use search_objects for structured recall with optional object_type, scope_type (global for Living Dossiers and canonical entities), memory_type, or entity_type filters. ",
                    "Use get_archive_status to check per-source ingestion watermarks and coverage cutoffs when recent events appear missing. ",
                    "Use search_archive and get_artifact with include_segments set to true for verbatim quotes or raw conversation drill-down. ",
                    "Use store_memory, store_entity, link_objects, and update_object when the user shares durable personal facts, preferences, decisions, or life changes. Pass supersedes_object_id to store_memory when recording an updated fact, or use update_object with replacement_object_id to supersede or reject an existing object."
                ),
                "capabilities": {
                    "tools": {
                        "listChanged": false
                    }
                },
                "serverInfo": {
                    "name": "open-archive-mcp",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }),
        ),
        "ping" => jsonrpc_result(id, json!({})),
        "tools/list" => jsonrpc_result(id, json!({ "tools": tool_definitions() })),
        "tools/call" => jsonrpc_result(id, call_tool(app, params.unwrap_or(Value::Null))),
        _ => jsonrpc_error(id, -32601, format!("method not found: {method}")),
    }
}

pub(crate) fn tool_scope(params: Option<&Value>) -> &'static str {
    match params
        .and_then(|params| params.get("name"))
        .and_then(Value::as_str)
    {
        Some(
            "store_memory"
            | "store_entity"
            | "link_objects"
            | "update_object"
            | "record_review_decision"
            | "retry_artifact_enrichment",
        ) => "mcp:write",
        Some(
            "get_archive_status" | "search_archive" | "get_artifact" | "get_context_pack"
            | "get_note_metadata" | "search_objects" | "get_entity_context" | "get_topic_context"
            | "list_artifacts" | "get_related" | "get_timeline" | "list_review_items",
        ) => "mcp:read",
        _ => "mcp",
    }
}

pub(crate) fn negotiate_version(params: Option<&Value>) -> &'static str {
    let requested = params
        .and_then(|params| params.get("protocolVersion"))
        .and_then(Value::as_str);
    SUPPORTED_VERSIONS
        .iter()
        .copied()
        .find(|version| Some(*version) == requested)
        .unwrap_or(MCP_PROTOCOL_VERSION)
}

#[cfg(test)]
mod scope_tests {
    use super::*;

    #[test]
    fn every_defined_tool_has_an_explicit_scope() {
        for tool in tool_definitions() {
            let scope = tool_scope(Some(&tool));
            assert!(matches!(scope, "mcp:read" | "mcp:write"), "{tool}");
        }
    }
}
