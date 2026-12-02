use serde_json::{json, Value};

use crate::app::artifact_detail;
use crate::storage::{CANONICAL_ENTITY_TYPES, CANONICAL_MEMORY_TYPES};

use super::{REVIEW_LIMIT_CAP, SEARCH_LIMIT_CAP};

pub(in crate::mcp) fn tool_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": "get_archive_status",
            "description": "Return archive inventory counts, enrichment job queue summary, and per-source ingestion watermarks (earliest_at, latest_at, latest_captured_at) so you can tell whether recent events are absent because exports predate them.",
            "inputSchema": { "type": "object", "properties": {}, "additionalProperties": false }
        }),
        json!({
            "name": "search_archive",
            "description": "Search the archive and return up to 50 ranked hits with match kind, snippet, and score.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Search query text." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": SEARCH_LIMIT_CAP, "description": "Optional result limit; values above 50 are silently clamped." },
                    "object_type": { "type": "string", "enum": ["summary", "memory", "entity"], "description": "Filter results to a specific derived object type." },
                    "source_type": { "type": "string", "enum": ["chatgpt_export", "claude_export", "grok_export", "gemini_takeout", "text_file", "markdown_file", "obsidian_vault", "mcp_live"], "description": "Filter results to artifacts from a specific source." },
                    "tag": { "type": "string", "description": "Optional exact normalized imported note tag filter." },
                    "alias": { "type": "string", "description": "Optional exact imported note alias filter." },
                    "path_prefix": { "type": "string", "description": "Optional imported note path prefix filter." }
                },
                "required": ["query"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "get_artifact",
            "description": "Load artifact metadata and active derived objects for one artifact id. Segments are omitted by default and can be requested in a bounded window.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "artifact_id": { "type": "string", "description": "Artifact identifier." },
                    "include_segments": { "type": "boolean", "description": "When true, include a bounded window of ordered segments. Defaults to false." },
                    "segment_offset": { "type": "integer", "minimum": 0, "description": "Zero-based starting segment offset when include_segments is true." },
                    "segment_limit": { "type": "integer", "minimum": 1, "maximum": artifact_detail::DEFAULT_SEGMENT_LIMIT, "description": "Maximum number of segments to return when include_segments is true. Values above 50 are silently clamped." }
                },
                "required": ["artifact_id"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "get_context_pack",
            "description": "Load the compact artifact context pack for one artifact id, including readiness, provenance, and imported note metadata when present.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "artifact_id": { "type": "string", "description": "Artifact identifier." }
                },
                "required": ["artifact_id"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "get_note_metadata",
            "description": "Load imported note metadata for one artifact id, including note path, properties, tags, aliases, outbound links, and inbound note links.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "artifact_id": { "type": "string", "description": "Artifact identifier." }
                },
                "required": ["artifact_id"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "search_objects",
            "description": "Search derived objects (summaries, memories, canonical entities) with structured filters. Uses lexical ranking by default and semantic ranking when embeddings are configured.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Optional query text for lexical and semantic ranking on object title/body." },
                    "object_type": { "type": "string", "enum": ["summary", "memory", "entity"], "description": "Filter by derived object type." },
                    "scope_type": { "type": "string", "enum": ["artifact", "segment", "global"], "description": "Filter by scope. Use global with object_type summary to search Living Dossiers." },
                    "memory_type": { "type": "string", "enum": CANONICAL_MEMORY_TYPES, "description": "Filter by memory subtype. Implies object_type memory." },
                    "entity_type": { "type": "string", "enum": CANONICAL_ENTITY_TYPES, "description": "Filter by entity subtype. Implies object_type entity." },
                    "candidate_key": { "type": "string", "description": "Exact match on the object's candidate key (entity key, memory key)." },
                    "artifact_id": { "type": "string", "description": "Scope results to a single artifact (including canonical entities supported by that artifact)." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": SEARCH_LIMIT_CAP, "description": "Max results, default 20." }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "get_entity_context",
            "description": "Retrieve the canonical entity’s living_dossier (current synthesized state across conversations, when consolidated), supporting artifacts, and 1-hop typed ArchiveLink neighborhoods (memories, summaries, related entities).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "derived_object_id": { "type": "string", "description": "Exact derived_object_id of the canonical entity." },
                    "entity_key": { "type": "string", "description": "Exact canonical entity_key (candidate_key) to resolve." },
                    "query": { "type": "string", "description": "Entity name or search query used when ID and entity_key are not known." },
                    "include_history": { "type": "boolean", "description": "When true, include invalidated links and superseded/rejected neighbor objects. Defaults to false." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": SEARCH_LIMIT_CAP, "description": "Max items per section, default 20." }
                },
                "anyOf": [
                    { "required": ["derived_object_id"] },
                    { "required": ["entity_key"] },
                    { "required": ["query"] }
                ],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "get_topic_context",
            "description": "Retrieve ranked cross-artifact context for a topic, combining matching canonical entities, living_dossiers, memories, summaries, 1-hop typed ArchiveLink neighborhoods, and supporting artifacts.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "topic": { "type": "string", "description": "Topic or subject query to assemble context for." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": SEARCH_LIMIT_CAP, "description": "Max items per section, default 20." }
                },
                "required": ["topic"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "store_memory",
            "description": "Store a memory from the current conversation into the archive brain. Works both standalone (creating/reusing a daily mcp_live session artifact) and attached to an existing artifact_id.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "title": { "type": "string", "description": "Short title for the memory." },
                    "body_text": { "type": "string", "description": "Full memory content." },
                    "memory_type": {
                        "type": "string",
                        "enum": CANONICAL_MEMORY_TYPES,
                        "description": "Canonical retrieval-oriented memory type."
                    },
                    "candidate_key": { "type": "string", "description": "Optional caller-supplied deduplication key; matching an active memory updates it in place." },
                    "artifact_id": { "type": "string", "description": "Optional existing artifact this memory relates to. Omit for standalone live session memory." },
                    "session_key": { "type": "string", "description": "Optional live session grouping key used when artifact_id is omitted." },
                    "supersedes_object_id": { "type": "string", "description": "Optional active memory ID that this new memory explicitly supersedes." },
                    "valid_from": { "type": "string", "description": "Optional ISO 8601 timestamp when this fact became true." },
                    "valid_to": { "type": "string", "description": "Optional ISO 8601 timestamp when this fact stopped being true." },
                    "contributed_by": { "type": "string", "description": "Optional identifier for the contributing agent." }
                },
                "required": ["title", "body_text", "memory_type"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "link_objects",
            "description": "Declare a typed directed relationship between two derived objects in the archive.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "source_object_id": { "type": "string", "description": "ID of the source derived object." },
                    "target_object_id": { "type": "string", "description": "ID of the target derived object." },
                    "link_type": {
                        "type": "string",
                        "enum": ["supersedes", "contradicts", "supports", "refines", "about", "part_of", "depends_on", "related_to"],
                        "description": "Canonical relationship type (epistemic or structural)."
                    },
                    "predicate": { "type": "string", "description": "Optional fine-grained predicate label (e.g. works_at, uses, decided_by)." },
                    "confidence_score": { "type": "number", "minimum": 0.0, "maximum": 1.0, "description": "Confidence in the link (0.0 to 1.0)." },
                    "rationale": { "type": "string", "description": "Why these objects are related." },
                    "valid_from": { "type": "string", "description": "Optional ISO 8601 timestamp when this relationship became true." },
                    "valid_to": { "type": "string", "description": "Optional ISO 8601 timestamp when this relationship ended." },
                    "contributed_by": { "type": "string", "description": "Optional identifier for the contributing agent." }
                },
                "required": ["source_object_id", "target_object_id", "link_type"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "list_artifacts",
            "description": "Browse artifacts with optional filters. Returns artifact metadata ordered by capture time (newest first).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "source_type": { "type": "string", "enum": ["chatgpt_export", "claude_export", "grok_export", "gemini_takeout", "text_file", "markdown_file", "obsidian_vault", "mcp_live"], "description": "Filter to artifacts from a specific source." },
                    "enrichment_status": { "type": "string", "enum": ["pending", "running", "completed", "partial", "failed"], "description": "Filter by enrichment status." },
                    "tag": { "type": "string", "description": "Optional exact normalized imported note tag filter." },
                    "alias": { "type": "string", "description": "Optional exact imported note alias filter." },
                    "path_prefix": { "type": "string", "description": "Optional imported note path prefix filter." },
                    "captured_after": { "type": "string", "description": "ISO 8601 lower bound on capture time (inclusive)." },
                    "captured_before": { "type": "string", "description": "ISO 8601 upper bound on capture time (exclusive)." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100, "description": "Max results, default 20." },
                    "offset": { "type": "integer", "minimum": 0, "description": "Pagination offset, default 0." }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "update_object",
            "description": "Mark a derived object as superseded or rejected. Use this when you discover that an existing object is incorrect, outdated, or should be replaced.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "derived_object_id": { "type": "string", "description": "ID of the derived object to update." },
                    "new_status": { "type": "string", "enum": ["superseded", "rejected"], "description": "New status for the object." },
                    "replacement_object_id": { "type": "string", "description": "ID of the replacement object (only valid when superseding)." },
                    "contributed_by": { "type": "string", "description": "Optional identifier for the contributing agent." }
                },
                "required": ["derived_object_id", "new_status"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "store_entity",
            "description": "Store or update a global canonical entity (person, project, software, organization, etc.) in the archive. Preserves stable entity identity across updates.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "title": { "type": "string", "description": "Entity name/title." },
                    "body_text": { "type": "string", "description": "Description of the entity." },
                    "entity_type": {
                        "type": "string",
                        "enum": CANONICAL_ENTITY_TYPES,
                        "description": "Canonical entity category."
                    },
                    "artifact_id": { "type": "string", "description": "Optional supporting artifact ID to associate with this canonical entity." },
                    "candidate_key": { "type": "string", "description": "Optional canonical entity key override." },
                    "contributed_by": { "type": "string", "description": "Optional identifier for the contributing agent." }
                },
                "required": ["title", "body_text", "entity_type"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "get_related",
            "description": "Find derived objects connected to a given object via directed archive links or shared candidate keys. Returns 1-hop graph neighbors with edge direction, predicate, and validity metadata.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "derived_object_id": { "type": "string", "description": "ID of the derived object to find relations for." },
                    "include_inactive": { "type": "boolean", "description": "When true, include invalidated links and superseded/rejected neighbor objects (useful for revision history). Defaults to false." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 50, "description": "Max results, default 20." }
                },
                "required": ["derived_object_id"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "get_timeline",
            "description": "View artifacts ordered chronologically with optional keyword and source filters. Each entry includes a summary snippet when available.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "keyword": { "type": "string", "description": "Optional keyword to filter artifacts by title (full-text search)." },
                    "source_type": { "type": "string", "enum": ["chatgpt_export", "claude_export", "grok_export", "gemini_takeout", "text_file", "markdown_file", "obsidian_vault", "mcp_live"], "description": "Filter to artifacts from a specific source." },
                    "tag": { "type": "string", "description": "Optional exact normalized imported note tag filter." },
                    "path_prefix": { "type": "string", "description": "Optional imported note path prefix filter." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100, "description": "Max results, default 20." },
                    "offset": { "type": "integer", "minimum": 0, "description": "Pagination offset, default 0." }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "list_review_items",
            "description": "List review queue items that need human or agent attention. Returns prioritized review items with suggested actions.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "kinds": {
                        "type": "array",
                        "description": "Optional review item kind filter.",
                        "items": {
                            "type": "string",
                            "enum": [
                                "artifact_needs_attention",
                                "artifact_missing_summary",
                                "object_low_confidence",
                                "candidate_key_collision",
                                "object_missing_evidence"
                            ]
                        }
                    },
                    "limit": { "type": "integer", "minimum": 1, "maximum": REVIEW_LIMIT_CAP, "description": "Max results, default 20." }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "record_review_decision",
            "description": "Record a review note, dismissal, or resolution for a review queue item.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "kind": {
                        "type": "string",
                        "enum": [
                            "artifact_needs_attention",
                            "artifact_missing_summary",
                            "object_low_confidence",
                            "candidate_key_collision",
                            "object_missing_evidence"
                        ]
                    },
                    "artifact_id": { "type": "string", "description": "Artifact identifier for the review item." },
                    "derived_object_id": { "type": "string", "description": "Required for object-level review items." },
                    "decision_status": { "type": "string", "enum": ["noted", "dismissed", "resolved"] },
                    "note_text": { "type": "string", "description": "Optional note text. Required when decision_status is noted." },
                    "decided_by": { "type": "string", "description": "Optional reviewer identifier." }
                },
                "required": ["kind", "artifact_id", "decision_status"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "retry_artifact_enrichment",
            "description": "Queue a fresh enrichment extract job for an artifact when review determines the artifact should be retried.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "artifact_id": { "type": "string", "description": "Artifact identifier." }
                },
                "required": ["artifact_id"],
                "additionalProperties": false
            }
        }),
    ]
}
