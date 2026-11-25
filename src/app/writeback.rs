use std::sync::Arc;

use chrono::Utc;
use sha2::{Digest, Sha256};

use crate::error::{OpenArchiveError, Result};
use crate::storage::types::{
    canonical_entity_key, normalize_entity_type, normalize_memory_type, ObjectStatus,
    CANONICAL_ENTITY_TYPES, CANONICAL_MEMORY_TYPES,
};
use crate::storage::writeback_store::{
    NewAgentEntity, NewAgentMemory, NewArchiveLink, ResolvedAgentEntity, ResolvedAgentMemory,
    UpdateObjectStatus, WritebackOptions, WritebackResult, WritebackStore,
};

pub struct WritebackService {
    store: Arc<dyn WritebackStore + Send + Sync>,
    options: WritebackOptions,
}

impl WritebackService {
    pub fn new(store: Arc<dyn WritebackStore + Send + Sync>) -> Self {
        Self::with_options(
            store,
            WritebackOptions {
                enqueue_embed: false,
                enqueue_reconcile: true,
            },
        )
    }

    pub fn with_options(
        store: Arc<dyn WritebackStore + Send + Sync>,
        options: WritebackOptions,
    ) -> Self {
        Self { store, options }
    }

    pub fn store_memory(&self, memory: NewAgentMemory) -> Result<WritebackResult> {
        let title = memory.title.trim();
        let body_text = memory.body_text.trim();
        if title.is_empty() {
            return Err(OpenArchiveError::Invariant(
                "store_memory requires non-empty title".to_string(),
            ));
        }
        if body_text.is_empty() {
            return Err(OpenArchiveError::Invariant(
                "store_memory requires non-empty body_text".to_string(),
            ));
        }
        let memory_type = normalize_memory_type(&memory.memory_type).ok_or_else(|| {
            OpenArchiveError::Invariant(format!(
                "invalid memory_type {:?}; expected one of: {}",
                memory.memory_type,
                CANONICAL_MEMORY_TYPES.join(", ")
            ))
        })?;

        let content_fingerprint = fingerprint_fields(&["memory", memory_type, title, body_text]);
        let caller_candidate_key = memory
            .candidate_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .map(ToOwned::to_owned);
        let candidate_key = caller_candidate_key
            .clone()
            .unwrap_or_else(|| format!("mem:{}", &content_fingerprint[..32]));

        let artifact_id = memory
            .artifact_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(ToOwned::to_owned);
        let session_key = memory
            .session_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| default_live_session_key(memory.contributed_by.as_deref()));
        let session_title = format!("Live session ({session_key})");

        let resolved = ResolvedAgentMemory {
            derived_object_id: memory.derived_object_id,
            artifact_id,
            session_key,
            session_title,
            title: title.to_string(),
            body_text: body_text.to_string(),
            memory_type: memory_type.to_string(),
            candidate_key,
            caller_candidate_key,
            content_fingerprint,
            supersedes_object_id: memory
                .supersedes_object_id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(ToOwned::to_owned),
            contributed_by: memory.contributed_by,
            valid_from: memory.valid_from,
            valid_to: memory.valid_to,
        };

        self.store
            .store_agent_memory(&resolved, self.options)
            .map_err(OpenArchiveError::from)
    }

    pub fn store_link(&self, link: NewArchiveLink) -> Result<String> {
        if link.source_object_id == link.target_object_id {
            return Err(OpenArchiveError::Invariant(
                "store_link: source and target must be different objects".to_string(),
            ));
        }
        self.store
            .store_archive_link(&link)
            .map_err(OpenArchiveError::from)
    }

    pub fn invalidate_link(&self, archive_link_id: &str) -> Result<()> {
        self.store
            .invalidate_archive_link(archive_link_id)
            .map_err(OpenArchiveError::from)
    }

    pub fn update_object_status(&self, update: UpdateObjectStatus) -> Result<()> {
        if update.new_status != ObjectStatus::Superseded
            && update.new_status != ObjectStatus::Rejected
        {
            return Err(OpenArchiveError::Invariant(
                "update_object_status only accepts Superseded or Rejected".to_string(),
            ));
        }
        if update.new_status == ObjectStatus::Superseded {
            let Some(replacement_id) = update
                .replacement_object_id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
            else {
                return Err(OpenArchiveError::Invariant(
                    "update_object_status requires replacement_object_id when superseding"
                        .to_string(),
                ));
            };
            if replacement_id == update.derived_object_id {
                return Err(OpenArchiveError::Invariant(
                    "replacement_object_id must differ from derived_object_id".to_string(),
                ));
            }
        } else if update.replacement_object_id.is_some() {
            return Err(OpenArchiveError::Invariant(
                "replacement_object_id is only valid when superseding".to_string(),
            ));
        }
        self.store
            .update_object_status(&update)
            .map_err(OpenArchiveError::from)
    }

    pub fn store_entity(&self, entity: NewAgentEntity) -> Result<WritebackResult> {
        let title = entity.title.trim();
        let body_text = entity.body_text.trim();
        if title.is_empty() {
            return Err(OpenArchiveError::Invariant(
                "store_entity requires non-empty title".to_string(),
            ));
        }
        if body_text.is_empty() {
            return Err(OpenArchiveError::Invariant(
                "store_entity requires non-empty body_text".to_string(),
            ));
        }
        let entity_type = normalize_entity_type(&entity.entity_type).ok_or_else(|| {
            OpenArchiveError::Invariant(format!(
                "invalid entity_type {:?}; expected one of: {}",
                entity.entity_type,
                CANONICAL_ENTITY_TYPES.join(", ")
            ))
        })?;

        let content_fingerprint = fingerprint_fields(&["entity", entity_type, title, body_text]);
        let candidate_key = entity
            .candidate_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| canonical_entity_key(title, entity_type));

        let resolved = ResolvedAgentEntity {
            derived_object_id: entity.derived_object_id,
            support_artifact_id: entity
                .artifact_id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(ToOwned::to_owned),
            title: title.to_string(),
            body_text: body_text.to_string(),
            entity_type: entity_type.to_string(),
            candidate_key,
            content_fingerprint,
            contributed_by: entity.contributed_by,
        };

        self.store
            .store_agent_entity(&resolved, self.options)
            .map_err(OpenArchiveError::from)
    }
}

fn default_live_session_key(contributed_by: Option<&str>) -> String {
    let contributor = contributed_by
        .map(normalize_slug)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "mcp".to_string());
    let today = Utc::now().format("%Y-%m-%d");
    format!("live:{contributor}:{today}")
}

fn normalize_slug(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut prev_dash = true;
    for ch in value.chars().flat_map(char::to_lowercase) {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
            prev_dash = false;
        } else if !prev_dash {
            out.push('-');
            prev_dash = true;
        }
    }
    out.trim_matches('-').to_string()
}

/// Hash a canonical JSON array of whitespace-collapsed, Unicode-lowercased fields
/// while preserving all punctuation, signs (`+5` vs `-5`), and non-ASCII letters.
fn fingerprint_fields(fields: &[&str]) -> String {
    let normalized: Vec<String> = fields.iter().map(|s| normalize_exact_text(s)).collect();
    let encoded = serde_json::to_string(&normalized).expect("string array serializable");
    sha256_hex(&encoded)
}

fn normalize_exact_text(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut prev_ws = true;
    for ch in value.trim().chars().flat_map(char::to_lowercase) {
        if ch.is_whitespace() {
            if !prev_ws {
                out.push(' ');
                prev_ws = true;
            }
        } else {
            out.push(ch);
            prev_ws = false;
        }
    }
    out
}

fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    format!("{:x}", hasher.finalize())
}
