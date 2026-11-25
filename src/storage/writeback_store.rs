use crate::domain::SourceTimestamp;
use crate::error::StorageResult;
use crate::storage::types::{ArchiveLinkType, ObjectStatus};

#[derive(Debug, Clone)]
pub struct UpdateObjectStatus {
    pub derived_object_id: String,
    pub new_status: ObjectStatus,
    pub replacement_object_id: Option<String>,
    pub contributed_by: Option<String>,
}

/// Outcome of an atomic write-time gated writeback (`ADD / UPDATE / SUPERSEDE / NOOP`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WritebackAction {
    Added,
    Updated,
    Superseded,
    Noop,
}

/// Structured result returned by atomic live writebacks.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct WritebackResult {
    pub action: WritebackAction,
    pub derived_object_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued_embed_job_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued_reconcile_job_id: Option<String>,
}

/// Controls which downstream async jobs are atomically enqueued alongside a writeback.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WritebackOptions {
    pub enqueue_embed: bool,
    pub enqueue_reconcile: bool,
}

/// Application-level input for persisting an agent- or user-authored entity.
#[derive(Debug, Clone)]
pub struct NewAgentEntity {
    pub derived_object_id: String,
    pub artifact_id: Option<String>,
    pub title: String,
    pub body_text: String,
    pub entity_type: String,
    pub candidate_key: Option<String>,
    pub contributed_by: Option<String>,
}

/// Normalized storage input for an atomic canonical entity writeback.
/// Canonical entities use `ScopeType::Global` (`artifact_id = None`) and keep
/// a stable `derived_object_id` across updates. If `support_artifact_id` is
/// supplied, an `oa_object_support` record links the artifact to this entity.
#[derive(Debug, Clone)]
pub struct ResolvedAgentEntity {
    pub derived_object_id: String,
    pub support_artifact_id: Option<String>,
    pub title: String,
    pub body_text: String,
    pub entity_type: String,
    pub candidate_key: String,
    pub content_fingerprint: String,
    pub contributed_by: Option<String>,
}

/// Application-level input for persisting an agent- or user-authored memory.
#[derive(Debug, Clone)]
pub struct NewAgentMemory {
    pub derived_object_id: String,
    pub artifact_id: Option<String>,
    pub session_key: Option<String>,
    pub title: String,
    pub body_text: String,
    pub memory_type: String,
    pub candidate_key: Option<String>,
    pub supersedes_object_id: Option<String>,
    pub valid_from: Option<SourceTimestamp>,
    pub valid_to: Option<SourceTimestamp>,
    pub contributed_by: Option<String>,
}

/// Normalized storage input for an atomic live memory writeback.
#[derive(Debug, Clone)]
pub struct ResolvedAgentMemory {
    pub derived_object_id: String,
    /// Explicit target artifact, or `None` to resolve/create a synthetic
    /// `mcp_live` session artifact keyed by `session_key`.
    pub artifact_id: Option<String>,
    pub session_key: String,
    pub session_title: String,
    pub title: String,
    pub body_text: String,
    pub memory_type: String,
    /// Caller-supplied stable identity key (used for `UPDATE` gating when present).
    pub caller_candidate_key: Option<String>,
    /// Canonical key stored on the object (caller key or fingerprint-derived key).
    pub candidate_key: String,
    /// Content hash used for exact duplicate (`NOOP`) detection.
    pub content_fingerprint: String,
    pub supersedes_object_id: Option<String>,
    pub valid_from: Option<SourceTimestamp>,
    pub valid_to: Option<SourceTimestamp>,
    pub contributed_by: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NewArchiveLink {
    pub archive_link_id: String,
    pub source_object_id: String,
    pub target_object_id: String,
    pub link_type: ArchiveLinkType,
    /// Optional raw predicate preserved alongside the bounded `ArchiveLinkType`.
    pub predicate: Option<String>,
    pub confidence_score: Option<f64>,
    pub rationale: Option<String>,
    pub contributed_by: Option<String>,
    pub valid_from: Option<SourceTimestamp>,
    pub valid_to: Option<SourceTimestamp>,
}

pub trait WritebackStore: Send + Sync {
    /// Atomically resolve target/live artifact, apply write-time gating
    /// (`ADD / UPDATE / SUPERSEDE / NOOP`), persist memory + provenance +
    /// supersession link, and enqueue requested downstream jobs.
    fn store_agent_memory(
        &self,
        memory: &ResolvedAgentMemory,
        options: WritebackOptions,
    ) -> StorageResult<WritebackResult>;

    /// Atomically upsert a canonical global `Entity` with stable identity
    /// (updating description in place rather than superseding), attach optional
    /// artifact support, and enqueue requested downstream jobs.
    fn store_agent_entity(
        &self,
        entity: &ResolvedAgentEntity,
        options: WritebackOptions,
    ) -> StorageResult<WritebackResult>;

    /// Persist or upsert an active archive link and return the persisted
    /// `archive_link_id` (preserving the existing ID on active-edge conflict).
    fn store_archive_link(&self, link: &NewArchiveLink) -> StorageResult<String>;

    /// Soft-retire an active archive link by stamping `invalidated_at`, allowing
    /// full history retention and future re-establishment.
    fn invalidate_archive_link(&self, archive_link_id: &str) -> StorageResult<()>;

    fn update_object_status(&self, update: &UpdateObjectStatus) -> StorageResult<()>;
}
