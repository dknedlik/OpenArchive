/// Domain-shaped storage write structs and storage-owned enums for the slice-one
/// write path.
///
/// These types are domain-shaped. They do not expose Oracle types or SQL concerns.
///
/// Nullability follows the live DDL in V001. Fields that are NOT NULL in the
/// schema are required (`String`, `i64`, etc.); nullable columns become
/// `Option<_>`. Source timestamps use `Option<SourceTimestamp>` so RFC3339
/// format and timezone are validated at parse time rather than at DB binding.
/// Server-assigned timestamps (created_at, captured_at, etc.) are omitted —
/// the DB sets them via DEFAULT SYSTIMESTAMP.
use crate::domain::{ParticipantRole, SourceTimestamp, VisibilityStatus};
use crate::object_store::StoredObject;

// ---------------------------------------------------------------------------
// Enums
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceType {
    #[serde(rename = "chatgpt_export")]
    ChatGptExport,
    ClaudeExport,
    GrokExport,
    GeminiTakeout,
    TextFile,
    MarkdownFile,
    ObsidianVault,
    McpLive,
}

impl SourceType {
    pub fn as_str(&self) -> &'static str {
        match self {
            SourceType::ChatGptExport => "chatgpt_export",
            SourceType::ClaudeExport => "claude_export",
            SourceType::GrokExport => "grok_export",
            SourceType::GeminiTakeout => "gemini_takeout",
            SourceType::TextFile => "text_file",
            SourceType::MarkdownFile => "markdown_file",
            SourceType::ObsidianVault => "obsidian_vault",
            SourceType::McpLive => "mcp_live",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "chatgpt_export" => Some(Self::ChatGptExport),
            "claude_export" => Some(Self::ClaudeExport),
            "grok_export" => Some(Self::GrokExport),
            "gemini_takeout" => Some(Self::GeminiTakeout),
            "text_file" => Some(Self::TextFile),
            "markdown_file" => Some(Self::MarkdownFile),
            "obsidian_vault" => Some(Self::ObsidianVault),
            "mcp_live" => Some(Self::McpLive),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadFormat {
    ChatGptExportZip,
    ChatGptExportJson,
    ChatGptExportCanonicalJson,
    ClaudeExportJson,
    GrokExportJson,
    GeminiTakeoutJson,
    TextPlain,
    MarkdownText,
    ObsidianVaultZip,
    ObsidianVaultDirectory,
}

impl PayloadFormat {
    pub fn as_str(&self) -> &'static str {
        match self {
            PayloadFormat::ChatGptExportZip => "chatgpt_export_zip",
            PayloadFormat::ChatGptExportJson => "chatgpt_export_json",
            PayloadFormat::ChatGptExportCanonicalJson => "chatgpt_export_canonical_json",
            PayloadFormat::ClaudeExportJson => "claude_export_json",
            PayloadFormat::GrokExportJson => "grok_export_json",
            PayloadFormat::GeminiTakeoutJson => "gemini_takeout_json",
            PayloadFormat::TextPlain => "text_plain",
            PayloadFormat::MarkdownText => "markdown_text",
            PayloadFormat::ObsidianVaultZip => "obsidian_vault_zip",
            PayloadFormat::ObsidianVaultDirectory => "obsidian_vault_directory",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportedNotePropertyValueKind {
    String,
    Number,
    Boolean,
    Date,
    DateTime,
    List,
    Null,
    Json,
}

impl ImportedNotePropertyValueKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Number => "number",
            Self::Boolean => "boolean",
            Self::Date => "date",
            Self::DateTime => "datetime",
            Self::List => "list",
            Self::Null => "null",
            Self::Json => "json",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "string" => Some(Self::String),
            "number" => Some(Self::Number),
            "boolean" => Some(Self::Boolean),
            "date" => Some(Self::Date),
            "datetime" => Some(Self::DateTime),
            "list" => Some(Self::List),
            "null" => Some(Self::Null),
            "json" => Some(Self::Json),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportedNoteTagSourceKind {
    Frontmatter,
    Inline,
}

impl ImportedNoteTagSourceKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Frontmatter => "frontmatter",
            Self::Inline => "inline",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "frontmatter" => Some(Self::Frontmatter),
            "inline" => Some(Self::Inline),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportedNoteLinkKind {
    Link,
    Embed,
}

impl ImportedNoteLinkKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Link => "link",
            Self::Embed => "embed",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "link" => Some(Self::Link),
            "embed" => Some(Self::Embed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportedNoteLinkTargetKind {
    Note,
    Heading,
    Block,
    External,
    Attachment,
}

impl ImportedNoteLinkTargetKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Note => "note",
            Self::Heading => "heading",
            Self::Block => "block",
            Self::External => "external",
            Self::Attachment => "attachment",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "note" => Some(Self::Note),
            "heading" => Some(Self::Heading),
            "block" => Some(Self::Block),
            "external" => Some(Self::External),
            "attachment" => Some(Self::Attachment),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportedNoteLinkResolutionStatus {
    Resolved,
    Unresolved,
    External,
}

impl ImportedNoteLinkResolutionStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Resolved => "resolved",
            Self::Unresolved => "unresolved",
            Self::External => "external",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "resolved" => Some(Self::Resolved),
            "unresolved" => Some(Self::Unresolved),
            "external" => Some(Self::External),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactLinkType {
    Wikilink,
    SharedTag,
    Alias,
    ReconciledObject,
}

impl ArtifactLinkType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Wikilink => "wikilink",
            Self::SharedTag => "shared_tag",
            Self::Alias => "alias",
            Self::ReconciledObject => "reconciled_object",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "wikilink" => Some(Self::Wikilink),
            "shared_tag" => Some(Self::SharedTag),
            "alias" => Some(Self::Alias),
            "reconciled_object" => Some(Self::ReconciledObject),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportStatus {
    Pending,
    Parsing,
    Completed,
    CompletedWithErrors,
    Failed,
}

impl ImportStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            ImportStatus::Pending => "pending",
            ImportStatus::Parsing => "parsing",
            ImportStatus::Completed => "completed",
            ImportStatus::CompletedWithErrors => "completed_with_errors",
            ImportStatus::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactClass {
    Conversation,
    Document,
}

impl ArtifactClass {
    pub fn as_str(&self) -> &'static str {
        match self {
            ArtifactClass::Conversation => "conversation",
            ArtifactClass::Document => "document",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "conversation" => Some(Self::Conversation),
            "document" => Some(Self::Document),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArtifactStatus {
    Captured,
    Normalized,
    Failed,
}

impl ArtifactStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            ArtifactStatus::Captured => "captured",
            ArtifactStatus::Normalized => "normalized",
            ArtifactStatus::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnrichmentStatus {
    Pending,
    Running,
    Completed,
    Partial,
    Failed,
}

impl EnrichmentStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            EnrichmentStatus::Pending => "pending",
            EnrichmentStatus::Running => "running",
            EnrichmentStatus::Completed => "completed",
            EnrichmentStatus::Partial => "partial",
            EnrichmentStatus::Failed => "failed",
        }
    }
}

impl serde::Serialize for EnrichmentStatus {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl EnrichmentStatus {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(Self::Pending),
            "running" => Some(Self::Running),
            "completed" => Some(Self::Completed),
            "partial" => Some(Self::Partial),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArtifactIngestResult {
    Created,
    AlreadyExists,
    Failed,
}

impl ArtifactIngestResult {
    pub fn as_str(&self) -> &'static str {
        match self {
            ArtifactIngestResult::Created => "created",
            ArtifactIngestResult::AlreadyExists => "already_exists",
            ArtifactIngestResult::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentType {
    ContentBlock,
    ContentWindow,
}

impl SegmentType {
    pub fn as_str(&self) -> &'static str {
        match self {
            SegmentType::ContentBlock => "content_block",
            SegmentType::ContentWindow => "content_window",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobType {
    ArtifactExtract,
    ArtifactReconcile,
    ObjectReconcile,
    EntityConsolidate,
    DerivedObjectEmbed,
}

impl JobType {
    pub fn as_str(&self) -> &'static str {
        match self {
            JobType::ArtifactExtract => "artifact_extract",
            JobType::ArtifactReconcile => "artifact_reconcile",
            JobType::EntityConsolidate => "entity_consolidate",
            JobType::ObjectReconcile => "object_reconcile",
            JobType::DerivedObjectEmbed => "derived_object_embed",
        }
    }
}

impl JobType {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "artifact_extract" => Some(Self::ArtifactExtract),
            "artifact_reconcile" => Some(Self::ArtifactReconcile),
            "entity_consolidate" => Some(Self::EntityConsolidate),
            "object_reconcile" => Some(Self::ObjectReconcile),
            "derived_object_embed" => Some(Self::DerivedObjectEmbed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Pending,
    Running,
    Completed,
    Partial,
    Failed,
    Retryable,
}

impl JobStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            JobStatus::Pending => "pending",
            JobStatus::Running => "running",
            JobStatus::Completed => "completed",
            JobStatus::Partial => "partial",
            JobStatus::Failed => "failed",
            JobStatus::Retryable => "retryable",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnrichmentTier {
    Default,
}

impl EnrichmentTier {
    pub fn as_str(&self) -> &'static str {
        match self {
            EnrichmentTier::Default => "default",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "default" => Some(Self::Default),
            _ => None,
        }
    }
}

impl JobStatus {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(Self::Pending),
            "running" => Some(Self::Running),
            "completed" => Some(Self::Completed),
            "partial" => Some(Self::Partial),
            "failed" => Some(Self::Failed),
            "retryable" => Some(Self::Retryable),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DerivationRunType {
    EntityConsolidation,
    ArtifactExtraction,
    ArchiveRetrieval,
    ArtifactReconciliation,
    ContextPackAssembly,
    AgentContributed,
}

impl DerivationRunType {
    pub fn as_str(&self) -> &'static str {
        match self {
            DerivationRunType::EntityConsolidation => "entity_consolidation",
            DerivationRunType::ArtifactExtraction => "artifact_extraction",
            DerivationRunType::ArchiveRetrieval => "archive_retrieval",
            DerivationRunType::ArtifactReconciliation => "artifact_reconciliation",
            DerivationRunType::ContextPackAssembly => "context_pack_assembly",
            DerivationRunType::AgentContributed => "agent_contributed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DerivationRunStatus {
    Running,
    Completed,
    Failed,
}

impl DerivationRunStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            DerivationRunStatus::Running => "running",
            DerivationRunStatus::Completed => "completed",
            DerivationRunStatus::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InputScopeType {
    Global,
    Artifact,
    SegmentWindow,
    ArtifactReduce,
}

impl InputScopeType {
    pub fn as_str(&self) -> &'static str {
        match self {
            InputScopeType::Global => "global",
            InputScopeType::Artifact => "artifact",
            InputScopeType::SegmentWindow => "segment_window",
            InputScopeType::ArtifactReduce => "artifact_reduce",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DerivedObjectType {
    Summary,
    Memory,
    Entity,
}

impl DerivedObjectType {
    pub fn as_str(&self) -> &'static str {
        match self {
            DerivedObjectType::Summary => "summary",
            DerivedObjectType::Memory => "memory",
            DerivedObjectType::Entity => "entity",
        }
    }

    pub fn supports_embeddings(&self) -> bool {
        matches!(
            self,
            DerivedObjectType::Summary | DerivedObjectType::Memory | DerivedObjectType::Entity
        )
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "summary" => Some(Self::Summary),
            "memory" => Some(Self::Memory),
            "entity" => Some(Self::Entity),
            _ => None,
        }
    }
}

/// High-level semantic family for typed derived-object graph edges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArchiveLinkFamily {
    Epistemic,
    Structural,
}

/// Direction of an `ArchiveLink` relative to the queried node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinkDirection {
    Outgoing,
    Incoming,
}

/// Bounded set of typed graph edges between derived objects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArchiveLinkType {
    // Epistemic
    Supersedes,
    Contradicts,
    Supports,
    Refines,
    // Structural
    About,
    PartOf,
    DependsOn,
    RelatedTo,
}

impl ArchiveLinkType {
    pub const ALL: &'static [Self] = &[
        Self::Supersedes,
        Self::Contradicts,
        Self::Supports,
        Self::Refines,
        Self::About,
        Self::PartOf,
        Self::DependsOn,
        Self::RelatedTo,
    ];

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Supersedes => "supersedes",
            Self::Contradicts => "contradicts",
            Self::Supports => "supports",
            Self::Refines => "refines",
            Self::About => "about",
            Self::PartOf => "part_of",
            Self::DependsOn => "depends_on",
            Self::RelatedTo => "related_to",
        }
    }

    pub fn family(&self) -> ArchiveLinkFamily {
        match self {
            Self::Supersedes | Self::Contradicts | Self::Supports | Self::Refines => {
                ArchiveLinkFamily::Epistemic
            }
            Self::About | Self::PartOf | Self::DependsOn | Self::RelatedTo => {
                ArchiveLinkFamily::Structural
            }
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "supersedes" => Some(Self::Supersedes),
            "contradicts" => Some(Self::Contradicts),
            "supports" => Some(Self::Supports),
            "refines" => Some(Self::Refines),
            "about" => Some(Self::About),
            "part_of" => Some(Self::PartOf),
            "depends_on" => Some(Self::DependsOn),
            "related_to" => Some(Self::RelatedTo),
            _ => None,
        }
    }

    /// Map free-form extraction relationship labels into `(ArchiveLinkType, reversed)`.
    /// When `reversed` is `true`, the caller must swap `(source, target)` endpoints
    /// so directed predicates preserve their factual meaning.
    pub fn normalize_extraction_relationship(raw: &str) -> (Self, bool) {
        let normalized = raw.trim().to_ascii_lowercase().replace(['-', ' '], "_");
        if let Some(exact) = Self::parse(&normalized) {
            return (exact, false);
        }
        match normalized.as_str() {
            "replaces" | "overrides" | "continues" => (Self::Supersedes, false),
            "replaced_by" | "superseded_by" => (Self::Supersedes, true),
            "conflicts_with" | "opposes" | "incompatible_with" => (Self::Contradicts, false),
            "corroborates" | "confirms" | "validates" => (Self::Supports, false),
            "supported_by" | "confirmed_by" => (Self::Supports, true),
            "elaborates" | "extends" | "updates" | "clarifies" => (Self::Refines, false),
            "refined_by" | "extended_by" => (Self::Refines, true),
            "describes" | "refers_to" | "mentions" | "concerns" => (Self::About, false),
            "described_by" | "mentioned_in" => (Self::About, true),
            "belongs_to" | "member_of" | "component_of" | "works_at" | "employed_by"
            | "owned_by" | "authored_by" | "created_by" => (Self::PartOf, false),
            "contains" | "includes" | "employs" | "owns" | "authored" | "created" => {
                (Self::PartOf, true)
            }
            "uses" | "built_with" | "requires" | "relies_on" | "runs_on" | "powered_by"
            | "integrates_with" => (Self::DependsOn, false),
            "used_by" | "required_by" | "powers" => (Self::DependsOn, true),
            _ => (Self::RelatedTo, false),
        }
    }
}

impl std::fmt::Display for ArchiveLinkType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

pub const CANONICAL_MEMORY_TYPES: &[&str] = &[
    "personal_fact",
    "preference",
    "project_fact",
    "ongoing_state",
    "decision",
    "reference",
];

pub const CANONICAL_ENTITY_TYPES: &[&str] = &[
    "person",
    "organization",
    "project",
    "system",
    "technology",
    "concept",
    "location",
    "product",
    "health",
    "event",
];

/// Normalize and validate a `memory_type` into the bounded canonical taxonomy.
pub fn normalize_memory_type(raw: &str) -> Option<&'static str> {
    let normalized = raw.trim().to_ascii_lowercase().replace(['-', ' '], "_");
    match normalized.as_str() {
        "personal_fact" | "personal" | "fact" | "bio" | "biography" | "profile" => {
            Some("personal_fact")
        }
        "preference" | "pref" | "taste" | "habit" | "style" => Some("preference"),
        "project_fact" | "project" | "architecture" | "work" => Some("project_fact"),
        "ongoing_state" | "state" | "status" | "goal" | "plan" | "todo" | "current_state" => {
            Some("ongoing_state")
        }
        "decision" | "choice" | "resolution" | "policy" => Some("decision"),
        "reference" | "ref" | "doc" | "documentation" | "note" | "knowledge" => Some("reference"),
        _ => None,
    }
}

/// Strictly normalize an `entity_type` into the bounded canonical taxonomy.
/// Returns `None` for unrecognized values so MCP callers receive clear validation errors.
pub fn normalize_entity_type(raw: &str) -> Option<&'static str> {
    let normalized = raw.trim().to_ascii_lowercase().replace(['-', ' '], "_");
    match normalized.as_str() {
        "person" | "people" | "individual" | "author" | "contact" | "doctor" | "family" => {
            Some("person")
        }
        "organization" | "org" | "company" | "business" | "brand" | "organization_brand"
        | "retailer" | "store" | "team" | "institution" | "agency" | "vendor" => {
            Some("organization")
        }
        "project" | "repo" | "repository" | "initiative" | "codebase" | "workspace" => {
            Some("project")
        }
        "system" | "service" | "platform" | "application" | "app" | "software"
        | "software_system" | "database" | "infrastructure" => Some("system"),
        "technology" | "tech" | "tool" | "language" | "framework" | "library" | "protocol"
        | "api" | "model" | "hardware" | "device" | "standard" | "quality_standard" => {
            Some("technology")
        }
        "concept" | "topic" | "idea" | "methodology" | "domain" | "principle" => Some("concept"),
        "location" | "place" | "city" | "country" | "region" | "address" | "venue" => {
            Some("location")
        }
        "product"
        | "food_product"
        | "food_product_or_source"
        | "food_source"
        | "product_or_ingredient"
        | "item"
        | "book"
        | "media" => Some("product"),
        "health"
        | "medical_condition"
        | "condition"
        | "symptom"
        | "medication"
        | "medication_or_brand_name_mention"
        | "supplement"
        | "supplement_form"
        | "biomarker"
        | "laboratory_marker"
        | "training_type"
        | "exercise_program"
        | "exercise_type"
        | "procedure" => Some("health"),
        "event" | "meeting" | "trip" | "conference" | "milestone" | "incident" => Some("event"),
        _ => None,
    }
}

/// Lossy entity-type normalization for LLM extraction cleanup, defaulting unknown
/// categories to `"concept"`.
pub fn canonicalize_entity_type_lossy(raw: &str) -> &'static str {
    normalize_entity_type(raw).unwrap_or("concept")
}

/// Unicode-aware, punctuation-preserving normalization for canonical entity lookup
/// and key generation. Preserves meaningful technical/name symbols (`+`, `#`, `.`,
/// `&`, `/`, `-`, `_`) while collapsing whitespace and lowercasing Unicode so
/// distinct entities like `C++` vs `C#` or non-ASCII names never collide.
pub fn normalize_entity_lookup_key(value: &str) -> String {
    let mut normalized = String::with_capacity(value.len());
    let mut previous_was_space = true;
    for ch in value.trim().chars().flat_map(char::to_lowercase) {
        if ch.is_whitespace() {
            if !previous_was_space {
                normalized.push(' ');
                previous_was_space = true;
            }
        } else if ch.is_alphanumeric()
            || matches!(ch, '+' | '#' | '.' | '&' | '/' | '-' | '_' | '\'')
        {
            normalized.push(ch);
            previous_was_space = false;
        } else if !previous_was_space {
            normalized.push(' ');
            previous_was_space = true;
        }
    }
    normalized.trim().to_string()
}

/// Construct the canonical `entity:<name>:<type>` key shared by extraction and
/// agent writeback.
pub fn canonical_entity_key(display_name: &str, canonical_entity_type: &str) -> String {
    let normalized_name = normalize_entity_lookup_key(display_name);
    let normalized_type = normalize_entity_lookup_key(canonical_entity_type);
    format!("entity:{normalized_name}:{normalized_type}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OriginKind {
    Explicit,
    Deterministic,
    Inferred,
    UserConfirmed,
    AgentContributed,
}

impl OriginKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            OriginKind::Explicit => "explicit",
            OriginKind::Deterministic => "deterministic",
            OriginKind::Inferred => "inferred",
            OriginKind::UserConfirmed => "user_confirmed",
            OriginKind::AgentContributed => "agent_contributed",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "explicit" => Some(Self::Explicit),
            "deterministic" => Some(Self::Deterministic),
            "inferred" => Some(Self::Inferred),
            "user_confirmed" => Some(Self::UserConfirmed),
            "agent_contributed" => Some(Self::AgentContributed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectStatus {
    Active,
    Superseded,
    Rejected,
    Failed,
}

impl ObjectStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            ObjectStatus::Active => "active",
            ObjectStatus::Superseded => "superseded",
            ObjectStatus::Rejected => "rejected",
            ObjectStatus::Failed => "failed",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "active" => Some(Self::Active),
            "superseded" => Some(Self::Superseded),
            "rejected" => Some(Self::Rejected),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScopeType {
    Artifact,
    Segment,
    Global,
}

impl ScopeType {
    pub fn as_str(&self) -> &'static str {
        match self {
            ScopeType::Artifact => "artifact",
            ScopeType::Segment => "segment",
            ScopeType::Global => "global",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "artifact" => Some(Self::Artifact),
            "segment" => Some(Self::Segment),
            "global" => Some(Self::Global),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// "New" structs — data needed to create one row, minus server-set fields
// ---------------------------------------------------------------------------

/// Data required to create the relational metadata row for one copied import
/// payload object.
#[derive(Debug)]
pub struct NewImportObjectRef {
    pub object_id: String,
    pub payload_format: PayloadFormat,
    pub mime_type: String,
    pub size_bytes: i64,
    /// SHA-256 hex digest. Unique constraint enforces payload-level deduplication.
    pub sha256: String,
    /// Object-store metadata for the copied raw payload.
    pub stored_object: StoredObject,
}

/// Data required to create one oa_import row.
#[derive(Debug)]
pub struct NewImport {
    pub import_id: String,
    pub source_type: SourceType,
    pub import_status: ImportStatus,
    /// FK to the payload object-reference row. Must be inserted before the
    /// import row.
    pub payload_object_id: String,
    /// Original filename from the upload, nullable in DDL.
    pub source_filename: Option<String>,
    /// SHA-256 hex digest of the raw source bytes. NOT NULL in DDL.
    pub source_content_hash: String,
    /// Best-effort conversation count at intake time. DDL DEFAULT 0 NOT NULL.
    pub conversation_count_detected: i32,
}

/// Data required to create one oa_artifact row.
#[derive(Debug)]
pub struct NewArtifact {
    pub artifact_id: String,
    /// FK to oa_import
    pub import_id: String,
    pub artifact_class: ArtifactClass,
    pub source_type: SourceType,
    pub artifact_status: ArtifactStatus,
    pub enrichment_status: EnrichmentStatus,
    /// Source-native conversation identifier, nullable in DDL.
    pub source_conversation_key: Option<String>,
    /// Application-computed per-conversation hash. NOT NULL + unique constraint.
    pub source_conversation_hash: String,
    pub title: Option<String>,
    /// Timestamp from the source export, nullable in DDL.
    pub created_at_source: Option<SourceTimestamp>,
    /// Nullable in DDL.
    pub started_at: Option<SourceTimestamp>,
    /// Nullable in DDL. Must be >= started_at when both are present (DDL CHECK).
    pub ended_at: Option<SourceTimestamp>,
    pub primary_language: Option<String>,
    /// Identifies the hash algorithm and normalization basis. NOT NULL.
    pub content_hash_version: String,
    /// JSON array, e.g. `["messages","text","participants","timestamps"]`. NOT NULL in DDL.
    pub content_facets_json: String,
    pub normalization_version: String,
}

/// Data required to create one oa_conversation_participant row.
#[derive(Debug)]
pub struct NewParticipant {
    pub participant_id: String,
    /// FK to oa_artifact
    pub artifact_id: String,
    pub participant_role: ParticipantRole,
    pub display_name: Option<String>,
    pub provider_name: Option<String>,
    pub model_name: Option<String>,
    pub source_participant_key: Option<String>,
    /// Zero-based ordering within the artifact. Unique per (artifact_id, sequence_no).
    pub sequence_no: i32,
}

/// Data required to create one oa_segment row.
///
/// For slice-one `message` segments `text_content` and `text_content_hash` are
/// always provided. The DDL allows them to be NULL for non-message types but
/// enforces `text_content IS NOT NULL` for `message` via CHECK constraint.
#[derive(Debug)]
pub struct NewSegment {
    pub segment_id: String,
    /// FK to oa_artifact
    pub artifact_id: String,
    /// FK to oa_conversation_participant, nullable in DDL.
    pub participant_id: Option<String>,
    pub segment_type: SegmentType,
    pub source_segment_key: Option<String>,
    /// Self-FK, nullable in DDL.
    pub parent_segment_id: Option<String>,
    /// Zero-based ordering. Unique per (artifact_id, sequence_no, segment_type).
    pub sequence_no: i32,
    /// Timestamp from the source export, nullable in DDL.
    pub created_at_source: Option<SourceTimestamp>,
    pub text_content: String,
    pub text_content_hash: String,
    /// JSON locator, nullable in DDL; must be valid JSON when present (DDL CHECK).
    pub locator_json: Option<String>,
    pub visibility_status: VisibilityStatus,
    /// JSON blob recording skipped non-text content. Must be valid JSON when present.
    pub unsupported_content_json: Option<String>,
}

/// Data required to create one imported-note property row.
#[derive(Debug, Clone)]
pub struct NewImportedNoteProperty {
    pub imported_note_property_id: String,
    pub artifact_id: String,
    pub property_key: String,
    pub value_kind: ImportedNotePropertyValueKind,
    pub value_text: Option<String>,
    pub value_json: String,
    pub sequence_no: i32,
}

/// Data required to create one imported-note tag row.
#[derive(Debug, Clone)]
pub struct NewImportedNoteTag {
    pub imported_note_tag_id: String,
    pub artifact_id: String,
    pub raw_tag: String,
    pub normalized_tag: String,
    pub tag_path: String,
    pub source_kind: ImportedNoteTagSourceKind,
    pub sequence_no: i32,
}

/// Data required to create one imported-note alias row.
#[derive(Debug, Clone)]
pub struct NewImportedNoteAlias {
    pub imported_note_alias_id: String,
    pub artifact_id: String,
    pub alias_text: String,
    pub normalized_alias: String,
    pub sequence_no: i32,
}

/// Data required to create one imported-note link row.
#[derive(Debug, Clone)]
pub struct NewImportedNoteLink {
    pub imported_note_link_id: String,
    pub artifact_id: String,
    pub source_segment_id: Option<String>,
    pub link_kind: ImportedNoteLinkKind,
    pub target_kind: ImportedNoteLinkTargetKind,
    pub raw_target: String,
    pub normalized_target: Option<String>,
    pub display_text: Option<String>,
    pub target_path: Option<String>,
    pub target_heading: Option<String>,
    pub target_block: Option<String>,
    pub external_url: Option<String>,
    pub resolved_artifact_id: Option<String>,
    pub resolution_status: ImportedNoteLinkResolutionStatus,
    pub locator_json: Option<String>,
    pub sequence_no: i32,
}

#[derive(Debug, Clone, Default)]
pub struct ImportedNoteMetadataWriteSet {
    pub properties: Vec<NewImportedNoteProperty>,
    pub tags: Vec<NewImportedNoteTag>,
    pub aliases: Vec<NewImportedNoteAlias>,
    pub links: Vec<NewImportedNoteLink>,
}

/// Data required to create one oa_enrichment_job row.
#[derive(Debug, Clone)]
pub struct NewEnrichmentJob {
    pub job_id: String,
    /// Optional FK to oa_artifact; `None` for global object-level jobs.
    pub artifact_id: Option<String>,
    pub job_type: JobType,
    pub enrichment_tier: EnrichmentTier,
    pub spawned_by_job_id: Option<String>,
    pub job_status: JobStatus,
    /// DDL DEFAULT 3. Must be > 0 (DDL CHECK).
    pub max_attempts: i32,
    /// DDL DEFAULT 100. Must be >= 0 (DDL CHECK).
    pub priority_no: i32,
    /// Required model capabilities for this job, stored as a JSON array.
    pub required_capabilities: Vec<String>,
    /// Self-contained JSON payload for future out-of-process execution. NOT NULL in DDL.
    pub payload_json: String,
}

/// Data required to persist one in-flight provider batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEnrichmentBatch {
    pub provider_batch_id: String,
    pub provider_name: String,
    pub stage_name: String,
    pub phase_name: String,
    pub owner_worker_id: String,
    pub context_json: Option<String>,
}

/// Durable view of one in-flight provider batch and its claimed jobs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedEnrichmentBatch {
    pub provider_batch_id: String,
    pub provider_name: String,
    pub stage_name: String,
    pub phase_name: String,
    pub owner_worker_id: String,
    pub context_json: Option<String>,
    pub jobs: Vec<ClaimedJob>,
}

/// Data required to create one oa_derivation_run row.
#[derive(Debug, Clone)]
pub struct NewDerivationRun {
    pub derivation_run_id: String,
    /// Optional FK to oa_artifact; `None` for global derivation/writeback runs.
    pub artifact_id: Option<String>,
    pub job_id: Option<String>,
    pub run_type: DerivationRunType,
    pub pipeline_name: String,
    pub pipeline_version: String,
    pub provider_name: Option<String>,
    pub model_name: Option<String>,
    pub prompt_version: Option<String>,
    pub run_status: DerivationRunStatus,
    pub input_scope_type: InputScopeType,
    pub input_scope_json: String,
    pub started_at: SourceTimestamp,
    pub completed_at: Option<SourceTimestamp>,
    pub error_message: Option<String>,
}

/// Many-to-many evidence/provenance record linking a derived object (such as a
/// canonical global entity) to a supporting artifact and derivation run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewObjectSupport {
    pub support_id: String,
    pub derived_object_id: String,
    pub artifact_id: String,
    pub derivation_run_id: String,
    pub segment_id: Option<String>,
    pub origin_kind: OriginKind,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ClassificationTag {
    pub classification_type: String,
    pub classification_value: String,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct SummaryObjectJson {
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub dossier: Option<DossierObjectJson>,
    pub summary_kind: Option<String>,
    pub summary_version: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub classifications: Vec<ClassificationTag>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct DossierObjectJson {
    pub candidate_key: String,
    pub title: String,
    pub body_text: String,
    pub consolidation_fingerprint: String,
    pub source_memory_ids: Vec<String>,
    pub supported_memory_ids: Vec<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct MemoryObjectJson {
    #[serde(default)]
    pub candidate_key: String,
    pub memory_type: String,
    pub memory_scope: ScopeType,
    pub memory_scope_value: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct EntityObjectJson {
    pub entity_type: String,
    #[serde(default)]
    pub candidate_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DerivedObjectPayload {
    Summary {
        title: Option<String>,
        body_text: String,
        object_json: Option<SummaryObjectJson>,
    },
    Memory {
        title: Option<String>,
        body_text: String,
        object_json: MemoryObjectJson,
    },
    Entity {
        title: Option<String>,
        body_text: String,
        object_json: EntityObjectJson,
    },
}

impl DerivedObjectPayload {
    pub fn derived_object_type(&self) -> DerivedObjectType {
        match self {
            DerivedObjectPayload::Summary { .. } => DerivedObjectType::Summary,
            DerivedObjectPayload::Memory { .. } => DerivedObjectType::Memory,
            DerivedObjectPayload::Entity { .. } => DerivedObjectType::Entity,
        }
    }

    pub fn title(&self) -> Option<&str> {
        match self {
            DerivedObjectPayload::Summary { title, .. }
            | DerivedObjectPayload::Memory { title, .. }
            | DerivedObjectPayload::Entity { title, .. } => title.as_deref(),
        }
    }

    pub fn body_text(&self) -> Option<&str> {
        match self {
            DerivedObjectPayload::Summary { body_text, .. }
            | DerivedObjectPayload::Memory { body_text, .. }
            | DerivedObjectPayload::Entity { body_text, .. } => Some(body_text.as_str()),
        }
    }

    pub fn object_json(&self) -> Option<String> {
        match self {
            DerivedObjectPayload::Summary { object_json, .. } => object_json
                .as_ref()
                .map(|value| serde_json::to_string(value).expect("summary payload serializable")),
            DerivedObjectPayload::Memory { object_json, .. } => {
                Some(serde_json::to_string(object_json).expect("memory payload serializable"))
            }
            DerivedObjectPayload::Entity { object_json, .. } => {
                Some(serde_json::to_string(object_json).expect("entity payload serializable"))
            }
        }
    }

    pub fn classifications(&self) -> &[ClassificationTag] {
        match self {
            DerivedObjectPayload::Summary {
                object_json: Some(json),
                ..
            } => &json.classifications,
            _ => &[],
        }
    }

    pub fn embedding_text(&self) -> Option<String> {
        if !self.derived_object_type().supports_embeddings() {
            return None;
        }

        let title = self
            .title()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let body = self
            .body_text()
            .map(str::trim)
            .filter(|value| !value.is_empty());

        match (title, body) {
            (Some(title), Some(body)) => Some(format!("{title}\n\n{body}")),
            (Some(title), None) => Some(title.to_string()),
            (None, Some(body)) => Some(body.to_string()),
            (None, None) => None,
        }
    }
}

/// Data required to create one oa_derived_object row.
#[derive(Debug, Clone, PartialEq)]
pub struct NewDerivedObject {
    pub derived_object_id: String,
    /// Optional FK to oa_artifact; `None` for `ScopeType::Global` canonical objects.
    pub artifact_id: Option<String>,
    pub derivation_run_id: String,
    pub origin_kind: OriginKind,
    pub object_status: ObjectStatus,
    pub confidence_score: Option<f64>,
    pub confidence_label: Option<String>,
    pub scope_type: ScopeType,
    pub scope_id: String,
    /// Optional real-world factual validity window (distinct from DB revision state).
    pub valid_from: Option<SourceTimestamp>,
    pub valid_to: Option<SourceTimestamp>,
    pub payload: DerivedObjectPayload,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewDerivedObjectEmbedding {
    pub derived_object_id: String,
    pub artifact_id: Option<String>,
    pub scope_type: ScopeType,
    pub derived_object_type: DerivedObjectType,
    pub provider_name: String,
    pub model_name: String,
    pub content_text_hash: String,
    pub embedding: Vec<f32>,
}

// ---------------------------------------------------------------------------
// Job payload contract
// ---------------------------------------------------------------------------

/// Sequence-scoped work unit for extraction chunking.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ConversationWindowRef {
    pub window_id: String,
    pub label: String,
    pub start_sequence_no: i32,
    pub end_sequence_no: i32,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct SegmentSpanRef {
    pub start_sequence_no: i32,
    pub end_sequence_no: i32,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct TopicThreadRef {
    pub thread_id: String,
    pub label: String,
    pub summary: String,
    pub confidence_label: String,
    pub spans: Vec<SegmentSpanRef>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct ArtifactExtractPayload {
    pub schema_version: String,
    pub artifact_id: String,
    pub import_id: String,
    pub source_type: String,
    #[serde(default)]
    pub imported_note_metadata: Option<ImportedNoteMetadata>,
    #[serde(default)]
    pub conversation_windows: Vec<ConversationWindowRef>,
    #[serde(default)]
    pub topic_threads: Vec<TopicThreadRef>,
}

impl ArtifactExtractPayload {
    pub fn new_v1(
        artifact_id: &str,
        import_id: &str,
        source_type: SourceType,
        imported_note_metadata: Option<ImportedNoteMetadata>,
        conversation_windows: Vec<ConversationWindowRef>,
        topic_threads: Vec<TopicThreadRef>,
    ) -> Self {
        Self {
            schema_version: "1".to_string(),
            artifact_id: artifact_id.to_string(),
            import_id: import_id.to_string(),
            source_type: source_type.as_str().to_string(),
            imported_note_metadata,
            conversation_windows,
            topic_threads,
        }
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("ArtifactExtractPayload is always serializable")
    }

    pub fn from_json(json: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(json)
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ObjectReconcilePayload {
    pub schema_version: String,
    pub derived_object_id: String,
    #[serde(default)]
    pub artifact_id: Option<String>,
    pub derived_object_type: DerivedObjectType,
}

impl ObjectReconcilePayload {
    pub fn new_v1(
        derived_object_id: &str,
        artifact_id: Option<&str>,
        derived_object_type: DerivedObjectType,
    ) -> Self {
        Self {
            schema_version: "1".to_string(),
            derived_object_id: derived_object_id.to_string(),
            artifact_id: artifact_id.map(str::to_string),
            derived_object_type,
        }
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("ObjectReconcilePayload is serializable")
    }

    pub fn from_json(json: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(json)
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ArtifactReconcilePayload {
    pub schema_version: String,
    pub artifact_id: String,
    pub import_id: String,
    pub source_type: String,
    pub extraction_result_id: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct DerivedObjectEmbeddingItem {
    pub derived_object_id: String,
    #[serde(default)]
    pub artifact_id: Option<String>,
    #[serde(default = "default_artifact_scope_type")]
    pub scope_type: ScopeType,
    pub derived_object_type: String,
    pub title: Option<String>,
    pub body_text: String,
}

fn default_artifact_scope_type() -> ScopeType {
    ScopeType::Artifact
}

impl DerivedObjectEmbeddingItem {
    pub fn text_for_embedding(&self) -> String {
        match self
            .title
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            Some(title) => format!("{title}\n\n{}", self.body_text.trim()),
            None => self.body_text.trim().to_string(),
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct DerivedObjectEmbeddingPayload {
    pub schema_version: String,
    #[serde(default)]
    pub artifact_id: Option<String>,
    pub objects: Vec<DerivedObjectEmbeddingItem>,
}

impl DerivedObjectEmbeddingPayload {
    pub fn new_v1(artifact_id: Option<&str>, objects: Vec<DerivedObjectEmbeddingItem>) -> Self {
        Self {
            schema_version: "1".to_string(),
            artifact_id: artifact_id.map(str::to_string),
            objects,
        }
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("DerivedObjectEmbeddingPayload is serializable")
    }

    pub fn from_json(json: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(json)
    }
}

impl ArtifactReconcilePayload {
    pub fn new_v1(
        artifact_id: &str,
        import_id: &str,
        source_type: SourceType,
        extraction_result_id: &str,
    ) -> Self {
        Self {
            schema_version: "1".to_string(),
            artifact_id: artifact_id.to_string(),
            import_id: import_id.to_string(),
            source_type: source_type.as_str().to_string(),
            extraction_result_id: extraction_result_id.to_string(),
        }
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("ArtifactReconcilePayload is always serializable")
    }

    pub fn from_json(json: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(json)
    }
}

// ---------------------------------------------------------------------------
// Worker-facing read types
// ---------------------------------------------------------------------------

/// A job that has been successfully claimed by a worker.
///
/// Returned by `claim_next_job`. Contains everything the worker needs to
/// execute the job without querying additional tables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedJob {
    pub job_id: String,
    pub artifact_id: Option<String>,
    pub job_type: JobType,
    pub enrichment_tier: EnrichmentTier,
    pub spawned_by_job_id: Option<String>,
    pub attempt_count: i32,
    pub max_attempts: i32,
    pub required_capabilities: Vec<String>,
    pub payload_json: String,
}

/// Outcome of a `mark_job_retryable` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryOutcome {
    /// Job was marked retryable and will be re-claimable after the backoff delay.
    Retried,
    /// `attempt_count >= max_attempts`: job was terminally failed instead.
    RetriesExhausted,
}

/// Narrow read-model row for `GET /artifacts`.
#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq)]
pub struct ArtifactListItem {
    pub artifact_id: String,
    pub title: Option<String>,
    pub note_path: Option<String>,
    pub source_type: String,
    pub created_at_source: Option<String>,
    pub captured_at: String,
    pub enrichment_status: EnrichmentStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ArtifactSourceCount {
    pub source_type: SourceType,
    pub count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub earliest_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_captured_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ArtifactEnrichmentCount {
    pub enrichment_status: EnrichmentStatus,
    pub count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct EnrichmentJobCount {
    pub job_status: JobStatus,
    pub count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ArchiveStatusSnapshot {
    pub artifact_count: usize,
    pub artifacts_by_source: Vec<ArtifactSourceCount>,
    pub artifacts_by_enrichment_status: Vec<ArtifactEnrichmentCount>,
    pub jobs_by_status: Vec<EnrichmentJobCount>,
}

#[derive(Debug, Clone, Default)]
pub struct ArtifactListFilters {
    pub source_type: Option<SourceType>,
    pub enrichment_status: Option<EnrichmentStatus>,
    pub tag: Option<String>,
    pub alias: Option<String>,
    pub path_prefix: Option<String>,
    pub captured_after: Option<String>,
    pub captured_before: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq)]
pub struct TimelineEntry {
    pub artifact_id: String,
    pub title: Option<String>,
    pub note_path: Option<String>,
    pub source_type: String,
    pub created_at_source: Option<String>,
    pub captured_at: String,
    pub enrichment_status: String,
    pub summary_snippet: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct TimelineFilters {
    pub keyword: Option<String>,
    pub source_type: Option<SourceType>,
    pub tag: Option<String>,
    pub path_prefix: Option<String>,
}

/// Worker-facing artifact metadata assembled from canonical relational rows.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct LoadedArtifactRecord {
    pub artifact_id: String,
    pub import_id: Option<String>,
    pub artifact_class: ArtifactClass,
    pub source_type: SourceType,
    pub title: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct LoadedParticipant {
    pub participant_id: String,
    pub participant_role: ParticipantRole,
    pub display_name: Option<String>,
    pub external_id: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct LoadedSegment {
    pub segment_id: String,
    pub participant_id: Option<String>,
    pub participant_role: Option<ParticipantRole>,
    pub sequence_no: i32,
    pub text_content: String,
    pub created_at_source: Option<SourceTimestamp>,
    pub visibility_status: VisibilityStatus,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct ImportedNotePropertyRecord {
    pub property_key: String,
    pub value_kind: ImportedNotePropertyValueKind,
    pub value_text: Option<String>,
    pub value_json: serde_json::Value,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ImportedNoteTagRecord {
    pub raw_tag: String,
    pub normalized_tag: String,
    pub tag_path: String,
    pub source_kind: ImportedNoteTagSourceKind,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ImportedNoteAliasRecord {
    pub alias_text: String,
    pub normalized_alias: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ImportedNoteLinkRecord {
    pub imported_note_link_id: String,
    pub source_segment_id: Option<String>,
    pub link_kind: ImportedNoteLinkKind,
    pub target_kind: ImportedNoteLinkTargetKind,
    pub raw_target: String,
    pub normalized_target: Option<String>,
    pub display_text: Option<String>,
    pub target_path: Option<String>,
    pub target_heading: Option<String>,
    pub target_block: Option<String>,
    pub external_url: Option<String>,
    pub resolved_artifact_id: Option<String>,
    pub resolution_status: ImportedNoteLinkResolutionStatus,
    pub locator_json: Option<String>,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct ImportedNoteMetadata {
    pub note_path: Option<String>,
    pub properties: Vec<ImportedNotePropertyRecord>,
    pub tags: Vec<ImportedNoteTagRecord>,
    pub aliases: Vec<ImportedNoteAliasRecord>,
    pub outbound_links: Vec<ImportedNoteLinkRecord>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ArtifactLinkRecord {
    pub artifact_link_id: String,
    pub source_artifact_id: String,
    pub source_title: Option<String>,
    pub source_note_path: Option<String>,
    pub target_artifact_id: String,
    pub target_title: Option<String>,
    pub target_note_path: Option<String>,
    pub link_type: ArtifactLinkType,
    pub link_value: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct LoadedArtifactForEnrichment {
    pub artifact: LoadedArtifactRecord,
    pub participants: Vec<LoadedParticipant>,
    pub segments: Vec<LoadedSegment>,
    pub imported_note_metadata: ImportedNoteMetadata,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct CandidateEntity {
    pub entity_key: String,
    pub display_name: String,
    pub entity_type: String,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct CandidateRelationship {
    pub relationship_type: String,
    pub subject_key: String,
    pub object_key: String,
    pub title: Option<String>,
    pub body_text: String,
    pub confidence_label: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ExtractedClassification {
    pub title: Option<String>,
    pub body_text: Option<String>,
    pub classification_type: String,
    pub classification_value: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ExtractedMemory {
    #[serde(default)]
    pub candidate_key: String,
    pub title: Option<String>,
    pub body_text: String,
    pub memory_type: String,
    pub memory_scope: ScopeType,
    pub memory_scope_value: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct RetrievalIntent {
    pub intent_id: String,
    pub question: String,
    pub query_text: String,
    pub intent_type: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ArtifactExtractionResult {
    pub extraction_result_id: String,
    pub artifact_id: String,
    pub job_id: String,
    pub pipeline_name: String,
    pub pipeline_version: String,
    pub summary_title: Option<String>,
    pub summary_body_text: String,
    pub classifications: Vec<ExtractedClassification>,
    pub memories: Vec<ExtractedMemory>,
    pub entities: Vec<CandidateEntity>,
    pub relationships: Vec<CandidateRelationship>,
    pub status: String,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct RetrievedContextItem {
    pub item_type: String,
    pub object_id: String,
    pub artifact_id: String,
    pub title: Option<String>,
    pub body_text: Option<String>,
    pub supporting_segment_ids: Vec<String>,
    pub retrieval_reason: String,
    pub matched_fields: Vec<String>,
    pub rank_score: i32,
}

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReconciliationDecisionKind {
    CreateNew,
    #[serde(alias = "strengthen_existing")]
    AttachToExisting,
    SupersedeExisting,
    ContradictsExisting,
    InsufficientEvidence,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ReconciliationDecision {
    pub reconciliation_decision_id: String,
    pub artifact_id: String,
    pub job_id: String,
    pub extraction_result_id: String,
    pub pipeline_name: String,
    pub pipeline_version: String,
    pub decision_kind: ReconciliationDecisionKind,
    pub target_kind: String,
    pub target_key: String,
    pub matched_object_id: Option<String>,
    pub rationale: String,
    pub status: String,
    pub error_message: Option<String>,
}

#[cfg(test)]
mod source_type_serde_tests {
    use super::SourceType;
    #[test]
    fn canonical_source_types_round_trip() {
        use SourceType::*;
        for variant in [
            ChatGptExport,
            ClaudeExport,
            GrokExport,
            GeminiTakeout,
            TextFile,
            MarkdownFile,
            ObsidianVault,
            McpLive,
        ] {
            let value = serde_json::to_value(variant).unwrap();
            assert_eq!(value, serde_json::Value::String(variant.as_str().into()));
            assert_eq!(
                serde_json::from_value::<SourceType>(value).unwrap(),
                variant
            );
        }
    }
}
