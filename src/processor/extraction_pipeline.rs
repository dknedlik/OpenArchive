use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::domain::ParticipantRole;
use crate::storage::types::ScopeType;

use super::pipeline::{
    build_truncation_retry_prompt, canonicalize_entity_type, cleanup_artifact_processor_output,
    normalize_candidate_key_text, normalize_optional_text,
};
use super::*;

pub(crate) const EXTRACTION_PIPELINE_PROMPT_VERSION: &str = "extraction-pipeline-v2";

pub(crate) struct ExtractionPipelineProcessor {
    pub(crate) client: Arc<dyn InferenceClient>,
    pub(crate) model: String,
    pub(crate) max_output_tokens: Option<u32>,
    pub(crate) repair_max_output_tokens: Option<u32>,
    pub(crate) pipeline_name: &'static str,
    pub(crate) provider_name: &'static str,
}

impl ArtifactProcessor for ExtractionPipelineProcessor {
    fn process(
        &self,
        input: &ArtifactProcessorInput,
    ) -> Result<ArtifactProcessorOutput, ProcessorError> {
        validate_input(input)?;
        let user_prompt = build_extraction_user_prompt(input)?;
        match self.extract_once(input, &user_prompt, self.max_output_tokens) {
            Ok(output) => Ok(output),
            Err(error) if should_retry_with_repair(&error) => {
                let prompt = build_repair_prompt(&user_prompt, &error);
                self.extract_once(input, &prompt, self.repair_max_output_tokens)
            }
            Err(error @ ProcessorError::TruncatedInferenceOutput { .. }) => {
                if matches!((self.max_output_tokens, self.repair_max_output_tokens), (Some(initial), Some(repair)) if repair > initial)
                {
                    let prompt = build_truncation_retry_prompt(&user_prompt, &error);
                    self.extract_once(input, &prompt, self.repair_max_output_tokens)
                } else {
                    Err(error)
                }
            }
            Err(error) => Err(error),
        }
    }
}

impl ExtractionPipelineProcessor {
    fn extract_once(
        &self,
        input: &ArtifactProcessorInput,
        user_prompt: &str,
        max_tokens: Option<u32>,
    ) -> Result<ArtifactProcessorOutput, ProcessorError> {
        let schema = extraction_output_schema_wrapper();
        let result = match max_tokens {
            Some(max_tokens) => self.client.complete_json_with_max_output_tokens_override(
                &self.model,
                extraction_system_prompt(),
                user_prompt,
                &schema,
                max_tokens,
            )?,
            None => self.client.complete_json(
                &self.model,
                extraction_system_prompt(),
                user_prompt,
                &schema,
            )?,
        };
        finalize_extraction_output(
            input,
            &result.output_text,
            result.usage,
            self.pipeline_name,
            self.provider_name,
            &self.model,
        )
    }
}

pub(crate) struct SequentialArtifactBatchProcessor {
    processor: Box<dyn ArtifactProcessor>,
    max_batch_jobs: usize,
    max_batch_bytes: usize,
}

impl SequentialArtifactBatchProcessor {
    pub(crate) fn new(
        processor: Box<dyn ArtifactProcessor>,
        max_batch_jobs: usize,
        max_batch_bytes: usize,
    ) -> Self {
        Self {
            processor,
            max_batch_jobs,
            max_batch_bytes,
        }
    }
}

impl ArtifactBatchProcessor for SequentialArtifactBatchProcessor {
    fn max_batch_jobs(&self) -> usize {
        self.max_batch_jobs
    }

    fn max_batch_bytes(&self) -> usize {
        self.max_batch_bytes
    }

    fn can_process(&self, _input: &ArtifactProcessorInput) -> bool {
        true
    }

    fn estimate_size_bytes(&self, input: &ArtifactProcessorInput) -> Result<usize, ProcessorError> {
        let metadata_bytes = input.title.as_deref().unwrap_or_default().len()
            + input.source_type.as_str().len()
            + input.artifact_class.as_str().len();
        let participant_bytes = input
            .participants
            .iter()
            .map(|participant| {
                participant.participant_id.len()
                    + participant
                        .display_name
                        .as_deref()
                        .unwrap_or_default()
                        .len()
                    + participant.external_id.as_deref().unwrap_or_default().len()
            })
            .sum::<usize>();
        let segment_bytes = input
            .segments
            .iter()
            .map(|segment| segment.text_content.len() + segment.segment_id.len())
            .sum::<usize>();
        Ok(metadata_bytes + participant_bytes + segment_bytes)
    }

    fn process_batch(
        &self,
        inputs: &[ArtifactProcessorInput],
    ) -> Vec<Result<ArtifactProcessorOutput, ProcessorError>> {
        inputs
            .iter()
            .map(|input| self.processor.process(input))
            .collect()
    }
}

fn estimate_importance_score(output: &ArtifactProcessorOutput) -> u8 {
    if output.memories.is_empty()
        && output.entities.is_empty()
        && output.relationships.is_empty()
        && output.classifications.is_empty()
    {
        return 2;
    }
    if output.memories.iter().any(|memory| {
        matches!(
            memory.memory_type.as_str(),
            "personal_fact" | "ongoing_state"
        )
    }) {
        return 7;
    }
    if output.memories.len() >= 4 || !output.relationships.is_empty() {
        return 6;
    }
    5
}

pub(crate) fn build_extraction_user_prompt(
    input: &ArtifactProcessorInput,
) -> Result<String, ProcessorError> {
    #[derive(Serialize)]
    struct PromptParticipant<'a> {
        participant_id: &'a str,
        participant_role: &'static str,
        display_name: Option<&'a str>,
        external_id: Option<&'a str>,
    }

    let participant_json = if input.participants.is_empty() {
        String::new()
    } else {
        let participants = input
            .participants
            .iter()
            .map(|participant| PromptParticipant {
                participant_id: &participant.participant_id,
                participant_role: participant_role_label(participant.participant_role),
                display_name: participant.display_name.as_deref(),
                external_id: participant.external_id.as_deref(),
            })
            .collect::<Vec<_>>();
        format!(
            "\nParticipants:\n{}\n",
            serde_json::to_string_pretty(&participants)
                .map_err(|source| ProcessorError::SerializePrompt { source })?
        )
    };

    let imported_note_metadata_json = input
        .imported_note_metadata
        .as_ref()
        .map(serde_json::to_string_pretty)
        .transpose()
        .map_err(|source| ProcessorError::SerializePrompt { source })?;
    let imported_note_metadata_section = imported_note_metadata_json
        .map(|json| format!("\nImported note metadata:\n{json}\n"))
        .unwrap_or_default();

    Ok(format!(
        "Artifact metadata:
- artifact_id: {}
- source_type: {}
- artifact_class: {}
- title: {}
{}{}
Artifact content:
{}",
        input.artifact_id,
        input.source_type.as_str(),
        input.artifact_class.as_str(),
        input.title.as_deref().unwrap_or(""),
        participant_json,
        imported_note_metadata_section,
        render_artifact_text(input),
    ))
}

fn participant_role_label(role: ParticipantRole) -> &'static str {
    match role {
        ParticipantRole::User => "user",
        ParticipantRole::Assistant => "assistant",
        ParticipantRole::System => "system",
        ParticipantRole::Tool => "tool",
        ParticipantRole::Unknown => "unknown",
    }
}

fn render_artifact_text(input: &ArtifactProcessorInput) -> String {
    let participants: HashMap<&str, (&str, &str)> = input
        .participants
        .iter()
        .map(|participant| {
            (
                participant.participant_id.as_str(),
                (
                    participant.display_name.as_deref().unwrap_or_default(),
                    participant_role_label(participant.participant_role),
                ),
            )
        })
        .collect();

    let mut lines = Vec::with_capacity(input.segments.len());
    for segment in &input.segments {
        let mut prefix = None;
        if let Some(participant_id) = segment.participant_id.as_deref() {
            if let Some((display_name, role)) = participants.get(participant_id) {
                prefix = Some(if display_name.is_empty() {
                    format!("[{}]", role)
                } else {
                    format!("[{} | {}]", display_name, role)
                });
            }
        }
        if prefix.is_none() {
            prefix = segment
                .participant_role
                .map(participant_role_label)
                .map(|role| format!("[{}]", role));
        }

        let text = segment.text_content.trim();
        if text.is_empty() {
            continue;
        }
        lines.push(match prefix {
            Some(prefix) => format!("{prefix} {text}"),
            None => text.to_string(),
        });
    }
    lines.join("\n\n")
}

pub(crate) fn extraction_system_prompt() -> &'static str {
    "You are OpenArchive's extraction engine. Return valid JSON matching the schema only; use empty arrays for empty sections. Be accurate and conservative, add no unsupported claims, and use no segment references or citations. Prefer fewer high-value extractions. Keep memories durable, user- or project-specific, and non-overlapping; merge repetitions. Do NOT extract general world knowledge, textbook definitions, generic coding/OS explanations, or encyclopedic answers from assistant replies as memories — leave memories empty if a chat is purely general Q&A. Reserve memory_type=reference strictly for personal or project-specific references (internal systems, architectures, URLs, configs, or policies the user relies on). For reference documents, retain principle or policy level memories and important named systems or technologies rather than section details. Prefer product and feature level entities over UI labels, file paths, directories, commands, speaker placeholders, or abstract concepts. For every entity, write a concise 1-sentence canonical description without mentioning 'this artifact' or 'this conversation'. Include relationships only when explicit between retained entities. Never invent entities from summaries. Use memory_type values personal_fact, preference, project_fact, ongoing_state, reference, or decision. Set every memory_scope to artifact and memory_scope_value to the artifact_id. Use canonical entity_type values from the schema."
}

pub(crate) fn extraction_output_schema_wrapper() -> serde_json::Value {
    json!({"type":"json_schema", "name":"openarchive_extraction", "strict":true, "schema":extraction_output_schema()})
}

pub(crate) fn finalize_extraction_output(
    input: &ArtifactProcessorInput,
    output_text: &str,
    usage: Option<InferenceUsage>,
    pipeline_name: &str,
    provider_name: &str,
    model_name: &str,
) -> Result<ArtifactProcessorOutput, ProcessorError> {
    let output = parse_extraction_pipeline_output(input, output_text)
        .map_err(|err| attach_output_preview(err, output_text))?;
    let output = cleanup_artifact_processor_output(output);
    Ok(ArtifactProcessorOutput {
        pipeline_name: pipeline_name.to_string(),
        pipeline_version: "v2".to_string(),
        provider_name: Some(provider_name.to_string()),
        model_name: Some(model_name.to_string()),
        prompt_version: Some(EXTRACTION_PIPELINE_PROMPT_VERSION.to_string()),
        usage,
        importance_score: estimate_importance_score(&output),
        ..output
    })
}

pub(crate) fn extraction_output_schema() -> serde_json::Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": [
            "summary",
            "classifications",
            "memories",
            "entities",
            "relationships"
        ],
        "properties": {
            "summary": {
                "type": "object",
                "additionalProperties": false,
                "required": ["title", "body_text"],
                "properties": {
                    "title": { "type": "string" },
                    "body_text": { "type": "string" }
                }
            },
            "classifications": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["label", "classification_type"],
                    "properties": {
                        "label": { "type": "string" },
                        "classification_type": { "type": "string" }
                    }
                }
            },
            "memories": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": [
                        "title",
                        "body_text",
                        "memory_type",
                        "memory_scope",
                        "memory_scope_value"
                    ],
                    "properties": {
                        "title": { "type": "string" },
                        "body_text": { "type": "string" },
                        "memory_type": {
                            "type": "string",
                            "enum": [
                                "personal_fact",
                                "preference",
                                "project_fact",
                                "ongoing_state",
                                "reference",
                                "decision"
                            ]
                        },
                        "memory_scope": {
                            "type": "string",
                            "enum": ["artifact"]
                        },
                        "memory_scope_value": { "type": "string" }
                    }
                }
            },
            "entities": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["display_name", "entity_type", "description"],
                    "properties": {
                        "display_name": { "type": "string" },
                        "entity_type": { "type": "string", "enum": ["person", "organization", "project", "system", "technology", "concept", "location", "product", "health", "event"] },
                        "description": { "type": "string" }
                    }
                }
            },
            "relationships": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": [
                        "relationship_type",
                        "subject_name",
                        "object_name",
                        "title",
                        "body_text"
                    ],
                    "properties": {
                        "relationship_type": { "type": "string" },
                        "subject_name": { "type": "string" },
                        "object_name": { "type": "string" },
                        "title": { "type": "string" },
                        "body_text": { "type": "string" }
                    }
                }
            }
        }
    })
}

#[derive(Debug, Deserialize)]
struct RedesignStage2Output {
    summary: RedesignSummary,
    classifications: Vec<RedesignClassification>,
    memories: Vec<RedesignMemory>,
    entities: Vec<RedesignEntity>,
    relationships: Vec<RedesignRelationship>,
}

#[derive(Debug, Deserialize)]
struct RedesignSummary {
    title: String,
    body_text: String,
}

#[derive(Debug, Deserialize)]
struct RedesignClassification {
    label: String,
    classification_type: String,
}

#[derive(Debug, Deserialize)]
struct RedesignMemory {
    title: String,
    body_text: String,
    memory_type: String,
    memory_scope: String,
    #[allow(dead_code)]
    memory_scope_value: String,
}

#[derive(Debug, Deserialize)]
struct RedesignEntity {
    display_name: String,
    entity_type: String,
    #[serde(default)]
    description: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RedesignRelationship {
    relationship_type: String,
    subject_name: String,
    object_name: String,
    title: String,
    body_text: String,
}

fn parse_extraction_pipeline_output(
    input: &ArtifactProcessorInput,
    output_text: &str,
) -> Result<ArtifactProcessorOutput, ProcessorError> {
    let parsed: RedesignStage2Output =
        serde_json::from_str(output_text).map_err(|source| ProcessorError::ParseModelJson {
            source,
            body_preview: preview(output_text),
        })?;

    if parsed
        .memories
        .iter()
        .any(|memory| memory.memory_scope != "artifact")
    {
        return Err(ProcessorError::InvalidModelOutput {
            detail: "every extraction-pipeline memory must use memory_scope=artifact".to_string(),
        });
    }

    let summary = SummaryOutput {
        title: normalize_optional_text(parsed.summary.title),
        body_text: parsed.summary.body_text.trim().to_string(),
    };

    let classifications = parsed
        .classifications
        .into_iter()
        .filter(|classification| !classification.label.trim().is_empty())
        .map(|classification| ClassificationOutput {
            title: normalize_optional_text(classification.label.clone()),
            body_text: None,
            classification_type: if classification.classification_type.trim().is_empty() {
                "topic".to_string()
            } else {
                classification.classification_type.trim().to_string()
            },
            classification_value: classification.label.trim().to_string(),
        })
        .collect::<Vec<_>>();

    let memories = dedupe_memories(
        parsed
            .memories
            .into_iter()
            .filter(|memory| !memory.body_text.trim().is_empty())
            .map(|memory| {
                let title = normalize_optional_text(memory.title);
                let body_text = memory.body_text.trim().to_string();
                let candidate_key = memory_candidate_key_from_fields(
                    memory.memory_type.trim(),
                    ScopeType::Artifact,
                    &input.artifact_id,
                    title.as_deref(),
                    &body_text,
                );
                MemoryOutput {
                    candidate_key,
                    title,
                    body_text,
                    memory_type: memory.memory_type.trim().to_string(),
                    memory_scope: ScopeType::Artifact,
                    memory_scope_value: input.artifact_id.clone(),
                }
            })
            .collect(),
    );

    let entities = dedupe_entities(
        parsed
            .entities
            .into_iter()
            .filter(|entity| !entity.display_name.trim().is_empty())
            .map(|entity| {
                let canonical_type = canonicalize_entity_type(&entity.entity_type);
                EntityOutput {
                    entity_key: entity_key_from_display_name(
                        entity.display_name.trim(),
                        &canonical_type,
                    ),
                    display_name: entity.display_name.trim().to_string(),
                    entity_type: canonical_type,
                    description: entity.description.and_then(normalize_optional_text),
                }
            })
            .collect(),
    );

    let entity_name_lookup: HashMap<String, String> = entities
        .iter()
        .map(|entity| {
            (
                crate::storage::normalize_entity_lookup_key(&entity.display_name),
                entity.entity_key.clone(),
            )
        })
        .collect();

    let relationships = dedupe_relationships(
        parsed
            .relationships
            .into_iter()
            .filter(|relationship| !relationship.relationship_type.trim().is_empty())
            .filter_map(|relationship| {
                let subject_key = entity_name_lookup
                    .get(&crate::storage::normalize_entity_lookup_key(
                        &relationship.subject_name,
                    ))
                    .cloned();
                let object_key = entity_name_lookup
                    .get(&crate::storage::normalize_entity_lookup_key(
                        &relationship.object_name,
                    ))
                    .cloned();
                match (subject_key, object_key) {
                    (Some(subject_key), Some(object_key)) => Some(RelationshipOutput {
                        relationship_type: relationship.relationship_type.trim().to_string(),
                        subject_key,
                        object_key,
                        title: normalize_optional_text(relationship.title),
                        body_text: relationship.body_text.trim().to_string(),
                        confidence_label: "high".to_string(),
                    }),
                    _ => None,
                }
            })
            .collect(),
    );

    Ok(ArtifactProcessorOutput {
        pipeline_name: String::new(),
        pipeline_version: String::new(),
        provider_name: None,
        model_name: None,
        prompt_version: None,
        usage: None,
        summary,
        classifications,
        memories,
        entities,
        relationships,
        importance_score: 5,
    })
}

fn entity_key_from_display_name(display_name: &str, entity_type: &str) -> String {
    crate::storage::canonical_entity_key(display_name, entity_type)
}

fn dedupe_memories(memories: Vec<MemoryOutput>) -> Vec<MemoryOutput> {
    let mut seen = HashSet::new();
    let mut deduped = Vec::new();
    for memory in memories {
        if seen.insert(memory.candidate_key.clone()) {
            deduped.push(memory);
        }
    }
    deduped
}

fn dedupe_entities(entities: Vec<EntityOutput>) -> Vec<EntityOutput> {
    let mut seen = HashSet::new();
    let mut deduped = Vec::new();
    for entity in entities {
        if seen.insert(entity.entity_key.clone()) {
            deduped.push(entity);
        }
    }
    deduped
}

fn dedupe_relationships(relationships: Vec<RelationshipOutput>) -> Vec<RelationshipOutput> {
    let mut seen = HashSet::new();
    let mut deduped = Vec::new();
    for relationship in relationships {
        let dedupe_key = format!(
            "{}|{}|{}|{}",
            normalize_candidate_key_text(&relationship.relationship_type),
            relationship.subject_key,
            relationship.object_key,
            normalize_candidate_key_text(&relationship.body_text),
        );
        if seen.insert(dedupe_key) {
            deduped.push(relationship);
        }
    }
    deduped
}

#[cfg(test)]
mod tests {
    use crate::storage::types::{ArtifactClass, LoadedSegment, SourceType};

    use super::*;

    fn sample_input() -> ArtifactProcessorInput {
        ArtifactProcessorInput {
            artifact_id: "artifact-1".to_string(),
            import_id: "import-1".to_string(),
            artifact_class: ArtifactClass::Conversation,
            source_type: SourceType::ChatGptExport,
            title: Some("Architecture direction".to_string()),
            imported_note_metadata: None,
            participants: Vec::new(),
            segments: vec![LoadedSegment {
                segment_id: "seg-1".to_string(),
                participant_id: None,
                participant_role: None,
                sequence_no: 0,
                text_content: "OpenArchive uses Rust and MCP.".to_string(),
                created_at_source: None,
                visibility_status: crate::VisibilityStatus::Visible,
            }],
        }
    }

    #[test]
    fn parse_extraction_pipeline_output_maps_entities_and_relationships() {
        let output = parse_extraction_pipeline_output(
            &sample_input(),
            &json!({
                "summary": {
                    "title": "Architecture direction",
                    "body_text": "OpenArchive is standardizing on Rust and MCP."
                },
                "classifications": [
                    {
                        "label": "Architecture Design",
                        "classification_type": "topic"
                    }
                ],
                "memories": [
                    {
                        "title": "OpenArchive uses Rust",
                        "body_text": "OpenArchive is implemented in synchronous Rust.",
                        "memory_type": "project_fact",
                        "memory_scope": "artifact",
                        "memory_scope_value": "artifact-1"
                    }
                ],
                "entities": [
                    {
                        "display_name": "OpenArchive",
                        "entity_type": "project"
                    },
                    {
                        "display_name": "Rust",
                        "entity_type": "named technology"
                    }
                ],
                "relationships": [
                    {
                        "relationship_type": "implemented_in",
                        "subject_name": "OpenArchive",
                        "object_name": "Rust",
                        "title": "Implemented in Rust",
                        "body_text": "The project is implemented in Rust."
                    }
                ]
            })
            .to_string(),
        )
        .expect("extraction pipeline output should parse");

        assert_eq!(output.memories.len(), 1);
        assert_eq!(output.entities.len(), 2);
        assert_eq!(output.relationships.len(), 1);
        assert_eq!(
            output.relationships[0].subject_key,
            output.entities[0].entity_key
        );
        assert_eq!(
            output.relationships[0].object_key,
            output.entities[1].entity_key
        );
    }

    #[test]
    fn parse_extraction_pipeline_output_drops_relationships_with_missing_entities() {
        let output = parse_extraction_pipeline_output(
            &sample_input(),
            &json!({
                "summary": {
                    "title": "Open Settings",
                    "body_text": "Settings configure Obsidian features."
                },
                "classifications": [],
                "memories": [],
                "entities": [
                    {
                        "display_name": "Obsidian",
                        "entity_type": "software"
                    }
                ],
                "relationships": [
                    {
                        "relationship_type": "contains",
                        "subject_name": "Obsidian",
                        "object_name": ".obsidian/snippets/",
                        "title": "Contains snippet folder",
                        "body_text": "Obsidian settings reference the snippets folder."
                    }
                ]
            })
            .to_string(),
        )
        .expect("extraction pipeline output should parse");

        assert_eq!(output.entities.len(), 1);
        assert!(output.relationships.is_empty());
    }

    #[test]
    fn parse_extraction_pipeline_output_preserves_entity_description_and_snippet_format() {
        let output = parse_extraction_pipeline_output(
            &sample_input(),
            &json!({
                "summary": {
                    "title": "HashBooks Design",
                    "body_text": "Selected final logo direction for HashBooks."
                },
                "classifications": [],
                "memories": [],
                "entities": [
                    {
                        "display_name": "HashBooks",
                        "entity_type": "product",
                        "description": "Crypto accounting SaaS product built by the user."
                    }
                ],
                "relationships": []
            })
            .to_string(),
        )
        .expect("extraction pipeline output should parse");

        assert_eq!(
            output.entities[0].description.as_deref(),
            Some("Crypto accounting SaaS product built by the user.")
        );
        let snippet = crate::storage::format_derived_object_snippet(
            Some("WTSS"),
            Some("Routing component planned for OCI API Gateway migration."),
            "summary",
        );
        assert_eq!(
            snippet,
            "WTSS: Routing component planned for OCI API Gateway migration."
        );
    }
}
