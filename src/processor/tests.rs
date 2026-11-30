use std::sync::Arc;

use crate::storage::types::{
    ArtifactClass, EnrichmentTier, LoadedSegment, ReconciliationDecisionKind, ScopeType, SourceType,
};

use super::*;

struct FixedInferenceClient {
    json_response: String,
}

impl InferenceClient for FixedInferenceClient {
    fn complete_json(
        &self,
        _model: &str,
        _system_prompt: &str,
        _user_prompt: &str,
        _schema: &serde_json::Value,
    ) -> Result<InferenceResult, ProcessorError> {
        Ok(InferenceResult {
            output_text: self.json_response.clone(),
            usage: None,
        })
    }
}

struct SequenceInferenceClient {
    responses: std::sync::Mutex<Vec<String>>,
    calls: std::sync::atomic::AtomicUsize,
}

impl InferenceClient for SequenceInferenceClient {
    fn complete_json(
        &self,
        _model: &str,
        _system_prompt: &str,
        _user_prompt: &str,
        _schema: &serde_json::Value,
    ) -> Result<InferenceResult, ProcessorError> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut responses = self.responses.lock().expect("sequence lock");
        if responses.is_empty() {
            return Err(ProcessorError::Message {
                message: "no more inference responses".to_string(),
            });
        }
        Ok(InferenceResult {
            output_text: responses.remove(0),
            usage: None,
        })
    }
}

fn sample_input() -> ArtifactProcessorInput {
    ArtifactProcessorInput {
        artifact_id: "artifact-1".to_string(),
        import_id: "import-1".to_string(),
        artifact_class: ArtifactClass::Conversation,
        source_type: SourceType::ChatGptExport,
        title: Some("Architecture direction".to_string()),
        imported_note_metadata: None,
        participants: Vec::new(),
        segments: vec![
            LoadedSegment {
                segment_id: "seg-1".to_string(),
                participant_id: None,
                participant_role: None,
                sequence_no: 0,
                text_content: "We should remove silent fallback.".to_string(),
                created_at_source: None,
                visibility_status: crate::VisibilityStatus::Visible,
            },
            LoadedSegment {
                segment_id: "seg-2".to_string(),
                participant_id: None,
                participant_role: None,
                sequence_no: 1,
                text_content: "Task 12 should use GPT-4.1 mini.".to_string(),
                created_at_source: None,
                visibility_status: crate::VisibilityStatus::Visible,
            },
        ],
    }
}

fn sample_extraction_pipeline_stage2_response() -> String {
    serde_json::json!({
        "summary": {
            "title": "Candidate summary",
            "body_text": "The artifact discusses hardening worker failure behavior and the next milestone for the real pipeline."
        },
        "classifications": [
            {
                "label": "fix_failure_handling",
                "classification_type": "intent"
            }
        ],
        "memories": [
            {
                "title": "Task 12 uses hosted inference",
                "body_text": "The first real pipeline uses a hosted inference provider.",
                "memory_type": "project_fact",
                "memory_scope": "artifact",
                "memory_scope_value": "artifact-1"
            }
        ],
        "entities": [],
        "relationships": []
    })
    .to_string()
}

#[test]
fn truncated_inference_output_is_terminal_for_queue_retries() {
    let error = ProcessorError::TruncatedInferenceOutput {
        provider: "test",
        reason: "MAX_TOKENS".to_string(),
        detail: String::new(),
    };
    assert!(!error.is_retryable());
    assert!(error.compact_reason().contains("output hit token limit"));
}

struct BudgetRecordingClient {
    outcomes: std::sync::Mutex<Vec<Result<String, ProcessorError>>>,
    seen_budgets: std::sync::Mutex<Vec<Option<u32>>>,
    seen_prompts: std::sync::Mutex<Vec<String>>,
}

impl InferenceClient for BudgetRecordingClient {
    fn complete_json(
        &self,
        _model: &str,
        _system_prompt: &str,
        user_prompt: &str,
        _schema: &serde_json::Value,
    ) -> Result<InferenceResult, ProcessorError> {
        self.seen_budgets.lock().unwrap().push(None);
        self.seen_prompts
            .lock()
            .unwrap()
            .push(user_prompt.to_string());
        self.outcomes
            .lock()
            .unwrap()
            .remove(0)
            .map(|output_text| InferenceResult {
                output_text,
                usage: None,
            })
    }

    fn complete_json_with_max_output_tokens_override(
        &self,
        _model: &str,
        _system_prompt: &str,
        user_prompt: &str,
        _schema: &serde_json::Value,
        max_output_tokens: u32,
    ) -> Result<InferenceResult, ProcessorError> {
        self.seen_budgets
            .lock()
            .unwrap()
            .push(Some(max_output_tokens));
        self.seen_prompts
            .lock()
            .unwrap()
            .push(user_prompt.to_string());
        self.outcomes
            .lock()
            .unwrap()
            .remove(0)
            .map(|output_text| InferenceResult {
                output_text,
                usage: None,
            })
    }
}

#[test]
fn extraction_pipeline_escalates_budget_once_on_truncation() {
    let client = Arc::new(BudgetRecordingClient {
        outcomes: std::sync::Mutex::new(vec![
            Err(ProcessorError::TruncatedInferenceOutput {
                provider: "Gemini",
                reason: "MAX_TOKENS".to_string(),
                detail: " (max_output_tokens=4000)".to_string(),
            }),
            Ok(sample_extraction_pipeline_stage2_response()),
        ]),
        seen_budgets: std::sync::Mutex::new(Vec::new()),
        seen_prompts: std::sync::Mutex::new(Vec::new()),
    });
    let processor = ExtractionPipelineProcessor {
        client: client.clone(),
        model: "gemini-2.5-pro".to_string(),
        max_output_tokens: Some(4000),
        repair_max_output_tokens: Some(8000),
        pipeline_name: "gemini_extraction_pipeline",
        provider_name: "gemini",
    };

    let output = processor
        .process(&sample_input())
        .expect("escalated retry should succeed");
    assert_eq!(output.memories.len(), 1);
    assert_eq!(
        *client.seen_budgets.lock().unwrap(),
        vec![Some(4000), Some(8000)]
    );
    assert!(client.seen_prompts.lock().unwrap()[1].contains("output token limit"));
}

#[test]
fn extraction_pipeline_fails_terminally_on_truncation_without_higher_repair_budget() {
    let client = Arc::new(BudgetRecordingClient {
        outcomes: std::sync::Mutex::new(vec![Err(ProcessorError::TruncatedInferenceOutput {
            provider: "Anthropic",
            reason: "max_tokens".to_string(),
            detail: " (max_output_tokens=4000)".to_string(),
        })]),
        seen_budgets: std::sync::Mutex::new(Vec::new()),
        seen_prompts: std::sync::Mutex::new(Vec::new()),
    });
    let processor = ExtractionPipelineProcessor {
        client: client.clone(),
        model: "claude-sonnet-4".to_string(),
        max_output_tokens: Some(4000),
        repair_max_output_tokens: Some(4000),
        pipeline_name: "anthropic_extraction_pipeline",
        provider_name: "anthropic",
    };

    let err = processor
        .process(&sample_input())
        .expect_err("should not retry when repair budget is not higher");
    assert!(matches!(
        err,
        ProcessorError::TruncatedInferenceOutput { .. }
    ));
    assert_eq!(*client.seen_budgets.lock().unwrap(), vec![Some(4000)]);
}

#[test]
fn extraction_pipeline_fails_terminally_if_escalated_retry_also_truncates() {
    let client = Arc::new(BudgetRecordingClient {
        outcomes: std::sync::Mutex::new(vec![
            Err(ProcessorError::TruncatedInferenceOutput {
                provider: "Gemini",
                reason: "MAX_TOKENS".to_string(),
                detail: String::new(),
            }),
            Err(ProcessorError::TruncatedInferenceOutput {
                provider: "Gemini",
                reason: "MAX_TOKENS".to_string(),
                detail: String::new(),
            }),
        ]),
        seen_budgets: std::sync::Mutex::new(Vec::new()),
        seen_prompts: std::sync::Mutex::new(Vec::new()),
    });
    let processor = ExtractionPipelineProcessor {
        client: client.clone(),
        model: "gemini-2.5-pro".to_string(),
        max_output_tokens: Some(4000),
        repair_max_output_tokens: Some(8000),
        pipeline_name: "gemini_extraction_pipeline",
        provider_name: "gemini",
    };

    let err = processor
        .process(&sample_input())
        .expect_err("second truncation should fail terminally");
    assert!(matches!(
        err,
        ProcessorError::TruncatedInferenceOutput { .. }
    ));
    assert_eq!(
        *client.seen_budgets.lock().unwrap(),
        vec![Some(4000), Some(8000)]
    );
}

#[test]
fn openai_processor_parses_and_validates_output() {
    let client = Arc::new(FixedInferenceClient {
        json_response: sample_extraction_pipeline_stage2_response(),
    });
    let factory = OpenAiProcessorFactory::with_client(client, "gpt-4.1-mini", "gpt-5.4");
    let processor = factory
        .build(EnrichmentTier::Default)
        .expect("processor should build");

    let output = processor
        .process(&sample_input())
        .expect("processor should succeed");

    assert_eq!(output.pipeline_name, "openai_extraction_pipeline");
    assert_eq!(output.model_name.as_deref(), Some("gpt-4.1-mini"));
    assert_eq!(output.pipeline_version, "v2");
    assert_eq!(
        output.prompt_version.as_deref(),
        Some("extraction-pipeline-v2")
    );
    assert_eq!(output.classifications.len(), 1);
    assert_eq!(output.memories.len(), 1);
    assert_eq!(output.importance_score, 5);
}

#[test]
fn openai_processor_rejects_invalid_extraction_pipeline_memory_scope() {
    let client = Arc::new(FixedInferenceClient {
        json_response: serde_json::json!({
            "summary": {
                "title": "Bad extraction pipeline output",
                "body_text": "The model emitted an invalid memory scope."
            },
            "classifications": [
                {
                    "label": "worker_failure_handling",
                    "classification_type": "topic"
                }
            ],
            "memories": [
                {
                    "title": "Bad memory scope",
                    "body_text": "This should be rejected.",
                    "memory_type": "project_fact",
                    "memory_scope": "workspace",
                    "memory_scope_value": "artifact-1"
                }
            ],
            "entities": [],
            "relationships": []
        })
        .to_string(),
    });
    let factory = OpenAiProcessorFactory::with_client(client.clone(), "gpt-4.1-mini", "gpt-5.4");
    let processor = factory
        .build(EnrichmentTier::Default)
        .expect("processor should build");

    let err = processor
        .process(&sample_input())
        .expect_err("processor should fail");
    assert!(matches!(err, ProcessorError::InvalidModelOutput { .. }));
}

#[test]
fn openai_processor_retries_once_on_invalid_output_and_accepts_repair() {
    let client = Arc::new(SequenceInferenceClient {
        responses: std::sync::Mutex::new(vec![
            serde_json::json!({
                "summary": {
                    "title": "Bad extraction pipeline output",
                    "body_text": "The model emitted an invalid memory scope."
                },
                "classifications": [],
                "memories": [
                    {
                        "title": "Bad memory scope",
                        "body_text": "This should be rejected.",
                        "memory_type": "project_fact",
                        "memory_scope": "workspace",
                        "memory_scope_value": "artifact-1"
                    }
                ],
                "entities": [],
                "relationships": []
            })
            .to_string(),
            sample_extraction_pipeline_stage2_response(),
        ]),
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let factory = OpenAiProcessorFactory::with_client(client.clone(), "gpt-4.1-mini", "gpt-5.4");
    let processor = factory
        .build(EnrichmentTier::Default)
        .expect("processor should build");

    let output = processor
        .process(&sample_input())
        .expect("processor should repair and succeed");

    assert_eq!(output.classifications.len(), 1);
    assert_eq!(output.memories.len(), 1);
    assert_eq!(output.importance_score, 5);
    assert_eq!(client.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[test]
fn openai_processor_drops_invalid_objects_without_rejecting_artifact() {
    let client = Arc::new(FixedInferenceClient {
        json_response: serde_json::json!({
            "summary": {
                "title": "Logo symbol preferences",
                "body_text": "The artifact prefers the original hash-in-book symbol."
            },
            "classifications": [],
            "memories": [
                {
                    "title": "Preferred HashBooks Logo Symbol",
                    "body_text": "The original hash-in-book symbol should remain the preferred logo mark.",
                    "memory_type": "preference",
                    "memory_scope": "artifact",
                    "memory_scope_value": "artifact-1"
                },
                {
                    "title": "Prefer original logo symbol",
                    "body_text": "   ",
                    "memory_type": "preference",
                    "memory_scope": "artifact",
                    "memory_scope_value": "artifact-1"
                }
            ],
            "entities": [],
            "relationships": []
        })
        .to_string(),
    });
    let factory = OpenAiProcessorFactory::with_client(client, "gpt-5-mini", "gpt-5.4");
    let processor = factory
        .build(EnrichmentTier::Default)
        .expect("processor should build");

    let output = processor
        .process(&sample_input())
        .expect("processor should salvage valid objects");
    assert_eq!(
        output.summary.body_text,
        "The artifact prefers the original hash-in-book symbol."
    );
    assert_eq!(output.memories.len(), 1);
    assert_eq!(output.memories[0].memory_scope_value, "artifact-1");
}

#[test]
fn cleanup_preserves_output_counts_without_archetype_caps() {
    let output = cleanup_artifact_processor_output(ArtifactProcessorOutput {
        pipeline_name: "test".to_string(),
        pipeline_version: "v1".to_string(),
        provider_name: None,
        model_name: None,
        prompt_version: None,
        usage: None,
        summary: SummaryOutput {
            title: Some("Dashboard".to_string()),
            body_text: "Navigation and reusable query helpers.".to_string(),
        },
        classifications: (0..5)
            .map(|index| ClassificationOutput {
                title: Some(format!("Classification {index}")),
                body_text: Some("Body".to_string()),
                classification_type: "topic".to_string(),
                classification_value: format!("value-{index}"),
            })
            .collect(),
        memories: (0..5)
            .map(|index| MemoryOutput {
                candidate_key: format!("memory-{index}"),
                title: Some(format!("Memory {index}")),
                body_text: format!("Body {index}"),
                memory_type: "reference".to_string(),
                memory_scope: ScopeType::Artifact,
                memory_scope_value: "artifact-dashboard-1".to_string(),
            })
            .collect(),
        entities: (0..5)
            .map(|index| EntityOutput {
                entity_key: format!("entity-{index}"),
                display_name: format!("Entity {index}"),
                entity_type: "system".to_string(),
                description: None,
            })
            .collect(),
        relationships: vec![
            RelationshipOutput {
                relationship_type: "references".to_string(),
                subject_key: "entity-0".to_string(),
                object_key: "entity-1".to_string(),
                title: Some("r1".to_string()),
                body_text: "r1".to_string(),
                confidence_label: "medium".to_string(),
            },
            RelationshipOutput {
                relationship_type: "references".to_string(),
                subject_key: "entity-2".to_string(),
                object_key: "entity-3".to_string(),
                title: Some("r2".to_string()),
                body_text: "r2".to_string(),
                confidence_label: "medium".to_string(),
            },
        ],
        importance_score: 3,
    });

    assert_eq!(output.classifications.len(), 5);
    assert_eq!(output.memories.len(), 5);
    assert_eq!(output.entities.len(), 5);
    assert_eq!(output.relationships.len(), 2);
}

#[test]
fn cleanup_dedupes_and_sanitizes_outputs_generically() {
    let output = cleanup_artifact_processor_output(ArtifactProcessorOutput {
        pipeline_name: "test".to_string(),
        pipeline_version: "v1".to_string(),
        provider_name: None,
        model_name: None,
        prompt_version: None,
        usage: None,
        summary: SummaryOutput {
            title: Some("Meeting".to_string()),
            body_text: "Structured meeting note.".to_string(),
        },
        classifications: Vec::new(),
        memories: vec![
            MemoryOutput {
                candidate_key: "m1".to_string(),
                title: Some("Decision".to_string()),
                body_text: "Ship the retry fix.".to_string(),
                memory_type: "project_fact".to_string(),
                memory_scope: ScopeType::Artifact,
                memory_scope_value: "artifact-1".to_string(),
            },
            MemoryOutput {
                candidate_key: "m1".to_string(),
                title: Some("Decision".to_string()),
                body_text: "Ship the retry fix this week.".to_string(),
                memory_type: "project_fact".to_string(),
                memory_scope: ScopeType::Artifact,
                memory_scope_value: "artifact-1".to_string(),
            },
        ],
        entities: vec![
            EntityOutput {
                entity_key: "entity-a".to_string(),
                display_name: "Alice".to_string(),
                entity_type: "person".to_string(),
                description: None,
            },
            EntityOutput {
                entity_key: "entity-a-duplicate".to_string(),
                display_name: "Alice".to_string(),
                entity_type: "person".to_string(),
                description: None,
            },
            EntityOutput {
                entity_key: "entity-b".to_string(),
                display_name: "Worker".to_string(),
                entity_type: "system".to_string(),
                description: None,
            },
            EntityOutput {
                entity_key: "entity-c".to_string(),
                display_name: ".obsidian/snippets/".to_string(),
                entity_type: "technology".to_string(),
                description: None,
            },
            EntityOutput {
                entity_key: "entity-d".to_string(),
                display_name: "Translations".to_string(),
                entity_type: "concept".to_string(),
                description: None,
            },
            EntityOutput {
                entity_key: "entity-e".to_string(),
                display_name: "Claude User".to_string(),
                entity_type: "person".to_string(),
                description: None,
            },
        ],
        relationships: vec![
            RelationshipOutput {
                relationship_type: "assigned_to".to_string(),
                subject_key: "entity-b".to_string(),
                object_key: "entity-a".to_string(),
                title: Some("Owner".to_string()),
                body_text: "Worker is assigned to Alice.".to_string(),
                confidence_label: "medium".to_string(),
            },
            RelationshipOutput {
                relationship_type: "assigned_to".to_string(),
                subject_key: "entity-b".to_string(),
                object_key: "entity-a".to_string(),
                title: Some("Owner".to_string()),
                body_text: "Worker is assigned to Alice for the retry fix.".to_string(),
                confidence_label: "high".to_string(),
            },
            RelationshipOutput {
                relationship_type: "references".to_string(),
                subject_key: "entity-b".to_string(),
                object_key: "entity-b".to_string(),
                title: Some("Self".to_string()),
                body_text: "Invalid self relationship.".to_string(),
                confidence_label: "high".to_string(),
            },
            RelationshipOutput {
                relationship_type: "references".to_string(),
                subject_key: "missing".to_string(),
                object_key: "entity-a".to_string(),
                title: Some("Missing".to_string()),
                body_text: "Invalid missing relationship.".to_string(),
                confidence_label: "high".to_string(),
            },
            RelationshipOutput {
                relationship_type: "contains".to_string(),
                subject_key: "entity-b".to_string(),
                object_key: "entity-c".to_string(),
                title: Some("Path label".to_string()),
                body_text: "Worker references a path-like label.".to_string(),
                confidence_label: "high".to_string(),
            },
            RelationshipOutput {
                relationship_type: "supports".to_string(),
                subject_key: "entity-b".to_string(),
                object_key: "entity-d".to_string(),
                title: Some("Abstract concept".to_string()),
                body_text: "Worker references a concept placeholder.".to_string(),
                confidence_label: "high".to_string(),
            },
            RelationshipOutput {
                relationship_type: "reported_by".to_string(),
                subject_key: "entity-e".to_string(),
                object_key: "entity-a".to_string(),
                title: Some("Speaker label".to_string()),
                body_text: "Claude User referenced Alice.".to_string(),
                confidence_label: "high".to_string(),
            },
        ],
        importance_score: 3,
    });

    assert_eq!(output.memories.len(), 1);
    assert_eq!(
        output.memories[0].body_text,
        "Ship the retry fix this week."
    );
    assert_eq!(output.entities.len(), 2);
    assert_eq!(output.relationships.len(), 1);
    assert_eq!(output.relationships[0].confidence_label, "high");
    assert_eq!(output.entities[0].display_name, "Alice");
    assert_eq!(output.entities[1].display_name, "Worker");
}

fn sample_reconciliation_input() -> ReconciliationProcessorInput {
    ReconciliationProcessorInput {
        artifact_id: "artifact-1".to_string(),
        source_type: SourceType::ChatGptExport,
        summary: SummaryOutput {
            title: Some("Architecture direction".to_string()),
            body_text: "The user wants the worker to avoid silent fallback.".to_string(),
        },
        memories: vec![MemoryOutput {
            candidate_key: "memory_1".to_string(),
            title: Some("Avoid silent fallback".to_string()),
            body_text: "The worker should not silently fall back.".to_string(),
            memory_type: "project_fact".to_string(),
            memory_scope: ScopeType::Artifact,
            memory_scope_value: "artifact-1".to_string(),
        }],
        entities: vec![EntityOutput {
            entity_key: "worker".to_string(),
            display_name: "Worker".to_string(),
            entity_type: "system".to_string(),
            description: None,
        }],
        relationships: Vec::new(),
        retrieval_results_json: serde_json::json!([
            {
                "target_kind": "memory",
                "target_key": "memory_1",
                "embedding_matches": [
                    {
                        "object_id": "obj-1",
                        "artifact_id": "artifact-2",
                        "similarity_score": 0.82,
                        "title": "Silent fallback rule",
                        "body_text": "The worker should not silently fall back."
                    }
                ]
            },
            {
                "target_kind": "entity",
                "target_key": "worker",
                "embedding_matches": [
                ]
            },
            {
                "target_kind": "relationship",
                "target_key": "unused:unused:unused",
                "embedding_matches": [
                    {
                        "object_id": "obj-99",
                        "artifact_id": "artifact-9",
                        "similarity_score": 0.75
                    }
                ]
            }
        ])
        .to_string(),
    }
}

#[test]
fn reconciliation_normalizes_hallucinated_existing_id_to_create_new() {
    let input = sample_reconciliation_input();
    let output = ModelReconciliationOutput {
        decisions: vec![
            ModelReconciliationDecision {
                decision_kind: ReconciliationDecisionKind::AttachToExisting,
                target_kind: "memory".to_string(),
                target_key: "memory_1".to_string(),
                matched_object_id: Some("obj-hallucinated".to_string()),
                rationale: "This looks like the same memory.".to_string(),
            },
            ModelReconciliationDecision {
                decision_kind: ReconciliationDecisionKind::CreateNew,
                target_kind: "entity".to_string(),
                target_key: "worker".to_string(),
                matched_object_id: None,
                rationale: "This entity should remain distinct.".to_string(),
            },
        ],
    };

    let decisions = output
        .into_validated_outputs(&input)
        .expect("hallucinated id should downgrade to create_new");

    assert_eq!(decisions.len(), 2);
    assert_eq!(
        decisions[0].decision_kind,
        ReconciliationDecisionKind::CreateNew
    );
    assert_eq!(decisions[0].matched_object_id, None);
}

#[test]
fn reconciliation_accepts_legacy_flat_match_options() {
    let mut input = sample_reconciliation_input();
    input.retrieval_results_json = serde_json::json!({
        "objects": [
            {
                "object_id": "obj-1",
                "title": "Silent fallback rule",
                "body_text": "The worker should not silently fall back."
            }
        ]
    })
    .to_string();

    let output = ModelReconciliationOutput {
        decisions: vec![
            ModelReconciliationDecision {
                decision_kind: ReconciliationDecisionKind::AttachToExisting,
                target_kind: "memory".to_string(),
                target_key: "memory_1".to_string(),
                matched_object_id: Some("obj-1".to_string()),
                rationale: "This clearly matches the prior memory.".to_string(),
            },
            ModelReconciliationDecision {
                decision_kind: ReconciliationDecisionKind::CreateNew,
                target_kind: "entity".to_string(),
                target_key: "worker".to_string(),
                matched_object_id: None,
                rationale: "This entity should remain distinct.".to_string(),
            },
        ],
    };

    let decisions = output
        .into_validated_outputs(&input)
        .expect("legacy flat match options should remain valid");

    assert_eq!(
        decisions[0].decision_kind,
        ReconciliationDecisionKind::AttachToExisting
    );
    assert_eq!(decisions[0].matched_object_id.as_deref(), Some("obj-1"));
}

#[test]
fn reconciliation_prompt_is_narrow_comparison_prompt() {
    let input = sample_reconciliation_input();
    let prompt = build_reconciliation_prompt(&input).expect("prompt should build");

    assert!(prompt.contains("Compare ambiguous extracted candidates"));
    assert!(prompt.contains("candidate_match_options:"));
    assert!(prompt.contains("compare it only to the provided candidate_match_options"));
    assert!(!prompt.contains("retrieval_results:"));
    assert!(!prompt.contains("Reconcile extraction candidates against archive retrieval results."));
}

#[test]
fn reconciliation_normalizes_ungrounded_existing_decision_to_create_new() {
    let input = sample_reconciliation_input();
    let output = ModelReconciliationOutput {
        decisions: vec![
            ModelReconciliationDecision {
                decision_kind: ReconciliationDecisionKind::AttachToExisting,
                target_kind: "memory".to_string(),
                target_key: "memory_1".to_string(),
                matched_object_id: None,
                rationale: "This looks like the same memory.".to_string(),
            },
            ModelReconciliationDecision {
                decision_kind: ReconciliationDecisionKind::CreateNew,
                target_kind: "entity".to_string(),
                target_key: "worker".to_string(),
                matched_object_id: None,
                rationale: "This entity should remain distinct.".to_string(),
            },
        ],
    };

    let decisions = output
        .into_validated_outputs(&input)
        .expect("normalization should preserve the candidate");

    assert_eq!(decisions.len(), 2);
    assert_eq!(
        decisions[0].decision_kind,
        ReconciliationDecisionKind::CreateNew
    );
    assert_eq!(decisions[0].matched_object_id, None);
}

#[test]
fn reconciliation_requires_id_for_existing_object_decisions_after_normalization() {
    let input = sample_reconciliation_input();
    let output = ModelReconciliationOutput {
        decisions: vec![
            ModelReconciliationDecision {
                decision_kind: ReconciliationDecisionKind::AttachToExisting,
                target_kind: "memory".to_string(),
                target_key: "memory_1".to_string(),
                matched_object_id: Some("obj-1".to_string()),
                rationale: "This clearly matches the prior memory.".to_string(),
            },
            ModelReconciliationDecision {
                decision_kind: ReconciliationDecisionKind::CreateNew,
                target_kind: "entity".to_string(),
                target_key: "worker".to_string(),
                matched_object_id: None,
                rationale: "This entity should remain distinct.".to_string(),
            },
        ],
    };

    let decisions = output
        .into_validated_outputs(&input)
        .expect("grounded existing-object decision should remain valid");

    assert_eq!(decisions.len(), 2);
    assert_eq!(
        decisions[0].decision_kind,
        ReconciliationDecisionKind::AttachToExisting
    );
    assert_eq!(decisions[0].matched_object_id.as_deref(), Some("obj-1"));
}

#[test]
fn reconciliation_accepts_legacy_strengthen_existing_as_attach() {
    let input = sample_reconciliation_input();
    let output: ModelReconciliationOutput = serde_json::from_str(
        r#"{
            "decisions": [
                {
                    "decision_kind": "strengthen_existing",
                    "target_kind": "memory",
                    "target_key": "memory_1",
                    "matched_object_id": "obj-1",
                    "rationale": "Existing memory already captures this better."
                },
                {
                    "decision_kind": "create_new",
                    "target_kind": "entity",
                    "target_key": "worker",
                    "matched_object_id": null,
                    "rationale": "This entity should remain distinct."
                }
            ]
        }"#,
    )
    .expect("legacy output should deserialize");

    let decisions = output
        .into_validated_outputs(&input)
        .expect("legacy strengthen should normalize to attach");

    assert_eq!(
        decisions[0].decision_kind,
        ReconciliationDecisionKind::AttachToExisting
    );
    assert_eq!(decisions[0].matched_object_id.as_deref(), Some("obj-1"));
}

#[test]
fn reconciliation_rejects_mismatched_target_kind_for_entity_candidate() {
    let input = sample_reconciliation_input();
    let output = ModelReconciliationOutput {
        decisions: vec![
            ModelReconciliationDecision {
                decision_kind: ReconciliationDecisionKind::CreateNew,
                target_kind: "memory".to_string(),
                target_key: "memory_1".to_string(),
                matched_object_id: None,
                rationale: "This memory should remain distinct.".to_string(),
            },
            ModelReconciliationDecision {
                decision_kind: ReconciliationDecisionKind::CreateNew,
                target_kind: "memory".to_string(),
                target_key: "worker".to_string(),
                matched_object_id: None,
                rationale: "This entity is mislabeled on purpose.".to_string(),
            },
        ],
    };

    let err = output
        .into_validated_outputs(&input)
        .expect_err("entity target kind mismatch should be rejected");

    match err {
        ProcessorError::InvalidModelOutput { detail } => {
            assert!(detail.contains("target_kind"));
            assert!(detail.contains("candidate kind"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}
