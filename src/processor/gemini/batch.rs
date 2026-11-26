use std::collections::HashMap;

use super::super::extraction_pipeline::{
    build_extraction_user_prompt, extraction_output_schema, extraction_system_prompt,
    finalize_extraction_output,
};
use super::super::pipeline::build_truncation_retry_prompt;
use super::types::GeminiBatchSuccess;
use super::*;

const EXTRACTION_BATCH_NAME: &str = "openarchive-extraction";
const RECONCILIATION_BATCH_NAME: &str = "openarchive-reconciliation";

pub(super) struct GeminiArtifactBatchProcessor {
    pub(super) client: Arc<dyn GeminiBatchTransport>,
    pub(super) model: String,
    pub(super) max_output_tokens: u32,
    pub(super) repair_max_output_tokens: u32,
    pub(super) pipeline_name: &'static str,
    pub(super) provider_name: &'static str,
}

type BatchOutcome = Result<GeminiBatchSuccess, ProcessorError>;

fn invalid_size(cap: usize) -> ProcessorError {
    ProcessorError::InvalidInput {
        detail: format!("Gemini batch request exceeds {cap} serialized bytes"),
    }
}

fn serialized_size(
    display_name: &str,
    requests: &[GeminiBatchEnrichmentRequest],
) -> Result<usize, ProcessorError> {
    // Both processors set an explicit token limit on every request.
    Ok(serialize_batch(Some(display_name), requests, 0)?.len())
}

fn execute_batches(
    client: &dyn GeminiBatchTransport,
    model: &str,
    display_name: &str,
    requests: impl IntoIterator<Item = (usize, Result<GeminiBatchEnrichmentRequest, ProcessorError>)>,
) -> Vec<(usize, BatchOutcome)> {
    let cap = client.batch_max_bytes();
    let envelope = serialized_size(display_name, &[]).expect("static Gemini batch envelope");
    let mut bytes = envelope;
    let mut pending = Vec::new();
    let mut results = Vec::new();
    for (idx, request) in requests {
        let sized_request = request.and_then(|request| {
            let size = serialized_size(display_name, std::slice::from_ref(&request))?;
            if size > cap {
                return Err(invalid_size(cap));
            }
            Ok((request, size - envelope))
        });
        match sized_request {
            Ok((request, size)) => {
                // Requests add one separating comma after the first entry.
                if !pending.is_empty()
                    && (size >= cap - bytes || pending.len() >= client.max_batch_jobs())
                {
                    results.extend(execute_batch(client, model, display_name, &mut pending));
                    bytes = envelope;
                }
                bytes += size + usize::from(!pending.is_empty());
                pending.push((idx, request));
            }
            Err(error) => results.push((idx, Err(error))),
        }
    }
    if !pending.is_empty() {
        results.extend(execute_batch(client, model, display_name, &mut pending));
    }
    results.sort_unstable_by_key(|(idx, _)| *idx);
    results
}

fn execute_batch(
    client: &dyn GeminiBatchTransport,
    model: &str,
    display_name: &str,
    pending: &mut Vec<(usize, GeminiBatchEnrichmentRequest)>,
) -> Vec<(usize, BatchOutcome)> {
    let (indices, requests): (Vec<_>, Vec<_>) = pending.drain(..).unzip();
    let result = client
        .submit_inline_batch(model, Some(display_name), &requests)
        .and_then(|job| client.wait_for_batch(&job.name))
        .and_then(|job| job.inline_results());
    match result {
        Ok(entries) => {
            let mut outcomes = HashMap::new();
            for entry in entries {
                let key = entry.key;
                outcomes
                    .entry(key.clone())
                    .and_modify(|outcome| {
                        *outcome = Err(ProcessorError::Message {
                            message: format!(
                                "Gemini batch response has duplicate entries for key {key}"
                            ),
                        });
                    })
                    .or_insert(entry.outcome);
            }
            indices
                .into_iter()
                .zip(requests)
                .map(|(idx, request)| {
                    let outcome = outcomes.remove(&request.key).unwrap_or_else(|| {
                        Err(ProcessorError::Message {
                            message: format!(
                                "Gemini batch response missing entry for key {}",
                                request.key
                            ),
                        })
                    });
                    (idx, outcome)
                })
                .collect()
        }
        Err(error) => {
            let source = Arc::new(error);
            indices
                .into_iter()
                .map(|idx| {
                    (
                        idx,
                        Err(ProcessorError::SharedBatchFailure {
                            source: source.clone(),
                        }),
                    )
                })
                .collect()
        }
    }
}

impl GeminiArtifactBatchProcessor {
    fn request(
        &self,
        key: String,
        user_prompt: String,
        max_output_tokens: u32,
    ) -> GeminiBatchEnrichmentRequest {
        GeminiBatchEnrichmentRequest {
            key,
            system_prompt: extraction_system_prompt().to_string(),
            user_prompt,
            response_json_schema: extraction_output_schema(),
            max_output_tokens: Some(max_output_tokens),
        }
    }
}

impl ArtifactBatchProcessor for GeminiArtifactBatchProcessor {
    fn max_batch_jobs(&self) -> usize {
        self.client.max_batch_jobs()
    }

    fn max_batch_bytes(&self) -> usize {
        self.client.batch_max_bytes()
    }

    fn can_process(&self, input: &ArtifactProcessorInput) -> bool {
        self.estimate_size_bytes(input)
            .is_ok_and(|size| size <= self.max_batch_bytes())
    }

    fn estimate_size_bytes(&self, input: &ArtifactProcessorInput) -> Result<usize, ProcessorError> {
        validate_input(input)?;
        let request = self.request(
            format!(
                "{}:{}",
                self.max_batch_jobs().saturating_sub(1),
                input.artifact_id
            ),
            build_extraction_user_prompt(input)?,
            self.max_output_tokens,
        );
        serialized_size(EXTRACTION_BATCH_NAME, &[request])
    }

    fn process_batch(
        &self,
        inputs: &[ArtifactProcessorInput],
    ) -> Vec<Result<ArtifactProcessorOutput, ProcessorError>> {
        let mut outcomes = execute_batches(
            self.client.as_ref(),
            &self.model,
            EXTRACTION_BATCH_NAME,
            inputs.iter().enumerate().map(|(idx, input)| {
                let request = validate_input(input)
                    .and_then(|_| build_extraction_user_prompt(input))
                    .map(|prompt| {
                        self.request(
                            format!("{idx}:{}", input.artifact_id),
                            prompt,
                            self.max_output_tokens,
                        )
                    });
                (idx, request)
            }),
        );
        if self.repair_max_output_tokens > self.max_output_tokens {
            let repairs = outcomes.iter().filter_map(|(idx, outcome)| {
                let Err(error @ ProcessorError::TruncatedInferenceOutput { .. }) = outcome else {
                    return None;
                };
                let input = &inputs[*idx];
                let request = build_extraction_user_prompt(input).map(|prompt| {
                    self.request(
                        format!("{idx}:{}", input.artifact_id),
                        build_truncation_retry_prompt(&prompt, error),
                        self.repair_max_output_tokens,
                    )
                });
                Some((*idx, request))
            });
            for (idx, outcome) in execute_batches(
                self.client.as_ref(),
                &self.model,
                EXTRACTION_BATCH_NAME,
                repairs,
            ) {
                outcomes[idx].1 = outcome;
            }
        }
        outcomes
            .into_iter()
            .map(|(idx, outcome)| {
                let success = outcome?;
                finalize_extraction_output(
                    &inputs[idx],
                    &success.output_text,
                    success.usage,
                    self.pipeline_name,
                    self.provider_name,
                    &self.model,
                )
            })
            .collect()
    }
}

pub(super) struct GeminiReconciliationBatchProcessor {
    pub(super) client: Arc<dyn GeminiBatchTransport>,
    pub(super) model: String,
    pub(super) max_output_tokens: u32,
}

impl GeminiReconciliationBatchProcessor {
    fn request(
        &self,
        idx: usize,
        input: &ReconciliationProcessorInput,
    ) -> Result<GeminiBatchEnrichmentRequest, ProcessorError> {
        Ok(GeminiBatchEnrichmentRequest {
            key: format!("{idx}:{}", input.artifact_id),
            system_prompt: RECONCILIATION_SYSTEM_PROMPT.to_string(),
            user_prompt: build_reconciliation_prompt(input)?,
            response_json_schema: reconciliation_output_schema(),
            max_output_tokens: Some(self.max_output_tokens),
        })
    }
}

impl ReconciliationBatchProcessor for GeminiReconciliationBatchProcessor {
    fn max_batch_jobs(&self) -> usize {
        self.client.max_batch_jobs()
    }

    fn max_batch_bytes(&self) -> usize {
        self.client.batch_max_bytes()
    }

    fn estimate_size_bytes(
        &self,
        input: &ReconciliationProcessorInput,
    ) -> Result<usize, ProcessorError> {
        let request = self.request(self.max_batch_jobs().saturating_sub(1), input)?;
        serialized_size(RECONCILIATION_BATCH_NAME, &[request])
    }

    fn process_batch(
        &self,
        inputs: &[ReconciliationProcessorInput],
    ) -> Vec<Result<Vec<ReconciliationDecisionOutput>, ProcessorError>> {
        execute_batches(
            self.client.as_ref(),
            &self.model,
            RECONCILIATION_BATCH_NAME,
            inputs
                .iter()
                .enumerate()
                .map(|(idx, input)| (idx, self.request(idx, input))),
        )
        .into_iter()
        .map(|(idx, outcome)| {
            let success = outcome?;
            serde_json::from_str::<ModelReconciliationOutput>(&success.output_text)
                .map_err(|source| ProcessorError::ParseModelJson {
                    source,
                    body_preview: preview(&success.output_text),
                })?
                .into_validated_outputs(&inputs[idx])
        })
        .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use serde_json::{json, Value};

    use super::*;
    use crate::storage::types::{
        ArtifactClass, LoadedSegment, ReconciliationDecisionKind, ScopeType, SourceType,
    };

    struct MockBatchTransport {
        max_jobs: usize,
        max_bytes: usize,
        submit_response: Mutex<Option<Result<GeminiBatchJob, ProcessorError>>>,
        wait_responses: Mutex<VecDeque<Result<GeminiBatchJob, ProcessorError>>>,
        captured_requests: Mutex<Vec<Vec<GeminiBatchEnrichmentRequest>>>,
    }

    impl GeminiBatchTransport for MockBatchTransport {
        fn max_batch_jobs(&self) -> usize {
            self.max_jobs
        }

        fn batch_max_bytes(&self) -> usize {
            self.max_bytes
        }

        fn submit_inline_batch(
            &self,
            _model: &str,
            display_name: Option<&str>,
            requests: &[GeminiBatchEnrichmentRequest],
        ) -> Result<GeminiBatchJob, ProcessorError> {
            assert!(serialize_batch(display_name, requests, 0).unwrap().len() <= self.max_bytes);
            self.captured_requests
                .lock()
                .unwrap()
                .push(requests.to_vec());
            self.submit_response
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| {
                    Ok(GeminiBatchJob {
                        name: "batches/test-1".to_string(),
                        state: Some("JOB_STATE_PENDING".to_string()),
                        display_name: None,
                        model: None,
                        create_time: None,
                        update_time: None,
                        dest: None,
                    })
                })
        }

        fn wait_for_batch(&self, _name: &str) -> Result<GeminiBatchJob, ProcessorError> {
            self.wait_responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("wait_responses must be configured")
        }
    }

    fn completed_job(responses: Vec<Value>) -> GeminiBatchJob {
        serde_json::from_value(json!({
            "name": "batches/test",
            "state": "JOB_STATE_SUCCEEDED",
            "dest": { "inlinedResponses": { "responses": responses } }
        }))
        .unwrap()
    }

    fn mock_transport(
        max_bytes: usize,
        responses: Vec<Result<GeminiBatchJob, ProcessorError>>,
    ) -> Arc<MockBatchTransport> {
        Arc::new(MockBatchTransport {
            max_jobs: 16,
            max_bytes,
            submit_response: Mutex::default(),
            wait_responses: Mutex::new(responses.into()),
            captured_requests: Mutex::default(),
        })
    }

    fn extraction_processor(client: Arc<dyn GeminiBatchTransport>) -> GeminiArtifactBatchProcessor {
        GeminiArtifactBatchProcessor {
            client,
            model: "gemini-2.5-pro".into(),
            max_output_tokens: 4000,
            repair_max_output_tokens: 4000,
            pipeline_name: "gemini_extraction_pipeline",
            provider_name: "gemini",
        }
    }

    fn extraction_entry(key: &str, finish_reason: &str, output_text: &str) -> Value {
        json!({
            "key": key,
            "response": {"candidates": [{
                "finishReason": finish_reason,
                "content": {"parts": [{"text": output_text}]}
            }]}
        })
    }

    #[test]
    fn gemini_batch_skips_unkeyed_entries() {
        let job = completed_job(vec![
            json!({"error": {"code": 429}}),
            extraction_entry(
                "0:art-1",
                "STOP",
                &valid_extraction_json("art-1", "Summary"),
            ),
        ]);
        let processor = extraction_processor(mock_transport(1_500_000, vec![Ok(job)]));
        let outcomes = processor.process_batch(&[make_input("art-1", "content")]);
        assert_eq!(outcomes[0].as_ref().unwrap().summary.body_text, "Summary");
    }

    #[test]
    fn gemini_batch_flags_duplicate_keys_and_keeps_unambiguous_siblings() {
        let job = completed_job(vec![
            extraction_entry("0:art-1", "STOP", &valid_extraction_json("art-1", "First")),
            extraction_entry(
                "1:art-2",
                "STOP",
                &valid_extraction_json("art-2", "Sibling"),
            ),
            json!({"metadata": {"key": "0:art-1"}, "error": {"code": 429}}),
        ]);
        let processor = extraction_processor(mock_transport(1_500_000, vec![Ok(job)]));
        let outcomes =
            processor.process_batch(&[make_input("art-1", "first"), make_input("art-2", "second")]);
        assert!(outcomes[0]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("duplicate entries for key 0:art-1"));
        assert_eq!(outcomes[1].as_ref().unwrap().summary.body_text, "Sibling");
    }

    #[test]
    fn gemini_batch_preserves_inline_rpc_retry_classifications() {
        for (rpc, expected) in [
            (json!({"code": 429}), 429),
            (json!({"code": 8, "status": "RESOURCE_EXHAUSTED"}), 429),
            (json!({"status": "RESOURCE_EXHAUSTED"}), 429),
            (json!({"code": 502}), 502),
            (json!({"status": "UNAVAILABLE"}), 503),
            (json!({"status": "DEADLINE_EXCEEDED"}), 504),
        ] {
            let job = completed_job(vec![json!({"key": "key", "error": rpc})]);
            let entry = job.inline_results().unwrap().pop().unwrap();
            let error = entry.outcome.unwrap_err();
            assert!(
                matches!(error, ProcessorError::InferenceHttpStatus { status, .. } if status == expected)
            );
            assert!(error.is_retryable());
            assert_eq!(error.should_reschedule_without_attempt(), expected == 429);
        }
    }

    #[test]
    fn gemini_batch_escalates_truncation_once_for_affected_slots() {
        let transport = mock_transport(
            1_500_000,
            vec![
                Ok(completed_job(vec![
                    extraction_entry("0:art-1", "MAX_TOKENS", "partial"),
                    extraction_entry(
                        "1:art-2",
                        "STOP",
                        &valid_extraction_json("art-2", "Unchanged"),
                    ),
                    extraction_entry("2:art-3", "MAX_TOKENS", "partial"),
                ])),
                Ok(completed_job(vec![
                    extraction_entry(
                        "0:art-1",
                        "STOP",
                        &valid_extraction_json("art-1", "Repaired"),
                    ),
                    extraction_entry("2:art-3", "MAX_TOKENS", "still partial"),
                ])),
            ],
        );
        let mut processor = extraction_processor(transport.clone());
        processor.repair_max_output_tokens = 8000;
        let outcomes = processor.process_batch(&[
            make_input("art-1", "first"),
            make_input("art-2", "second"),
            make_input("art-3", "third"),
        ]);
        assert_eq!(outcomes[0].as_ref().unwrap().summary.body_text, "Repaired");
        assert_eq!(outcomes[1].as_ref().unwrap().summary.body_text, "Unchanged");
        assert!(matches!(
            &outcomes[2],
            Err(ProcessorError::TruncatedInferenceOutput { .. })
        ));
        let submissions = transport.captured_requests.lock().unwrap();
        assert_eq!(submissions.len(), 2);
        assert_eq!(
            submissions[1]
                .iter()
                .map(|request| request.key.as_str())
                .collect::<Vec<_>>(),
            ["0:art-1", "2:art-3"]
        );
        for request in &submissions[1] {
            assert_eq!(request.max_output_tokens, Some(8000));
            assert!(request
                .user_prompt
                .contains("Your previous response reached the output token limit"));
        }
    }

    #[test]
    fn gemini_extraction_splits_serialized_batches_at_the_byte_cap() {
        let escaped = "\n\t\"\\界".repeat(200);
        let inputs = [make_input("art-1", &escaped), make_input("art-2", &escaped)];
        let mut processor = extraction_processor(mock_transport(1_500_000, vec![]));
        let cap = processor.estimate_size_bytes(&inputs[0]).unwrap();
        assert!(
            cap > extraction_system_prompt().len()
                + build_extraction_user_prompt(&inputs[0]).unwrap().len()
        );
        let transport = mock_transport(
            cap,
            vec![
                Ok(completed_job(vec![extraction_entry(
                    "0:art-1",
                    "STOP",
                    &valid_extraction_json("art-1", "First"),
                )])),
                Ok(completed_job(vec![extraction_entry(
                    "1:art-2",
                    "STOP",
                    &valid_extraction_json("art-2", "Second"),
                )])),
            ],
        );
        processor.client = transport.clone();
        assert!(inputs.iter().all(|input| processor.can_process(input)));
        let results = processor.process_batch(&inputs);
        assert_eq!(results[0].as_ref().unwrap().summary.body_text, "First");
        assert_eq!(results[1].as_ref().unwrap().summary.body_text, "Second");
        let batches = transport.captured_requests.lock().unwrap();
        assert_eq!(batches.len(), 2);
        assert!(batches
            .iter()
            .all(|batch| serialized_size(EXTRACTION_BATCH_NAME, batch).unwrap() <= cap));
        let combined: Vec<_> = batches.iter().flatten().cloned().collect();
        assert!(serialized_size(EXTRACTION_BATCH_NAME, &combined).unwrap() > cap);
    }

    #[test]
    fn gemini_batch_fans_out_retryable_parse_errors_with_source() {
        let source = serde_json::from_str::<Value>("bad response").unwrap_err();
        let processor = extraction_processor(mock_transport(
            1_500_000,
            vec![Err(ProcessorError::ParseInferenceResponse {
                source,
                body_preview: "bad response".into(),
            })],
        ));
        let results =
            processor.process_batch(&[make_input("art-1", "first"), make_input("art-2", "second")]);
        for result in results {
            let error = result.unwrap_err();
            assert!(error.is_retryable());
            assert!(
                matches!(&error, ProcessorError::SharedBatchFailure { source } if matches!(source.as_ref(), ProcessorError::ParseInferenceResponse { .. }))
            );
        }
    }

    fn make_input(artifact_id: &str, text: &str) -> ArtifactProcessorInput {
        ArtifactProcessorInput {
            artifact_id: artifact_id.to_string(),
            import_id: "imp-1".to_string(),
            artifact_class: ArtifactClass::Conversation,
            source_type: SourceType::ChatGptExport,
            title: Some(format!("Title {artifact_id}")),
            imported_note_metadata: None,
            participants: Vec::new(),
            segments: vec![LoadedSegment {
                segment_id: format!("seg-{artifact_id}"),
                participant_id: None,
                participant_role: None,
                sequence_no: 0,
                text_content: text.to_string(),
                created_at_source: None,
                visibility_status: crate::VisibilityStatus::Visible,
            }],
        }
    }

    fn valid_extraction_json(artifact_id: &str, summary: &str) -> String {
        serde_json::json!({
            "summary": { "title": format!("Sum {artifact_id}"), "body_text": summary },
            "classifications": [],
            "memories": [{
                "title": format!("Mem {artifact_id}"),
                "body_text": format!("Durable fact for {artifact_id}."),
                "memory_type": "project_fact",
                "memory_scope": "artifact",
                "memory_scope_value": artifact_id
            }],
            "entities": [],
            "relationships": []
        })
        .to_string()
    }

    #[test]
    fn gemini_batch_extraction_aligns_out_of_order_results_and_isolates_per_item_errors() {
        let completed: GeminiBatchJob = serde_json::from_value(serde_json::json!({
            "name": "batches/test-1",
            "state": "JOB_STATE_SUCCEEDED",
            "dest": {
                "inlinedResponses": {
                    "responses": [
                        {
                            "metadata": { "key": "2:art-3" },
                            "error": { "code": 400, "message": "bad item" }
                        },
                        {
                            "metadata": { "key": "1:art-2" },
                            "response": {
                                "candidates": [{
                                    "finishReason": "MAX_TOKENS",
                                    "content": { "parts": [{ "text": "{\"summary\":" }] }
                                }]
                            }
                        },
                        {
                            "metadata": { "key": "0:art-1" },
                            "response": {
                                "candidates": [{
                                    "finishReason": "STOP",
                                    "content": { "parts": [{ "text": valid_extraction_json("art-1", "Summary 1") }] }
                                }],
                                "usageMetadata": {
                                    "promptTokenCount": 120,
                                    "candidatesTokenCount": 45,
                                    "totalTokenCount": 165
                                }
                            }
                        }
                    ]
                }
            }
        }))
        .expect("batch job should deserialize");

        let transport = Arc::new(MockBatchTransport {
            max_jobs: 16,
            max_bytes: 1_500_000,
            submit_response: Mutex::new(None),
            wait_responses: Mutex::new([Ok(completed)].into()),
            captured_requests: Mutex::new(Vec::new()),
        });
        let processor = GeminiArtifactBatchProcessor {
            client: transport.clone(),
            model: "gemini-2.5-pro".to_string(),
            max_output_tokens: 4000,
            repair_max_output_tokens: 4000,
            pipeline_name: "gemini_extraction_pipeline",
            provider_name: "gemini",
        };

        let inputs = vec![
            make_input("art-1", "First artifact text"),
            make_input("art-2", "Second artifact text"),
            make_input("art-3", "Third artifact text"),
        ];
        let results = processor.process_batch(&inputs);
        assert_eq!(results.len(), 3);

        let first = results[0].as_ref().expect("art-1 should succeed");
        assert_eq!(first.summary.body_text, "Summary 1");
        assert_eq!(first.pipeline_version, "v2");
        assert_eq!(first.model_name.as_deref(), Some("gemini-2.5-pro"));
        assert_eq!(first.usage.as_ref().and_then(|u| u.total_tokens), Some(165));

        let second_err = results[1]
            .as_ref()
            .expect_err("art-2 should fail with truncation");
        assert!(matches!(
            second_err,
            ProcessorError::TruncatedInferenceOutput {
                provider: "Gemini batch",
                ref reason,
                ..
            } if reason == "MAX_TOKENS"
        ));

        let third_err = results[2]
            .as_ref()
            .expect_err("art-3 should fail with entry error");
        assert!(matches!(
            third_err,
            ProcessorError::InferenceHttpStatus { status: 400, .. }
        ));
        assert_eq!(transport.captured_requests.lock().unwrap()[0].len(), 3);
    }

    #[test]
    fn gemini_batch_preserves_http_429_rate_limit_metadata() {
        let transport = Arc::new(MockBatchTransport {
            max_jobs: 16,
            max_bytes: 1_500_000,
            submit_response: Mutex::new(Some(Err(ProcessorError::InferenceHttpStatus {
                status: 429,
                body_preview: "quota exceeded".to_string(),
                retry_after_seconds: Some(90),
            }))),
            wait_responses: Mutex::default(),
            captured_requests: Mutex::new(Vec::new()),
        });
        let processor = GeminiArtifactBatchProcessor {
            client: transport,
            model: "gemini-2.5-pro".to_string(),
            max_output_tokens: 4000,
            repair_max_output_tokens: 4000,
            pipeline_name: "gemini_extraction_pipeline",
            provider_name: "gemini",
        };

        let results = processor.process_batch(&[make_input("art-1", "Hello")]);
        assert_eq!(results.len(), 1);
        let err = results[0].as_ref().expect_err("should propagate 429");
        assert!(err.is_retryable());
        assert!(err.should_reschedule_without_attempt());
        assert_eq!(err.retry_after_seconds(), Some(90));
    }

    #[test]
    fn gemini_batch_can_process_rejects_oversized_and_empty_inputs() {
        let transport = Arc::new(MockBatchTransport {
            max_jobs: 16,
            max_bytes: 100,
            submit_response: Mutex::new(None),
            wait_responses: Mutex::default(),
            captured_requests: Mutex::new(Vec::new()),
        });
        let processor = GeminiArtifactBatchProcessor {
            client: transport,
            model: "gemini-2.5-pro".to_string(),
            max_output_tokens: 4000,
            repair_max_output_tokens: 4000,
            pipeline_name: "gemini_extraction_pipeline",
            provider_name: "gemini",
        };

        assert!(!processor.can_process(&make_input("art-1", "Oversized prompt")));

        let mut empty = make_input("art-2", "");
        empty.segments.clear();
        assert!(!processor.can_process(&empty));
    }

    #[test]
    fn gemini_reconciliation_batch_aligns_out_of_order_responses() {
        let completed: GeminiBatchJob = serde_json::from_value(serde_json::json!({
            "name": "batches/rec-1",
            "state": "JOB_STATE_SUCCEEDED",
            "dest": {
                "inlinedResponses": {
                    "responses": [
                        {
                            "metadata": { "key": "1:art-2" },
                            "response": {
                                "candidates": [{
                                    "finishReason": "STOP",
                                    "content": { "parts": [{ "text": serde_json::json!({
                                        "decisions": [{
                                            "decision_kind": "create_new",
                                            "target_kind": "memory",
                                            "target_key": "m2",
                                            "rationale": "distinct"
                                        }]
                                    }).to_string() }] }
                                }]
                            }
                        },
                        {
                            "metadata": { "key": "0:art-1" },
                            "response": {
                                "candidates": [{
                                    "finishReason": "STOP",
                                    "content": { "parts": [{ "text": serde_json::json!({
                                        "decisions": [{
                                            "decision_kind": "create_new",
                                            "target_kind": "memory",
                                            "target_key": "m1",
                                            "rationale": "distinct"
                                        }]
                                    }).to_string() }] }
                                }]
                            }
                        }
                    ]
                }
            }
        }))
        .expect("reconciliation batch job should deserialize");

        let transport = Arc::new(MockBatchTransport {
            max_jobs: 16,
            max_bytes: 1_500_000,
            submit_response: Mutex::new(None),
            wait_responses: Mutex::new([Ok(completed.clone())].into()),
            captured_requests: Mutex::new(Vec::new()),
        });
        let mut processor = GeminiReconciliationBatchProcessor {
            client: transport,
            model: "gemini-2.5-flash".to_string(),
            max_output_tokens: 4000,
        };

        let make_rec = |artifact_id: &str, key: &str| ReconciliationProcessorInput {
            artifact_id: artifact_id.to_string(),
            source_type: SourceType::ChatGptExport,
            summary: SummaryOutput {
                title: None,
                body_text: "Summary".to_string(),
            },
            memories: vec![MemoryOutput {
                candidate_key: key.to_string(),
                title: Some("T".to_string()),
                body_text: "B".to_string(),
                memory_type: "project_fact".to_string(),
                memory_scope: ScopeType::Artifact,
                memory_scope_value: artifact_id.to_string(),
            }],
            entities: Vec::new(),
            relationships: Vec::new(),
            retrieval_results_json: "[]".to_string(),
        };

        let inputs = [make_rec("art-1", "m1"), make_rec("art-2", "m2")];
        let results = processor.process_batch(&inputs);
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].as_ref().unwrap()[0].target_key, "m1");
        assert_eq!(
            results[0].as_ref().unwrap()[0].decision_kind,
            ReconciliationDecisionKind::CreateNew
        );
        assert_eq!(results[1].as_ref().unwrap()[0].target_key, "m2");

        let cap = inputs
            .iter()
            .map(|input| processor.estimate_size_bytes(input).unwrap())
            .max()
            .unwrap();
        let transport = mock_transport(cap, vec![Ok(completed.clone()), Ok(completed)]);
        processor.client = transport.clone();
        let results = processor.process_batch(&inputs);
        assert_eq!(results[0].as_ref().unwrap()[0].target_key, "m1");
        assert_eq!(results[1].as_ref().unwrap()[0].target_key, "m2");
        assert_eq!(transport.captured_requests.lock().unwrap().len(), 2);
    }
}
