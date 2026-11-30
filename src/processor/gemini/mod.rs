use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use log::info;
use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_TYPE, RETRY_AFTER};

use crate::config::GeminiConfig;
use crate::storage::types::EnrichmentTier;

use super::*;

mod batch;
mod types;

use batch::{GeminiArtifactBatchProcessor, GeminiReconciliationBatchProcessor};
use types::{
    GeminiBatchCreateRequest, GeminiBatchDefinition, GeminiBatchInputConfig, GeminiBatchOperation,
    GeminiBatchRequestEntry, GeminiBatchRequestMetadata, GeminiGenerateContentRequest,
    GeminiGenerateContentResponse, GeminiGenerationConfig, GeminiInlineBatchRequests,
    GeminiRequestContent, GeminiTextPart, GeminiThinkingConfig,
};

pub use types::{GeminiBatchEnrichmentRequest, GeminiBatchJob};

pub struct GeminiProcessorFactory {
    client: Arc<GeminiClient>,
    batch_client: Option<Arc<GeminiBatchClient>>,
    max_output_tokens: u32,
    extract_repair_max_output_tokens: u32,
    heavy_model: String,
    fast_model: String,
}

impl GeminiProcessorFactory {
    pub fn new(config: GeminiConfig) -> Result<Self, String> {
        let client = GeminiClient::new(&config).map_err(|err| err.to_string())?;

        Ok(Self {
            client: Arc::new(client),
            batch_client: if config.batch_enabled {
                Some(Arc::new(
                    GeminiBatchClient::new(&config).map_err(|err| err.to_string())?,
                ))
            } else {
                None
            },
            max_output_tokens: config.max_output_tokens,
            extract_repair_max_output_tokens: config
                .repair_max_output_tokens
                .max(config.max_output_tokens),
            heavy_model: config.heavy_model,
            fast_model: config.fast_model,
        })
    }
}

impl ArtifactProcessorFactory for GeminiProcessorFactory {
    fn build(&self, _tier: EnrichmentTier) -> Result<Box<dyn ArtifactProcessor>, ProcessorError> {
        let client: Arc<dyn InferenceClient> = self.client.clone();
        Ok(Box::new(ExtractionPipelineProcessor {
            client,
            model: self.heavy_model.clone(),
            max_output_tokens: Some(self.max_output_tokens),
            repair_max_output_tokens: Some(self.extract_repair_max_output_tokens),
            pipeline_name: "gemini_extraction_pipeline",
            provider_name: "gemini",
        }))
    }

    fn build_consolidation_processor(
        &self,
        _tier: EnrichmentTier,
    ) -> Result<Box<dyn super::ConsolidationProcessor>, ProcessorError> {
        Ok(Box::new(
            super::consolidation::HostedConsolidationProcessor {
                client: self.client.clone(),
                model: self.fast_model.clone(),
                repair_max_output_tokens: self.extract_repair_max_output_tokens,
            },
        ))
    }

    fn build_reconciliation_processor(
        &self,
        _tier: EnrichmentTier,
    ) -> Result<Box<dyn ReconciliationProcessor>, ProcessorError> {
        let client: Arc<dyn InferenceClient> = self.client.clone();
        Ok(Box::new(HostedReconciliationProcessor {
            client,
            model: self.fast_model.clone(),
            system_prompt: RECONCILIATION_SYSTEM_PROMPT,
        }))
    }

    fn build_batch_processor(
        &self,
        _tier: EnrichmentTier,
    ) -> Result<Option<Box<dyn ArtifactBatchProcessor>>, ProcessorError> {
        if let Some(batch_client) = &self.batch_client {
            let transport: Arc<dyn GeminiBatchTransport> = batch_client.clone();
            return Ok(Some(Box::new(GeminiArtifactBatchProcessor {
                client: transport,
                model: self.heavy_model.clone(),
                max_output_tokens: self.max_output_tokens,
                repair_max_output_tokens: self.extract_repair_max_output_tokens,
                pipeline_name: "gemini_extraction_pipeline",
                provider_name: "gemini",
            })));
        }
        let client: Arc<dyn InferenceClient> = self.client.clone();
        let processor: Box<dyn ArtifactProcessor> = Box::new(ExtractionPipelineProcessor {
            client,
            model: self.heavy_model.clone(),
            max_output_tokens: Some(self.max_output_tokens),
            repair_max_output_tokens: Some(self.extract_repair_max_output_tokens),
            pipeline_name: "gemini_extraction_pipeline",
            provider_name: "gemini",
        });
        Ok(Some(Box::new(SequentialArtifactBatchProcessor::new(
            processor, 16, 2_000_000,
        ))))
    }

    fn build_reconciliation_batch_processor(
        &self,
        _tier: EnrichmentTier,
    ) -> Result<Option<Box<dyn ReconciliationBatchProcessor>>, ProcessorError> {
        let Some(batch_client) = &self.batch_client else {
            return Ok(None);
        };
        let transport: Arc<dyn GeminiBatchTransport> = batch_client.clone();
        Ok(Some(Box::new(GeminiReconciliationBatchProcessor {
            client: transport,
            model: self.fast_model.clone(),
            max_output_tokens: self.max_output_tokens,
        })))
    }
}

struct GeminiClient {
    client: Client,
    base_url: String,
    max_output_tokens: u32,
    thinking_budget: Option<u32>,
}

impl GeminiClient {
    fn new(config: &GeminiConfig) -> Result<Self, ProcessorError> {
        let mut default_headers = HeaderMap::new();
        default_headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let api_key_header = HeaderName::from_static("x-goog-api-key");
        let api_key_value =
            HeaderValue::from_str(&config.api_key).map_err(|err| ProcessorError::Message {
                message: format!("invalid Gemini API key header: {err}"),
            })?;
        default_headers.insert(api_key_header, api_key_value);

        let client = Client::builder()
            .default_headers(default_headers)
            .timeout(Duration::from_secs(180))
            .build()
            .map_err(|source| ProcessorError::BuildHttpClient { source })?;

        Ok(Self {
            client,
            base_url: config.base_url.trim_end_matches('/').to_string(),
            max_output_tokens: config.max_output_tokens,
            thinking_budget: config.thinking_budget,
        })
    }

    fn complete_via_generate_content(
        &self,
        model: &str,
        system_prompt: &str,
        user_prompt: &str,
        schema: &serde_json::Value,
        max_output_tokens: u32,
    ) -> Result<InferenceResult, ProcessorError> {
        let endpoint = format!(
            "{}/{}:generateContent",
            self.base_url,
            normalize_model_resource(model)
        );

        let body = GeminiGenerateContentRequest {
            system_instruction: GeminiRequestContent {
                role: None,
                parts: vec![GeminiTextPart {
                    text: system_prompt.to_string(),
                }],
            },
            contents: vec![GeminiRequestContent {
                role: Some("user".to_string()),
                parts: vec![GeminiTextPart {
                    text: user_prompt.to_string(),
                }],
            }],
            generation_config: GeminiGenerationConfig {
                response_mime_type: Some("application/json".to_string()),
                response_schema: Some(normalize_gemini_response_schema(schema)),
                max_output_tokens,
                thinking_config: self
                    .thinking_budget
                    .map(|thinking_budget| GeminiThinkingConfig { thinking_budget }),
            },
        };
        let request_body = serde_json::to_vec(&body)
            .map_err(|source| ProcessorError::SerializePrompt { source })?;

        let response = self
            .client
            .post(endpoint)
            .body(request_body)
            .send()
            .map_err(|source| ProcessorError::SendInferenceRequest { source })?;

        let status = response.status();
        let headers = response.headers().clone();
        let response_text = response
            .text()
            .map_err(|source| ProcessorError::ReadInferenceResponse { source })?;

        if !status.is_success() {
            return Err(processor_http_status(
                status.as_u16(),
                &response_text,
                &headers,
            ));
        }

        let result = parse_generate_content_result(&response_text, max_output_tokens)?;
        if let Some(usage) = &result.usage {
            info!(
                "gemini generateContent model={} input_tokens={:?} output_tokens={:?} reasoning_tokens={:?} total_tokens={:?}",
                model,
                usage.input_tokens,
                usage.output_tokens,
                usage.reasoning_tokens,
                usage.total_tokens,
            );
        }
        Ok(result)
    }

    fn complete_json_with_max_output_tokens(
        &self,
        model: &str,
        system_prompt: &str,
        user_prompt: &str,
        schema: &serde_json::Value,
        max_output_tokens: u32,
    ) -> Result<InferenceResult, ProcessorError> {
        self.complete_via_generate_content(
            model,
            system_prompt,
            user_prompt,
            schema,
            max_output_tokens,
        )
    }
}

fn parse_generate_content_result(
    body: &str,
    max_output_tokens: u32,
) -> Result<InferenceResult, ProcessorError> {
    let parsed: GeminiGenerateContentResponse =
        serde_json::from_str(body).map_err(|source| ProcessorError::ParseInferenceResponse {
            source,
            body_preview: preview(body),
        })?;
    if parsed
        .primary_finish_reason()
        .is_some_and(|reason| reason.eq_ignore_ascii_case("MAX_TOKENS"))
    {
        let metadata = parsed
            .usage_metadata
            .as_ref()
            .map(|usage| {
                format!(
                    ", candidates_token_count={}, thoughts_token_count={}",
                    usage.candidates_token_count.unwrap_or_default(),
                    usage.thoughts_token_count.unwrap_or_default()
                )
            })
            .unwrap_or_default();
        return Err(ProcessorError::TruncatedInferenceOutput {
            provider: "Gemini",
            reason: "MAX_TOKENS".to_string(),
            detail: format!(" (max_output_tokens={max_output_tokens}{metadata})"),
        });
    }
    let output_text =
        parsed
            .flatten_text()
            .ok_or_else(|| ProcessorError::EmptyInferenceContent {
                provider: "Gemini",
                detail: parsed
                    .primary_finish_reason()
                    .map(|reason| format!(" (finish_reason={reason})"))
                    .unwrap_or_default(),
            })?;
    let usage = parsed
        .usage_metadata
        .clone()
        .and_then(InferenceUsage::from_gemini_usage);
    Ok(InferenceResult { output_text, usage })
}

fn normalize_gemini_response_schema(schema: &serde_json::Value) -> serde_json::Value {
    let unwrapped = schema.get("schema").unwrap_or(schema);
    sanitize_gemini_schema_value(unwrapped)
}

fn sanitize_gemini_schema_value(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut sanitized = serde_json::Map::new();
            for (key, child) in map {
                if matches!(
                    key.as_str(),
                    "additionalProperties"
                        | "strict"
                        | "name"
                        | "schema"
                        | "minLength"
                        | "maxLength"
                        | "minItems"
                        | "maxItems"
                        | "minimum"
                        | "maximum"
                        | "pattern"
                        | "default"
                        | "description"
                ) {
                    continue;
                }
                if key == "type" {
                    let normalized = match child {
                        serde_json::Value::String(value) => {
                            serde_json::Value::String(value.to_ascii_uppercase())
                        }
                        serde_json::Value::Array(values) => {
                            let mut non_null = values
                                .iter()
                                .filter_map(|value| value.as_str())
                                .filter(|value| *value != "null");
                            let first = non_null.next();
                            let second = non_null.next();
                            match (first, second) {
                                (Some(first), None)
                                    if values
                                        .iter()
                                        .any(|value| value.as_str() == Some("null")) =>
                                {
                                    sanitized.insert(
                                        "nullable".to_string(),
                                        serde_json::Value::Bool(true),
                                    );
                                    serde_json::Value::String(first.to_ascii_uppercase())
                                }
                                _ => sanitize_gemini_schema_value(child),
                            }
                        }
                        _ => sanitize_gemini_schema_value(child),
                    };
                    sanitized.insert(key.clone(), normalized);
                    continue;
                }
                if key == "properties" {
                    if let serde_json::Value::Object(props) = child {
                        let mut sanitized_props = serde_json::Map::new();
                        for (prop_name, prop_schema) in props {
                            sanitized_props.insert(
                                prop_name.clone(),
                                sanitize_gemini_schema_value(prop_schema),
                            );
                        }
                        sanitized.insert(key.clone(), serde_json::Value::Object(sanitized_props));
                        continue;
                    }
                }
                sanitized.insert(key.clone(), sanitize_gemini_schema_value(child));
            }
            serde_json::Value::Object(sanitized)
        }
        serde_json::Value::Array(values) => {
            serde_json::Value::Array(values.iter().map(sanitize_gemini_schema_value).collect())
        }
        _ => value.clone(),
    }
}

impl InferenceClient for GeminiClient {
    fn complete_json(
        &self,
        model: &str,
        system_prompt: &str,
        user_prompt: &str,
        schema: &serde_json::Value,
    ) -> Result<InferenceResult, ProcessorError> {
        self.complete_json_with_max_output_tokens(
            model,
            system_prompt,
            user_prompt,
            schema,
            self.max_output_tokens,
        )
    }

    fn complete_json_with_max_output_tokens_override(
        &self,
        model: &str,
        system_prompt: &str,
        user_prompt: &str,
        schema: &serde_json::Value,
        max_output_tokens: u32,
    ) -> Result<InferenceResult, ProcessorError> {
        self.complete_json_with_max_output_tokens(
            model,
            system_prompt,
            user_prompt,
            schema,
            max_output_tokens,
        )
    }
}

pub(super) trait GeminiBatchTransport: Send + Sync {
    fn max_batch_jobs(&self) -> usize;
    fn batch_max_bytes(&self) -> usize;
    fn submit_inline_batch(
        &self,
        model: &str,
        display_name: Option<&str>,
        requests: &[GeminiBatchEnrichmentRequest],
    ) -> Result<GeminiBatchJob, ProcessorError>;
    fn wait_for_batch(&self, name: &str) -> Result<GeminiBatchJob, ProcessorError>;
}

impl GeminiBatchTransport for GeminiBatchClient {
    fn max_batch_jobs(&self) -> usize {
        self.max_batch_jobs
    }

    fn batch_max_bytes(&self) -> usize {
        self.batch_max_bytes
    }

    fn submit_inline_batch(
        &self,
        model: &str,
        display_name: Option<&str>,
        requests: &[GeminiBatchEnrichmentRequest],
    ) -> Result<GeminiBatchJob, ProcessorError> {
        GeminiBatchClient::submit_inline_batch(self, model, display_name, requests)
    }

    fn wait_for_batch(&self, name: &str) -> Result<GeminiBatchJob, ProcessorError> {
        GeminiBatchClient::wait_for_batch(self, name)
    }
}

const MAX_BATCH_POLL_ATTEMPTS: u64 = 120;
const MAX_BATCH_POLL_TIME: Duration = Duration::from_secs(900);
const MAX_BATCH_HTTP_TIME: Duration = Duration::from_secs(180);

pub struct GeminiBatchClient {
    client: Client,
    base_url: String,
    max_output_tokens: u32,
    thinking_budget: Option<u32>,
    max_batch_jobs: usize,
    batch_max_bytes: usize,
    poll_interval: Duration,
}

impl GeminiBatchClient {
    pub fn new(config: &GeminiConfig) -> Result<Self, ProcessorError> {
        let mut default_headers = HeaderMap::new();
        default_headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let api_key_header = HeaderName::from_static("x-goog-api-key");
        let api_key_value =
            HeaderValue::from_str(&config.api_key).map_err(|err| ProcessorError::Message {
                message: format!("invalid Gemini API key header: {err}"),
            })?;
        default_headers.insert(api_key_header, api_key_value);

        let client = Client::builder()
            .default_headers(default_headers)
            .timeout(MAX_BATCH_HTTP_TIME)
            .build()
            .map_err(|source| ProcessorError::BuildHttpClient { source })?;

        Ok(Self {
            client,
            base_url: config.base_url.trim_end_matches('/').to_string(),
            max_output_tokens: config.max_output_tokens,
            thinking_budget: config.thinking_budget,
            max_batch_jobs: config.batch_max_jobs,
            batch_max_bytes: config.batch_max_bytes,
            poll_interval: config.batch_poll_interval,
        })
    }

    pub fn submit_inline_batch(
        &self,
        model: &str,
        display_name: Option<&str>,
        requests: &[GeminiBatchEnrichmentRequest],
    ) -> Result<GeminiBatchJob, ProcessorError> {
        let endpoint = format!(
            "{}/{}:batchGenerateContent",
            self.base_url,
            normalize_model_resource(model)
        );
        let request_body = serialize_batch_with_thinking(
            display_name,
            requests,
            self.max_output_tokens,
            self.thinking_budget,
        )?;
        if request_body.len() > self.batch_max_bytes {
            return Err(ProcessorError::InvalidInput {
                detail: format!(
                    "Gemini batch exceeds {} serialized bytes",
                    self.batch_max_bytes
                ),
            });
        }

        let response = self
            .client
            .post(endpoint)
            .body(request_body)
            .send()
            .map_err(|source| ProcessorError::SendInferenceRequest { source })?;

        let status = response.status();
        let headers = response.headers().clone();
        let response_text = response
            .text()
            .map_err(|source| ProcessorError::ReadInferenceResponse { source })?;

        if !status.is_success() {
            return Err(processor_http_status(
                status.as_u16(),
                &response_text,
                &headers,
            ));
        }

        let operation: GeminiBatchOperation =
            serde_json::from_str(&response_text).map_err(|source| {
                ProcessorError::ParseInferenceResponse {
                    source,
                    body_preview: preview(&response_text),
                }
            })?;
        let job = operation.into_batch_job()?;
        info!(
            "submitted gemini batch name={} display_name={:?} model={:?} requests={}",
            job.name,
            job.display_name,
            job.model,
            requests.len()
        );
        Ok(job)
    }

    pub fn get_batch(&self, name: &str) -> Result<GeminiBatchJob, ProcessorError> {
        self.fetch_batch_operation(name, MAX_BATCH_HTTP_TIME)?
            .into_batch_job()
    }

    fn fetch_batch_operation(
        &self,
        name: &str,
        timeout: Duration,
    ) -> Result<GeminiBatchOperation, ProcessorError> {
        let resource = name.trim_start_matches('/');
        let endpoint = if resource.starts_with("batches/") {
            format!("{}/{}", self.base_url, resource)
        } else {
            format!("{}/batches/{}", self.base_url, resource)
        };

        let response = self
            .client
            .get(endpoint)
            .timeout(timeout)
            .send()
            .map_err(|source| ProcessorError::SendInferenceRequest { source })?;

        let status = response.status();
        let headers = response.headers().clone();
        let response_text = response
            .text()
            .map_err(|source| ProcessorError::ReadInferenceResponse { source })?;

        if !status.is_success() {
            return Err(processor_http_status(
                status.as_u16(),
                &response_text,
                &headers,
            ));
        }

        serde_json::from_str(&response_text).map_err(|source| {
            ProcessorError::ParseInferenceResponse {
                source,
                body_preview: preview(&response_text),
            }
        })
    }

    pub fn wait_for_batch(&self, name: &str) -> Result<GeminiBatchJob, ProcessorError> {
        poll_batch(
            name,
            self.poll_interval,
            MAX_BATCH_POLL_ATTEMPTS,
            MAX_BATCH_POLL_TIME,
            |timeout| self.fetch_batch_operation(name, timeout.min(MAX_BATCH_HTTP_TIME)),
        )
    }
}

fn poll_batch(
    name: &str,
    interval: Duration,
    max_attempts: u64,
    max_wait: Duration,
    mut fetch: impl FnMut(Duration) -> Result<GeminiBatchOperation, ProcessorError>,
) -> Result<GeminiBatchJob, ProcessorError> {
    let deadline = Instant::now() + max_wait;
    let timeout_error = || ProcessorError::InferenceHttpStatus {
        status: 504,
        body_preview: format!("Gemini batch {name} exceeded its polling budget"),
        retry_after_seconds: None,
    };

    for attempt in 0..max_attempts {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        let (delay, last_error) = match fetch(remaining) {
            Ok(operation) => {
                let job = operation.into_batch_job()?;
                let state = job.state.as_deref().unwrap_or_default();
                if should_log_poll(attempt) {
                    info!("gemini batch name={name} poll={attempt} state={state}");
                }
                match state
                    .trim_start_matches("JOB_STATE_")
                    .trim_start_matches("BATCH_STATE_")
                {
                    "SUCCEEDED" => return Ok(job),
                    "FAILED" | "CANCELLED" | "EXPIRED" => {
                        return Err(ProcessorError::Message {
                            message: format!(
                                "Gemini batch {name} finished in terminal state {state}"
                            ),
                        });
                    }
                    _ => (interval, None),
                }
            }
            Err(err) if err.is_retryable() => {
                if should_log_poll(attempt) {
                    log::warn!(
                        "gemini batch name={name} poll={attempt} transient poll error={err}"
                    );
                }
                let retry_delay = err
                    .should_reschedule_without_attempt()
                    .then(|| err.retry_after_seconds())
                    .flatten()
                    .map(|seconds| Duration::from_secs(seconds.max(1) as u64));
                (retry_delay.unwrap_or(interval), Some(err))
            }
            Err(err) => return Err(err),
        };
        if attempt + 1 == max_attempts
            || delay >= deadline.saturating_duration_since(Instant::now())
        {
            return Err(last_error.unwrap_or_else(timeout_error));
        }
        thread::sleep(delay);
    }
    Err(timeout_error())
}

fn serialize_batch(
    display_name: Option<&str>,
    requests: &[GeminiBatchEnrichmentRequest],
    default_max_output_tokens: u32,
) -> Result<Vec<u8>, ProcessorError> {
    serialize_batch_with_thinking(display_name, requests, default_max_output_tokens, None)
}

fn serialize_batch_with_thinking(
    display_name: Option<&str>,
    requests: &[GeminiBatchEnrichmentRequest],
    default_max_output_tokens: u32,
    thinking_budget: Option<u32>,
) -> Result<Vec<u8>, ProcessorError> {
    let body = GeminiBatchCreateRequest {
        batch: GeminiBatchDefinition {
            display_name: display_name.map(|value| value.to_string()),
            input_config: GeminiBatchInputConfig {
                requests: GeminiInlineBatchRequests {
                    requests: requests
                        .iter()
                        .map(|request| GeminiBatchRequestEntry {
                            request: GeminiGenerateContentRequest {
                                system_instruction: GeminiRequestContent {
                                    role: None,
                                    parts: vec![GeminiTextPart {
                                        text: request.system_prompt.clone(),
                                    }],
                                },
                                contents: vec![GeminiRequestContent {
                                    role: Some("user".to_string()),
                                    parts: vec![GeminiTextPart {
                                        text: request.user_prompt.clone(),
                                    }],
                                }],
                                generation_config: GeminiGenerationConfig {
                                    response_mime_type: Some("application/json".to_string()),
                                    response_schema: Some(normalize_gemini_response_schema(
                                        &request.response_json_schema,
                                    )),
                                    max_output_tokens: request
                                        .max_output_tokens
                                        .unwrap_or(default_max_output_tokens),
                                    thinking_config: thinking_budget.map(|thinking_budget| {
                                        GeminiThinkingConfig { thinking_budget }
                                    }),
                                },
                            },
                            metadata: GeminiBatchRequestMetadata {
                                key: request.key.clone(),
                            },
                        })
                        .collect(),
                },
            },
        },
    };
    serde_json::to_vec(&body).map_err(|source| ProcessorError::SerializePrompt { source })
}

fn should_log_poll(poll_count: u64) -> bool {
    poll_count == 0 || poll_count.checked_rem(12) == Some(0)
}

fn normalize_model_resource(model: &str) -> String {
    if model.starts_with("models/") {
        model.to_string()
    } else {
        format!("models/{model}")
    }
}

fn batch_rpc_error(context: &str, error: &serde_json::Value) -> ProcessorError {
    let code = error.get("code").and_then(serde_json::Value::as_u64);
    let rpc_status = error.get("status").and_then(serde_json::Value::as_str);
    let status = match (code, rpc_status) {
        (Some(8 | 429), _) | (_, Some("RESOURCE_EXHAUSTED")) => 429,
        (Some(14), _) | (_, Some("UNAVAILABLE")) => 503,
        (Some(4), _) | (_, Some("DEADLINE_EXCEEDED")) => 504,
        (Some(13), _) | (_, Some("INTERNAL")) => 500,
        (Some(2 | 15), _) | (_, Some("UNKNOWN" | "DATA_LOSS")) => 500,
        (Some(code @ 400..=599), _) => code as u16,
        _ => {
            return ProcessorError::Message {
                message: format!(
                    "Gemini batch {context} failed: {}",
                    preview(&error.to_string())
                ),
            }
        }
    };
    ProcessorError::InferenceHttpStatus {
        status,
        body_preview: format!("Gemini batch {context}: {}", preview(&error.to_string())),
        retry_after_seconds: error.get("details").and_then(google_retry_delay_seconds),
    }
}

fn processor_http_status(status: u16, response_text: &str, headers: &HeaderMap) -> ProcessorError {
    ProcessorError::InferenceHttpStatus {
        status,
        body_preview: preview(response_text),
        retry_after_seconds: parse_retry_after_seconds(headers)
            .or_else(|| parse_google_retry_delay_seconds(response_text)),
    }
}

fn parse_retry_after_seconds(headers: &HeaderMap) -> Option<i64> {
    let value = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(seconds) = value.parse::<i64>() {
        return Some(seconds.max(1));
    }

    httpdate::parse_http_date(value)
        .ok()
        .and_then(|when| when.duration_since(SystemTime::now()).ok())
        .and_then(|delay| i64::try_from(delay.as_secs()).ok())
        .map(|seconds| seconds.max(1))
}

fn parse_google_retry_delay_seconds(response_text: &str) -> Option<i64> {
    let parsed: serde_json::Value = serde_json::from_str(response_text).ok()?;
    google_retry_delay_seconds(parsed.pointer("/error/details")?)
}

fn google_retry_delay_seconds(details: &serde_json::Value) -> Option<i64> {
    for detail in details.as_array()? {
        if detail.get("@type").and_then(serde_json::Value::as_str)
            != Some("type.googleapis.com/google.rpc.RetryInfo")
        {
            continue;
        }

        if let Some(delay) = detail.get("retryDelay").and_then(serde_json::Value::as_str) {
            return parse_google_duration_seconds(delay);
        }
    }
    None
}

fn parse_google_duration_seconds(value: &str) -> Option<i64> {
    let trimmed = value.trim().strip_suffix('s')?;
    let seconds = trimmed.parse::<f64>().ok()?;
    if !seconds.is_finite() || seconds <= 0.0 {
        return None;
    }
    Some(seconds.ceil() as i64)
}

#[cfg(test)]
mod response_tests {
    use super::*;

    #[test]
    fn max_tokens_returns_truncated_error_with_empty_or_partial_parts() {
        for parts in ["[]", r#"[{"text":"{\"partial\":"}]"#] {
            let body = format!(
                r#"{{"candidates":[{{"finishReason":"MAX_TOKENS","content":{{"parts":{parts}}}}}],"usageMetadata":{{"candidatesTokenCount":4000,"thoughtsTokenCount":1200}}}}"#
            );
            let err = parse_generate_content_result(&body, 4000)
                .expect_err("MAX_TOKENS should fail as truncated");
            assert!(matches!(
                err,
                ProcessorError::TruncatedInferenceOutput {
                    provider: "Gemini",
                    ref reason,
                    ref detail,
                } if reason == "MAX_TOKENS"
                    && detail.contains("max_output_tokens=4000")
                    && detail.contains("candidates_token_count=4000")
            ));
        }
    }

    #[test]
    fn empty_stop_response_returns_empty_inference_content() {
        let body = r#"{"candidates":[{"finishReason":"STOP","content":{"parts":[]}}]}"#;
        let err = parse_generate_content_result(body, 4000)
            .expect_err("empty STOP response should fail as empty content");
        assert!(matches!(
            err,
            ProcessorError::EmptyInferenceContent {
                provider: "Gemini",
                ..
            }
        ));
    }

    #[test]
    fn normalize_gemini_response_schema_preserves_property_names_matching_keywords() {
        let normalized = normalize_gemini_response_schema(
            &crate::processor::extraction_pipeline::extraction_output_schema_wrapper(),
        );
        let entity_props = &normalized["properties"]["entities"]["items"]["properties"];
        assert_eq!(entity_props["description"]["type"], "STRING");
        assert_eq!(entity_props["display_name"]["type"], "STRING");
        assert_eq!(entity_props["entity_type"]["type"], "STRING");
    }

    #[test]
    fn polling_stops_on_all_expired_states() {
        for state in ["JOB_STATE_EXPIRED", "EXPIRED", "BATCH_STATE_EXPIRED"] {
            let mut calls = 0;
            let error = poll_batch("batch", Duration::ZERO, 2, Duration::from_secs(1), |_| {
                calls += 1;
                Ok(serde_json::from_value(serde_json::json!({
                    "name": "batch", "metadata": { "state": state }
                }))
                .unwrap())
            })
            .unwrap_err();
            assert_eq!(calls, 1);
            assert!(error.to_string().contains(state));
        }
    }

    #[test]
    fn polling_stops_on_operation_error_even_if_worker_can_retry_it() {
        let mut calls = 0;
        let error = poll_batch("batch", Duration::ZERO, 2, Duration::from_secs(1), |_| {
            calls += 1;
            Ok(serde_json::from_value(serde_json::json!({
                "name": "batch", "error": { "code": 14, "message": "unavailable" }
            }))
            .unwrap())
        })
        .unwrap_err();
        assert_eq!(calls, 1);
        assert!(matches!(
            error,
            ProcessorError::InferenceHttpStatus { status: 503, .. }
        ));
    }

    #[test]
    fn polling_bounds_attempts_and_rejects_delays_past_deadline() {
        let pending: GeminiBatchOperation = serde_json::from_value(serde_json::json!({
            "name": "batch", "metadata": { "state": "JOB_STATE_PENDING" }
        }))
        .unwrap();
        for (interval, max_attempts, expected_calls) in
            [(Duration::ZERO, 3, 3), (Duration::from_secs(2), 3, 1)]
        {
            let mut calls = 0;
            let error = poll_batch(
                "batch",
                interval,
                max_attempts,
                Duration::from_secs(1),
                |remaining| {
                    calls += 1;
                    assert!(remaining <= Duration::from_secs(1));
                    Ok(pending.clone())
                },
            )
            .unwrap_err();
            assert_eq!(calls, expected_calls);
            assert!(error.is_retryable());
        }
    }

    #[test]
    fn polling_preserves_429_when_requested_delay_exceeds_budget() {
        let mut calls = 0;
        let error = poll_batch("batch", Duration::ZERO, 3, Duration::from_secs(1), |_| {
            calls += 1;
            Err(ProcessorError::InferenceHttpStatus {
                status: 429,
                body_preview: "quota".into(),
                retry_after_seconds: Some(90),
            })
        })
        .unwrap_err();
        assert_eq!(calls, 1);
        assert!(error.should_reschedule_without_attempt());
        assert_eq!(error.retry_after_seconds(), Some(90));
    }

    #[test]
    fn factory_enables_native_batch_processor_when_configured() {
        let config = GeminiConfig {
            api_key: "test-key".to_string(),
            base_url: "https://generativelanguage.googleapis.com/v1beta".to_string(),
            max_output_tokens: 4000,
            repair_max_output_tokens: 8000,
            thinking_budget: None,
            heavy_model: "gemini-2.5-pro".to_string(),
            fast_model: "gemini-2.5-flash".to_string(),
            batch_enabled: true,
            batch_max_jobs: 7,
            batch_max_bytes: 123_456,
            batch_poll_interval: Duration::from_secs(1),
        };
        let factory = GeminiProcessorFactory::new(config).expect("factory should build");
        let batch = factory
            .build_batch_processor(EnrichmentTier::Default)
            .expect("batch processor should build")
            .expect("batch processor should be enabled");
        assert_eq!(batch.max_batch_jobs(), 7);
        assert_eq!(batch.max_batch_bytes(), 123_456);
    }
}
