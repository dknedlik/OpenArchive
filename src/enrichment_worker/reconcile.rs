use super::consolidate::{enqueue_entities, touched_entities};
use super::context::WorkerContext;
use super::embedding::{build_embedding_job, RETRYABLE_INFERENCE_BACKOFF_SECONDS};
use super::jobs::{
    fail_job, fail_job_message, handle_processor_error, has_reconciliation_candidates,
    mark_job_retryable_message,
};
use super::{complete_job, new_id};
use crate::domain::SourceTimestamp;
use crate::embedding::EmbeddingProvider;
use crate::processor::{
    memory_candidate_key_from_fields, ArtifactProcessorOutput, EntityOutput, MemoryOutput,
    ReconciliationProcessorInput, SummaryOutput,
};
use crate::storage::consolidation_store::ConsolidationSource;
use crate::storage::{
    ArchiveLinkType, ArtifactExtractionResult, ArtifactReconcilePayload, CandidateEntity,
    ClaimedJob, ClassificationTag, CrossArtifactReadStore, DerivationRunStatus, DerivationRunType,
    DerivedObjectPayload, DerivedObjectSearchResult, DerivedObjectType, ExtractedMemory,
    InputScopeType, MemoryObjectJson, NewArchiveLink, NewDerivationRun, NewDerivedObject,
    NewObjectSupport, ObjectReconcilePayload, ObjectStatus, OriginKind, ReconciliationDecision,
    ReconciliationDecisionKind, ScopeType, SourceType, SummaryObjectJson, WriteDerivationAttempt,
    WriteDerivedObject,
};
use std::collections::{HashMap, HashSet};

const RECONCILE_EMBEDDING_DETERMINISTIC_THRESHOLD: f32 = 0.90;
const RECONCILE_EMBEDDING_AMBIGUOUS_THRESHOLD: f32 = 0.77;
const RECONCILE_EMBEDDING_LOOKUP_LIMIT: usize = 3;

pub(super) fn process_reconcile_job_batch(
    worker_id: &str,
    claimed_jobs: Vec<ClaimedJob>,
    ctx: &WorkerContext<'_>,
    batch_processor: &dyn crate::processor::ReconciliationBatchProcessor,
) -> std::result::Result<(), String> {
    let job_store = ctx.job_store;
    let read_store = ctx.read_store;
    let state_store = ctx.state_store;
    let enqueue_embeddings = ctx.embedding_store.is_some() && ctx.embedding_provider.is_some();
    let mut batchable = Vec::new();
    let mut fallbacks = Vec::new();

    for claimed_job in claimed_jobs {
        let payload = match ArtifactReconcilePayload::from_json(&claimed_job.payload_json) {
            Ok(payload) => payload,
            Err(err) => {
                fail_job(
                    job_store,
                    worker_id,
                    &claimed_job.job_id,
                    "Failed to parse reconcile payload JSON",
                    err,
                );
                continue;
            }
        };
        let artifact_id = claimed_job
            .artifact_id
            .as_deref()
            .unwrap_or(&payload.artifact_id);
        let loaded = match read_store.load_artifact_for_enrichment(artifact_id) {
            Ok(Some(loaded)) => loaded,
            Ok(None) => {
                fail_job_message(
                    job_store,
                    worker_id,
                    &claimed_job.job_id,
                    format!("Artifact {artifact_id} not found for reconciliation"),
                );
                continue;
            }
            Err(err) => {
                fail_job(
                    job_store,
                    worker_id,
                    &claimed_job.job_id,
                    "Failed to load artifact for reconciliation",
                    err,
                );
                continue;
            }
        };
        let extraction_result =
            match state_store.load_extraction_result(&payload.extraction_result_id) {
                Ok(Some(result)) => result,
                Ok(None) => {
                    fail_job_message(
                        job_store,
                        worker_id,
                        &claimed_job.job_id,
                        format!(
                            "Extraction result {} not found",
                            payload.extraction_result_id
                        ),
                    );
                    continue;
                }
                Err(err) => {
                    fail_job(
                        job_store,
                        worker_id,
                        &claimed_job.job_id,
                        "Failed to load extraction result for reconciliation",
                        err,
                    );
                    continue;
                }
            };
        let input = match build_reconciliation_input(
            &loaded.artifact.artifact_id,
            &payload.source_type,
            &extraction_result,
        ) {
            Ok(input) => input,
            Err(err) => {
                fail_job(
                    job_store,
                    worker_id,
                    &claimed_job.job_id,
                    "Failed to build reconciliation input",
                    err,
                );
                continue;
            }
        };
        let prepared = match prepare_reconciliation_work(
            &input,
            ctx.cross_artifact_store,
            ctx.embedding_provider,
        ) {
            Ok(prepared) => prepared,
            Err(err) => {
                fail_job_message(
                    job_store,
                    worker_id,
                    &claimed_job.job_id,
                    format!("Failed to prepare reconciliation candidates: {err}"),
                );
                continue;
            }
        };
        if let Some(ambiguous_input) = prepared.ambiguous_input {
            if batch_processor
                .estimate_size_bytes(&ambiguous_input)
                .unwrap_or(usize::MAX)
                <= batch_processor.max_batch_bytes()
            {
                batchable.push((
                    claimed_job,
                    loaded,
                    extraction_result,
                    prepared.deterministic_outputs,
                    ambiguous_input,
                ));
            } else {
                fallbacks.push(claimed_job);
            }
        } else {
            let decisions = build_reconciliation_decisions(
                &claimed_job,
                &extraction_result,
                prepared.deterministic_outputs,
            );
            if let Err(err) = state_store.save_reconciliation_decisions(&decisions) {
                let _ = fail_job(
                    job_store,
                    worker_id,
                    &claimed_job.job_id,
                    "Failed to persist reconciliation decisions",
                    err,
                );
                continue;
            }
            let attempt = build_derivation_attempt(
                &claimed_job,
                &loaded.artifact.artifact_id,
                &extraction_result,
                &decisions,
                enqueue_embeddings,
            );
            if let Err(err) = persist_reconciliation(ctx, attempt) {
                let _ = fail_job(
                    job_store,
                    worker_id,
                    &claimed_job.job_id,
                    "Failed to persist derivation output",
                    err,
                );
                continue;
            }
            complete_job(job_store, worker_id, &claimed_job.job_id)?;
        }
    }

    if !batchable.is_empty() {
        let inputs: Vec<_> = batchable
            .iter()
            .map(|(_, _, _, _, input)| input.clone())
            .collect();
        let results = batch_processor.process_batch(&inputs);
        for ((claimed_job, loaded, extraction_result, deterministic_outputs, input), result) in
            batchable.into_iter().zip(results)
        {
            match result {
                Ok(outputs) => {
                    let decisions = if !has_reconciliation_candidates(&extraction_result) {
                        vec![ReconciliationDecision {
                            reconciliation_decision_id: new_id("reconcile"),
                            artifact_id: extraction_result.artifact_id.clone(),
                            job_id: claimed_job.job_id.clone(),
                            extraction_result_id: extraction_result.extraction_result_id.clone(),
                            pipeline_name: "artifact_reconciliation".to_string(),
                            pipeline_version: "v2".to_string(),
                            decision_kind: ReconciliationDecisionKind::InsufficientEvidence,
                            target_kind: "artifact".to_string(),
                            target_key: extraction_result.artifact_id.clone(),
                            matched_object_id: None,
                            rationale: "No candidate memories or entities were extracted for reconciliation.".to_string(),
                            status: "completed".to_string(),
                            error_message: None,
                        }]
                    } else {
                        let mut combined_outputs = deterministic_outputs;
                        combined_outputs.extend(validate_model_matches(outputs, &input));
                        build_reconciliation_decisions(
                            &claimed_job,
                            &extraction_result,
                            combined_outputs,
                        )
                    };
                    if let Err(err) = state_store.save_reconciliation_decisions(&decisions) {
                        let _ = fail_job(
                            job_store,
                            worker_id,
                            &claimed_job.job_id,
                            "Failed to persist reconciliation decisions",
                            err,
                        );
                        continue;
                    }
                    let attempt = build_derivation_attempt(
                        &claimed_job,
                        &loaded.artifact.artifact_id,
                        &extraction_result,
                        &decisions,
                        enqueue_embeddings,
                    );
                    if let Err(err) = persist_reconciliation(ctx, attempt) {
                        let _ = fail_job(
                            job_store,
                            worker_id,
                            &claimed_job.job_id,
                            "Failed to persist derivation output",
                            err,
                        );
                        continue;
                    }
                    complete_job(job_store, worker_id, &claimed_job.job_id)?;
                }
                Err(err) => {
                    let _ = handle_processor_error(job_store, worker_id, &claimed_job.job_id, err);
                }
            }
        }
    }

    for claimed_job in fallbacks {
        process_reconcile_job(worker_id, &claimed_job, ctx, enqueue_embeddings)?;
    }

    Ok(())
}

pub(super) fn process_reconcile_job(
    worker_id: &str,
    claimed_job: &ClaimedJob,
    ctx: &WorkerContext<'_>,
    enqueue_embedding_jobs: bool,
) -> std::result::Result<(), String> {
    let job_store = ctx.job_store;
    let read_store = ctx.read_store;
    let state_store = ctx.state_store;
    let processor_factory = ctx.processor_factory;
    let payload =
        ArtifactReconcilePayload::from_json(&claimed_job.payload_json).map_err(|err| {
            fail_job(
                job_store,
                worker_id,
                &claimed_job.job_id,
                "Failed to parse reconcile payload JSON",
                err,
            )
        })?;

    let artifact_id = claimed_job
        .artifact_id
        .as_deref()
        .unwrap_or(&payload.artifact_id);
    let loaded = read_store
        .load_artifact_for_enrichment(artifact_id)
        .map_err(|err| {
            fail_job(
                job_store,
                worker_id,
                &claimed_job.job_id,
                "Failed to load artifact for reconciliation",
                err,
            )
        })?
        .ok_or_else(|| {
            fail_job_message(
                job_store,
                worker_id,
                &claimed_job.job_id,
                format!("Artifact {artifact_id} not found for reconciliation"),
            )
        })?;
    let extraction_result = state_store
        .load_extraction_result(&payload.extraction_result_id)
        .map_err(|err| {
            fail_job(
                job_store,
                worker_id,
                &claimed_job.job_id,
                "Failed to load extraction result for reconciliation",
                err,
            )
        })?
        .ok_or_else(|| {
            fail_job_message(
                job_store,
                worker_id,
                &claimed_job.job_id,
                format!(
                    "Extraction result {} not found",
                    payload.extraction_result_id
                ),
            )
        })?;
    let decisions = if !has_reconciliation_candidates(&extraction_result) {
        vec![ReconciliationDecision {
            reconciliation_decision_id: new_id("reconcile"),
            artifact_id: extraction_result.artifact_id.clone(),
            job_id: claimed_job.job_id.clone(),
            extraction_result_id: extraction_result.extraction_result_id.clone(),
            pipeline_name: "artifact_reconciliation".to_string(),
            pipeline_version: "v2".to_string(),
            decision_kind: ReconciliationDecisionKind::InsufficientEvidence,
            target_kind: "artifact".to_string(),
            target_key: extraction_result.artifact_id.clone(),
            matched_object_id: None,
            rationale: "No candidate memories or entities were extracted for reconciliation."
                .to_string(),
            status: "completed".to_string(),
            error_message: None,
        }]
    } else {
        let input = build_reconciliation_input(
            &loaded.artifact.artifact_id,
            &payload.source_type,
            &extraction_result,
        )
        .map_err(|err| {
            fail_job(
                job_store,
                worker_id,
                &claimed_job.job_id,
                "Failed to build reconciliation input",
                err,
            )
        })?;
        let prepared =
            prepare_reconciliation_work(&input, ctx.cross_artifact_store, ctx.embedding_provider)
                .map_err(|err| {
                fail_job_message(
                    job_store,
                    worker_id,
                    &claimed_job.job_id,
                    format!("Failed to prepare reconciliation candidates: {err}"),
                )
            })?;
        let mut outputs = prepared.deterministic_outputs;
        if let Some(ambiguous_input) = prepared.ambiguous_input {
            let processor = processor_factory
                .build_reconciliation_processor(claimed_job.enrichment_tier)
                .map_err(|err| {
                    fail_job(
                        job_store,
                        worker_id,
                        &claimed_job.job_id,
                        "Failed to build reconciliation processor",
                        err,
                    )
                })?;
            let inferred_outputs = processor.reconcile(&ambiguous_input).map_err(|err| {
                handle_processor_error(job_store, worker_id, &claimed_job.job_id, err)
            })?;
            outputs.extend(validate_model_matches(inferred_outputs, &ambiguous_input));
        }
        build_reconciliation_decisions(claimed_job, &extraction_result, outputs)
    };
    state_store
        .save_reconciliation_decisions(&decisions)
        .map_err(|err| {
            fail_job(
                job_store,
                worker_id,
                &claimed_job.job_id,
                "Failed to persist reconciliation decisions",
                err,
            )
        })?;

    let attempt = build_derivation_attempt(
        claimed_job,
        &loaded.artifact.artifact_id,
        &extraction_result,
        &decisions,
        enqueue_embedding_jobs,
    );
    persist_reconciliation(ctx, attempt).map_err(|err| {
        fail_job(
            job_store,
            worker_id,
            &claimed_job.job_id,
            "Failed to persist derivation output",
            err,
        )
    })?;

    complete_job(job_store, worker_id, &claimed_job.job_id)?;
    Ok(())
}

fn persist_reconciliation(
    ctx: &WorkerContext<'_>,
    attempt: WriteDerivationAttempt,
) -> crate::error::StorageResult<()> {
    let artifact_id = attempt.run.artifact_id.clone();
    let consolidation = ctx
        .consolidation
        .filter(|resources| resources.config.enabled);
    let mut entities = std::collections::BTreeSet::new();
    if consolidation.is_some() {
        if let Some(artifact_id) = artifact_id.as_deref() {
            entities.extend(touched_entities(
                ctx,
                ConsolidationSource::Artifact(artifact_id),
            ));
        }
        for link in &attempt.archive_links {
            if matches!(
                link.link_type,
                ArchiveLinkType::Contradicts | ArchiveLinkType::Supersedes
            ) {
                entities.extend(touched_entities(
                    ctx,
                    ConsolidationSource::Object(&link.target_object_id),
                ));
            }
        }
    }
    ctx.derived_store.write_derivation_attempt(attempt)?;
    if let (Some(resources), Some(artifact_id)) = (consolidation, artifact_id) {
        entities.extend(touched_entities(
            ctx,
            ConsolidationSource::Artifact(&artifact_id),
        ));
        enqueue_entities(resources, entities, "artifact_reconcile", None);
    }
    Ok(())
}

/// Object-scoped reconciliation for live MCP writebacks (`JobType::ObjectReconcile`).
///
/// Excludes only `derived_object_id` (not `artifact_id`) so sibling memories
/// written into the same daily `mcp_live` session artifact can reconcile against
/// each other as well as against older imported artifacts.
pub(super) fn process_object_reconcile_job(
    worker_id: &str,
    claimed_job: &ClaimedJob,
    ctx: &WorkerContext<'_>,
) -> std::result::Result<(), String> {
    let job_store = ctx.job_store;
    let payload = ObjectReconcilePayload::from_json(&claimed_job.payload_json).map_err(|err| {
        fail_job(
            job_store,
            worker_id,
            &claimed_job.job_id,
            "Failed to parse object_reconcile payload JSON",
            err,
        )
    })?;

    let Some(lookup_store) = ctx.lookup_store else {
        complete_job(job_store, worker_id, &claimed_job.job_id)?;
        return Ok(());
    };
    let Some(writeback_store) = ctx.writeback_store else {
        complete_job(job_store, worker_id, &claimed_job.job_id)?;
        return Ok(());
    };
    let Some(cross_artifact_store) = ctx.cross_artifact_store else {
        complete_job(job_store, worker_id, &claimed_job.job_id)?;
        return Ok(());
    };

    // Only reconcile objects that are still `active` (skip retired/superseded targets).
    let active_targets = lookup_store
        .load_active_objects_by_ids(std::slice::from_ref(&payload.derived_object_id))
        .map_err(|err| {
            fail_job(
                job_store,
                worker_id,
                &claimed_job.job_id,
                "Failed to load target object for object_reconcile",
                err,
            )
        })?;
    let Some(target) = active_targets.into_iter().next() else {
        complete_job(job_store, worker_id, &claimed_job.job_id)?;
        return Ok(());
    };

    if !matches!(
        target.derived_object_type,
        DerivedObjectType::Memory | DerivedObjectType::Entity
    ) {
        complete_job(job_store, worker_id, &claimed_job.job_id)?;
        return Ok(());
    }

    let mut matched_link: Option<(String, ArchiveLinkType, String)> = None;

    // 1. Exact candidate_key match (excluding only this object_id, NOT its session artifact).
    if let Some(candidate_key) = target
        .candidate_key
        .as_deref()
        .map(str::trim)
        .filter(|k| !k.is_empty())
    {
        let exact = cross_artifact_store
            .find_related_by_candidate_keys(
                None,
                Some(&target.derived_object_id),
                &[candidate_key.to_string()],
                5,
            )
            .map_err(|err| {
                fail_job(
                    job_store,
                    worker_id,
                    &claimed_job.job_id,
                    "Failed exact key lookup during object_reconcile",
                    err,
                )
            })?;
        if let Some(existing) = exact
            .into_iter()
            .find(|item| item.derived_object_type == target.derived_object_type)
        {
            matched_link = Some((
                existing.derived_object_id,
                ArchiveLinkType::Supports,
                "Exact candidate_key match during object reconciliation.".to_string(),
            ));
        }
    }

    // 2. Semantic match when no exact match was found and embeddings are available.
    if matched_link.is_none() {
        if let Some(embedding_provider) = ctx.embedding_provider {
            let query_text = match (target.title.as_deref(), target.body_text.as_deref()) {
                (Some(t), Some(b)) if !t.trim().is_empty() => format!("{t}\n\n{b}"),
                (_, Some(b)) => b.to_string(),
                (Some(t), None) => t.to_string(),
                (None, None) => String::new(),
            };
            if !query_text.trim().is_empty() {
                let vectors = embedding_provider
                    .embed_texts(&[query_text])
                    .map_err(|err| {
                        let message = format!("Object reconcile embedding failed: {err}");
                        if super::embedding::embedding_error_is_retryable(&err) {
                            mark_job_retryable_message(
                                job_store,
                                worker_id,
                                &claimed_job.job_id,
                                message,
                                RETRYABLE_INFERENCE_BACKOFF_SECONDS,
                            )
                        } else {
                            fail_job_message(job_store, worker_id, &claimed_job.job_id, message)
                        }
                    })?;
                if let Some(vector) = vectors.first() {
                    let matches = match cross_artifact_store.find_related_by_embedding(
                        None,
                        Some(&target.derived_object_id),
                        target.derived_object_type,
                        vector,
                        RECONCILE_EMBEDDING_LOOKUP_LIMIT,
                    ) {
                        Ok(matches) => matches,
                        Err(crate::error::StorageError::UnsupportedOperation { .. }) => Vec::new(),
                        Err(err) => {
                            return Err(mark_job_retryable_message(
                                job_store,
                                worker_id,
                                &claimed_job.job_id,
                                format!("Vector search failed during object_reconcile: {err}"),
                                RETRYABLE_INFERENCE_BACKOFF_SECONDS,
                            ));
                        }
                    };
                    if let Some(top) = matches.first() {
                        let sim = top.similarity_score.unwrap_or(0.0);
                        if target.derived_object_type == DerivedObjectType::Memory
                            && sim >= RECONCILE_EMBEDDING_DETERMINISTIC_THRESHOLD
                        {
                            matched_link = Some((
                                top.derived_object_id.clone(),
                                ArchiveLinkType::Supports,
                                format!(
                                    "Deterministic embedding match during object reconciliation (similarity {sim:.3})."
                                ),
                            ));
                        } else if sim >= RECONCILE_EMBEDDING_AMBIGUOUS_THRESHOLD {
                            let processor = ctx
                                .processor_factory
                                .build_reconciliation_processor(claimed_job.enrichment_tier)
                                .map_err(|err| {
                                    fail_job(
                                        job_store,
                                        worker_id,
                                        &claimed_job.job_id,
                                        "Failed to build reconciliation processor during object_reconcile",
                                        err,
                                    )
                                })?;
                            let target_key = target
                                .candidate_key
                                .clone()
                                .unwrap_or_else(|| target.derived_object_id.clone());
                            let target_kind = match target.derived_object_type {
                                DerivedObjectType::Memory => "memory",
                                DerivedObjectType::Entity => "entity",
                                DerivedObjectType::Summary => "summary",
                            };
                            let cases = vec![AmbiguousReconcileCase {
                                target_kind: target_kind.to_string(),
                                target_key: target_key.clone(),
                                embedding_matches: matches
                                    .iter()
                                    .map(|m| AmbiguousReconcileMatch {
                                        object_id: m.derived_object_id.clone(),
                                        artifact_id: m.artifact_id.clone().unwrap_or_default(),
                                        similarity_score: m.similarity_score.unwrap_or(0.0),
                                        candidate_key: m.candidate_key.clone(),
                                        title: m.title.clone(),
                                        body_text: m.body_text.clone(),
                                    })
                                    .collect(),
                            }];
                            let (memories, entities) = match target.derived_object_type {
                                DerivedObjectType::Memory => (
                                    vec![MemoryOutput {
                                        candidate_key: target_key.clone(),
                                        title: target.title.clone(),
                                        body_text: target.body_text.clone().unwrap_or_default(),
                                        memory_type: "reference".to_string(),
                                        memory_scope: target.scope_type,
                                        memory_scope_value: target
                                            .artifact_id
                                            .clone()
                                            .unwrap_or_else(|| "global".to_string()),
                                    }],
                                    Vec::new(),
                                ),
                                DerivedObjectType::Entity => (
                                    Vec::new(),
                                    vec![EntityOutput {
                                        entity_key: target_key.clone(),
                                        display_name: target
                                            .title
                                            .clone()
                                            .unwrap_or_else(|| target_key.clone()),
                                        entity_type: "concept".to_string(),
                                        description: target.body_text.clone(),
                                    }],
                                ),
                                DerivedObjectType::Summary => (Vec::new(), Vec::new()),
                            };
                            let retrieval_results_json = serde_json::to_string_pretty(&cases)
                                .map_err(|err| {
                                    fail_job(
                                        job_store,
                                        worker_id,
                                        &claimed_job.job_id,
                                        "Failed to serialize object_reconcile cases",
                                        err,
                                    )
                                })?;
                            let reconcile_input = ReconciliationProcessorInput {
                                artifact_id: target
                                    .artifact_id
                                    .clone()
                                    .unwrap_or_else(|| "global".to_string()),
                                source_type: SourceType::McpLive,
                                summary: SummaryOutput {
                                    title: target.title.clone(),
                                    body_text: target.body_text.clone().unwrap_or_default(),
                                },
                                memories,
                                entities,
                                relationships: Vec::new(),
                                retrieval_results_json,
                            };
                            let outputs = processor.reconcile(&reconcile_input).map_err(|err| {
                                handle_processor_error(
                                    job_store,
                                    worker_id,
                                    &claimed_job.job_id,
                                    err,
                                )
                            })?;
                            if let Some(decision) =
                                validate_model_matches(outputs, &reconcile_input)
                                    .into_iter()
                                    .next()
                            {
                                if let (Some(link_type), Some(matched_id)) = (
                                    reconciliation_link_type(decision.decision_kind),
                                    decision.matched_object_id,
                                ) {
                                    matched_link =
                                        Some((matched_id, link_type, decision.rationale));
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    let mut entities = std::collections::BTreeSet::new();
    entities.extend(touched_entities(
        ctx,
        ConsolidationSource::Object(&target.derived_object_id),
    ));
    if let Some((matched_object_id, link_type, rationale)) = matched_link {
        if matched_object_id != target.derived_object_id {
            let link = NewArchiveLink {
                archive_link_id: new_id("alink"),
                source_object_id: target.derived_object_id.clone(),
                target_object_id: matched_object_id.clone(),
                link_type,
                predicate: Some(link_type.as_str().to_string()),
                confidence_score: None,
                rationale: Some(rationale),
                contributed_by: Some("object_reconciliation".to_string()),
                valid_from: None,
                valid_to: None,
            };
            writeback_store.store_archive_link(&link).map_err(|err| {
                fail_job(
                    job_store,
                    worker_id,
                    &claimed_job.job_id,
                    "Failed to persist object reconciliation link",
                    err,
                )
            })?;
            entities.extend(touched_entities(
                ctx,
                ConsolidationSource::Object(&matched_object_id),
            ));
        }
    }

    if let Some(resources) = ctx
        .consolidation
        .filter(|resources| resources.config.enabled)
    {
        enqueue_entities(resources, entities, "object_reconcile", None);
    }
    complete_job(job_store, worker_id, &claimed_job.job_id)?;
    Ok(())
}

fn build_reconciliation_input(
    artifact_id: &str,
    source_type: &str,
    extraction_result: &ArtifactExtractionResult,
) -> std::result::Result<ReconciliationProcessorInput, serde_json::Error> {
    build_reconciliation_input_from_outputs(
        artifact_id,
        SourceType::parse(source_type).expect("validated source_type during payload parsing"),
        SummaryOutput {
            title: extraction_result.summary_title.clone(),
            body_text: extraction_result.summary_body_text.clone(),
        },
        extraction_result
            .memories
            .iter()
            .map(|memory| MemoryOutput {
                candidate_key: if memory.candidate_key.is_empty() {
                    memory_candidate_key_from_fields(
                        &memory.memory_type,
                        memory.memory_scope,
                        &memory.memory_scope_value,
                        memory.title.as_deref(),
                        &memory.body_text,
                    )
                } else {
                    memory.candidate_key.clone()
                },
                title: memory.title.clone(),
                body_text: memory.body_text.clone(),
                memory_type: memory.memory_type.clone(),
                memory_scope: memory.memory_scope,
                memory_scope_value: memory.memory_scope_value.clone(),
            })
            .collect(),
        extraction_result
            .entities
            .iter()
            .map(|entity| EntityOutput {
                entity_key: entity.entity_key.clone(),
                display_name: entity.display_name.clone(),
                entity_type: entity.entity_type.clone(),
                description: entity.description.clone(),
            })
            .collect(),
        "[]".to_string(),
    )
}

pub fn build_reconciliation_input_from_processor_output(
    artifact_id: &str,
    source_type: SourceType,
    output: &ArtifactProcessorOutput,
) -> std::result::Result<ReconciliationProcessorInput, serde_json::Error> {
    build_reconciliation_input_from_outputs(
        artifact_id,
        source_type,
        output.summary.clone(),
        output.memories.clone(),
        output.entities.clone(),
        "[]".to_string(),
    )
}

fn build_reconciliation_input_from_outputs(
    artifact_id: &str,
    source_type: SourceType,
    summary: SummaryOutput,
    memories: Vec<MemoryOutput>,
    entities: Vec<EntityOutput>,
    retrieval_results_json: String,
) -> std::result::Result<ReconciliationProcessorInput, serde_json::Error> {
    Ok(ReconciliationProcessorInput {
        artifact_id: artifact_id.to_string(),
        source_type,
        summary,
        memories,
        entities,
        relationships: Vec::new(),
        retrieval_results_json,
    })
}

#[derive(Clone)]
enum ReconcileCandidate {
    Memory(MemoryOutput),
    Entity(EntityOutput),
}

impl ReconcileCandidate {
    fn target_kind(&self) -> &'static str {
        match self {
            Self::Memory(_) => "memory",
            Self::Entity(_) => "entity",
        }
    }

    fn target_key(&self) -> String {
        match self {
            Self::Memory(memory) => memory.candidate_key.clone(),
            Self::Entity(entity) => entity.entity_key.clone(),
        }
    }

    fn derived_object_type(&self) -> DerivedObjectType {
        match self {
            Self::Memory(_) => DerivedObjectType::Memory,
            Self::Entity(_) => DerivedObjectType::Entity,
        }
    }

    fn title(&self) -> Option<String> {
        match self {
            Self::Memory(memory) => memory.title.clone(),
            Self::Entity(entity) => Some(entity.display_name.clone()),
        }
    }

    fn body_text(&self) -> String {
        match self {
            Self::Memory(memory) => memory.body_text.clone(),
            Self::Entity(entity) => canonical_entity_body_text(
                &entity.display_name,
                &entity.entity_type,
                entity.description.as_deref(),
            ),
        }
    }
}

fn canonical_entity_body_text(
    display_name: &str,
    entity_type: &str,
    description: Option<&str>,
) -> String {
    description
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("{display_name} ({entity_type})"))
}

#[derive(Clone)]
pub(super) struct PreparedReconciliationWork {
    pub(super) deterministic_outputs: Vec<crate::processor::ReconciliationDecisionOutput>,
    pub(super) ambiguous_input: Option<ReconciliationProcessorInput>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconciliationCandidateDisposition {
    ExactCandidateKeyMatch,
    FallbackWithoutEmbeddingProvider,
    FallbackWithoutCrossArtifactStore,
    NoEmbeddingMatches,
    DeterministicEmbeddingMatch,
    LowSimilarityCreateNew,
    AmbiguousEmbeddingMatch,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ReconciliationCandidateTrace {
    pub target_kind: String,
    pub target_key: String,
    pub derived_object_type: DerivedObjectType,
    pub title: Option<String>,
    pub body_text: String,
    pub disposition: ReconciliationCandidateDisposition,
    pub exact_matches: Vec<DerivedObjectSearchResult>,
    pub embedding_matches: Vec<DerivedObjectSearchResult>,
    pub deterministic_output: Option<crate::processor::ReconciliationDecisionOutput>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ReconciliationPreparationReport {
    pub deterministic_outputs: Vec<crate::processor::ReconciliationDecisionOutput>,
    pub ambiguous_input: Option<ReconciliationProcessorInput>,
    pub candidate_traces: Vec<ReconciliationCandidateTrace>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct AmbiguousReconcileMatch {
    object_id: String,
    artifact_id: String,
    similarity_score: f32,
    candidate_key: Option<String>,
    title: Option<String>,
    body_text: Option<String>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct AmbiguousReconcileCase {
    target_kind: String,
    target_key: String,
    embedding_matches: Vec<AmbiguousReconcileMatch>,
}

fn validate_model_matches(
    mut outputs: Vec<crate::processor::ReconciliationDecisionOutput>,
    input: &ReconciliationProcessorInput,
) -> Vec<crate::processor::ReconciliationDecisionOutput> {
    let cases: Vec<AmbiguousReconcileCase> =
        serde_json::from_str(&input.retrieval_results_json).unwrap_or_default();
    for decision in &mut outputs {
        if reconciliation_link_type(decision.decision_kind).is_none() {
            decision.matched_object_id = None;
        } else if !decision
            .matched_object_id
            .as_ref()
            .is_some_and(|matched_id| {
                cases.iter().any(|case| {
                    case.target_kind == decision.target_kind
                        && case.target_key == decision.target_key
                        && case
                            .embedding_matches
                            .iter()
                            .any(|candidate| &candidate.object_id == matched_id)
                })
            })
        {
            decision.decision_kind = ReconciliationDecisionKind::CreateNew;
            decision.matched_object_id = None;
            decision.rationale =
                "The model did not identify a supplied match for this candidate.".into();
        }
    }
    outputs
}

fn build_reconciliation_candidates(
    input: &ReconciliationProcessorInput,
) -> Vec<ReconcileCandidate> {
    input
        .memories
        .iter()
        .cloned()
        .map(ReconcileCandidate::Memory)
        .chain(
            input
                .entities
                .iter()
                .cloned()
                .map(ReconcileCandidate::Entity),
        )
        .collect()
}

fn build_candidate_trace(
    candidate: &ReconcileCandidate,
    disposition: ReconciliationCandidateDisposition,
    exact_matches: Vec<DerivedObjectSearchResult>,
    embedding_matches: Vec<DerivedObjectSearchResult>,
    deterministic_output: Option<crate::processor::ReconciliationDecisionOutput>,
) -> ReconciliationCandidateTrace {
    ReconciliationCandidateTrace {
        target_kind: candidate.target_kind().to_string(),
        target_key: candidate.target_key(),
        derived_object_type: candidate.derived_object_type(),
        title: candidate.title(),
        body_text: candidate.body_text(),
        disposition,
        exact_matches,
        embedding_matches,
        deterministic_output,
    }
}

fn build_reconciliation_input_for_candidates(
    input: &ReconciliationProcessorInput,
    candidates: Vec<ReconcileCandidate>,
    retrieval_results_json: String,
) -> std::result::Result<ReconciliationProcessorInput, serde_json::Error> {
    let mut memories = Vec::new();
    let mut entities = Vec::new();

    for candidate in candidates {
        match candidate {
            ReconcileCandidate::Memory(memory) => memories.push(memory),
            ReconcileCandidate::Entity(entity) => entities.push(entity),
        }
    }

    build_reconciliation_input_from_outputs(
        &input.artifact_id,
        input.source_type,
        input.summary.clone(),
        memories,
        entities,
        retrieval_results_json,
    )
}

fn create_new_output(
    candidate: &ReconcileCandidate,
) -> crate::processor::ReconciliationDecisionOutput {
    crate::processor::ReconciliationDecisionOutput {
        decision_kind: ReconciliationDecisionKind::CreateNew,
        target_kind: candidate.target_kind().to_string(),
        target_key: candidate.target_key(),
        matched_object_id: None,
        rationale: "No high-confidence existing archive match was found.".to_string(),
    }
}

fn attach_existing_output(
    candidate: &ReconcileCandidate,
    matched_object_id: &str,
    rationale: String,
) -> crate::processor::ReconciliationDecisionOutput {
    crate::processor::ReconciliationDecisionOutput {
        decision_kind: ReconciliationDecisionKind::AttachToExisting,
        target_kind: candidate.target_kind().to_string(),
        target_key: candidate.target_key(),
        matched_object_id: Some(matched_object_id.to_string()),
        rationale,
    }
}

fn build_ambiguous_reconcile_cases(
    traces: &[ReconciliationCandidateTrace],
) -> Vec<AmbiguousReconcileCase> {
    traces
        .iter()
        .filter(|trace| {
            trace.disposition == ReconciliationCandidateDisposition::AmbiguousEmbeddingMatch
        })
        .map(|trace| AmbiguousReconcileCase {
            target_kind: trace.target_kind.clone(),
            target_key: trace.target_key.clone(),
            embedding_matches: trace
                .embedding_matches
                .iter()
                .map(|matched| AmbiguousReconcileMatch {
                    object_id: matched.derived_object_id.clone(),
                    artifact_id: matched.artifact_id.clone().unwrap_or_default(),
                    similarity_score: matched.similarity_score.unwrap_or(0.0),
                    candidate_key: matched.candidate_key.clone(),
                    title: matched.title.clone(),
                    body_text: matched.body_text.clone(),
                })
                .collect(),
        })
        .collect()
}

pub fn inspect_reconciliation_work(
    input: &ReconciliationProcessorInput,
    cross_artifact_store: Option<&(dyn CrossArtifactReadStore + Send + Sync)>,
    embedding_provider: Option<&dyn EmbeddingProvider>,
) -> std::result::Result<ReconciliationPreparationReport, String> {
    let candidates = build_reconciliation_candidates(input);
    if candidates.is_empty() {
        return Ok(ReconciliationPreparationReport {
            deterministic_outputs: Vec::new(),
            ambiguous_input: None,
            candidate_traces: Vec::new(),
        });
    }

    let mut deterministic_outputs = Vec::new();
    let mut unresolved = candidates.clone();
    let mut candidate_traces = Vec::with_capacity(candidates.len());

    if let Some(cross_artifact_store) = cross_artifact_store {
        let candidate_keys: Vec<String> = unresolved
            .iter()
            .map(|candidate| candidate.target_key())
            .collect();
        let exact_matches = cross_artifact_store
            .find_related_by_candidate_keys(
                Some(&input.artifact_id),
                None,
                &candidate_keys,
                candidate_keys.len().saturating_mul(4).max(8),
            )
            .map_err(|err| format!("failed to load exact cross-artifact matches: {err}"))?;
        let mut still_unresolved = Vec::new();
        for candidate in unresolved {
            let matching_exact = exact_matches
                .iter()
                .filter(|existing| {
                    existing.derived_object_type == candidate.derived_object_type()
                        && existing
                            .candidate_key
                            .as_deref()
                            .map(str::trim)
                            .unwrap_or_default()
                            == candidate.target_key()
                })
                .cloned()
                .collect::<Vec<_>>();
            if let Some(existing) = matching_exact.first() {
                let output = attach_existing_output(
                    &candidate,
                    &existing.derived_object_id,
                    "Deterministic exact candidate_key match against an existing active derived object."
                        .to_string(),
                );
                deterministic_outputs.push(output.clone());
                candidate_traces.push(build_candidate_trace(
                    &candidate,
                    ReconciliationCandidateDisposition::ExactCandidateKeyMatch,
                    matching_exact,
                    Vec::new(),
                    Some(output),
                ));
            } else {
                still_unresolved.push(candidate);
            }
        }
        unresolved = still_unresolved;
    }

    if unresolved.is_empty() {
        return Ok(ReconciliationPreparationReport {
            deterministic_outputs,
            ambiguous_input: None,
            candidate_traces,
        });
    }

    let Some(embedding_provider) = embedding_provider else {
        let ambiguous_input = Some(
            build_reconciliation_input_for_candidates(
                input,
                unresolved.clone(),
                input.retrieval_results_json.clone(),
            )
            .map_err(|err| format!("failed to build fallback reconciliation input: {err}"))?,
        );
        for candidate in unresolved {
            candidate_traces.push(build_candidate_trace(
                &candidate,
                ReconciliationCandidateDisposition::FallbackWithoutEmbeddingProvider,
                Vec::new(),
                Vec::new(),
                None,
            ));
        }
        return Ok(ReconciliationPreparationReport {
            deterministic_outputs,
            ambiguous_input,
            candidate_traces,
        });
    };
    let Some(cross_artifact_store) = cross_artifact_store else {
        let ambiguous_input = Some(
            build_reconciliation_input_for_candidates(
                input,
                unresolved.clone(),
                input.retrieval_results_json.clone(),
            )
            .map_err(|err| format!("failed to build fallback reconciliation input: {err}"))?,
        );
        for candidate in unresolved {
            candidate_traces.push(build_candidate_trace(
                &candidate,
                ReconciliationCandidateDisposition::FallbackWithoutCrossArtifactStore,
                Vec::new(),
                Vec::new(),
                None,
            ));
        }
        return Ok(ReconciliationPreparationReport {
            deterministic_outputs,
            ambiguous_input,
            candidate_traces,
        });
    };

    let embedding_texts: Vec<String> = unresolved
        .iter()
        .map(|candidate| match candidate.title() {
            Some(title) if !title.trim().is_empty() => {
                format!("{title}\n\n{}", candidate.body_text())
            }
            _ => candidate.body_text(),
        })
        .collect();
    let vectors = embedding_provider
        .embed_texts(&embedding_texts)
        .map_err(|err| format!("failed to embed reconciliation candidates: {err}"))?;

    let mut ambiguous_candidates = Vec::new();

    for (candidate, vector) in unresolved.into_iter().zip(vectors) {
        let matches = cross_artifact_store
            .find_related_by_embedding(
                Some(&input.artifact_id),
                None,
                candidate.derived_object_type(),
                &vector,
                RECONCILE_EMBEDDING_LOOKUP_LIMIT,
            )
            .map_err(|err| format!("failed to load embedding reconciliation matches: {err}"))?;
        let Some(top_match) = matches.first() else {
            let output = create_new_output(&candidate);
            deterministic_outputs.push(output.clone());
            candidate_traces.push(build_candidate_trace(
                &candidate,
                ReconciliationCandidateDisposition::NoEmbeddingMatches,
                Vec::new(),
                Vec::new(),
                Some(output),
            ));
            continue;
        };
        let top_sim = top_match.similarity_score.unwrap_or(0.0);
        // Never auto-merge canonical Entity candidates purely on embedding similarity
        // (distinct entities such as "Alice Smith" vs "Alice Jones" or "Postgres 15"
        // vs "Postgres 16" often exceed 0.90 cosine similarity); route them to LLM
        // adjudication instead.
        if candidate.derived_object_type() != DerivedObjectType::Entity
            && top_sim >= RECONCILE_EMBEDDING_DETERMINISTIC_THRESHOLD
        {
            let output = attach_existing_output(
                &candidate,
                &top_match.derived_object_id,
                format!(
                    "Deterministic embedding match against an existing active derived object (similarity {top_sim:.3})."
                ),
            );
            deterministic_outputs.push(output.clone());
            candidate_traces.push(build_candidate_trace(
                &candidate,
                ReconciliationCandidateDisposition::DeterministicEmbeddingMatch,
                Vec::new(),
                matches,
                Some(output),
            ));
            continue;
        }
        if top_sim < RECONCILE_EMBEDDING_AMBIGUOUS_THRESHOLD {
            let output = create_new_output(&candidate);
            deterministic_outputs.push(output.clone());
            candidate_traces.push(build_candidate_trace(
                &candidate,
                ReconciliationCandidateDisposition::LowSimilarityCreateNew,
                Vec::new(),
                matches,
                Some(output),
            ));
            continue;
        }
        ambiguous_candidates.push(candidate);
        candidate_traces.push(build_candidate_trace(
            ambiguous_candidates
                .last()
                .expect("candidate was just pushed for ambiguity handling"),
            ReconciliationCandidateDisposition::AmbiguousEmbeddingMatch,
            Vec::new(),
            matches,
            None,
        ));
    }

    let ambiguous_input = if ambiguous_candidates.is_empty() {
        None
    } else {
        let ambiguous_cases = build_ambiguous_reconcile_cases(&candidate_traces);
        Some(
            build_reconciliation_input_for_candidates(
                input,
                ambiguous_candidates,
                serde_json::to_string_pretty(&ambiguous_cases).map_err(|err| {
                    format!("failed to serialize ambiguous reconcile cases: {err}")
                })?,
            )
            .map_err(|err| format!("failed to build ambiguous reconciliation input: {err}"))?,
        )
    };

    Ok(ReconciliationPreparationReport {
        deterministic_outputs,
        ambiguous_input,
        candidate_traces,
    })
}

pub(super) fn prepare_reconciliation_work(
    input: &ReconciliationProcessorInput,
    cross_artifact_store: Option<&(dyn CrossArtifactReadStore + Send + Sync)>,
    embedding_provider: Option<&dyn EmbeddingProvider>,
) -> std::result::Result<PreparedReconciliationWork, String> {
    let report = inspect_reconciliation_work(input, cross_artifact_store, embedding_provider)?;
    Ok(PreparedReconciliationWork {
        deterministic_outputs: report.deterministic_outputs,
        ambiguous_input: report.ambiguous_input,
    })
}

pub(super) fn build_reconciliation_decisions(
    claimed_job: &ClaimedJob,
    extraction_result: &ArtifactExtractionResult,
    outputs: Vec<crate::processor::ReconciliationDecisionOutput>,
) -> Vec<ReconciliationDecision> {
    outputs
        .into_iter()
        .map(|output| ReconciliationDecision {
            reconciliation_decision_id: new_id("reconcile"),
            artifact_id: extraction_result.artifact_id.clone(),
            job_id: claimed_job.job_id.clone(),
            extraction_result_id: extraction_result.extraction_result_id.clone(),
            pipeline_name: "artifact_reconciliation".to_string(),
            pipeline_version: "v2".to_string(),
            decision_kind: output.decision_kind,
            target_kind: output.target_kind,
            target_key: output.target_key,
            matched_object_id: output.matched_object_id,
            rationale: output.rationale,
            status: "completed".to_string(),
            error_message: None,
        })
        .collect()
}

fn memory_target_key(memory: &ExtractedMemory) -> String {
    if memory.candidate_key.is_empty() {
        memory_candidate_key_from_fields(
            &memory.memory_type,
            memory.memory_scope,
            &memory.memory_scope_value,
            memory.title.as_deref(),
            &memory.body_text,
        )
    } else {
        memory.candidate_key.clone()
    }
}

fn entity_target_key(entity: &CandidateEntity) -> String {
    entity.entity_key.clone()
}

fn mention_words(text: &str) -> Vec<String> {
    text.split(|character: char| !character.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_lowercase)
        .collect()
}

fn mentions_entity(memory: &ExtractedMemory, entity_words: &[String]) -> bool {
    !entity_words.is_empty()
        && [
            memory.title.as_deref().unwrap_or_default(),
            &memory.body_text,
        ]
        .iter()
        .any(|text| {
            mention_words(text)
                .windows(entity_words.len())
                .any(|words| words == entity_words)
        })
}

pub(super) fn build_derivation_attempt(
    claimed_job: &ClaimedJob,
    artifact_id: &str,
    extraction_result: &ArtifactExtractionResult,
    decisions: &[ReconciliationDecision],
    enqueue_embedding_job: bool,
) -> WriteDerivationAttempt {
    let derivation_run_id = new_id("drvrun");
    let started_at = SourceTimestamp::from(chrono::Utc::now());
    let completed_at = started_at.clone();
    let mut objects =
        Vec::with_capacity(1 + extraction_result.memories.len() + extraction_result.entities.len());
    let mut supports = Vec::new();
    let mut archive_links = Vec::new();
    let mut superseded_object_ids = Vec::new();
    let mut seen_edges: HashSet<(String, String, ArchiveLinkType)> = HashSet::new();

    let classifications = extraction_result
        .classifications
        .iter()
        .map(|c| ClassificationTag {
            classification_type: c.classification_type.clone(),
            classification_value: c.classification_value.clone(),
        })
        .collect::<Vec<_>>();

    let summary_object_id = new_id("dobj");
    objects.push(WriteDerivedObject {
        object: NewDerivedObject {
            derived_object_id: summary_object_id.clone(),
            artifact_id: Some(artifact_id.to_string()),
            derivation_run_id: derivation_run_id.clone(),
            origin_kind: OriginKind::Inferred,
            object_status: ObjectStatus::Active,
            confidence_score: None,
            confidence_label: None,
            scope_type: ScopeType::Artifact,
            scope_id: artifact_id.to_string(),
            valid_from: None,
            valid_to: None,
            payload: DerivedObjectPayload::Summary {
                title: extraction_result.summary_title.clone(),
                body_text: extraction_result.summary_body_text.clone(),
                object_json: Some(SummaryObjectJson {
                    dossier: None,
                    summary_kind: Some("artifact".to_string()),
                    summary_version: Some(extraction_result.pipeline_version.clone()),
                    classifications,
                }),
            },
        },
    });
    supports.push(NewObjectSupport {
        support_id: new_id("sup"),
        derived_object_id: summary_object_id.clone(),
        artifact_id: artifact_id.to_string(),
        derivation_run_id: derivation_run_id.clone(),
        segment_id: None,
        origin_kind: OriginKind::Inferred,
    });

    let mut attached_existing = HashSet::new();
    let mut memory_object_ids = HashMap::new();
    for memory in &extraction_result.memories {
        let target_key = memory_target_key(memory);
        let decision = decisions
            .iter()
            .find(|decision| decision.target_kind == "memory" && decision.target_key == target_key);
        if decision.is_some_and(|decision| {
            matches!(
                decision.decision_kind,
                ReconciliationDecisionKind::InsufficientEvidence
            )
        }) {
            continue;
        }

        let derived_object_id = new_id("dobj");
        if let Some(decision) = decision {
            if let Some(existing_id) = decision.matched_object_id.as_ref() {
                attached_existing.insert(existing_id.clone());
                if decision.decision_kind == ReconciliationDecisionKind::SupersedeExisting {
                    superseded_object_ids.push(existing_id.clone());
                }
            }
        }
        memory_object_ids.insert(target_key.clone(), derived_object_id.clone());
        objects.push(WriteDerivedObject {
            object: NewDerivedObject {
                derived_object_id: derived_object_id.clone(),
                artifact_id: Some(artifact_id.to_string()),
                derivation_run_id: derivation_run_id.clone(),
                origin_kind: OriginKind::Inferred,
                object_status: ObjectStatus::Active,
                confidence_score: None,
                confidence_label: None,
                scope_type: memory.memory_scope,
                scope_id: match memory.memory_scope {
                    ScopeType::Artifact => artifact_id.to_string(),
                    ScopeType::Segment | ScopeType::Global => memory.memory_scope_value.clone(),
                },
                valid_from: None,
                valid_to: None,
                payload: DerivedObjectPayload::Memory {
                    title: memory.title.clone(),
                    body_text: memory.body_text.clone(),
                    object_json: MemoryObjectJson {
                        candidate_key: target_key,
                        memory_type: memory.memory_type.clone(),
                        memory_scope: memory.memory_scope,
                        memory_scope_value: memory.memory_scope_value.clone(),
                    },
                },
            },
        });
        supports.push(NewObjectSupport {
            support_id: new_id("sup"),
            derived_object_id,
            artifact_id: artifact_id.to_string(),
            derivation_run_id: derivation_run_id.clone(),
            segment_id: None,
            origin_kind: OriginKind::Inferred,
        });
    }

    // Resolve canonical global Entity nodes. Attaching to an existing canonical
    // entity reuses its stable derived_object_id rather than creating duplicates.
    let mut entity_object_ids_by_key: HashMap<String, String> = HashMap::new();
    for entity in &extraction_result.entities {
        let target_key = entity_target_key(entity);
        let decision = decisions
            .iter()
            .find(|decision| decision.target_kind == "entity" && decision.target_key == target_key);
        if decision.is_some_and(|decision| {
            matches!(
                decision.decision_kind,
                ReconciliationDecisionKind::InsufficientEvidence
            )
        }) {
            continue;
        }

        let resolved_entity_id = if let Some(existing_id) = decision.and_then(|d| {
            matches!(
                d.decision_kind,
                ReconciliationDecisionKind::AttachToExisting
                    | ReconciliationDecisionKind::SupersedeExisting
            )
            .then(|| d.matched_object_id.as_deref())
            .flatten()
        }) {
            attached_existing.insert(existing_id.to_string());
            existing_id.to_string()
        } else {
            let derived_object_id = new_id("dobj");
            objects.push(WriteDerivedObject {
                object: NewDerivedObject {
                    derived_object_id: derived_object_id.clone(),
                    artifact_id: None,
                    derivation_run_id: derivation_run_id.clone(),
                    origin_kind: OriginKind::Inferred,
                    object_status: ObjectStatus::Active,
                    confidence_score: None,
                    confidence_label: None,
                    scope_type: ScopeType::Global,
                    scope_id: target_key.clone(),
                    valid_from: None,
                    valid_to: None,
                    payload: DerivedObjectPayload::Entity {
                        title: Some(entity.display_name.clone()),
                        body_text: canonical_entity_body_text(
                            &entity.display_name,
                            &entity.entity_type,
                            entity.description.as_deref(),
                        ),
                        object_json: crate::storage::EntityObjectJson {
                            entity_type: entity.entity_type.clone(),
                            candidate_key: target_key.clone(),
                        },
                    },
                },
            });
            derived_object_id
        };

        entity_object_ids_by_key.insert(target_key, resolved_entity_id.clone());
        supports.push(NewObjectSupport {
            support_id: new_id("sup"),
            derived_object_id: resolved_entity_id.clone(),
            artifact_id: artifact_id.to_string(),
            derivation_run_id: derivation_run_id.clone(),
            segment_id: None,
            origin_kind: OriginKind::Inferred,
        });

        // Memory evidence must name the entity itself. Artifact co-occurrence alone
        // says nothing about which of its memories concerns this entity.
        let entity_words = mention_words(&entity.display_name);
        for memory in &extraction_result.memories {
            let Some(memory_id) = memory_object_ids.get(&memory_target_key(memory)) else {
                continue;
            };
            if !mentions_entity(memory, &entity_words) {
                continue;
            }
            let edge = (
                memory_id.clone(),
                resolved_entity_id.clone(),
                ArchiveLinkType::About,
            );
            if seen_edges.insert(edge) {
                archive_links.push(NewArchiveLink {
                    archive_link_id: new_id("alink"),
                    source_object_id: memory_id.clone(),
                    target_object_id: resolved_entity_id.clone(),
                    link_type: ArchiveLinkType::About,
                    predicate: Some("entity_mention".into()),
                    confidence_score: None,
                    rationale: None,
                    contributed_by: Some("artifact_reconciliation".into()),
                    valid_from: None,
                    valid_to: None,
                });
            }
        }

        let about_edge = (
            summary_object_id.clone(),
            resolved_entity_id.clone(),
            ArchiveLinkType::About,
        );
        if seen_edges.insert(about_edge) {
            archive_links.push(NewArchiveLink {
                archive_link_id: new_id("alink"),
                source_object_id: summary_object_id.clone(),
                target_object_id: resolved_entity_id,
                link_type: ArchiveLinkType::About,
                predicate: None,
                confidence_score: None,
                rationale: Some("Artifact mentions canonical entity.".to_string()),
                contributed_by: Some("artifact_reconciliation".to_string()),
                valid_from: None,
                valid_to: None,
            });
        }
    }

    // Emit typed epistemic archive_links for reconciled memories.
    for decision in decisions {
        if decision.target_kind != "memory" {
            continue;
        }
        let Some(link_type) = reconciliation_link_type(decision.decision_kind) else {
            continue;
        };
        let Some(target_object_id) = decision.matched_object_id.as_ref() else {
            continue;
        };
        let Some(source_object_id) = memory_object_ids.get(&decision.target_key).cloned() else {
            continue;
        };
        if source_object_id == *target_object_id {
            continue;
        }
        let edge = (source_object_id, target_object_id.clone(), link_type);
        if seen_edges.insert(edge.clone()) {
            archive_links.push(NewArchiveLink {
                archive_link_id: new_id("alink"),
                source_object_id: edge.0,
                target_object_id: edge.1,
                link_type: edge.2,
                predicate: Some(edge.2.as_str().to_string()),
                confidence_score: None,
                rationale: Some(decision.rationale.clone()),
                contributed_by: Some("artifact_reconciliation".to_string()),
                valid_from: None,
                valid_to: None,
            });
        }
    }

    // Convert extracted entity-to-entity relationships directly into typed
    // structural ArchiveLink edges (preserving raw predicate text).
    for relationship in &extraction_result.relationships {
        let Some(subject_id) = entity_object_ids_by_key.get(&relationship.subject_key) else {
            continue;
        };
        let Some(object_id) = entity_object_ids_by_key.get(&relationship.object_key) else {
            continue;
        };
        if subject_id == object_id {
            continue;
        }
        let (raw_link_type, reversed) =
            ArchiveLinkType::normalize_extraction_relationship(&relationship.relationship_type);
        // Factual entity-to-entity relationships must never emit DB revision `Supersedes`
        // edges; keep the raw predicate intact on `RelatedTo` instead.
        let link_type = if raw_link_type == ArchiveLinkType::Supersedes {
            ArchiveLinkType::RelatedTo
        } else {
            raw_link_type
        };
        let (source_id, target_id) = if reversed {
            (object_id.clone(), subject_id.clone())
        } else {
            (subject_id.clone(), object_id.clone())
        };
        let edge = (source_id, target_id, link_type);
        if seen_edges.insert(edge.clone()) {
            archive_links.push(NewArchiveLink {
                archive_link_id: new_id("alink"),
                source_object_id: edge.0,
                target_object_id: edge.1,
                link_type: edge.2,
                predicate: Some(relationship.relationship_type.clone()),
                confidence_score: None,
                rationale: Some(relationship.body_text.clone()),
                contributed_by: Some("artifact_reconciliation".to_string()),
                valid_from: None,
                valid_to: None,
            });
        }
    }

    let embed_job = enqueue_embedding_job
        .then(|| build_embedding_job(claimed_job, Some(artifact_id), &objects))
        .flatten();

    let input_scope_json = serde_json::json!({
        "artifact_id": artifact_id,
        "extraction_result_id": extraction_result.extraction_result_id,
        "reconciled_decision_count": decisions.len(),
        "attached_existing_count": attached_existing.len()
    })
    .to_string();

    WriteDerivationAttempt {
        run: NewDerivationRun {
            derivation_run_id,
            artifact_id: Some(artifact_id.to_string()),
            job_id: Some(claimed_job.job_id.clone()),
            run_type: DerivationRunType::ArtifactReconciliation,
            pipeline_name: "artifact_reconciliation".to_string(),
            pipeline_version: "v2".to_string(),
            provider_name: Some("deterministic".to_string()),
            model_name: None,
            prompt_version: None,
            run_status: DerivationRunStatus::Completed,
            input_scope_type: InputScopeType::Artifact,
            input_scope_json,
            started_at,
            completed_at: Some(completed_at),
            error_message: None,
        },
        objects,
        supports,
        archive_links,
        superseded_object_ids,
        embed_job,
    }
}

fn reconciliation_link_type(kind: ReconciliationDecisionKind) -> Option<ArchiveLinkType> {
    match kind {
        ReconciliationDecisionKind::AttachToExisting => Some(ArchiveLinkType::Supports),
        ReconciliationDecisionKind::SupersedeExisting => Some(ArchiveLinkType::Supersedes),
        ReconciliationDecisionKind::ContradictsExisting => Some(ArchiveLinkType::Contradicts),
        ReconciliationDecisionKind::CreateNew
        | ReconciliationDecisionKind::InsufficientEvidence => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::processor::ReconciliationDecisionOutput;

    #[test]
    fn model_supersession_requires_a_match_for_the_same_candidate() {
        let input = ReconciliationProcessorInput {
            artifact_id: "artifact".into(),
            source_type: SourceType::McpLive,
            summary: SummaryOutput {
                title: None,
                body_text: String::new(),
            },
            memories: vec![],
            entities: vec![],
            relationships: vec![],
            retrieval_results_json: serde_json::json!([{
                "target_kind": "memory",
                "target_key": "candidate",
                "embedding_matches": [{
                    "object_id": "existing-memory",
                    "artifact_id": "other-artifact",
                    "similarity_score": 0.8
                }]
            }])
            .to_string(),
        };
        let output = |target: &str, matched: &str| ReconciliationDecisionOutput {
            decision_kind: ReconciliationDecisionKind::SupersedeExisting,
            target_kind: "memory".into(),
            target_key: target.into(),
            matched_object_id: Some(matched.into()),
            rationale: "revised evidence".into(),
        };
        let outputs = validate_model_matches(
            vec![
                output("candidate", "existing-memory"),
                output("other-candidate", "existing-memory"),
                output("candidate", "dossier-id"),
            ],
            &input,
        );
        assert_eq!(
            outputs[0].decision_kind,
            ReconciliationDecisionKind::SupersedeExisting
        );
        for rejected in &outputs[1..] {
            assert_eq!(
                rejected.decision_kind,
                ReconciliationDecisionKind::CreateNew
            );
            assert_eq!(rejected.matched_object_id, None);
        }
    }
}
