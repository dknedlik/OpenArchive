use std::time::{Duration, Instant};

use crate::config::ConsolidationConfig;
use crate::error::{WorkerError, WorkerResult};
use crate::processor::{ArtifactProcessorFactory, ConsolidationProcessorInput};
use crate::shutdown::ShutdownToken;
use crate::storage::consolidation_store::{
    ConsolidationSource, ConsolidationWrite, EntityConsolidatePayload, PersistDossierOutcome,
};
use crate::storage::{ClaimedJob, ConsolidationStore, EnrichmentTier};

use super::complete_job;
use super::context::{ConsolidationResources, WorkerContext};
use super::jobs::{fail_job, handle_processor_error, mark_job_retryable_message};

/// Refresh one dossier through the same processor and transaction used by workers.
pub fn consolidate_entity(
    store: &dyn ConsolidationStore,
    factory: &dyn ArtifactProcessorFactory,
    config: &ConsolidationConfig,
    entity_id: &str,
    tier: EnrichmentTier,
    job_id: Option<&str>,
    enqueue_embed: bool,
) -> WorkerResult<PersistDossierOutcome> {
    let Some(material) =
        store.load_consolidation_material(entity_id, config.max_memories_per_entity)?
    else {
        return Ok(PersistDossierOutcome::Unchanged);
    };
    if !material.needs_consolidation(config.min_memories) {
        return Ok(PersistDossierOutcome::Unchanged);
    }
    let output = if material.memory_count >= config.min_memories {
        Some(
            factory
                .build_consolidation_processor(tier)?
                .consolidate(&ConsolidationProcessorInput::from(&material))?,
        )
    } else {
        None
    };
    Ok(store.persist_dossier(&ConsolidationWrite {
        material: &material,
        output: output.as_ref(),
        min_memories: config.min_memories,
        job_id,
        max_memories: config.max_memories_per_entity,
        enqueue_embed,
    })?)
}

pub(super) fn process_entity_consolidate_job(
    worker_id: &str,
    job: &ClaimedJob,
    ctx: &WorkerContext<'_>,
) -> Result<(), String> {
    let Some(resources) = ctx.consolidation else {
        return Err(mark_job_retryable_message(
            ctx.job_store,
            worker_id,
            &job.job_id,
            "Consolidation store unavailable".into(),
            60,
        ));
    };
    let payload: EntityConsolidatePayload =
        serde_json::from_str(&job.payload_json).map_err(|error| {
            fail_job(
                ctx.job_store,
                worker_id,
                &job.job_id,
                "Invalid consolidation payload",
                error,
            )
        })?;
    let mut config = resources.config.clone();
    if let Some(min_memories) = payload.min_memories {
        config.min_memories = min_memories.max(1);
    }
    match consolidate_entity(
        resources.store.as_ref(),
        ctx.processor_factory,
        &config,
        &payload.entity_id,
        job.enrichment_tier,
        Some(&job.job_id),
        ctx.embedding_provider.is_some() && ctx.embedding_store.is_some(),
    ) {
        Ok(outcome) => {
            complete_job(ctx.job_store, worker_id, &job.job_id)?;
            let follow_up = EntityConsolidatePayload {
                trigger: "post_completion".into(),
                ..payload
            };
            resources
                .store
                .schedule_consolidation(
                    &follow_up,
                    config.min_memories,
                    config.max_memories_per_entity,
                    outcome == PersistDossierOutcome::Stale,
                )
                .map_err(|error| {
                    format!(
                        "Failed to schedule consolidation follow-up for {}: {error}",
                        follow_up.entity_id
                    )
                })?;
            Ok(())
        }
        Err(WorkerError::Processor(error)) => Err(handle_processor_error(
            ctx.job_store,
            worker_id,
            &job.job_id,
            error,
        )),
        Err(error) => Err(mark_job_retryable_message(
            ctx.job_store,
            worker_id,
            &job.job_id,
            format!("Consolidation failed: {error}"),
            60,
        )),
    }
}

pub(super) fn touched_entities(
    ctx: &WorkerContext<'_>,
    source: ConsolidationSource<'_>,
) -> Vec<String> {
    let Some(resources) = ctx
        .consolidation
        .filter(|resources| resources.config.enabled)
    else {
        return Vec::new();
    };
    resources
        .store
        .entities_for_consolidation_source(source)
        .unwrap_or_else(|error| {
            log::warn!("Failed to identify entities for consolidation: {error}");
            Vec::new()
        })
}

pub(super) fn enqueue_entities(
    resources: &ConsolidationResources,
    entities: impl IntoIterator<Item = String>,
    trigger: &str,
    shutdown: Option<&ShutdownToken>,
) {
    for entity_id in entities {
        if shutdown.is_some_and(ShutdownToken::is_shutdown) {
            break;
        }
        let payload = EntityConsolidatePayload {
            entity_id,
            trigger: trigger.into(),
            min_memories: None,
        };
        if let Err(error) = resources.store.enqueue_consolidation(
            &payload,
            resources.config.min_memories,
            resources.config.max_memories_per_entity,
        ) {
            log::warn!(
                "Failed to enqueue consolidation for {}: {error}",
                payload.entity_id
            );
        }
    }
}

pub(super) fn sweep(resources: &ConsolidationResources, shutdown: &ShutdownToken) {
    const PAGE_SIZE: usize = 25;
    let interval = Duration::from_secs(resources.config.sweep_interval_secs.max(1));
    let mut cursor = None;
    while !shutdown.is_shutdown() {
        let started = Instant::now();
        match resources.store.discover_consolidation(
            cursor.as_deref(),
            resources.config.min_memories,
            resources.config.max_memories_per_entity,
            PAGE_SIZE,
        ) {
            Ok(page) => {
                cursor = page.next_cursor;
                enqueue_entities(
                    resources,
                    page.eligible_entity_ids,
                    "periodic_sweep",
                    Some(shutdown),
                );
            }
            Err(error) => log::warn!("Consolidation sweep failed: {error}"),
        }
        while !shutdown.is_shutdown() && started.elapsed() < interval {
            std::thread::sleep(
                interval
                    .saturating_sub(started.elapsed())
                    .min(Duration::from_millis(250)),
            );
        }
    }
}
