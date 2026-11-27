use anyhow::{bail, Context};
use clap::Args;

use open_archive::bootstrap::{build_consolidation_store, build_service_bundle};
use open_archive::config::{AppConfig, ConsolidationConfig, RelationalStoreConfig};
use open_archive::enrichment_worker::consolidate_entity;
use open_archive::storage::consolidation_store::{EntityConsolidatePayload, PersistDossierOutcome};
use open_archive::storage::EnrichmentTier;
use open_archive::{migrations, qdrant_sidecar};

#[derive(Args)]
pub(crate) struct ConsolidateArgs {
    /// Only consider this canonical entity.
    #[arg(long, value_name = "ID")]
    entity_id: Option<String>,

    /// Minimum number of active linked memories.
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(u32).range(1..))]
    min_memories: Option<u32>,

    /// Maximum number of canonical entities to scan.
    #[arg(long, value_name = "N", default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..))]
    limit: u32,

    /// Queue eligible entities for enrichment workers.
    #[arg(long)]
    enqueue_only: bool,

    /// Inspect eligibility without writing or invoking inference.
    #[arg(long)]
    dry_run: bool,
}

pub(crate) fn consolidate_command(args: ConsolidateArgs) -> anyhow::Result<()> {
    let mut app_config = AppConfig::load().context("failed to load application configuration")?;
    let mut config = ConsolidationConfig::from_env()?;
    if let Some(min_memories) = args.min_memories {
        config.min_memories = min_memories as usize;
    }

    let run_inference = !args.dry_run && !args.enqueue_only;
    let _managed_qdrant = if run_inference {
        qdrant_sidecar::ensure_managed_qdrant(&mut app_config)
            .context("failed to prepare managed Qdrant")?
    } else {
        None
    };
    if args.dry_run {
        if let RelationalStoreConfig::Sqlite(sqlite) = &app_config.relational_store {
            if !sqlite.path.is_file() {
                bail!("SQLite archive does not exist at {}", sqlite.path.display());
            }
        }
    } else {
        migrations::migrate(&app_config).context("failed to apply database migrations")?;
    }

    let services = run_inference
        .then(|| build_service_bundle(&app_config))
        .transpose()?;
    let store = services.as_ref().map_or_else(
        || build_consolidation_store(&app_config.relational_store),
        |services| services.consolidation_store.clone(),
    );
    let mut scanned = 0;
    let mut eligible = 0;
    let mut consolidated = 0;
    let mut enqueued = 0;
    let mut failed = 0;
    let mut cursor = None;
    let limit = args.limit as usize;

    while scanned < limit {
        let entities = if let Some(id) = &args.entity_id {
            scanned += 1;
            let material = store.load_consolidation_material(id, config.max_memories_per_entity)?;
            if material.is_some_and(|material| material.needs_consolidation(config.min_memories)) {
                vec![id.clone()]
            } else {
                Vec::new()
            }
        } else {
            let page = store.discover_consolidation(
                cursor.as_deref(),
                config.min_memories,
                config.max_memories_per_entity,
                (limit - scanned).min(25),
            )?;
            scanned += page.scanned;
            cursor = page.next_cursor;
            page.eligible_entity_ids
        };
        eligible += entities.len();

        if !args.dry_run {
            for entity_id in entities {
                let result = if args.enqueue_only {
                    store
                        .enqueue_consolidation(
                            &EntityConsolidatePayload {
                                entity_id: entity_id.clone(),
                                trigger: "cli".into(),
                                min_memories: args.min_memories.map(|value| value as usize),
                            },
                            config.min_memories,
                            config.max_memories_per_entity,
                        )
                        .map_err(anyhow::Error::from)
                } else if let Some(services) = &services {
                    consolidate_entity(
                        store.as_ref(),
                        services.processor_factory.as_ref(),
                        &config,
                        &entity_id,
                        EnrichmentTier::Default,
                        None,
                        services.embedding_provider.is_some() && services.embedding_store.is_some(),
                    )
                    .map(|outcome| outcome == PersistDossierOutcome::Written)
                    .map_err(anyhow::Error::from)
                } else {
                    continue;
                };
                match result {
                    Ok(true) if args.enqueue_only => enqueued += 1,
                    Ok(true) => consolidated += 1,
                    Ok(false) => {}
                    Err(error) => {
                        failed += 1;
                        eprintln!("Entity {entity_id}: {error:#}");
                    }
                }
            }
        }
        if cursor.is_none() {
            break;
        }
    }

    let skipped = scanned - consolidated - enqueued - failed;
    println!("scanned={scanned} consolidated={consolidated} skipped={skipped} failed={failed} eligible={eligible} enqueued={enqueued}");
    if failed > 0 {
        bail!("{failed} consolidation operations failed");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    #[test]
    fn parses_consolidate_options() {
        let cli = crate::Cli::try_parse_from([
            "open_archive",
            "consolidate",
            "--entity-id",
            "entity-1",
            "--min-memories",
            "2",
            "--limit",
            "5",
            "--enqueue-only",
            "--dry-run",
        ])
        .unwrap();
        let crate::Command::Consolidate(args) = cli.command else {
            panic!("expected consolidate");
        };
        assert_eq!(args.entity_id.as_deref(), Some("entity-1"));
        assert_eq!(args.min_memories, Some(2));
        assert_eq!(args.limit, 5);
        assert!(args.enqueue_only && args.dry_run);
        assert!(
            crate::Cli::try_parse_from(["open_archive", "consolidate", "--limit", "0"]).is_err()
        );
    }
}
