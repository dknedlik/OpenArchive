//! Storage contract for globally scoped, inferred Living Dossier revisions.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::domain::SourceTimestamp;
use crate::error::{StorageError, StorageResult};

use super::derivation_store::{WriteDerivationAttempt, WriteDerivedObject};
use super::types::*;
use super::writeback_store::NewArchiveLink;

#[derive(Debug, Clone, Serialize)]
pub struct ConsolidationObject {
    pub id: String,
    pub title: Option<String>,
    pub body_text: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConsolidationMemory {
    pub object: ConsolidationObject,
    pub artifact_ids: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_to: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConsolidationRelation {
    pub source_memory_id: String,
    pub target_memory_id: String,
    pub link_type: String,
    pub predicate: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ConsolidationMaterial {
    pub entity: ConsolidationObject,
    pub current_dossier: Option<ConsolidationObject>,
    pub memories: Vec<ConsolidationMemory>,
    pub relations: Vec<ConsolidationRelation>,
    pub memory_count: usize,
    pub fingerprint: String,
    pub current_fingerprint: Option<String>,
}

impl ConsolidationMaterial {
    pub fn needs_consolidation(&self, min_memories: usize) -> bool {
        if self.memory_count < min_memories {
            self.current_dossier.is_some()
        } else {
            self.current_fingerprint.as_deref() != Some(&self.fingerprint)
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntityConsolidatePayload {
    pub entity_id: String,
    pub trigger: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_memories: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DossierContent {
    pub title: String,
    pub body_text: String,
    pub classifications: Vec<ClassificationTag>,
    pub supported_memory_ids: Vec<String>,
}

impl DossierContent {
    pub(crate) fn deduplicate_citations(&mut self) {
        let mut seen = BTreeSet::new();
        self.supported_memory_ids
            .retain(|id| seen.insert(id.clone()));
    }

    pub(crate) fn validation_error<'a>(
        &self,
        memory_ids: impl Iterator<Item = &'a str>,
    ) -> Option<&'static str> {
        if self.title.trim().is_empty() || self.body_text.trim().is_empty() {
            return Some("dossier title and body must be non-empty");
        }
        if self.title.chars().count() > 1024 {
            return Some("dossier title exceeds 1024 characters");
        }
        if self.supported_memory_ids.is_empty() {
            return Some("dossier must cite at least one input memory");
        }
        let allowed = memory_ids.collect::<BTreeSet<_>>();
        if self
            .supported_memory_ids
            .iter()
            .any(|id| !allowed.contains(id.as_str()))
        {
            return Some("dossier cited a memory ID outside the input");
        }
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersistDossierOutcome {
    Written,
    Unchanged,
    Stale,
}

pub struct ConsolidationWrite<'a> {
    pub material: &'a ConsolidationMaterial,
    pub output: Option<&'a DossierContent>,
    pub min_memories: usize,
    pub job_id: Option<&'a str>,
    pub max_memories: usize,
    pub enqueue_embed: bool,
}

#[derive(Debug, Default)]
pub struct ConsolidationPage {
    pub scanned: usize,
    pub eligible_entity_ids: Vec<String>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Copy)]
pub enum ConsolidationSource<'a> {
    Artifact(&'a str),
    Object(&'a str),
}

pub trait ConsolidationStore: Send + Sync {
    /// Scan a bounded page of canonical entities in ID order.
    fn discover_consolidation(
        &self,
        after: Option<&str>,
        min_memories: usize,
        max_memories: usize,
        limit: usize,
    ) -> StorageResult<ConsolidationPage>;

    fn load_consolidation_material(
        &self,
        entity_id: &str,
        max_memories: usize,
    ) -> StorageResult<Option<ConsolidationMaterial>>;

    fn entities_for_consolidation_source(
        &self,
        source: ConsolidationSource<'_>,
    ) -> StorageResult<Vec<String>>;

    /// Returns false when an active job already exists or the entity is no longer eligible.
    fn enqueue_consolidation(
        &self,
        payload: &EntityConsolidatePayload,
        min_memories: usize,
        max_memories: usize,
    ) -> StorageResult<bool> {
        self.schedule_consolidation(payload, min_memories, max_memories, false)
    }

    fn schedule_consolidation(
        &self,
        payload: &EntityConsolidatePayload,
        min_memories: usize,
        max_memories: usize,
        force: bool,
    ) -> StorageResult<bool>;

    /// Apply the revision or retirement only if its evidence is still current.
    fn persist_dossier(
        &self,
        write: &ConsolidationWrite<'_>,
    ) -> StorageResult<PersistDossierOutcome>;
}

pub(crate) trait ConsolidationQueries {
    fn query<const N: usize>(
        &mut self,
        sql: &str,
        value: &str,
    ) -> StorageResult<Vec<[Option<String>; N]>>;

    fn has_active_job(&mut self, entity_id: &str) -> StorageResult<bool>;
    fn lock_entity(&mut self, entity_id: &str) -> StorageResult<bool>;
    fn retire_dossier(&mut self, dossier_id: &str) -> StorageResult<()>;
}

pub(crate) const CANONICAL_ENTITY: &str = "derived_object_type = 'entity'
    AND scope_type = 'global' AND artifact_id IS NULL
    AND object_status = 'active' AND candidate_key IS NOT NULL";

pub(crate) const RETIRE_DOSSIER: &str = "UPDATE oa_derived_object
    SET object_status = 'superseded'
    WHERE derived_object_id = @id AND object_status = 'active'
      AND derived_object_type = 'summary' AND scope_type = 'global' AND origin_kind = 'inferred'
      AND artifact_id IS NULL AND candidate_key = 'dossier:' || scope_id";

pub(crate) const RETIRE_DOSSIER_EDGES: &str = "UPDATE oa_archive_link
    SET invalidated_at = @now
    WHERE invalidated_at IS NULL
      AND link_type IN ('about', 'supports')
      AND (source_object_id = @id OR target_object_id = @id)";

const ELIGIBLE_EVIDENCE: &str = "
    FROM oa_archive_link l JOIN oa_derived_object m
      ON m.derived_object_id = CASE WHEN l.source_object_id = @id
                                   THEN l.target_object_id ELSE l.source_object_id END
    WHERE (l.source_object_id = @id OR l.target_object_id = @id)
      AND l.invalidated_at IS NULL
      AND m.derived_object_type = 'memory' AND m.object_status = 'active'
      AND (m.valid_from IS NULL OR @time(m.valid_from) <= @now)
      AND (m.valid_to IS NULL OR @time(m.valid_to) > @now)
      AND (l.link_type <> 'about' OR (
            (l.valid_from IS NULL OR @time(l.valid_from) <= @now)
        AND (l.valid_to IS NULL OR @time(l.valid_to) > @now)))";

const ACTIVE_DOSSIER: &str = "
    FROM oa_derived_object d JOIN oa_archive_link l ON l.source_object_id = d.derived_object_id
    WHERE l.target_object_id = @id AND l.link_type = 'about' AND l.predicate = 'living_dossier'
      AND l.invalidated_at IS NULL AND d.object_status = 'active' AND d.origin_kind = 'inferred'
      AND d.derived_object_type = 'summary' AND d.scope_type = 'global'
      AND d.artifact_id IS NULL AND d.scope_id = l.target_object_id
      AND d.candidate_key = 'dossier:' || l.target_object_id";

pub(crate) fn discover(
    db: &mut impl ConsolidationQueries,
    after: Option<&str>,
    min_memories: usize,
    max_memories: usize,
    limit: usize,
) -> StorageResult<ConsolidationPage> {
    let limit = limit.clamp(1, 1_000);
    // Oracle treats a bound empty string as NULL.
    let sql = format!(
        "SELECT derived_object_id FROM (
            SELECT derived_object_id, ROW_NUMBER() OVER (ORDER BY derived_object_id) AS rn
            FROM oa_derived_object WHERE {CANONICAL_ENTITY}
              AND derived_object_id > @id
         ) candidates WHERE rn <= {limit} ORDER BY rn"
    );
    let mut page = ConsolidationPage::default();
    let ids = db.query::<1>(&sql, after.unwrap_or(" "))?;
    for [id] in ids {
        let id = required(id, "entity ID")?;
        page.scanned += 1;
        if !db.has_active_job(&id)? && needs_consolidation(db, &id, min_memories, max_memories)? {
            page.eligible_entity_ids.push(id.clone());
        }
        page.next_cursor = Some(id);
    }
    if page.scanned < limit {
        page.next_cursor = None;
    }
    Ok(page)
}

fn required(value: Option<String>, field: &str) -> StorageResult<String> {
    value.ok_or_else(|| StorageError::InvalidDerivationWrite {
        detail: format!("missing {field} in consolidation material"),
    })
}

fn needs_consolidation(
    db: &mut impl ConsolidationQueries,
    entity_id: &str,
    min_memories: usize,
    max_memories: usize,
) -> StorageResult<bool> {
    let threshold = format!("SELECT 'eligible' {ELIGIBLE_EVIDENCE}
        GROUP BY m.derived_object_type HAVING COUNT(DISTINCT m.derived_object_id) >= {min_memories}");
    let enough_memories = !db.query::<1>(&threshold, entity_id)?.is_empty();
    let has_dossier = !db
        .query::<1>(
            &format!("SELECT d.derived_object_id {ACTIVE_DOSSIER}"),
            entity_id,
        )?
        .is_empty();
    if !enough_memories || !has_dossier {
        return Ok(enough_memories != has_dossier);
    }
    Ok(load_material_inner(db, entity_id, max_memories, false)?
        .is_some_and(|material| material.needs_consolidation(min_memories)))
}

pub(crate) fn load_material(
    db: &mut impl ConsolidationQueries,
    entity_id: &str,
    max_memories: usize,
) -> StorageResult<Option<ConsolidationMaterial>> {
    load_material_inner(db, entity_id, max_memories, true)
}

fn load_material_inner(
    db: &mut impl ConsolidationQueries,
    entity_id: &str,
    max_memories: usize,
    include_prior_text: bool,
) -> StorageResult<Option<ConsolidationMaterial>> {
    let entity = db
        .query::<2>(
            &format!("SELECT title, body_text FROM oa_derived_object WHERE derived_object_id = @id AND {CANONICAL_ENTITY}"),
            entity_id,
        )?
        .into_iter()
        .next();
    let Some([title, body_text]) = entity else {
        return Ok(None);
    };
    let entity = ConsolidationObject {
        id: entity_id.into(),
        title,
        body_text,
    };
    let (title, body) = if include_prior_text {
        ("d.title", "d.body_text")
    } else {
        ("NULL", "NULL")
    };
    let dossier = db
        .query::<4>(
            &format!(
                "SELECT d.derived_object_id, {title}, {body}, @fingerprint
         {ACTIVE_DOSSIER} ORDER BY d.created_at DESC, d.derived_object_id DESC"
            ),
            entity_id,
        )?
        .into_iter()
        .next();
    let (current_dossier, current_fingerprint) =
        if let Some([id, title, body_text, fingerprint]) = dossier {
            (
                Some(ConsolidationObject {
                    id: required(id, "dossier ID")?,
                    title,
                    body_text,
                }),
                fingerprint,
            )
        } else {
            (None, None)
        };

    let evidence: BTreeSet<_> = db
        .query::<10>(
            &format!(
                "SELECT m.derived_object_id, m.title, m.body_text, m.artifact_id,
                         @text_m_from, @text_m_to, l.archive_link_id, l.link_type,
                         @text_l_from, @text_l_to {ELIGIBLE_EVIDENCE}"
            ),
            entity_id,
        )?
        .into_iter()
        .collect();
    let memory_count = evidence
        .iter()
        .map(|row| &row[0])
        .collect::<BTreeSet<_>>()
        .len();
    let max_memories = max_memories.max(1);
    // Select prompt memories and their relation endpoints from the same ranked set.
    let details_sql = format!(
        "WITH eligible_memories AS (SELECT DISTINCT m.derived_object_id {ELIGIBLE_EVIDENCE}),
         ranked AS (
            SELECT m.derived_object_id, ROW_NUMBER() OVER (ORDER BY
                COALESCE(a.ended_at, a.started_at, a.captured_at, m.created_at) DESC,
                (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s
                 WHERE s.derived_object_id = m.derived_object_id) DESC,
                COALESCE(m.confidence_score, -1) DESC, m.derived_object_id) AS rn
            FROM eligible_memories e JOIN oa_derived_object m ON m.derived_object_id = e.derived_object_id
            LEFT JOIN oa_artifact a ON a.artifact_id = m.artifact_id
         ), selected_memories AS (
            SELECT derived_object_id, rn FROM ranked WHERE rn <= {max_memories}
         ), details AS (
            SELECT src.derived_object_id, s.artifact_id, NULL AS target_id,
                   NULL AS link_type, NULL AS predicate, 0 AS target_rank, s.artifact_id AS detail_id
            FROM selected_memories src LEFT JOIN oa_object_support s ON s.derived_object_id = src.derived_object_id
            UNION ALL
            SELECT src.derived_object_id, NULL, dst.derived_object_id, l.link_type,
                   l.predicate, dst.rn, l.archive_link_id
            FROM selected_memories src
            JOIN oa_archive_link l ON l.source_object_id = src.derived_object_id
            JOIN selected_memories dst ON dst.derived_object_id = l.target_object_id
            WHERE l.link_type IN ('contradicts', 'supersedes') AND l.invalidated_at IS NULL
         )
         SELECT m.derived_object_id, m.title, m.body_text, m.artifact_id,
                d.artifact_id, d.target_id, d.link_type, d.predicate,
                @text_observed, @text_m_from, @text_m_to
         FROM selected_memories src JOIN oa_derived_object m ON m.derived_object_id = src.derived_object_id
         LEFT JOIN oa_artifact a ON a.artifact_id = m.artifact_id
         JOIN details d ON d.derived_object_id = src.derived_object_id
         ORDER BY src.rn, d.target_rank, d.link_type, d.detail_id"
    );
    let mut memories: Vec<ConsolidationMemory> = Vec::new();
    let mut relations = Vec::new();
    for [id, title, body_text, artifact_id, support_id, target, link_type, predicate, observed_at, valid_from, valid_to] in
        db.query::<11>(&details_sql, entity_id)?
    {
        let id = required(id, "memory ID")?;
        if let Some(target) = target {
            relations.push(ConsolidationRelation {
                source_memory_id: id,
                target_memory_id: target,
                link_type: required(link_type, "memory relation type")?,
                predicate,
            });
        } else if let Some(memory) = memories.last_mut().filter(|memory| memory.object.id == id) {
            memory.artifact_ids.extend(support_id);
        } else {
            memories.push(ConsolidationMemory {
                object: ConsolidationObject {
                    id,
                    title,
                    body_text,
                },
                observed_at,
                valid_from,
                valid_to,
                artifact_ids: artifact_id.into_iter().chain(support_id).collect(),
            });
        }
    }
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(json!([3, entity, evidence, memories, relations]).to_string())
    );
    Ok(Some(ConsolidationMaterial {
        entity,
        current_dossier,
        memories,
        relations,
        memory_count,
        fingerprint,
        current_fingerprint,
    }))
}

pub(crate) fn source_entities(
    db: &mut impl ConsolidationQueries,
    source: ConsolidationSource<'_>,
) -> StorageResult<Vec<String>> {
    let (filter, id) = match source {
        ConsolidationSource::Artifact(id) => ("m.artifact_id = @id", id),
        ConsolidationSource::Object(id) => {
            let canonical = db.query::<1>(&format!(
                "SELECT derived_object_id FROM oa_derived_object WHERE derived_object_id = @id AND {CANONICAL_ENTITY}"
            ), id)?;
            if !canonical.is_empty() {
                return Ok(vec![id.into()]);
            }
            ("m.derived_object_id = @id", id)
        }
    };
    db.query::<1>(
        &format!(
            "SELECT derived_object_id FROM oa_derived_object
         WHERE {CANONICAL_ENTITY} AND derived_object_id IN (
            SELECT CASE WHEN l.source_object_id = m.derived_object_id
                        THEN l.target_object_id ELSE l.source_object_id END
            FROM oa_derived_object m JOIN oa_archive_link l
              ON (l.source_object_id = m.derived_object_id OR l.target_object_id = m.derived_object_id)
            WHERE l.invalidated_at IS NULL AND m.derived_object_type = 'memory' AND {filter}
         ) ORDER BY derived_object_id"
        ),
        id,
    )?
    .into_iter()
    .map(|[id]| required(id, "entity ID"))
    .collect()
}

pub(crate) fn enqueue(
    db: &mut impl ConsolidationQueries,
    payload: &EntityConsolidatePayload,
    min_memories: usize,
    max_memories: usize,
    force: bool,
) -> StorageResult<Option<NewEnrichmentJob>> {
    let id = &payload.entity_id;
    if !db.lock_entity(id)? || db.has_active_job(id)? {
        return Ok(None);
    }
    let eligible = force || needs_consolidation(db, id, min_memories, max_memories)?;
    Ok(eligible.then(|| new_job(JobType::EntityConsolidate, None, json!(payload).to_string())))
}

pub(crate) enum AttemptInput<'a> {
    Standard(&'a WriteDerivationAttempt),
    Dossier(&'a ConsolidationWrite<'a>),
}

impl<'a> AttemptInput<'a> {
    pub(crate) fn prepare(
        &self,
        db: &mut impl ConsolidationQueries,
    ) -> StorageResult<Result<std::borrow::Cow<'a, WriteDerivationAttempt>, PersistDossierOutcome>>
    {
        use std::borrow::Cow;
        match self {
            Self::Standard(attempt) => Ok(Ok(Cow::Borrowed(attempt))),
            Self::Dossier(write) => Ok(prepare_dossier(db, write)?.map(Cow::Owned)),
        }
    }
}

fn prepare_dossier(
    db: &mut impl ConsolidationQueries,
    write: &ConsolidationWrite<'_>,
) -> StorageResult<Result<WriteDerivationAttempt, PersistDossierOutcome>> {
    use PersistDossierOutcome::{Stale, Unchanged, Written};

    let entity_id = &write.material.entity.id;
    if !db.lock_entity(entity_id)? {
        return Ok(Err(Stale));
    }
    let Some(current) = load_material_inner(db, entity_id, write.max_memories, false)? else {
        return Ok(Err(Stale));
    };
    if current.memory_count < write.min_memories {
        if let Some(previous) = current.current_dossier {
            db.retire_dossier(&previous.id)?;
            return Ok(Err(Written));
        }
        return Ok(Err(Unchanged));
    }
    if current.fingerprint != write.material.fingerprint {
        return Ok(Err(Stale));
    }
    if !current.needs_consolidation(write.min_memories) {
        return Ok(Err(Unchanged));
    }
    let Some(mut output) = write.output.cloned() else {
        return Ok(Err(Stale));
    };
    output.deduplicate_citations();
    if let Some(detail) = output.validation_error(
        current
            .memories
            .iter()
            .map(|memory| memory.object.id.as_str()),
    ) {
        return Err(StorageError::InvalidDerivationWrite {
            detail: detail.into(),
        });
    }
    let attempt = build_attempt(&current, write, &output);
    if let Some(previous) = current.current_dossier {
        db.retire_dossier(&previous.id)?;
    }
    Ok(Ok(attempt))
}

fn new_job(job_type: JobType, parent: Option<&str>, payload_json: String) -> NewEnrichmentJob {
    NewEnrichmentJob {
        job_id: crate::ids::new_id("job"),
        artifact_id: None,
        job_type,
        enrichment_tier: EnrichmentTier::Default,
        spawned_by_job_id: parent.map(str::to_owned),
        job_status: JobStatus::Pending,
        max_attempts: 3,
        priority_no: 120,
        required_capabilities: vec!["text".into()],
        payload_json,
    }
}

fn build_attempt(
    current: &ConsolidationMaterial,
    write: &ConsolidationWrite<'_>,
    output: &DossierContent,
) -> WriteDerivationAttempt {
    use crate::ids::new_id;

    let run_id = new_id("run");
    let dossier_id = new_id("dossier");
    let entity_id = &current.entity.id;
    let now = SourceTimestamp::from(chrono::Utc::now());
    let link = |source: &str, target: &str, link_type, predicate: &str| NewArchiveLink {
        archive_link_id: new_id("link"),
        source_object_id: source.into(),
        target_object_id: target.into(),
        link_type,
        predicate: Some(predicate.into()),
        confidence_score: None,
        rationale: None,
        contributed_by: None,
        valid_from: None,
        valid_to: None,
    };
    let mut archive_links = vec![link(
        &dossier_id,
        entity_id,
        ArchiveLinkType::About,
        "living_dossier",
    )];
    if let Some(prior) = &current.current_dossier {
        archive_links.push(link(
            &dossier_id,
            &prior.id,
            ArchiveLinkType::Supersedes,
            "dossier_revision",
        ));
    }
    let mut artifacts = BTreeSet::new();
    let mut source_memory_ids = Vec::new();
    for memory in &current.memories {
        source_memory_ids.push(memory.object.id.clone());
        archive_links.push(link(
            &memory.object.id,
            &dossier_id,
            ArchiveLinkType::Supports,
            "consolidated_into",
        ));
        artifacts.extend(memory.artifact_ids.iter().cloned());
    }
    let supports = artifacts
        .into_iter()
        .map(|artifact_id| NewObjectSupport {
            support_id: new_id("support"),
            derived_object_id: dossier_id.clone(),
            artifact_id,
            derivation_run_id: run_id.clone(),
            segment_id: None,
            origin_kind: OriginKind::Inferred,
        })
        .collect();
    let embed_job = write.enqueue_embed.then(|| {
        new_job(
            JobType::DerivedObjectEmbed,
            write.job_id,
            DerivedObjectEmbeddingPayload::new_v1(
                None,
                vec![DerivedObjectEmbeddingItem {
                    derived_object_id: dossier_id.clone(),
                    artifact_id: None,
                    scope_type: ScopeType::Global,
                    derived_object_type: "summary".into(),
                    title: Some(output.title.clone()),
                    body_text: output.body_text.clone(),
                }],
            )
            .to_json(),
        )
    });
    WriteDerivationAttempt {
        run: NewDerivationRun {
            derivation_run_id: run_id.clone(),
            artifact_id: None,
            job_id: write.job_id.map(str::to_owned),
            run_type: DerivationRunType::EntityConsolidation,
            pipeline_name: "living_dossier".into(),
            pipeline_version: "1".into(),
            provider_name: None,
            model_name: None,
            prompt_version: Some("1".into()),
            run_status: DerivationRunStatus::Completed,
            input_scope_type: InputScopeType::Global,
            input_scope_json:
                json!({"entity_id": entity_id, "memory_fingerprint": current.fingerprint})
                    .to_string(),
            started_at: now.clone(),
            completed_at: Some(now),
            error_message: None,
        },
        objects: vec![WriteDerivedObject {
            object: NewDerivedObject {
                derived_object_id: dossier_id,
                artifact_id: None,
                derivation_run_id: run_id,
                origin_kind: OriginKind::Inferred,
                object_status: ObjectStatus::Active,
                confidence_score: None,
                confidence_label: None,
                scope_type: ScopeType::Global,
                scope_id: entity_id.clone(),
                valid_from: None,
                valid_to: None,
                payload: DerivedObjectPayload::Summary {
                    title: Some(output.title.clone()),
                    body_text: output.body_text.clone(),
                    object_json: Some(SummaryObjectJson {
                        summary_kind: Some("living_dossier".into()),
                        summary_version: Some("1".into()),
                        classifications: output.classifications.clone(),
                        dossier: Some(DossierObjectJson {
                            candidate_key: format!("dossier:{entity_id}"),
                            title: output.title.clone(),
                            body_text: output.body_text.clone(),
                            consolidation_fingerprint: current.fingerprint.clone(),
                            source_memory_ids,
                            supported_memory_ids: output.supported_memory_ids.clone(),
                        }),
                    }),
                },
            },
        }],
        supports,
        superseded_object_ids: vec![],
        archive_links,
        embed_job,
    }
}

pub(crate) fn storage_error(
    operation: &'static str,
    source: impl std::error::Error + Send + Sync + 'static,
) -> StorageError {
    StorageError::Consolidation {
        operation,
        source: Box::new(source),
    }
}

#[cfg(test)]
mod temporal_serialization_tests {
    use super::*;
    #[test]
    fn memory_temporal_fields_are_optional() {
        let mut memory = ConsolidationMemory {
            object: ConsolidationObject {
                id: "m".into(),
                title: None,
                body_text: None,
            },
            artifact_ids: BTreeSet::new(),
            observed_at: None,
            valid_from: None,
            valid_to: None,
        };
        let value = serde_json::to_value(&memory).unwrap();
        for key in ["observed_at", "valid_from", "valid_to"] {
            assert!(value.get(key).is_none());
        }
        memory.observed_at = Some("2026-01-01T00:00:00Z".into());
        memory.valid_from = memory.observed_at.clone();
        memory.valid_to = Some("2027-01-01T00:00:00Z".into());
        let value = serde_json::to_value(&memory).unwrap();
        assert_eq!(value["observed_at"], memory.observed_at.unwrap());
        assert_eq!(value["valid_from"], memory.valid_from.unwrap());
        assert_eq!(value["valid_to"], memory.valid_to.unwrap());
    }
}
