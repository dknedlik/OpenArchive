use std::collections::BTreeSet;
use std::sync::Arc;

use chrono::Utc;
use sha2::{Digest, Sha256};

use crate::config::ConsolidationConfig;
use crate::error::{OpenArchiveError, Result};
use crate::storage::consolidation_store::{
    ConsolidationSource, ConsolidationStore, EntityConsolidatePayload,
};
use crate::storage::types::{
    canonical_entity_key, normalize_entity_type, normalize_memory_type, ObjectStatus,
    CANONICAL_ENTITY_TYPES, CANONICAL_MEMORY_TYPES,
};
use crate::storage::writeback_store::{
    NewAgentEntity, NewAgentMemory, NewArchiveLink, ResolvedAgentEntity, ResolvedAgentMemory,
    UpdateObjectStatus, WritebackOptions, WritebackResult, WritebackStore,
};

pub struct WritebackService {
    store: Arc<dyn WritebackStore + Send + Sync>,
    options: WritebackOptions,
    consolidation_store: Option<Arc<dyn ConsolidationStore>>,
    consolidation_config: ConsolidationConfig,
}

impl WritebackService {
    pub fn new(store: Arc<dyn WritebackStore + Send + Sync>) -> Self {
        Self::with_options(
            store,
            WritebackOptions {
                enqueue_embed: false,
                enqueue_reconcile: true,
            },
        )
    }

    pub fn with_options(
        store: Arc<dyn WritebackStore + Send + Sync>,
        options: WritebackOptions,
    ) -> Self {
        Self::with_consolidation(store, options, None, ConsolidationConfig::default())
    }

    pub fn with_consolidation(
        store: Arc<dyn WritebackStore + Send + Sync>,
        options: WritebackOptions,
        consolidation_store: Option<Arc<dyn ConsolidationStore>>,
        consolidation_config: ConsolidationConfig,
    ) -> Self {
        Self {
            store,
            options,
            consolidation_store,
            consolidation_config,
        }
    }

    pub fn store_memory(&self, memory: NewAgentMemory) -> Result<WritebackResult> {
        let title = memory.title.trim();
        let body_text = memory.body_text.trim();
        if title.is_empty() {
            return Err(OpenArchiveError::Invariant(
                "store_memory requires non-empty title".to_string(),
            ));
        }
        if body_text.is_empty() {
            return Err(OpenArchiveError::Invariant(
                "store_memory requires non-empty body_text".to_string(),
            ));
        }
        let memory_type = normalize_memory_type(&memory.memory_type).ok_or_else(|| {
            OpenArchiveError::Invariant(format!(
                "invalid memory_type {:?}; expected one of: {}",
                memory.memory_type,
                CANONICAL_MEMORY_TYPES.join(", ")
            ))
        })?;

        let content_fingerprint = fingerprint_fields(&["memory", memory_type, title, body_text]);
        let caller_candidate_key = memory
            .candidate_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .map(ToOwned::to_owned);
        let candidate_key = caller_candidate_key
            .clone()
            .unwrap_or_else(|| format!("mem:{}", &content_fingerprint[..32]));

        let artifact_id = memory
            .artifact_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(ToOwned::to_owned);
        let session_key = memory
            .session_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| default_live_session_key(memory.contributed_by.as_deref()));
        let session_title = format!("Live session ({session_key})");

        let resolved = ResolvedAgentMemory {
            derived_object_id: memory.derived_object_id,
            artifact_id,
            session_key,
            session_title,
            title: title.to_string(),
            body_text: body_text.to_string(),
            memory_type: memory_type.to_string(),
            candidate_key,
            caller_candidate_key,
            content_fingerprint,
            supersedes_object_id: memory
                .supersedes_object_id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(ToOwned::to_owned),
            contributed_by: memory.contributed_by,
            valid_from: memory.valid_from,
            valid_to: memory.valid_to,
        };

        let superseded_id = resolved.supersedes_object_id.clone();
        let result = self
            .store
            .store_agent_memory(&resolved, self.options)
            .map_err(OpenArchiveError::from)?;
        if let Some(superseded_id) = superseded_id.as_deref() {
            self.trigger_consolidation_for_objects(&[superseded_id], "writeback_supersede");
        }
        Ok(result)
    }

    pub fn store_link(&self, link: NewArchiveLink) -> Result<String> {
        if link.source_object_id == link.target_object_id {
            return Err(OpenArchiveError::Invariant(
                "store_link: source and target must be different objects".to_string(),
            ));
        }
        let source_id = link.source_object_id.clone();
        let target_id = link.target_object_id.clone();
        let link_id = self
            .store
            .store_archive_link(&link)
            .map_err(OpenArchiveError::from)?;
        self.trigger_consolidation_for_objects(&[&source_id, &target_id], "writeback_link");
        Ok(link_id)
    }

    pub fn invalidate_link(&self, archive_link_id: &str) -> Result<()> {
        self.store
            .invalidate_archive_link(archive_link_id)
            .map_err(OpenArchiveError::from)
    }

    pub fn update_object_status(&self, update: UpdateObjectStatus) -> Result<()> {
        if update.new_status != ObjectStatus::Superseded
            && update.new_status != ObjectStatus::Rejected
        {
            return Err(OpenArchiveError::Invariant(
                "update_object_status only accepts Superseded or Rejected".to_string(),
            ));
        }
        if update.new_status == ObjectStatus::Superseded {
            let Some(replacement_id) = update
                .replacement_object_id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
            else {
                return Err(OpenArchiveError::Invariant(
                    "update_object_status requires replacement_object_id when superseding"
                        .to_string(),
                ));
            };
            if replacement_id == update.derived_object_id {
                return Err(OpenArchiveError::Invariant(
                    "replacement_object_id must differ from derived_object_id".to_string(),
                ));
            }
        } else if update.replacement_object_id.is_some() {
            return Err(OpenArchiveError::Invariant(
                "replacement_object_id is only valid when superseding".to_string(),
            ));
        }
        let derived_object_id = update.derived_object_id.clone();
        let replacement_object_id = update.replacement_object_id.clone();
        self.store
            .update_object_status(&update)
            .map_err(OpenArchiveError::from)?;
        let mut touched = vec![derived_object_id.as_str()];
        if let Some(replacement_id) = replacement_object_id.as_deref() {
            touched.push(replacement_id);
        }
        self.trigger_consolidation_for_objects(&touched, "writeback_update");
        Ok(())
    }

    pub fn store_entity(&self, entity: NewAgentEntity) -> Result<WritebackResult> {
        let title = entity.title.trim();
        let body_text = entity.body_text.trim();
        if title.is_empty() {
            return Err(OpenArchiveError::Invariant(
                "store_entity requires non-empty title".to_string(),
            ));
        }
        if body_text.is_empty() {
            return Err(OpenArchiveError::Invariant(
                "store_entity requires non-empty body_text".to_string(),
            ));
        }
        let entity_type = normalize_entity_type(&entity.entity_type).ok_or_else(|| {
            OpenArchiveError::Invariant(format!(
                "invalid entity_type {:?}; expected one of: {}",
                entity.entity_type,
                CANONICAL_ENTITY_TYPES.join(", ")
            ))
        })?;

        let content_fingerprint = fingerprint_fields(&["entity", entity_type, title, body_text]);
        let candidate_key = entity
            .candidate_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| canonical_entity_key(title, entity_type));

        let resolved = ResolvedAgentEntity {
            derived_object_id: entity.derived_object_id,
            support_artifact_id: entity
                .artifact_id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(ToOwned::to_owned),
            title: title.to_string(),
            body_text: body_text.to_string(),
            entity_type: entity_type.to_string(),
            candidate_key,
            content_fingerprint,
            contributed_by: entity.contributed_by,
        };

        self.store
            .store_agent_entity(&resolved, self.options)
            .map_err(OpenArchiveError::from)
    }

    fn trigger_consolidation_for_objects(&self, object_ids: &[&str], trigger: &str) {
        if !self.consolidation_config.enabled {
            return;
        }
        let Some(store) = &self.consolidation_store else {
            return;
        };
        let mut entity_ids = BTreeSet::new();
        for object_id in object_ids {
            match store.entities_for_consolidation_source(ConsolidationSource::Object(object_id)) {
                Ok(found) => entity_ids.extend(found),
                Err(error) => {
                    log::warn!(
                        "Failed to identify entities for writeback consolidation ({object_id}): {error}"
                    );
                }
            }
        }
        for entity_id in entity_ids {
            let payload = EntityConsolidatePayload {
                entity_id: entity_id.clone(),
                trigger: trigger.to_string(),
                min_memories: None,
            };
            if let Err(error) = store.enqueue_consolidation(
                &payload,
                self.consolidation_config.min_memories,
                self.consolidation_config.max_memories_per_entity,
            ) {
                log::warn!("Failed to enqueue writeback consolidation for {entity_id}: {error}");
            }
        }
    }
}

fn default_live_session_key(contributed_by: Option<&str>) -> String {
    let contributor = contributed_by
        .map(normalize_slug)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "mcp".to_string());
    let today = Utc::now().format("%Y-%m-%d");
    format!("live:{contributor}:{today}")
}

fn normalize_slug(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut prev_dash = true;
    for ch in value.chars().flat_map(char::to_lowercase) {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
            prev_dash = false;
        } else if !prev_dash {
            out.push('-');
            prev_dash = true;
        }
    }
    out.trim_matches('-').to_string()
}

/// Hash a canonical JSON array of whitespace-collapsed, Unicode-lowercased fields
/// while preserving all punctuation, signs (`+5` vs `-5`), and non-ASCII letters.
fn fingerprint_fields(fields: &[&str]) -> String {
    let normalized: Vec<String> = fields.iter().map(|s| normalize_exact_text(s)).collect();
    let encoded = serde_json::to_string(&normalized).expect("string array serializable");
    sha256_hex(&encoded)
}

fn normalize_exact_text(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut prev_ws = true;
    for ch in value.trim().chars().flat_map(char::to_lowercase) {
        if ch.is_whitespace() {
            if !prev_ws {
                out.push(' ');
                prev_ws = true;
            }
        } else {
            out.push(ch);
            prev_ws = false;
        }
    }
    out
}

fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    format!("{:x}", hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use crate::error::StorageResult;
    use crate::storage::consolidation_store::{
        ConsolidationMaterial, ConsolidationPage, ConsolidationWrite, PersistDossierOutcome,
    };
    use crate::storage::types::ArchiveLinkType;
    use crate::storage::writeback_store::WritebackAction;

    struct DummyWritebackStore;

    impl WritebackStore for DummyWritebackStore {
        fn store_agent_memory(
            &self,
            memory: &ResolvedAgentMemory,
            _options: WritebackOptions,
        ) -> StorageResult<WritebackResult> {
            Ok(WritebackResult {
                action: WritebackAction::Added,
                derived_object_id: memory.derived_object_id.clone(),
                artifact_id: Some("art-live".into()),
                queued_embed_job_id: None,
                queued_reconcile_job_id: None,
            })
        }

        fn store_agent_entity(
            &self,
            entity: &ResolvedAgentEntity,
            _options: WritebackOptions,
        ) -> StorageResult<WritebackResult> {
            Ok(WritebackResult {
                action: WritebackAction::Added,
                derived_object_id: entity.derived_object_id.clone(),
                artifact_id: None,
                queued_embed_job_id: None,
                queued_reconcile_job_id: None,
            })
        }

        fn store_archive_link(&self, link: &NewArchiveLink) -> StorageResult<String> {
            Ok(link.archive_link_id.clone())
        }

        fn invalidate_archive_link(&self, _archive_link_id: &str) -> StorageResult<()> {
            Ok(())
        }

        fn update_object_status(&self, _update: &UpdateObjectStatus) -> StorageResult<()> {
            Ok(())
        }
    }

    #[derive(Default)]
    struct RecordingConsolidationStore {
        enqueued: Mutex<Vec<(String, String)>>,
    }

    impl ConsolidationStore for RecordingConsolidationStore {
        fn discover_consolidation(
            &self,
            _after: Option<&str>,
            _min_memories: usize,
            _max_memories: usize,
            _limit: usize,
        ) -> StorageResult<ConsolidationPage> {
            Ok(ConsolidationPage::default())
        }

        fn load_consolidation_material(
            &self,
            _entity_id: &str,
            _max_memories: usize,
        ) -> StorageResult<Option<ConsolidationMaterial>> {
            Ok(None)
        }

        fn entities_for_consolidation_source(
            &self,
            source: ConsolidationSource<'_>,
        ) -> StorageResult<Vec<String>> {
            Ok(match source {
                ConsolidationSource::Object("ent-kristin")
                | ConsolidationSource::Object("mem-old") => vec!["ent-kristin".into()],
                _ => Vec::new(),
            })
        }

        fn schedule_consolidation(
            &self,
            payload: &EntityConsolidatePayload,
            _min_memories: usize,
            _max_memories: usize,
            _force: bool,
        ) -> StorageResult<bool> {
            self.enqueued
                .lock()
                .unwrap()
                .push((payload.entity_id.clone(), payload.trigger.clone()));
            Ok(true)
        }

        fn persist_dossier(
            &self,
            _write: &ConsolidationWrite<'_>,
        ) -> StorageResult<PersistDossierOutcome> {
            Ok(PersistDossierOutcome::Written)
        }
    }

    #[test]
    fn writeback_link_update_and_supersede_trigger_entity_consolidation() {
        let consolidation = Arc::new(RecordingConsolidationStore::default());
        let service = WritebackService::with_consolidation(
            Arc::new(DummyWritebackStore),
            WritebackOptions::default(),
            Some(consolidation.clone()),
            ConsolidationConfig::default(),
        );

        service
            .store_link(NewArchiveLink {
                archive_link_id: "link-1".into(),
                source_object_id: "mem-new".into(),
                target_object_id: "ent-kristin".into(),
                link_type: ArchiveLinkType::About,
                predicate: Some("reading_progress".into()),
                confidence_score: Some(0.95),
                rationale: None,
                valid_from: None,
                valid_to: None,
                contributed_by: Some("gemini".into()),
            })
            .unwrap();

        service
            .store_memory(NewAgentMemory {
                derived_object_id: "mem-new-2".into(),
                artifact_id: None,
                session_key: None,
                title: "Updated state".into(),
                body_text: "Updated body".into(),
                memory_type: "ongoing_state".into(),
                candidate_key: None,
                supersedes_object_id: Some("mem-old".into()),
                contributed_by: Some("chatgpt".into()),
                valid_from: None,
                valid_to: None,
            })
            .unwrap();

        service
            .update_object_status(UpdateObjectStatus {
                derived_object_id: "mem-old".into(),
                new_status: ObjectStatus::Rejected,
                replacement_object_id: None,
                contributed_by: Some("chatgpt".into()),
            })
            .unwrap();

        let enqueued = consolidation.enqueued.lock().unwrap().clone();
        assert_eq!(
            enqueued,
            vec![
                ("ent-kristin".into(), "writeback_link".into()),
                ("ent-kristin".into(), "writeback_supersede".into()),
                ("ent-kristin".into(), "writeback_update".into()),
            ]
        );
    }
}
