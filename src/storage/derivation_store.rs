use std::collections::{HashMap, HashSet};

use crate::error::{StorageError, StorageResult};

use crate::storage::types::{
    DerivedObjectEmbeddingPayload, DerivedObjectType, NewDerivationRun, NewDerivedObject,
    NewEnrichmentJob, NewObjectSupport, ScopeType,
};
use crate::storage::writeback_store::NewArchiveLink;
use crate::storage::StorageTx;

pub trait DerivationStore {
    type Tx: StorageTx;

    fn insert_derivation_run(&self, tx: &mut Self::Tx, run: &NewDerivationRun)
        -> StorageResult<()>;

    fn insert_derived_object(
        &self,
        tx: &mut Self::Tx,
        object: &NewDerivedObject,
    ) -> StorageResult<()>;
}

#[derive(Debug, Clone)]
pub struct WriteDerivedObject {
    pub object: NewDerivedObject,
}

#[derive(Debug, Clone)]
pub struct WriteDerivationAttempt {
    pub run: NewDerivationRun,
    pub objects: Vec<WriteDerivedObject>,
    /// Many-to-many support records linking global/shared objects (such as
    /// canonical entities) to this artifact and derivation run.
    pub supports: Vec<NewObjectSupport>,
    /// Active derived objects explicitly superseded by this derivation attempt
    /// (committed atomically with `ArchiveLinkType::Supersedes` edges).
    pub superseded_object_ids: Vec<String>,
    pub archive_links: Vec<NewArchiveLink>,
    /// Optional downstream embedding job enqueued atomically in the same
    /// transaction as the derivation write.
    pub embed_job: Option<NewEnrichmentJob>,
}

#[derive(Debug)]
pub struct DerivationWriteResult {
    pub derivation_run_id: String,
    pub derived_object_ids: Vec<String>,
}

pub trait DerivedMetadataWriteStore: Send + Sync {
    fn write_derivation_attempt(
        &self,
        attempt: WriteDerivationAttempt,
    ) -> StorageResult<DerivationWriteResult>;
}

/// Shared structural validation executed by every backend before committing a
/// `WriteDerivationAttempt` so SQLite, Postgres, and Oracle enforce identical
/// domain invariants.
pub fn validate_derivation_attempt_structure(
    attempt: &WriteDerivationAttempt,
) -> StorageResult<()> {
    let mut seen_ids = HashSet::with_capacity(attempt.objects.len());
    for object_write in &attempt.objects {
        let object = &object_write.object;
        if object.derivation_run_id != attempt.run.derivation_run_id {
            return Err(StorageError::InvalidDerivationWrite {
                detail: format!(
                    "derived object {} references derivation run {} but attempt run is {}",
                    object.derived_object_id,
                    object.derivation_run_id,
                    attempt.run.derivation_run_id
                ),
            });
        }
        if !seen_ids.insert(object.derived_object_id.as_str()) {
            return Err(StorageError::InvalidDerivationWrite {
                detail: format!("duplicate derived object id {}", object.derived_object_id),
            });
        }
        let object_type = object.payload.derived_object_type();
        match object_type {
            DerivedObjectType::Entity => {
                if object.scope_type != ScopeType::Global || object.artifact_id.is_some() {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!(
                            "entity object {} must use ScopeType::Global with artifact_id = None",
                            object.derived_object_id
                        ),
                    });
                }
            }
            DerivedObjectType::Memory => {
                if object.scope_type == ScopeType::Global || object.artifact_id.is_none() {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!(
                            "memory object {} must use artifact or segment scope with artifact_id",
                            object.derived_object_id
                        ),
                    });
                }
            }
            DerivedObjectType::Summary => {
                let valid = (object.scope_type == ScopeType::Global
                    && object.artifact_id.is_none())
                    || (object.scope_type != ScopeType::Global && object.artifact_id.is_some());
                if !valid {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!(
                            "summary object {} has inconsistent scope_type/artifact_id",
                            object.derived_object_id
                        ),
                    });
                }
            }
        }
        if object.scope_type == ScopeType::Artifact {
            let artifact_id = object.artifact_id.as_deref().unwrap_or_default();
            if let Some(run_art) = attempt.run.artifact_id.as_deref() {
                if artifact_id != run_art {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!(
                            "derived object {} belongs to artifact {} but attempt run artifact is {}",
                            object.derived_object_id, artifact_id, run_art
                        ),
                    });
                }
            }
            if object.scope_id != artifact_id {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "artifact-scoped object {} must use scope_id {} but found {}",
                        object.derived_object_id, artifact_id, object.scope_id
                    ),
                });
            }
        }
        if object.scope_type == ScopeType::Segment {
            let artifact_id = object.artifact_id.as_deref().unwrap_or_default();
            if let Some(run_art) = attempt.run.artifact_id.as_deref() {
                if artifact_id != run_art {
                    return Err(StorageError::InvalidDerivationWrite {
                        detail: format!(
                            "segment-scoped object {} belongs to artifact {} but attempt run artifact is {}",
                            object.derived_object_id, artifact_id, run_art
                        ),
                    });
                }
            }
        }
    }

    for support in &attempt.supports {
        if support.derivation_run_id != attempt.run.derivation_run_id {
            return Err(StorageError::InvalidDerivationWrite {
                detail: format!(
                    "object support {} references run {} but attempt run is {}",
                    support.support_id, support.derivation_run_id, attempt.run.derivation_run_id
                ),
            });
        }
        if let Some(run_art) = attempt.run.artifact_id.as_deref() {
            if support.artifact_id != run_art {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!(
                        "object support {} references artifact {} but attempt run artifact is {}",
                        support.support_id, support.artifact_id, run_art
                    ),
                });
            }
        }
    }

    for link in &attempt.archive_links {
        if link.source_object_id == link.target_object_id {
            return Err(StorageError::InvalidDerivationWrite {
                detail: format!(
                    "archive link {} must not reference the same object {}",
                    link.archive_link_id, link.source_object_id
                ),
            });
        }
    }

    Ok(())
}

/// Filter out embedding items whose proposed ID was remapped to an existing
/// unchanged canonical object so downstream embedding jobs never target
/// nonexistent proposed IDs or redundantly re-embed unchanged canonical entities.
pub fn rewrite_embed_job_for_resolved_ids(
    job: &NewEnrichmentJob,
    remapped_ids: &HashMap<String, String>,
) -> Option<NewEnrichmentJob> {
    if remapped_ids.is_empty() {
        return Some(job.clone());
    }
    let Ok(mut payload) = DerivedObjectEmbeddingPayload::from_json(&job.payload_json) else {
        return Some(job.clone());
    };
    payload
        .objects
        .retain(|item| !remapped_ids.contains_key(&item.derived_object_id));
    if payload.objects.is_empty() {
        return None;
    }
    let mut updated = job.clone();
    updated.payload_json = payload.to_json();
    Some(updated)
}
