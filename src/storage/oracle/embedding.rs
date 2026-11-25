use oracledb::{Vector, VectorData};

use crate::config::OracleConfig;
use crate::error::StorageResult;
use crate::storage::types::NewDerivedObjectEmbedding;
use crate::storage::DerivedObjectEmbeddingStore;

use super::derivation::derivation_db_error;
use super::tx::in_transaction;

/// Persists derived object embeddings as native Oracle FLOAT32 vectors.
pub struct OracleDerivedObjectEmbeddingStore {
    config: OracleConfig,
}

impl OracleDerivedObjectEmbeddingStore {
    pub fn new(config: OracleConfig) -> Self {
        Self { config }
    }
}

impl DerivedObjectEmbeddingStore for OracleDerivedObjectEmbeddingStore {
    fn upsert_embeddings(&self, embeddings: &[NewDerivedObjectEmbedding]) -> StorageResult<()> {
        if embeddings.is_empty() {
            return Ok(());
        }

        in_transaction(&self.config, "upsert derived object embeddings", |conn| {
            for embedding in embeddings {
                let vector = Vector::Dense(VectorData::Float32(embedding.embedding.clone()));
                let merge = || {
                    conn.execute(
                        "MERGE INTO oa_derived_object_embedding t
                         USING (
                             SELECT :1 derived_object_id, :2 artifact_id, :3 scope_type,
                                    :4 derived_object_type, :5 embedding_provider, :6 embedding_model,
                                    :7 content_text_hash, :8 embedding
                             FROM dual
                         ) s ON (t.derived_object_id = s.derived_object_id)
                         WHEN MATCHED THEN UPDATE SET
                             t.artifact_id = s.artifact_id, t.scope_type = s.scope_type,
                             t.derived_object_type = s.derived_object_type,
                             t.embedding_provider = s.embedding_provider,
                             t.embedding_model = s.embedding_model,
                             t.content_text_hash = s.content_text_hash,
                             t.embedding = s.embedding, t.updated_at = SYSTIMESTAMP
                         WHEN NOT MATCHED THEN INSERT
                             (derived_object_id, artifact_id, scope_type, derived_object_type,
                              embedding_provider, embedding_model, content_text_hash, embedding,
                              created_at, updated_at)
                         VALUES (s.derived_object_id, s.artifact_id, s.scope_type, s.derived_object_type,
                                 s.embedding_provider, s.embedding_model, s.content_text_hash,
                                 s.embedding, SYSTIMESTAMP, SYSTIMESTAMP)",
                        &[
                            &embedding.derived_object_id,
                            &embedding.artifact_id,
                            &embedding.scope_type.as_str(),
                            &embedding.derived_object_type.as_str(),
                            &embedding.provider_name,
                            &embedding.model_name,
                            &embedding.content_text_hash,
                            &vector,
                        ],
                    )
                };
                merge()
                    .or_else(|source| {
                        // MERGE can race another insert on the embedding's primary key.
                        if source.db_error_code() == Some(1) {
                            merge()
                        } else {
                            Err(source)
                        }
                    })
                    .map_err(|source| {
                        derivation_db_error("upsert derived object embedding", source)
                    })?;
            }
            Ok(())
        })
    }
}
