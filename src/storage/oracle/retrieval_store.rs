use crate::config::OracleConfig;
use crate::db;
use crate::error::{StorageError, StorageResult};
use crate::storage::archive_retrieval_store::ArchiveRetrievalStore;
use crate::storage::types::{RetrievalIntent, RetrievedContextItem};

pub struct OracleArchiveRetrievalStore {
    config: OracleConfig,
}

impl OracleArchiveRetrievalStore {
    pub fn new(config: OracleConfig) -> Self {
        Self { config }
    }
}

impl ArchiveRetrievalStore for OracleArchiveRetrievalStore {
    fn retrieve_for_intents(
        &self,
        artifact_id: &str,
        intents: &[RetrievalIntent],
        limit_per_intent: usize,
    ) -> StorageResult<Vec<RetrievedContextItem>> {
        let limit = i64::try_from(limit_per_intent).map_err(|_| {
            super::invalid_write(format!(
                "Oracle retrieval limit out of range: {limit_per_intent}"
            ))
        })?;
        let conn = db::connect(&self.config)?;
        let mut items = Vec::new();
        for intent in intents {
            let like_pattern = format!("%{}%", intent.query_text.to_ascii_lowercase());
            let derived_type_filter = match intent.intent_type.as_str() {
                "memory_match" => "AND d.derived_object_type = 'memory'",
                "topic_lookup" => "AND d.derived_object_type = 'summary'",
                "contradiction_check" => "AND d.derived_object_type = 'memory'",
                "entity_lookup" => "AND d.derived_object_type = 'entity'",
                _ => "",
            };
            let sql = format!(
                "SELECT d.derived_object_type,
                        d.derived_object_id,
                        d.artifact_id,
                        d.title,
                        d.body_text
                   FROM oa_derived_object d
                  WHERE (d.artifact_id IS NULL OR d.artifact_id <> :1)
                    AND d.object_status = 'active'
                    {derived_type_filter}
                    AND (
                         LOWER(d.title) LIKE :2
                         OR LOWER(d.body_text) LIKE :2
                         OR LOWER(d.object_json) LIKE :2
                    )
                  ORDER BY d.derived_object_id
                  FETCH FIRST :3 ROWS ONLY"
            );
            let db_error = |source| StorageError::ListArtifacts {
                source: Box::new(source),
            };
            let rows = super::read_statement(&conn, &sql)
                .and_then(|statement| {
                    statement.query_named(&[
                        ("1", &artifact_id),
                        ("2", &like_pattern),
                        ("3", &limit),
                    ])
                })
                .map_err(db_error)?;
            for row_result in rows {
                let row = row_result.map_err(db_error)?;
                items.push(RetrievedContextItem {
                    item_type: row.get(0).map_err(db_error)?,
                    object_id: row.get(1).map_err(db_error)?,
                    artifact_id: row
                        .get::<Option<String>>(2)
                        .map_err(db_error)?
                        .unwrap_or_default(),
                    title: row.get::<Option<String>>(3).map_err(db_error)?,
                    body_text: row.get::<Option<String>>(4).map_err(db_error)?,
                    supporting_segment_ids: Vec::new(),
                    retrieval_reason: intent.question.clone(),
                    matched_fields: vec!["title_or_body_text".to_string()],
                    rank_score: 100 - (items.len() as i32),
                });
            }
        }
        Ok(items)
    }
}
