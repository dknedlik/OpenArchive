use rusqlite::{params, params_from_iter, Connection, OptionalExtension};

use crate::error::StorageError;
use crate::storage::retrieval_read_store::{
    ArchiveSearchCandidate, ArchiveSearchReadStore, ArtifactDetailDerivedObject,
    ArtifactDetailReadStore, ArtifactDetailRecord, ArtifactDetailSegment, ArtifactDetailView,
    CrossArtifactReadStore, DerivedObjectLookupStore, DerivedObjectSearchResult,
    DerivedObjectSearchStore, GraphRelatedEntry, ObjectSearchFilters, SearchCandidateKind,
    SearchFilters, SupportingArtifactSummary,
};
use crate::storage::types::{
    ClassificationTag, DerivedObjectType, LinkDirection, RetrievalIntent, RetrievedContextItem,
    SummaryObjectJson,
};
use crate::storage::ArchiveRetrievalStore;

use super::links::{load_artifact_links, load_imported_note_metadata, load_inbound_note_links};
use super::{
    db_err, open_connection, parse_archive_link_type, parse_derived_object_type,
    parse_object_status, parse_origin_kind, parse_scope_type, parse_source_type,
    SqliteRetrievalReadStore, StorageResult,
};

/// FTS5 query mode. `Plain` rewrites a bag-of-words query into an OR of quoted
/// tokens so that adding terms broadens results instead of eliminating them
/// (matching the spirit of Postgres `plainto_tsquery` rewritten with `|`).
/// `Operator` passes the user query straight through to FTS5 so power users can
/// write phrase queries (`"exact phrase"`), explicit operators (`AND`/`OR`/`NOT`),
/// `NEAR(...)`, prefix tokens (`foo*`), and column filters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SqliteSearchQueryMode {
    Plain,
    Operator,
}

pub(super) fn detect_search_query_mode(query: &str) -> SqliteSearchQueryMode {
    let trimmed = query.trim();
    // Only route to Operator mode when the query looks intentionally written
    // for FTS5 syntax. Stray punctuation in a casual query (an unbalanced `"`
    // from a half-finished phrase, a lone `(`, etc.) would otherwise crash
    // FTS5 parsing — Plain mode escapes those characters safely.
    let quote_count = trimmed.chars().filter(|c| *c == '"').count();
    let open_paren_count = trimmed.chars().filter(|c| *c == '(').count();
    let close_paren_count = trimmed.chars().filter(|c| *c == ')').count();
    let has_quoted_phrase = quote_count >= 2
        && quote_count % 2 == 0
        && trimmed.starts_with('"')
        && trimmed.ends_with('"');
    let has_balanced_parens = open_paren_count > 0 && open_paren_count == close_paren_count;
    let has_prefix = trimmed.split_whitespace().any(|tok| {
        // Trailing `*` on a bare token is FTS5 prefix syntax. Ignore standalone
        // `*` and any token containing other punctuation we already escape.
        let bytes = tok.as_bytes();
        bytes.len() >= 2
            && bytes[bytes.len() - 1] == b'*'
            && bytes[..bytes.len() - 1]
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    });
    let has_operator = trimmed
        .split_whitespace()
        .any(|tok| matches!(tok, "AND" | "OR" | "NOT" | "NEAR"));
    if has_quoted_phrase || has_balanced_parens || has_prefix || has_operator {
        SqliteSearchQueryMode::Operator
    } else {
        SqliteSearchQueryMode::Plain
    }
}

/// Build an FTS5 MATCH expression from a free-text query. Returns `None` when
/// the query reduces to no usable tokens.
///
/// In `Plain` mode each whitespace-separated token is wrapped in double quotes
/// (with embedded `"` escaped as `""`) and joined with ` OR `. Quoting disables
/// FTS5 operator parsing, so punctuation in user input is treated as a plain
/// phrase rather than a syntax error.
///
/// In `Operator` mode the query is forwarded verbatim.
pub(super) fn build_fts5_match_expression(query: &str) -> Option<String> {
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return None;
    }
    match detect_search_query_mode(trimmed) {
        SqliteSearchQueryMode::Operator => Some(trimmed.to_string()),
        SqliteSearchQueryMode::Plain => {
            let tokens: Vec<String> = trimmed
                .split_whitespace()
                .filter(|tok| !tok.is_empty())
                .map(|tok| format!("\"{}\"", tok.replace('"', "\"\"")))
                .collect();
            if tokens.is_empty() {
                None
            } else {
                Some(tokens.join(" OR "))
            }
        }
    }
}

/// Convert FTS5 `bm25()` (smaller / more negative is better) into a non-negative
/// integer bonus to add on top of a `score_hint` base. Mirrors the
/// `base + GREATEST(0, FLOOR(rank * scale))` shape used by the Postgres path.
pub(super) fn fts5_bm25_score_bonus(bm25: f64) -> i32 {
    let scaled = (-bm25) * 10.0;
    if !scaled.is_finite() || scaled <= 0.0 {
        0
    } else {
        scaled.round().min(i32::MAX as f64) as i32
    }
}

pub(super) fn artifact_filter_conditions(
    filters: &SearchFilters,
    artifact_alias: &str,
    values: &mut Vec<String>,
) -> String {
    let mut conditions = Vec::new();
    if let Some(source_type) = filters.source_type {
        conditions.push(format!("{artifact_alias}.source_type = ?"));
        values.push(source_type.as_str().to_string());
    }
    if let Some(tag) = filters.tag.as_ref() {
        conditions.push(format!(
            "EXISTS (SELECT 1 FROM oa_artifact_note_tag t WHERE t.artifact_id = {artifact_alias}.artifact_id AND t.normalized_tag = ?)"
        ));
        values.push(tag.to_lowercase());
    }
    if let Some(alias) = filters.alias.as_ref() {
        conditions.push(format!(
            "EXISTS (SELECT 1 FROM oa_artifact_note_alias na WHERE na.artifact_id = {artifact_alias}.artifact_id AND na.normalized_alias = ?)"
        ));
        values.push(alias.to_lowercase());
    }
    if let Some(path_prefix) = filters.path_prefix.as_ref() {
        conditions.push(format!(
            "lower(coalesce({artifact_alias}.source_conversation_key, '')) LIKE ?"
        ));
        values.push(format!("{}%", path_prefix.to_lowercase()));
    }
    if conditions.is_empty() {
        "1=1".to_string()
    } else {
        conditions.join(" AND ")
    }
}

pub(super) fn load_artifact_record(
    connection: &Connection,
    artifact_id: &str,
) -> StorageResult<Option<ArtifactDetailRecord>> {
    use super::parse_enrichment_status;

    connection
        .query_row(
            "SELECT artifact_id, title, source_type, enrichment_status, source_conversation_key,
                    started_at, ended_at
             FROM oa_artifact
             WHERE artifact_id = ?1",
            [artifact_id],
            |row| {
                Ok(ArtifactDetailRecord {
                    artifact_id: row.get(0)?,
                    title: row.get(1)?,
                    source_type: parse_source_type(row.get(2)?)?,
                    enrichment_status: parse_enrichment_status(row.get(3)?)?,
                    note_path: row.get(4)?,
                    started_at: row.get(5)?,
                    ended_at: row.get(6)?,
                })
            },
        )
        .optional()
        .map_err(|source| StorageError::InvalidDerivationWrite {
            detail: format!("failed to load artifact record {artifact_id}: {source}"),
        })
}

pub(super) fn load_artifact_segments(
    connection: &Connection,
    artifact_id: &str,
) -> StorageResult<Vec<ArtifactDetailSegment>> {
    use super::parse_participant_role;

    let mut stmt = connection
        .prepare(
            "SELECT s.segment_id, s.participant_id, p.participant_role, s.sequence_no, s.text_content,
                    s.created_at_source
             FROM oa_segment s
             LEFT JOIN oa_conversation_participant p ON p.participant_id = s.participant_id
             WHERE s.artifact_id = ?1
             ORDER BY s.sequence_no ASC, s.segment_id ASC",
        )
        .map_err(|source| StorageError::InvalidDerivationWrite {
            detail: format!("failed to prepare artifact segments query: {source}"),
        })?;
    let rows = stmt
        .query_map([artifact_id], |row| {
            let participant_id: Option<String> = row.get(1)?;
            Ok(ArtifactDetailSegment {
                segment_id: row.get(0)?,
                participant_id: participant_id.clone(),
                participant_role: row
                    .get::<_, Option<String>>(2)?
                    .map(parse_participant_role)
                    .transpose()?,
                sequence_no: row.get(3)?,
                text_content: row.get(4)?,
                created_at_source: row.get(5)?,
            })
        })
        .map_err(|source| StorageError::InvalidDerivationWrite {
            detail: format!("failed to load artifact segments: {source}"),
        })?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|source| StorageError::InvalidDerivationWrite {
            detail: format!("failed to map artifact segments: {source}"),
        })
}

pub(super) fn count_artifact_segments(
    connection: &Connection,
    artifact_id: &str,
) -> StorageResult<usize> {
    let count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM oa_segment WHERE artifact_id = ?1",
            [artifact_id],
            |row| row.get(0),
        )
        .map_err(|source| StorageError::InvalidDerivationWrite {
            detail: format!("failed to count artifact segments for {artifact_id}: {source}"),
        })?;
    Ok(usize::try_from(count).unwrap_or(0))
}

fn parse_summary_classifications(
    derived_object_type: DerivedObjectType,
    object_json: Option<&str>,
) -> Vec<ClassificationTag> {
    if derived_object_type != DerivedObjectType::Summary {
        return Vec::new();
    }
    object_json
        .and_then(|json| serde_json::from_str::<SummaryObjectJson>(json).ok())
        .map(|summary| summary.classifications)
        .unwrap_or_default()
}

pub(super) fn load_artifact_detail_derived_objects(
    connection: &Connection,
    artifact_id: &str,
) -> StorageResult<Vec<ArtifactDetailDerivedObject>> {
    let mut stmt = connection
        .prepare(
            "SELECT DISTINCT d.derived_object_id, d.derived_object_type, d.origin_kind,
                    d.title, d.body_text, d.confidence_score, d.scope_id, d.scope_type,
                    d.candidate_key, d.object_json, d.created_at, d.valid_from, d.valid_to
             FROM oa_derived_object d
             WHERE d.object_status = 'active'
               AND (
                    d.artifact_id = ?1
                    OR EXISTS (
                        SELECT 1 FROM oa_object_support s
                        WHERE s.derived_object_id = d.derived_object_id
                          AND s.artifact_id = ?1
                    )
               )
             ORDER BY d.derived_object_type ASC, d.derived_object_id ASC",
        )
        .map_err(|source| StorageError::InvalidDerivationWrite {
            detail: format!("failed to prepare artifact derived objects query: {source}"),
        })?;
    let rows = stmt
        .query_map([artifact_id], |row| {
            let derived_object_type = parse_derived_object_type(row.get(1)?)?;
            let object_json: Option<String> = row.get(9)?;
            let classifications =
                parse_summary_classifications(derived_object_type, object_json.as_deref());
            Ok(ArtifactDetailDerivedObject {
                derived_object_id: row.get(0)?,
                derived_object_type,
                origin_kind: parse_origin_kind(row.get(2)?)?,
                title: row.get(3)?,
                body_text: row.get(4)?,
                confidence_score: row.get(5)?,
                scope_id: row.get(6)?,
                scope_type: parse_scope_type(row.get(7)?)?,
                candidate_key: row.get(8)?,
                classifications,
                created_at: row.get(10)?,
                valid_from: row.get(11)?,
                valid_to: row.get(12)?,
            })
        })
        .map_err(|source| StorageError::InvalidDerivationWrite {
            detail: format!("failed to load artifact derived objects: {source}"),
        })?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|source| StorageError::InvalidDerivationWrite {
            detail: format!("failed to map artifact derived objects: {source}"),
        })
}

impl ArchiveRetrievalStore for SqliteRetrievalReadStore {
    fn retrieve_for_intents(
        &self,
        artifact_id: &str,
        intents: &[RetrievalIntent],
        limit_per_intent: usize,
    ) -> StorageResult<Vec<RetrievedContextItem>> {
        let connection = open_connection(&self.config)?;
        let mut items = Vec::new();
        for intent in intents {
            let query_text = intent.query_text.trim().to_lowercase();
            if query_text.is_empty() {
                continue;
            }
            let pattern = format!("%{query_text}%");
            let derived_type_filter = match intent.intent_type.as_str() {
                "memory_match" => Some("memory"),
                "topic_lookup" => Some("summary"),
                "contradiction_check" => Some("memory"),
                "entity_lookup" => Some("entity"),
                _ => None,
            };
            let mut stmt = connection
                .prepare(
                    "SELECT derived_object_type, derived_object_id, COALESCE(artifact_id, ''), title, body_text,
                            CASE
                                WHEN lower(coalesce(title, '')) LIKE ?2 THEN 'title'
                                ELSE 'body_text'
                            END
                     FROM oa_derived_object
                     WHERE (artifact_id IS NULL OR artifact_id <> ?1)
                       AND object_status = 'active'
                       AND (?3 IS NULL OR derived_object_type = ?3)
                       AND (
                            lower(coalesce(title, '')) LIKE ?2 OR
                            lower(coalesce(body_text, '')) LIKE ?2
                       )
                     ORDER BY confidence_score DESC, derived_object_id ASC
                     LIMIT ?4",
                )
                .map_err(|source| StorageError::InvalidDerivationWrite {
                    detail: format!("failed to prepare retrieval query: {source}"),
                })?;
            let rows = stmt
                .query_map(
                    params![
                        artifact_id,
                        pattern,
                        derived_type_filter,
                        limit_per_intent as i64
                    ],
                    |row| {
                        Ok(RetrievedContextItem {
                            item_type: row.get(0)?,
                            object_id: row.get(1)?,
                            artifact_id: row.get(2)?,
                            title: row.get(3)?,
                            body_text: row.get(4)?,
                            supporting_segment_ids: Vec::new(),
                            retrieval_reason: intent.question.clone(),
                            matched_fields: vec![row.get(5)?],
                            rank_score: 1000,
                        })
                    },
                )
                .map_err(|source| StorageError::InvalidDerivationWrite {
                    detail: format!("failed to load retrieval items: {source}"),
                })?;
            items.extend(rows.collect::<Result<Vec<_>, _>>().map_err(|source| {
                StorageError::InvalidDerivationWrite {
                    detail: format!("failed to map retrieval items: {source}"),
                }
            })?);
        }
        Ok(items)
    }
}

impl ArchiveSearchReadStore for SqliteRetrievalReadStore {
    fn search_candidates(
        &self,
        query_text: &str,
        limit: usize,
        filters: &SearchFilters,
    ) -> StorageResult<Vec<ArchiveSearchCandidate>> {
        let query_text = query_text.trim();
        if query_text.is_empty() {
            return Ok(Vec::new());
        }

        let connection = open_connection(&self.config)?;
        // Substring pattern is used by the lexical fallbacks for
        // tag / alias / note-path matches (those columns aren't FTS-indexed).
        let pattern = format!("%{}%", query_text.to_lowercase());
        let fts_match = build_fts5_match_expression(query_text);
        let mut candidates = Vec::new();

        if let Some(match_expr) = fts_match.as_ref() {
            let mut values: Vec<String> = vec![match_expr.clone()];
            let filter_sql = artifact_filter_conditions(filters, "a", &mut values);
            values.push(limit.to_string());
            let sql = format!(
                "SELECT a.artifact_id, a.title, bm25(oa_artifact_fts) AS rank_score,
                        a.started_at, a.ended_at
                 FROM oa_artifact_fts
                 JOIN oa_artifact a ON a.rowid = oa_artifact_fts.rowid
                 WHERE oa_artifact_fts MATCH ?1 AND {filter_sql}
                 ORDER BY rank_score ASC
                 LIMIT ?"
            );
            let mut stmt = connection
                .prepare(&sql)
                .map_err(|source| db_err(&self.config, source))?;
            let rows = stmt
                .query_map(params_from_iter(values.iter()), |row| {
                    let bm25: f64 = row.get(2)?;
                    Ok(ArchiveSearchCandidate {
                        artifact_id: row.get(0)?,
                        match_record_id: row.get(0)?,
                        match_kind: SearchCandidateKind::ArtifactTitle,
                        snippet: row.get::<_, Option<String>>(1)?.unwrap_or_default(),
                        score_hint: 240 + fts5_bm25_score_bonus(bm25),
                        started_at: row.get(3)?,
                        ended_at: row.get(4)?,
                    })
                })
                .map_err(|source| db_err(&self.config, source))?;
            candidates.extend(
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|source| db_err(&self.config, source))?,
            );
        }

        if filters.object_type.is_none() {
            let mut values = vec![pattern.clone()];
            let filter_sql = artifact_filter_conditions(filters, "a", &mut values);
            values.push(limit.to_string());
            let sql = format!(
                "SELECT a.artifact_id, t.artifact_note_tag_id, t.raw_tag,
                        a.started_at, a.ended_at
                 FROM oa_artifact_note_tag t
                 JOIN oa_artifact a ON a.artifact_id = t.artifact_id
                 WHERE lower(t.raw_tag) LIKE ? AND {filter_sql}
                 ORDER BY t.sequence_no ASC, t.artifact_note_tag_id ASC
                 LIMIT ?"
            );
            let mut stmt = connection
                .prepare(&sql)
                .map_err(|source| db_err(&self.config, source))?;
            let rows = stmt
                .query_map(params_from_iter(values.iter()), |row| {
                    Ok(ArchiveSearchCandidate {
                        artifact_id: row.get(0)?,
                        match_record_id: row.get(1)?,
                        match_kind: SearchCandidateKind::ImportedNoteTag,
                        snippet: row.get(2)?,
                        score_hint: 380,
                        started_at: row.get(3)?,
                        ended_at: row.get(4)?,
                    })
                })
                .map_err(|source| db_err(&self.config, source))?;
            candidates.extend(
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|source| db_err(&self.config, source))?,
            );
        }

        if filters.object_type.is_none() {
            let mut values = vec![pattern.clone()];
            let filter_sql = artifact_filter_conditions(filters, "a", &mut values);
            values.push(limit.to_string());
            let sql = format!(
                "SELECT a.artifact_id, na.artifact_note_alias_id, na.alias_text,
                        a.started_at, a.ended_at
                 FROM oa_artifact_note_alias na
                 JOIN oa_artifact a ON a.artifact_id = na.artifact_id
                 WHERE lower(na.alias_text) LIKE ? AND {filter_sql}
                 ORDER BY na.sequence_no ASC, na.artifact_note_alias_id ASC
                 LIMIT ?"
            );
            let mut stmt = connection
                .prepare(&sql)
                .map_err(|source| db_err(&self.config, source))?;
            let rows = stmt
                .query_map(params_from_iter(values.iter()), |row| {
                    Ok(ArchiveSearchCandidate {
                        artifact_id: row.get(0)?,
                        match_record_id: row.get(1)?,
                        match_kind: SearchCandidateKind::ImportedNoteAlias,
                        snippet: row.get(2)?,
                        score_hint: 340,
                        started_at: row.get(3)?,
                        ended_at: row.get(4)?,
                    })
                })
                .map_err(|source| db_err(&self.config, source))?;
            candidates.extend(
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|source| db_err(&self.config, source))?,
            );
        }

        if filters.object_type.is_none() {
            let mut values = vec![pattern.clone()];
            let filter_sql = artifact_filter_conditions(filters, "a", &mut values);
            values.push(limit.to_string());
            let sql = format!(
                "SELECT a.artifact_id, a.artifact_id, a.source_conversation_key,
                        a.started_at, a.ended_at
                 FROM oa_artifact a
                 WHERE lower(coalesce(a.source_conversation_key, '')) LIKE ? AND {filter_sql}
                 ORDER BY a.captured_at DESC, a.artifact_id ASC
                 LIMIT ?"
            );
            let mut stmt = connection
                .prepare(&sql)
                .map_err(|source| db_err(&self.config, source))?;
            let rows = stmt
                .query_map(params_from_iter(values.iter()), |row| {
                    Ok(ArchiveSearchCandidate {
                        artifact_id: row.get(0)?,
                        match_record_id: row.get(1)?,
                        match_kind: SearchCandidateKind::ImportedNotePath,
                        snippet: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
                        score_hint: 300,
                        started_at: row.get(3)?,
                        ended_at: row.get(4)?,
                    })
                })
                .map_err(|source| db_err(&self.config, source))?;
            candidates.extend(
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|source| db_err(&self.config, source))?,
            );
        }

        if let Some(match_expr) = fts_match.as_ref() {
            let has_artifact_filters = filters.source_type.is_some()
                || filters.tag.is_some()
                || filters.alias.is_some()
                || filters.path_prefix.is_some();
            let mut values: Vec<String> = vec![match_expr.clone()];
            let artifact_clause = if has_artifact_filters {
                let direct_filter = artifact_filter_conditions(filters, "a", &mut values);
                let support_filter = artifact_filter_conditions(filters, "sa", &mut values);
                format!(
                    "((d.artifact_id IS NOT NULL AND {direct_filter}) OR \
                      (d.artifact_id IS NULL AND EXISTS ( \
                          SELECT 1 FROM oa_object_support s \
                          JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id \
                          WHERE s.derived_object_id = d.derived_object_id \
                            AND {support_filter} \
                      )))"
                )
            } else {
                "1 = 1".to_string()
            };
            if let Some(object_type) = filters.object_type {
                values.push(object_type.as_str().to_string());
            }
            values.push(limit.to_string());
            let object_filter = if filters.object_type.is_some() {
                "AND d.derived_object_type = ?"
            } else {
                ""
            };
            let sql = format!(
                "SELECT d.artifact_id, d.derived_object_id, d.derived_object_type,
                        d.title, substr(d.body_text, 1, 400),
                        bm25(oa_derived_object_fts) AS rank_score,
                        a.started_at, a.ended_at
                 FROM oa_derived_object_fts
                 JOIN oa_derived_object d ON d.rowid = oa_derived_object_fts.rowid
                 LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
                 WHERE oa_derived_object_fts MATCH ?1
                   AND d.object_status = 'active'
                   AND {artifact_clause}
                   {object_filter}
                 ORDER BY rank_score ASC
                 LIMIT ?"
            );
            let mut stmt = connection
                .prepare(&sql)
                .map_err(|source| db_err(&self.config, source))?;
            let rows = stmt
                .query_map(params_from_iter(values.iter()), |row| {
                    let derived_type = parse_derived_object_type(row.get(2)?)?;
                    let title: Option<String> = row.get(3)?;
                    let body_text: Option<String> = row.get(4)?;
                    let bm25: f64 = row.get(5)?;
                    Ok(ArchiveSearchCandidate {
                        artifact_id: row.get(0)?,
                        match_record_id: row.get(1)?,
                        match_kind: SearchCandidateKind::DerivedObject { derived_type },
                        snippet: crate::storage::format_derived_object_snippet(
                            title.as_deref(),
                            body_text.as_deref(),
                            derived_type.as_str(),
                        ),
                        score_hint: 260 + fts5_bm25_score_bonus(bm25),
                        started_at: row.get(6)?,
                        ended_at: row.get(7)?,
                    })
                })
                .map_err(|source| db_err(&self.config, source))?;
            candidates.extend(
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|source| db_err(&self.config, source))?,
            );
        }

        if filters.object_type.is_none() {
            if let Some(match_expr) = fts_match.as_ref() {
                let mut values: Vec<String> = vec![match_expr.clone()];
                let filter_sql = artifact_filter_conditions(filters, "a", &mut values);
                values.push(limit.to_string());
                let sql = format!(
                    "SELECT s.artifact_id, s.segment_id,
                            substr(s.text_content, 1, 240),
                            bm25(oa_segment_fts) AS rank_score,
                            a.started_at, a.ended_at
                     FROM oa_segment_fts
                     JOIN oa_segment s ON s.rowid = oa_segment_fts.rowid
                     JOIN oa_artifact a ON a.artifact_id = s.artifact_id
                     WHERE oa_segment_fts MATCH ?1 AND {filter_sql}
                     ORDER BY rank_score ASC
                     LIMIT ?"
                );
                let mut stmt = connection
                    .prepare(&sql)
                    .map_err(|source| db_err(&self.config, source))?;
                let rows = stmt
                    .query_map(params_from_iter(values.iter()), |row| {
                        let bm25: f64 = row.get(3)?;
                        Ok(ArchiveSearchCandidate {
                            artifact_id: row.get(0)?,
                            match_record_id: row.get(1)?,
                            match_kind: SearchCandidateKind::SegmentExcerpt,
                            snippet: row.get(2)?,
                            score_hint: 200 + fts5_bm25_score_bonus(bm25),
                            started_at: row.get(4)?,
                            ended_at: row.get(5)?,
                        })
                    })
                    .map_err(|source| db_err(&self.config, source))?;
                candidates.extend(
                    rows.collect::<Result<Vec<_>, _>>()
                        .map_err(|source| db_err(&self.config, source))?,
                );
            }
        }

        candidates.sort_by(|left, right| {
            right
                .score_hint
                .cmp(&left.score_hint)
                .then_with(|| left.artifact_id.cmp(&right.artifact_id))
                .then_with(|| left.match_record_id.cmp(&right.match_record_id))
        });
        candidates.dedup_by(|left, right| left.match_record_id == right.match_record_id);
        candidates.truncate(limit);
        Ok(candidates)
    }
}

impl ArtifactDetailReadStore for SqliteRetrievalReadStore {
    fn load_artifact_detail(
        &self,
        artifact_id: &str,
        include_segments: bool,
    ) -> StorageResult<Option<ArtifactDetailView>> {
        let connection = open_connection(&self.config)?;
        let Some(artifact) = load_artifact_record(&connection, artifact_id)? else {
            return Ok(None);
        };
        let (segment_count, segments) = if include_segments {
            let loaded = load_artifact_segments(&connection, artifact_id)?;
            (loaded.len(), loaded)
        } else {
            (
                count_artifact_segments(&connection, artifact_id)?,
                Vec::new(),
            )
        };
        Ok(Some(ArtifactDetailView {
            imported_note_metadata: load_imported_note_metadata(
                &connection,
                artifact_id,
                artifact.note_path.clone(),
            )?,
            inbound_note_links: load_inbound_note_links(&connection, artifact_id)?,
            artifact_links: load_artifact_links(&connection, artifact_id)?,
            segment_count,
            segments,
            artifact,
            derived_objects: load_artifact_detail_derived_objects(&connection, artifact_id)?,
        }))
    }
}

fn map_derived_object_search_row(
    row: &rusqlite::Row<'_>,
    score: Option<f32>,
    similarity_score: Option<f32>,
) -> rusqlite::Result<DerivedObjectSearchResult> {
    Ok(DerivedObjectSearchResult {
        object_subtype: match row.get_ref(14)? {
            rusqlite::types::ValueRef::Text(bytes) => {
                Some(String::from_utf8_lossy(bytes).into_owned())
            }
            _ => None,
        },
        derived_object_id: row.get(0)?,
        artifact_id: row.get(1)?,
        derived_object_type: parse_derived_object_type(row.get(2)?)?,
        origin_kind: parse_origin_kind(row.get(3)?)?,
        scope_type: parse_scope_type(row.get(4)?)?,
        title: row.get(5)?,
        body_text: row.get(6)?,
        candidate_key: row.get(7)?,
        confidence_score: row.get(8)?,
        created_at: row.get(9)?,
        valid_from: row.get(10)?,
        valid_to: row.get(11)?,
        source_timestamp: row.get(12)?,
        support_count: row.get::<_, i64>(13)?.max(0) as usize,
        score,
        similarity_score,
    })
}

impl DerivedObjectSearchStore for SqliteRetrievalReadStore {
    fn load_object_by_id(&self, id: &str) -> StorageResult<Option<DerivedObjectSearchResult>> {
        <Self as DerivedObjectLookupStore>::load_object_by_id(self, id)
    }
    fn load_supporting_artifacts(
        &self,
        ids: &[String],
        limit: usize,
    ) -> StorageResult<Vec<SupportingArtifactSummary>> {
        if ids.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let mut unique = ids.to_vec();
        unique.sort();
        unique.dedup();
        let conn = open_connection(&self.config)?;
        let mut grouped: std::collections::BTreeMap<String, SupportingArtifactSummary> =
            std::collections::BTreeMap::new();
        for chunk in unique.chunks(500) {
            let marks = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql=format!("SELECT derived_object_id,artifact_id,title,source_type,source_conversation_key,started_at,ended_at,captured_at FROM (SELECT s.derived_object_id,a.artifact_id,a.title,a.source_type,a.source_conversation_key,a.started_at,a.ended_at,a.captured_at FROM oa_object_support s JOIN oa_artifact a ON a.artifact_id=s.artifact_id WHERE s.derived_object_id IN ({marks}) UNION SELECT d.derived_object_id,a.artifact_id,a.title,a.source_type,a.source_conversation_key,a.started_at,a.ended_at,a.captured_at FROM oa_derived_object d JOIN oa_artifact a ON a.artifact_id=d.artifact_id WHERE d.derived_object_id IN ({marks}) AND d.artifact_id IS NOT NULL)");
            let vals = chunk.iter().chain(chunk).cloned().collect::<Vec<_>>();
            let mut stmt = conn.prepare(&sql).map_err(|e| db_err(&self.config, e))?;
            let rows = stmt
                .query_map(params_from_iter(vals.iter()), |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, Option<String>>(5)?,
                        r.get::<_, Option<String>>(6)?,
                        r.get::<_, Option<String>>(7)?,
                    ))
                })
                .map_err(|e| db_err(&self.config, e))?;
            for row in rows {
                let (oid, aid, title, st, path, start, end, captured) =
                    row.map_err(|e| db_err(&self.config, e))?;
                let source_type =
                    crate::storage::types::SourceType::parse(&st).ok_or_else(|| {
                        StorageError::InvalidSourceType {
                            artifact_id: aid.clone(),
                            value: st,
                        }
                    })?;
                let entry =
                    grouped
                        .entry(aid.clone())
                        .or_insert_with(|| SupportingArtifactSummary {
                            artifact_id: aid,
                            title,
                            source_type,
                            note_path: path,
                            started_at: start,
                            ended_at: end,
                            captured_at: captured,
                            supporting_object_ids: vec![],
                        });
                entry.supporting_object_ids.push(oid);
            }
        }
        let mut out = grouped.into_values().collect::<Vec<_>>();
        for a in &mut out {
            a.supporting_object_ids.sort();
            a.supporting_object_ids.dedup()
        }
        out.sort_by(|a, b| {
            b.ended_at
                .as_ref()
                .or(b.started_at.as_ref())
                .or(b.captured_at.as_ref())
                .cmp(
                    &a.ended_at
                        .as_ref()
                        .or(a.started_at.as_ref())
                        .or(a.captured_at.as_ref()),
                )
                .then_with(|| a.artifact_id.cmp(&b.artifact_id))
        });
        out.truncate(limit);
        Ok(out)
    }
    fn search_objects(
        &self,
        filters: &ObjectSearchFilters,
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        let connection = open_connection(&self.config)?;

        let normalized_query = filters
            .query
            .as_ref()
            .map(|q| q.trim())
            .filter(|q| !q.is_empty());
        let fts_match = normalized_query.and_then(build_fts5_match_expression);

        let mut values: Vec<String> = Vec::new();
        let mut conditions = vec!["d.object_status = 'active'".to_string()];

        let (from_clause, rank_select, order_clause) = if fts_match.is_some() {
            (
                "oa_derived_object_fts \
                 JOIN oa_derived_object d ON d.rowid = oa_derived_object_fts.rowid \
                 LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id"
                    .to_string(),
                ", bm25(oa_derived_object_fts) AS rank_score".to_string(),
                "ORDER BY rank_score ASC".to_string(),
            )
        } else {
            (
                "oa_derived_object d \
                 LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id"
                    .to_string(),
                ", NULL AS rank_score".to_string(),
                "ORDER BY COALESCE(d.confidence_score, 0.0) DESC, d.derived_object_id ASC"
                    .to_string(),
            )
        };

        if let Some(match_expr) = fts_match.as_ref() {
            conditions.push("oa_derived_object_fts MATCH ?".to_string());
            values.push(match_expr.clone());
        }
        if let Some(object_type) = filters.object_type {
            conditions.push("d.derived_object_type = ?".to_string());
            values.push(object_type.as_str().to_string());
        }
        for (predicate, value) in [
            ("d.scope_type = ?", filters.scope_type.map(|scope| scope.as_str())),
            ("d.derived_object_type = 'memory' AND json_extract(d.object_json, '$.memory_type') = ?", filters.memory_type.as_deref()),
            ("d.derived_object_type = 'entity' AND json_extract(d.object_json, '$.entity_type') = ?", filters.entity_type.as_deref()),
        ] {
            if let Some(value) = value {
                conditions.push(predicate.to_string());
                values.push(value.to_string());
            }
        }
        if let Some(candidate_key) = filters.candidate_key.as_ref() {
            conditions.push("d.candidate_key = ?".to_string());
            values.push(candidate_key.clone());
        }
        if let Some(artifact_id) = filters.artifact_id.as_ref() {
            conditions.push(
                "(d.artifact_id = ? OR EXISTS (SELECT 1 FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id AND s.artifact_id = ?))"
                    .to_string(),
            );
            values.push(artifact_id.clone());
            values.push(artifact_id.clone());
        }
        values.push(limit.to_string());

        let sql = format!(
            "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                    d.scope_type, d.title, d.body_text, d.candidate_key, d.confidence_score,
                    d.created_at, d.valid_from, d.valid_to,
                    COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at) AS source_timestamp,
                    (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id) AS support_count,
                    CASE d.derived_object_type WHEN 'memory' THEN json_extract(d.object_json, '$.memory_type')
                         WHEN 'entity' THEN json_extract(d.object_json, '$.entity_type') END AS object_subtype
                    {rank_select}
             FROM {from_clause}
             WHERE {where_clause}
             {order_clause}
             LIMIT ?",
            rank_select = rank_select,
            from_clause = from_clause,
            where_clause = conditions.join(" AND "),
            order_clause = order_clause,
        );
        let mut stmt = connection
            .prepare(&sql)
            .map_err(|source| db_err(&self.config, source))?;
        let rows = stmt
            .query_map(params_from_iter(values.iter()), |row| {
                let bm25: Option<f64> = row.get(15)?;
                map_derived_object_search_row(row, bm25.map(|value| (-value) as f32), None)
            })
            .map_err(|source| db_err(&self.config, source))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|source| db_err(&self.config, source))
    }

    fn search_objects_by_embedding(
        &self,
        _filters: &ObjectSearchFilters,
        _query_embedding: &[f32],
        _limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        Err(StorageError::UnsupportedOperation {
            store: "sqlite",
            operation: "search_objects_by_embedding without external vector provider",
        })
    }

    fn get_related_objects(
        &self,
        derived_object_id: &str,
        include_inactive: bool,
        limit: usize,
    ) -> StorageResult<Vec<GraphRelatedEntry>> {
        let connection = open_connection(&self.config)?;
        let mut results = Vec::new();
        let mut seen_link_ids = std::collections::HashSet::new();
        let mut seen_key_neighbors = std::collections::HashSet::new();

        let active_filter = if include_inactive {
            ""
        } else {
            "AND al.invalidated_at IS NULL AND d.object_status = 'active'"
        };
        let archive_sql = format!(
            "SELECT al.archive_link_id,
                    CASE WHEN al.source_object_id = ?1 THEN 'outgoing' ELSE 'incoming' END AS direction,
                    d.derived_object_id, d.artifact_id, d.derived_object_type, d.object_status,
                    d.title, d.body_text,
                    al.link_type, al.predicate, al.confidence_score, al.rationale,
                    strftime('%Y-%m-%dT%H:%M:%fZ', COALESCE(al.valid_from, d.valid_from)), strftime('%Y-%m-%dT%H:%M:%fZ', COALESCE(al.valid_to, d.valid_to)), al.invalidated_at,
                    CASE WHEN al.target_object_id = ?1 AND al.link_type = 'about'
                        AND al.predicate = 'living_dossier' AND al.invalidated_at IS NULL
                        AND d.object_status = 'active' AND d.derived_object_type = 'summary'
                        AND d.scope_type = 'global' AND d.origin_kind = 'inferred'
                       AND d.artifact_id IS NULL AND d.scope_id = al.target_object_id
                        AND d.candidate_key = 'dossier:' || al.target_object_id
                       THEN 1 ELSE 0 END AS canonical_living_dossier, strftime('%Y-%m-%dT%H:%M:%fZ', CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.captured_at, d.created_at) ELSE COALESCE(al.valid_from, (SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s1 JOIN oa_object_support s2 ON s2.artifact_id = s1.artifact_id JOIN oa_artifact sa ON sa.artifact_id = s1.artifact_id WHERE s1.derived_object_id = al.source_object_id AND s2.derived_object_id = al.target_object_id), (SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END)
             FROM oa_archive_link al
             JOIN oa_derived_object d
               ON d.derived_object_id = CASE
                    WHEN al.source_object_id = ?1 THEN al.target_object_id
                    ELSE al.source_object_id
                  END
             LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
             WHERE (al.source_object_id = ?1 OR al.target_object_id = ?1)
               {active_filter}
             ORDER BY canonical_living_dossier DESC,
                      COALESCE(d.valid_from, CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.captured_at, d.created_at) ELSE COALESCE(al.valid_from, (SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s1 JOIN oa_object_support s2 ON s2.artifact_id = s1.artifact_id JOIN oa_artifact sa ON sa.artifact_id = s1.artifact_id WHERE s1.derived_object_id = al.source_object_id AND s2.derived_object_id = al.target_object_id), (SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END, al.created_at) DESC, al.archive_link_id ASC
             LIMIT ?2"
        );
        let mut archive_stmt = connection
            .prepare(&archive_sql)
            .map_err(|source| db_err(&self.config, source))?;

        let archive_rows = archive_stmt
            .query_map(params![derived_object_id, limit as i64], |row| {
                let archive_link_id: String = row.get(0)?;
                let dir_str: String = row.get(1)?;
                let direction = if dir_str == "outgoing" {
                    LinkDirection::Outgoing
                } else {
                    LinkDirection::Incoming
                };
                Ok(GraphRelatedEntry {
                    archive_link_id: Some(archive_link_id),
                    direction: Some(direction),
                    derived_object_id: row.get(2)?,
                    artifact_id: row.get(3)?,
                    derived_object_type: parse_derived_object_type(row.get(4)?)?,
                    object_status: parse_object_status(row.get(5)?)?,
                    title: row.get(6)?,
                    body_text: row.get(7)?,
                    relation_kind: "archive_link".to_string(),
                    link_type: Some(parse_archive_link_type(row.get(8)?)?),
                    predicate: row.get(9)?,
                    confidence_score: row.get(10)?,
                    rationale: row.get(11)?,
                    valid_from: row.get(12)?,
                    valid_to: row.get(13)?,
                    invalidated_at: row.get(14)?,
                    source_timestamp: row.get(16)?,
                    canonical_living_dossier: row.get::<_, i32>(15)? == 1,
                })
            })
            .map_err(|source| db_err(&self.config, source))?;
        for row in archive_rows {
            let entry = row.map_err(|source| db_err(&self.config, source))?;
            if let Some(link_id) = entry.archive_link_id.as_ref() {
                if seen_link_ids.insert(link_id.clone()) {
                    seen_key_neighbors.insert(entry.derived_object_id.clone());
                    results.push(entry);
                }
            }
        }

        let remaining = limit.saturating_sub(results.len());
        if remaining > 0 {
            let mut sql_params: Vec<String> = vec![derived_object_id.to_string()];
            let exclude_clause = if seen_key_neighbors.is_empty() {
                String::new()
            } else {
                let mut seen_sorted: Vec<&String> = seen_key_neighbors.iter().collect();
                seen_sorted.sort();
                let placeholders = std::iter::repeat_n("?", seen_sorted.len())
                    .collect::<Vec<_>>()
                    .join(", ");
                for id in seen_sorted {
                    sql_params.push(id.clone());
                }
                format!("AND d.derived_object_id NOT IN ({placeholders})")
            };
            sql_params.push(remaining.to_string());
            let sql = format!(
                "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.object_status,
                        d.title, d.body_text, strftime('%Y-%m-%dT%H:%M:%fZ', CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.captured_at, d.created_at) ELSE COALESCE((SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END), strftime('%Y-%m-%dT%H:%M:%fZ', d.valid_from), strftime('%Y-%m-%dT%H:%M:%fZ', d.valid_to)
                 FROM oa_derived_object source
                 JOIN oa_derived_object d
                   ON d.candidate_key = source.candidate_key
                  AND d.derived_object_id <> source.derived_object_id
                 LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
                 WHERE source.derived_object_id = ?1
                   AND COALESCE(source.candidate_key, '') <> ''
                   AND d.object_status = 'active'
                   {exclude_clause}
                 ORDER BY d.derived_object_id ASC
                 LIMIT ?"
            );
            let mut candidate_stmt = connection
                .prepare(&sql)
                .map_err(|source| db_err(&self.config, source))?;
            let candidate_rows = candidate_stmt
                .query_map(params_from_iter(sql_params.iter()), |row| {
                    Ok(GraphRelatedEntry {
                        archive_link_id: None,
                        direction: None,
                        derived_object_id: row.get(0)?,
                        artifact_id: row.get(1)?,
                        derived_object_type: parse_derived_object_type(row.get(2)?)?,
                        object_status: parse_object_status(row.get(3)?)?,
                        title: row.get(4)?,
                        body_text: row.get(5)?,
                        relation_kind: "shared_candidate_key".to_string(),
                        link_type: None,
                        predicate: None,
                        confidence_score: None,
                        rationale: None,
                        source_timestamp: row.get(6)?,
                        valid_from: row.get(7)?,
                        valid_to: row.get(8)?,
                        invalidated_at: None,
                        canonical_living_dossier: false,
                    })
                })
                .map_err(|source| db_err(&self.config, source))?;
            for row in candidate_rows {
                let entry = row.map_err(|source| db_err(&self.config, source))?;
                if seen_key_neighbors.insert(entry.derived_object_id.clone()) {
                    results.push(entry);
                    if results.len() >= limit {
                        break;
                    }
                }
            }
        }

        Ok(results)
    }
}

impl DerivedObjectLookupStore for SqliteRetrievalReadStore {
    fn load_active_objects_by_ids(
        &self,
        derived_object_ids: &[String],
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        if derived_object_ids.is_empty() {
            return Ok(Vec::new());
        }
        let connection = open_connection(&self.config)?;
        let placeholders = std::iter::repeat_n("?", derived_object_ids.len())
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                    d.scope_type, d.title, d.body_text, d.candidate_key, d.confidence_score,
                    d.created_at, d.valid_from, d.valid_to,
                    COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at) AS source_timestamp,
                    (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id) AS support_count,
                    CASE d.derived_object_type WHEN 'memory' THEN json_extract(d.object_json, '$.memory_type')
                         WHEN 'entity' THEN json_extract(d.object_json, '$.entity_type') END AS object_subtype
             FROM oa_derived_object d
             LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
             WHERE d.object_status = 'active'
               AND d.derived_object_id IN ({placeholders})
             ORDER BY d.derived_object_id ASC"
        );
        let mut stmt = connection
            .prepare(&sql)
            .map_err(|source| db_err(&self.config, source))?;
        let rows = stmt
            .query_map(params_from_iter(derived_object_ids.iter()), |row| {
                map_derived_object_search_row(row, None, None)
            })
            .map_err(|source| db_err(&self.config, source))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|source| db_err(&self.config, source))
    }

    fn load_active_objects_by_ids_for_artifact(
        &self,
        derived_object_ids: &[String],
        artifact_id: &str,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        if derived_object_ids.is_empty() {
            return Ok(Vec::new());
        }
        let connection = open_connection(&self.config)?;
        let placeholders = std::iter::repeat_n("?", derived_object_ids.len())
            .collect::<Vec<_>>()
            .join(", ");
        let mut values: Vec<String> = derived_object_ids.to_vec();
        values.push(artifact_id.to_string());
        values.push(artifact_id.to_string());
        let sql = format!(
            "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                    d.scope_type, d.title, d.body_text, d.candidate_key, d.confidence_score,
                    d.created_at, d.valid_from, d.valid_to,
                    COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at) AS source_timestamp,
                    (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id) AS support_count,
                    CASE d.derived_object_type WHEN 'memory' THEN json_extract(d.object_json, '$.memory_type')
                         WHEN 'entity' THEN json_extract(d.object_json, '$.entity_type') END AS object_subtype
             FROM oa_derived_object d
             LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
             WHERE d.object_status = 'active'
               AND d.derived_object_id IN ({placeholders})
               AND (
                   d.artifact_id = ?
                   OR EXISTS (
                       SELECT 1 FROM oa_object_support s
                       WHERE s.derived_object_id = d.derived_object_id
                         AND s.artifact_id = ?
                   )
               )
             ORDER BY d.derived_object_id ASC"
        );
        let mut stmt = connection
            .prepare(&sql)
            .map_err(|source| db_err(&self.config, source))?;
        let rows = stmt
            .query_map(params_from_iter(values.iter()), |row| {
                map_derived_object_search_row(row, None, None)
            })
            .map_err(|source| db_err(&self.config, source))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|source| db_err(&self.config, source))
    }

    fn load_object_by_id(
        &self,
        derived_object_id: &str,
    ) -> StorageResult<Option<DerivedObjectSearchResult>> {
        let connection = open_connection(&self.config)?;
        connection
            .query_row(
                "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                        d.scope_type, d.title, d.body_text, d.candidate_key, d.confidence_score,
                        d.created_at, d.valid_from, d.valid_to,
                        CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at) ELSE COALESCE((SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END AS source_timestamp,
                        (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id) AS support_count,
                        CASE d.derived_object_type WHEN 'memory' THEN json_extract(d.object_json, '$.memory_type')
                             WHEN 'entity' THEN json_extract(d.object_json, '$.entity_type') END AS object_subtype
                 FROM oa_derived_object d
                 LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
                 WHERE d.derived_object_id = ?1",
                [derived_object_id],
                |row| map_derived_object_search_row(row, None, None),
            )
            .optional()
            .map_err(|source| db_err(&self.config, source))
    }
}

impl CrossArtifactReadStore for SqliteRetrievalReadStore {
    fn find_related_by_candidate_keys(
        &self,
        exclude_artifact_id: Option<&str>,
        exclude_object_id: Option<&str>,
        candidate_keys: &[String],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        if candidate_keys.is_empty() {
            return Ok(Vec::new());
        }
        let connection = open_connection(&self.config)?;
        let placeholders = std::iter::repeat_n("?", candidate_keys.len())
            .collect::<Vec<_>>()
            .join(", ");

        let (sql, params): (String, Vec<String>) = if let Some(excluded_art) = exclude_artifact_id {
            // Cross-artifact discovery: episodic rows match other artifacts directly,
            // while global canonical objects (artifact_id IS NULL) traverse `oa_object_support`
            // to surface *other* supporting artifacts instead of self-echoing with NULL artifact.
            let mut values: Vec<String> = Vec::new();
            values.extend(candidate_keys.iter().cloned());
            values.push(excluded_art.to_string());
            let obj_clause_1 = if let Some(obj_id) = exclude_object_id {
                values.push(obj_id.to_string());
                "AND d.derived_object_id <> ?"
            } else {
                ""
            };
            values.extend(candidate_keys.iter().cloned());
            values.push(excluded_art.to_string());
            let obj_clause_2 = if let Some(obj_id) = exclude_object_id {
                values.push(obj_id.to_string());
                "AND d.derived_object_id <> ?"
            } else {
                ""
            };
            values.push(limit.to_string());
            let sql = format!(
                "SELECT derived_object_id, artifact_id, derived_object_type, origin_kind,
                        scope_type, title, body_text, candidate_key, confidence_score,
                        created_at, valid_from, valid_to, source_timestamp, support_count, object_subtype
                 FROM (
                     SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                            d.scope_type, d.title, d.body_text, d.candidate_key, d.confidence_score,
                            d.created_at, d.valid_from, d.valid_to,
                            COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at) AS source_timestamp,
                            (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id) AS support_count,
                            CASE d.derived_object_type WHEN 'memory' THEN json_extract(d.object_json, '$.memory_type')
                                 WHEN 'entity' THEN json_extract(d.object_json, '$.entity_type') END AS object_subtype
                     FROM oa_derived_object d
                     JOIN oa_artifact a ON a.artifact_id = d.artifact_id
                     WHERE d.object_status = 'active'
                       AND d.candidate_key IN ({placeholders})
                       AND d.artifact_id IS NOT NULL
                       AND d.artifact_id <> ?
                       {obj_clause_1}
                     UNION ALL
                     SELECT DISTINCT d.derived_object_id, s.artifact_id AS artifact_id, d.derived_object_type, d.origin_kind,
                            d.scope_type, d.title, d.body_text, d.candidate_key, d.confidence_score,
                            d.created_at, d.valid_from, d.valid_to,
                            COALESCE(sa.ended_at, sa.started_at, sa.created_at_source, sa.captured_at, d.valid_from, d.created_at) AS source_timestamp,
                            (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id) AS support_count,
                            CASE d.derived_object_type WHEN 'memory' THEN json_extract(d.object_json, '$.memory_type')
                                 WHEN 'entity' THEN json_extract(d.object_json, '$.entity_type') END AS object_subtype
                     FROM oa_derived_object d
                     JOIN oa_object_support s ON s.derived_object_id = d.derived_object_id
                     JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id
                     WHERE d.object_status = 'active'
                       AND d.candidate_key IN ({placeholders})
                       AND d.artifact_id IS NULL
                       AND s.artifact_id <> ?
                       {obj_clause_2}
                 ) related
                 ORDER BY candidate_key ASC, derived_object_id ASC, artifact_id ASC
                 LIMIT ?"
            );
            (sql, values)
        } else {
            let mut conditions = vec![
                "d.object_status = 'active'".to_string(),
                format!("d.candidate_key IN ({placeholders})"),
            ];
            let mut params: Vec<String> = candidate_keys.to_vec();
            if let Some(object_id) = exclude_object_id {
                conditions.push("d.derived_object_id <> ?".to_string());
                params.push(object_id.to_string());
            }
            params.push(limit.to_string());
            let sql = format!(
                "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                        d.scope_type, d.title, d.body_text, d.candidate_key, d.confidence_score,
                        d.created_at, d.valid_from, d.valid_to,
                        COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at) AS source_timestamp,
                        (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id) AS support_count,
                        CASE d.derived_object_type WHEN 'memory' THEN json_extract(d.object_json, '$.memory_type')
                             WHEN 'entity' THEN json_extract(d.object_json, '$.entity_type') END AS object_subtype
                 FROM oa_derived_object d
                 LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
                 WHERE {}
                 ORDER BY d.candidate_key ASC, d.derived_object_id ASC
                 LIMIT ?",
                conditions.join(" AND ")
            );
            (sql, params)
        };

        let mut stmt = connection
            .prepare(&sql)
            .map_err(|source| db_err(&self.config, source))?;
        let rows = stmt
            .query_map(params_from_iter(params.iter()), |row| {
                map_derived_object_search_row(row, None, None)
            })
            .map_err(|source| db_err(&self.config, source))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|source| db_err(&self.config, source))
    }

    fn find_related_by_embedding(
        &self,
        _exclude_artifact_id: Option<&str>,
        _exclude_object_id: Option<&str>,
        _derived_object_type: DerivedObjectType,
        _query_embedding: &[f32],
        _limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        Err(StorageError::UnsupportedOperation {
            store: "sqlite",
            operation: "find_related_by_embedding without external vector provider",
        })
    }
}

#[cfg(test)]
mod fts5_helper_tests {
    use super::{
        build_fts5_match_expression, detect_search_query_mode, fts5_bm25_score_bonus,
        SqliteSearchQueryMode,
    };

    #[test]
    fn plain_query_becomes_or_of_quoted_tokens() {
        assert_eq!(
            build_fts5_match_expression("dressage horse training").as_deref(),
            Some("\"dressage\" OR \"horse\" OR \"training\"")
        );
    }

    #[test]
    fn single_token_plain_query_is_quoted() {
        assert_eq!(
            build_fts5_match_expression("dressage").as_deref(),
            Some("\"dressage\"")
        );
    }

    #[test]
    fn extra_whitespace_is_collapsed() {
        assert_eq!(
            build_fts5_match_expression("  blood   pressure  ").as_deref(),
            Some("\"blood\" OR \"pressure\"")
        );
    }

    #[test]
    fn empty_query_yields_none() {
        assert!(build_fts5_match_expression("").is_none());
        assert!(build_fts5_match_expression("   ").is_none());
    }

    #[test]
    fn embedded_double_quote_is_escaped() {
        // FTS5 escapes a literal `"` inside a quoted token by doubling it.
        assert_eq!(
            build_fts5_match_expression("foo\"bar").as_deref(),
            Some("\"foo\"\"bar\"")
        );
    }

    #[test]
    fn operator_query_passes_through_verbatim() {
        let raw = "memory AND retrieval NOT cache";
        assert_eq!(
            detect_search_query_mode(raw),
            SqliteSearchQueryMode::Operator
        );
        assert_eq!(build_fts5_match_expression(raw).as_deref(), Some(raw));
    }

    #[test]
    fn quoted_phrase_query_passes_through_verbatim() {
        let raw = "\"enrichment pipeline\"";
        assert_eq!(
            detect_search_query_mode(raw),
            SqliteSearchQueryMode::Operator
        );
        assert_eq!(build_fts5_match_expression(raw).as_deref(), Some(raw));
    }

    #[test]
    fn mixed_natural_language_with_quoted_phrase_stays_plain() {
        let raw = "Ahab's \"Strike Through the Mask\" Speech";
        assert_eq!(detect_search_query_mode(raw), SqliteSearchQueryMode::Plain);
        assert_eq!(
            build_fts5_match_expression(raw).as_deref(),
            Some("\"Ahab's\" OR \"\"\"Strike\" OR \"Through\" OR \"the\" OR \"Mask\"\"\" OR \"Speech\"")
        );
    }

    #[test]
    fn parenthesized_query_is_operator_mode() {
        let raw = "(memory OR summary) AND retrieval";
        assert_eq!(
            detect_search_query_mode(raw),
            SqliteSearchQueryMode::Operator
        );
    }

    #[test]
    fn prefix_query_is_operator_mode() {
        let raw = "dressag*";
        assert_eq!(
            detect_search_query_mode(raw),
            SqliteSearchQueryMode::Operator
        );
        assert_eq!(build_fts5_match_expression(raw).as_deref(), Some(raw));
    }

    #[test]
    fn lowercase_and_or_not_are_treated_as_plain_tokens() {
        // FTS5 only treats uppercase AND/OR/NOT as operators, so a lowercase
        // "and" should be quoted like any other plain token. This matches the
        // intent of "adding a term broadens results".
        assert_eq!(
            build_fts5_match_expression("dressage and horse").as_deref(),
            Some("\"dressage\" OR \"and\" OR \"horse\"")
        );
    }

    #[test]
    fn bm25_bonus_rewards_better_matches_with_larger_values() {
        // bm25() returns smaller (more negative) values for better matches.
        let weak = fts5_bm25_score_bonus(-0.1);
        let strong = fts5_bm25_score_bonus(-2.5);
        assert!(strong > weak, "strong={strong} should exceed weak={weak}");
    }

    #[test]
    fn bm25_bonus_clamps_non_matches_to_zero() {
        assert_eq!(fts5_bm25_score_bonus(0.0), 0);
        assert_eq!(fts5_bm25_score_bonus(1.5), 0);
        assert_eq!(fts5_bm25_score_bonus(f64::NAN), 0);
        assert_eq!(fts5_bm25_score_bonus(f64::INFINITY), 0);
    }
}

#[cfg(test)]
mod object_search_tests {
    use super::*;
    use crate::config::SqliteConfig;
    use crate::storage::ScopeType;

    #[test]
    fn structured_search_and_lookup_project_only_the_matching_object_subtype() {
        let directory = tempfile::tempdir().unwrap();
        let config = SqliteConfig {
            path: directory.path().join("archive.sqlite"),
            busy_timeout: std::time::Duration::from_secs(1),
        };
        crate::migrations::sqlite::migrate(&config).unwrap();
        let connection = open_connection(&config).unwrap();
        connection
            .execute_batch(
                "INSERT INTO oa_artifact (artifact_id, artifact_class, source_type,
                     artifact_status, enrichment_status, source_conversation_hash,
                     content_hash_version, content_facets_json, normalization_version)
                 VALUES ('art', 'document', 'text_file', 'normalized', 'completed',
                     'hash', 'v1', '{}', 'v1'),
                        ('other', 'document', 'text_file', 'normalized', 'completed',
                     'other-hash', 'v1', '{}', 'v1');
                 INSERT INTO oa_derivation_run (derivation_run_id, run_type, pipeline_name,
                     pipeline_version, run_status, input_scope_type, input_scope_json)
                 VALUES ('run', 'agent_contributed', 'test', 'v1', 'completed', 'artifact', '{}');",
            )
            .unwrap();
        for (id, artifact, kind, scope, status, metadata) in [
            (
                "decision",
                Some("art"),
                "memory",
                "segment",
                "active",
                serde_json::json!({"memory_type":"decision", "candidate_key":"key"}),
            ),
            (
                "preference",
                Some("art"),
                "memory",
                "artifact",
                "active",
                serde_json::json!({"memory_type":"preference", "entity_type":"person"}),
            ),
            (
                "retired",
                Some("art"),
                "memory",
                "segment",
                "superseded",
                serde_json::json!({"memory_type":"decision"}),
            ),
            (
                "person",
                None,
                "entity",
                "global",
                "active",
                serde_json::json!({"entity_type":"person", "memory_type":"decision", "candidate_key":"key"}),
            ),
            (
                "legacy",
                None,
                "entity",
                "global",
                "active",
                serde_json::json!({}),
            ),
            (
                "numeric_subtype",
                None,
                "entity",
                "global",
                "active",
                serde_json::json!({"entity_type": 42}),
            ),
            (
                "summary",
                None,
                "summary",
                "global",
                "active",
                serde_json::json!({"memory_type":"decision", "entity_type":"person"}),
            ),
        ] {
            connection.execute(
                "INSERT INTO oa_derived_object (derived_object_id, artifact_id, derivation_run_id,
                     derived_object_type, origin_kind, object_status, scope_type, scope_id, title, object_json)
                 VALUES (?1, ?2, 'run', ?3, 'inferred', ?4, ?5, ?1, 'Research', ?6)",
                rusqlite::params![id, artifact, kind, status, scope, metadata.to_string()],
            ).unwrap();
        }
        connection.execute(
            "INSERT INTO oa_object_support (support_id, derived_object_id, artifact_id, derivation_run_id, origin_kind)
             VALUES ('support', 'person', 'art', 'run', 'inferred')",
            [],
        ).unwrap();

        let store = SqliteRetrievalReadStore::new(config);
        let results = store
            .search_objects(
                &ObjectSearchFilters {
                    query: Some("Research".into()),
                    scope_type: Some(ScopeType::Segment),
                    memory_type: Some("decision".into()),
                    candidate_key: Some("key".into()),
                    artifact_id: Some("art".into()),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].derived_object_id, "decision");
        assert_eq!(results[0].object_subtype.as_deref(), Some("decision"));
        assert!(results[0].score.is_some());

        let results = store
            .search_objects(
                &ObjectSearchFilters {
                    scope_type: Some(ScopeType::Global),
                    entity_type: Some("person".into()),
                    artifact_id: Some("art".into()),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].derived_object_id, "person");
        assert_eq!(results[0].object_subtype.as_deref(), Some("person"));
        assert_eq!(results[0].score, None);
        assert!(store
            .search_objects(
                &ObjectSearchFilters {
                    memory_type: Some("decision".into()),
                    scope_type: Some(ScopeType::Global),
                    ..Default::default()
                },
                10
            )
            .unwrap()
            .is_empty());

        for (id, expected) in [
            ("person", Some("person")),
            ("legacy", None),
            ("numeric_subtype", None),
            ("summary", None),
        ] {
            let result = DerivedObjectLookupStore::load_object_by_id(&store, id)
                .unwrap()
                .unwrap();
            assert_eq!(result.object_subtype.as_deref(), expected);
        }

        let ids = ["person".into(), "decision".into(), "retired".into()];
        for results in [
            store.load_active_objects_by_ids(&ids).unwrap(),
            store
                .load_active_objects_by_ids_for_artifact(&ids, "art")
                .unwrap(),
            store
                .find_related_by_candidate_keys(None, None, &["key".into()], 10)
                .unwrap(),
            store
                .find_related_by_candidate_keys(Some("other"), None, &["key".into()], 10)
                .unwrap(),
        ] {
            let subtypes: Vec<_> = results
                .iter()
                .map(|result| result.object_subtype.as_deref())
                .collect();
            assert_eq!(subtypes, [Some("decision"), Some("person")]);
        }
    }
}
