use postgres::Client;

use crate::error::{StorageError, StorageResult};
use crate::storage::postgres::{artifact_link, embedding::vector_literal, imported_note};
use crate::storage::retrieval_read_store::{
    ArchiveSearchCandidate, ArtifactDetailDerivedObject, ArtifactDetailRecord,
    ArtifactDetailSegment, ArtifactDetailView, DerivedObjectSearchResult, GraphRelatedEntry,
    ObjectSearchFilters, SearchCandidateKind, SearchFilters, SupportingArtifactSummary,
};
use crate::storage::types::{
    ArchiveLinkType, ClassificationTag, DerivedObjectType, EnrichmentStatus, LinkDirection,
    ObjectStatus, OriginKind, RetrievalIntent, RetrievedContextItem, ScopeType, SourceType,
    SummaryObjectJson,
};
use crate::ParticipantRole;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SearchQueryMode {
    Plain,
    Operator,
}

impl SearchQueryMode {
    fn detect(query: &str) -> Self {
        let trimmed = query.trim();
        let quote_count = trimmed.chars().filter(|c| *c == '"').count();
        let open_paren_count = trimmed.chars().filter(|c| *c == '(').count();
        let close_paren_count = trimmed.chars().filter(|c| *c == ')').count();
        let has_quoted_phrase = quote_count >= 2
            && quote_count % 2 == 0
            && trimmed.starts_with('"')
            && trimmed.ends_with('"');
        let has_balanced_parens = open_paren_count > 0 && open_paren_count == close_paren_count;
        let has_negation = trimmed.split_whitespace().any(|token| {
            let bytes = token.as_bytes();
            bytes.len() >= 2
                && bytes[0] == b'-'
                && bytes[1..]
                    .iter()
                    .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
        });
        let has_operator = trimmed
            .split_whitespace()
            .any(|token| matches!(token, "OR" | "AND" | "NOT"));
        if has_quoted_phrase || has_balanced_parens || has_negation || has_operator {
            Self::Operator
        } else {
            Self::Plain
        }
    }
}

fn map_pg_err(connection_string: &str, source: postgres::Error) -> StorageError {
    StorageError::Db(crate::error::DbError::ConnectPostgres {
        connection_string: connection_string.to_string(),
        source: Box::new(source),
    })
}

#[cfg(test)]
fn escape_like_query(input: &str) -> String {
    let mut escaped = String::with_capacity(input.len());
    for ch in input.chars().flat_map(char::to_lowercase) {
        match ch {
            '%' | '_' | '\\' => {
                escaped.push('\\');
                escaped.push(ch);
            }
            _ => escaped.push(ch),
        }
    }
    escaped
}

fn tsquery_sql(param_idx: usize, mode: SearchQueryMode) -> String {
    match mode {
        SearchQueryMode::Operator => {
            format!("websearch_to_tsquery('english', ${param_idx})")
        }
        SearchQueryMode::Plain => format!(
            "to_tsquery('english', replace(nullif(plainto_tsquery('english', ${param_idx})::text, ''), ' & ', ' | '))"
        ),
    }
}

pub fn search_candidates(
    client: &mut Client,
    connection_string: &str,
    query_text: &str,
    limit: usize,
    filters: &SearchFilters,
) -> StorageResult<Vec<ArchiveSearchCandidate>> {
    let limit = i64::try_from(limit).map_err(|_| StorageError::InvalidDerivationWrite {
        detail: format!("search limit {limit} exceeds Postgres BIGINT range"),
    })?;
    let query_mode = SearchQueryMode::detect(query_text);
    let tsquery = tsquery_sql(1, query_mode);

    // Build dynamic params list. $1 is always query_text, $2 is always limit.
    let mut params: Vec<&(dyn postgres::types::ToSql + Sync)> = Vec::new();
    params.push(&query_text);
    params.push(&limit);

    let object_type_str: String;
    let source_type_str: String;
    let tag_str: String;
    let alias_str: String;
    let path_prefix_str: String;

    // Precompute string values for filter params so they live long enough.
    if let Some(ref ot) = filters.object_type {
        object_type_str = ot.as_str().to_string();
    } else {
        object_type_str = String::new();
    }
    if let Some(ref st) = filters.source_type {
        source_type_str = st.as_str().to_string();
    } else {
        source_type_str = String::new();
    }
    if let Some(ref tag) = filters.tag {
        tag_str = tag.to_lowercase();
    } else {
        tag_str = String::new();
    }
    if let Some(ref alias) = filters.alias {
        alias_str = alias.to_lowercase();
    } else {
        alias_str = String::new();
    }
    if let Some(ref path_prefix) = filters.path_prefix {
        path_prefix_str = path_prefix.to_lowercase();
    } else {
        path_prefix_str = String::new();
    }

    let mut next_param = 3usize;
    let object_type_param: Option<usize> = if filters.object_type.is_some() {
        let idx = next_param;
        params.push(&object_type_str);
        next_param += 1;
        Some(idx)
    } else {
        None
    };
    let source_type_param: Option<usize> = if filters.source_type.is_some() {
        let idx = next_param;
        params.push(&source_type_str);
        next_param += 1;
        Some(idx)
    } else {
        None
    };
    let tag_param: Option<usize> = if filters.tag.is_some() {
        let idx = next_param;
        params.push(&tag_str);
        next_param += 1;
        Some(idx)
    } else {
        None
    };
    let alias_param: Option<usize> = if filters.alias.is_some() {
        let idx = next_param;
        params.push(&alias_str);
        next_param += 1;
        Some(idx)
    } else {
        None
    };
    let path_prefix_param: Option<usize> = if filters.path_prefix.is_some() {
        let idx = next_param;
        params.push(&path_prefix_str);
        Some(idx)
    } else {
        None
    };

    // When object_type filter is set, only include derived_object branch.
    let include_non_derived = filters.object_type.is_none();

    let mut union_branches: Vec<String> = Vec::new();

    if include_non_derived {
        let mut artifact_filter = String::new();
        if let Some(idx) = source_type_param {
            artifact_filter.push_str(&format!(" AND a.source_type = ${idx}"));
        }
        if let Some(idx) = tag_param {
            artifact_filter.push_str(&format!(
                " AND EXISTS (SELECT 1 FROM oa_artifact_note_tag t WHERE t.artifact_id = a.artifact_id AND t.normalized_tag = ${idx})"
            ));
        }
        if let Some(idx) = alias_param {
            artifact_filter.push_str(&format!(
                " AND EXISTS (SELECT 1 FROM oa_artifact_note_alias na WHERE na.artifact_id = a.artifact_id AND na.normalized_alias = ${idx})"
            ));
        }
        if let Some(idx) = path_prefix_param {
            artifact_filter.push_str(&format!(
                " AND lower(coalesce(a.source_conversation_key, '')) LIKE (${} || '%')",
                idx
            ));
        }

        // Artifact title branch
        union_branches.push(format!(
            "SELECT a.artifact_id AS artifact_id,
                    a.artifact_id AS match_record_id,
                    'artifact_title' AS match_kind,
                    NULL::text AS derived_object_type,
                    COALESCE(a.title, '') AS snippet,
                    240 + GREATEST(0, FLOOR(ts_rank_cd(a.title_tsv, {tsquery}) * 100)::int) AS score_hint,
                    to_char(a.started_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS started_at,
                    to_char(a.ended_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS ended_at
               FROM oa_artifact a
              WHERE a.title_tsv @@ {tsquery}{artifact_filter}"
        ));
        union_branches.push(format!(
            "SELECT a.artifact_id AS artifact_id,
                    t.artifact_note_tag_id AS match_record_id,
                    'imported_note_tag' AS match_kind,
                    NULL::text AS derived_object_type,
                    t.raw_tag AS snippet,
                    380 AS score_hint,
                    to_char(a.started_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS started_at,
                    to_char(a.ended_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS ended_at
               FROM oa_artifact_note_tag t
               JOIN oa_artifact a ON a.artifact_id = t.artifact_id
              WHERE t.normalized_tag = lower($1){artifact_filter}"
        ));
        union_branches.push(format!(
            "SELECT a.artifact_id AS artifact_id,
                    na.artifact_note_alias_id AS match_record_id,
                    'imported_note_alias' AS match_kind,
                    NULL::text AS derived_object_type,
                    na.alias_text AS snippet,
                    370 AS score_hint,
                    to_char(a.started_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS started_at,
                    to_char(a.ended_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS ended_at
               FROM oa_artifact_note_alias na
               JOIN oa_artifact a ON a.artifact_id = na.artifact_id
              WHERE na.normalized_alias = lower($1){artifact_filter}"
        ));
        union_branches.push(format!(
            "SELECT a.artifact_id AS artifact_id,
                    a.artifact_id AS match_record_id,
                    'imported_note_path' AS match_kind,
                    NULL::text AS derived_object_type,
                    COALESCE(a.source_conversation_key, '') AS snippet,
                    220 AS score_hint,
                    to_char(a.started_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS started_at,
                    to_char(a.ended_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS ended_at
               FROM oa_artifact a
              WHERE lower(coalesce(a.source_conversation_key, '')) LIKE ('%' || lower($1) || '%'){artifact_filter}"
        ));
        union_branches.push(format!(
            "SELECT a.artifact_id AS artifact_id,
                    nl.artifact_note_link_id AS match_record_id,
                    'imported_external_link' AS match_kind,
                    NULL::text AS derived_object_type,
                    COALESCE(nl.display_text, nl.external_url, nl.raw_target, '') AS snippet,
                    CASE
                        WHEN lower(coalesce(nl.external_url, '')) = lower($1) THEN 395
                        WHEN lower(coalesce(nl.external_url, '')) LIKE ('%' || lower($1) || '%') THEN 390
                        WHEN lower(coalesce(nl.display_text, '')) LIKE ('%' || lower($1) || '%') THEN 250
                        ELSE 230
                    END AS score_hint,
                    to_char(a.started_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS started_at,
                    to_char(a.ended_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS ended_at
               FROM oa_artifact_note_link nl
               JOIN oa_artifact a ON a.artifact_id = nl.artifact_id
              WHERE nl.resolution_status = 'external'
                AND (
                    lower(coalesce(nl.external_url, '')) LIKE ('%' || lower($1) || '%')
                    OR lower(coalesce(nl.display_text, '')) LIKE ('%' || lower($1) || '%')
                    OR lower(coalesce(nl.raw_target, '')) LIKE ('%' || lower($1) || '%')
                ){artifact_filter}"
        ));
    }

    // Derived object branch (always included, LEFT JOIN oa_artifact so global objects survive)
    {
        let mut derived_extra = String::new();
        if let Some(idx) = object_type_param {
            derived_extra.push_str(&format!(" AND d.derived_object_type = ${idx}"));
        }
        let mut direct_art_filters = Vec::new();
        let mut support_art_filters = Vec::new();
        if let Some(idx) = source_type_param {
            direct_art_filters.push(format!("a.source_type = ${idx}"));
            support_art_filters.push(format!("sa.source_type = ${idx}"));
        }
        if let Some(idx) = tag_param {
            direct_art_filters.push(format!(
                "EXISTS (SELECT 1 FROM oa_artifact_note_tag a2 WHERE a2.artifact_id = a.artifact_id AND a2.normalized_tag = ${idx})"
            ));
            support_art_filters.push(format!(
                "EXISTS (SELECT 1 FROM oa_artifact_note_tag a2 WHERE a2.artifact_id = sa.artifact_id AND a2.normalized_tag = ${idx})"
            ));
        }
        if let Some(idx) = alias_param {
            direct_art_filters.push(format!(
                "EXISTS (SELECT 1 FROM oa_artifact_note_alias a3 WHERE a3.artifact_id = a.artifact_id AND a3.normalized_alias = ${idx})"
            ));
            support_art_filters.push(format!(
                "EXISTS (SELECT 1 FROM oa_artifact_note_alias a3 WHERE a3.artifact_id = sa.artifact_id AND a3.normalized_alias = ${idx})"
            ));
        }
        if let Some(idx) = path_prefix_param {
            direct_art_filters.push(format!(
                "lower(coalesce(a.source_conversation_key, '')) LIKE (${idx} || '%')"
            ));
            support_art_filters.push(format!(
                "lower(coalesce(sa.source_conversation_key, '')) LIKE (${idx} || '%')"
            ));
        }
        if !direct_art_filters.is_empty() {
            let direct_cond = direct_art_filters.join(" AND ");
            let support_cond = support_art_filters.join(" AND ");
            derived_extra.push_str(&format!(
                " AND ((d.artifact_id IS NOT NULL AND {direct_cond}) OR \
                       (d.artifact_id IS NULL AND EXISTS ( \
                           SELECT 1 FROM oa_object_support s \
                           JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id \
                           WHERE s.derived_object_id = d.derived_object_id \
                             AND {support_cond} \
                       )))"
            ));
        }
        union_branches.push(format!(
            "SELECT d.artifact_id AS artifact_id,
                    d.derived_object_id AS match_record_id,
                    'derived_object' AS match_kind,
                    d.derived_object_type AS derived_object_type,
                    CASE
                        WHEN NULLIF(btrim(COALESCE(d.title, '')), '') IS NOT NULL
                         AND NULLIF(btrim(COALESCE(d.body_text, '')), '') IS NOT NULL
                         AND lower(btrim(d.title)) <> lower(btrim(d.body_text))
                        THEN btrim(d.title) || ': ' || left(btrim(d.body_text), 220)
                        ELSE COALESCE(NULLIF(btrim(d.title), ''), left(btrim(COALESCE(d.body_text, '')), 240), '')
                    END AS snippet,
                    360 + GREATEST(0, FLOOR(ts_rank_cd(d.search_tsv, {tsquery}) * 100)::int) AS score_hint,
                    to_char(a.started_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS started_at,
                    to_char(a.ended_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS ended_at
               FROM oa_derived_object d
               LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
              WHERE d.object_status = 'active'
                AND d.search_tsv @@ {tsquery}{derived_extra}"
        ));
    }

    if include_non_derived {
        // Segment excerpt branch
        let mut source_join = String::new();
        if let Some(idx) = source_type_param {
            source_join.push_str(&format!(" AND a.source_type = ${idx}"));
        }
        if let Some(idx) = tag_param {
            source_join.push_str(&format!(
                " AND EXISTS (SELECT 1 FROM oa_artifact_note_tag a2 WHERE a2.artifact_id = a.artifact_id AND a2.normalized_tag = ${idx})"
            ));
        }
        if let Some(idx) = alias_param {
            source_join.push_str(&format!(
                " AND EXISTS (SELECT 1 FROM oa_artifact_note_alias a3 WHERE a3.artifact_id = a.artifact_id AND a3.normalized_alias = ${idx})"
            ));
        }
        if let Some(idx) = path_prefix_param {
            source_join.push_str(&format!(
                " AND lower(coalesce(a.source_conversation_key, '')) LIKE (${} || '%')",
                idx
            ));
        }
        union_branches.push(format!(
            "SELECT s.artifact_id AS artifact_id,
                    s.segment_id AS match_record_id,
                    'segment_excerpt' AS match_kind,
                    NULL::text AS derived_object_type,
                    COALESCE(s.text_content, '') AS snippet,
                    300 + GREATEST(0, FLOOR(ts_rank_cd(s.text_content_tsv, {tsquery}) * 100)::int) AS score_hint,
                    to_char(a.started_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS started_at,
                    to_char(a.ended_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS ended_at
               FROM oa_segment s
               JOIN oa_artifact a ON a.artifact_id = s.artifact_id
              WHERE s.text_content_tsv @@ {tsquery}{source_join}"
        ));
    }

    let sql = format!(
        "SELECT * FROM ({}) matches ORDER BY score_hint DESC, artifact_id ASC, match_record_id ASC LIMIT $2",
        union_branches.join(" UNION ALL ")
    );

    let rows = client
        .query(&sql, &params)
        .map_err(|source| map_pg_err(connection_string, source))?;

    let mut candidates = Vec::with_capacity(rows.len());
    for row in rows {
        let artifact_id: Option<String> = row.get(0);
        let match_record_id: String = row.get(1);
        let match_kind_value: String = row.get(2);
        let snippet: String = row.get(4);
        let score_hint: i32 = row.get(5);
        let started_at: Option<String> = row.get(6);
        let ended_at: Option<String> = row.get(7);

        let match_kind = match match_kind_value.as_str() {
            "artifact_title" => SearchCandidateKind::ArtifactTitle,
            "imported_note_tag" => SearchCandidateKind::ImportedNoteTag,
            "imported_note_alias" => SearchCandidateKind::ImportedNoteAlias,
            "imported_note_path" => SearchCandidateKind::ImportedNotePath,
            "imported_external_link" => SearchCandidateKind::ImportedExternalLink,
            "derived_object" => {
                let derived_object_type: String = row.get(3);
                SearchCandidateKind::DerivedObject {
                    derived_type: DerivedObjectType::parse(&derived_object_type).ok_or_else(
                        || StorageError::InvalidDerivedObjectType {
                            artifact_id: artifact_id.clone().unwrap_or_default(),
                            value: derived_object_type,
                        },
                    )?,
                }
            }
            "segment_excerpt" => SearchCandidateKind::SegmentExcerpt,
            _ => {
                return Err(StorageError::InvalidDerivationWrite {
                    detail: format!("unknown search candidate kind {match_kind_value}"),
                });
            }
        };

        candidates.push(ArchiveSearchCandidate {
            artifact_id,
            match_record_id,
            match_kind,
            snippet,
            score_hint,
            started_at,
            ended_at,
        });
    }

    Ok(candidates)
}

pub fn retrieve_for_intents(
    client: &mut Client,
    connection_string: &str,
    artifact_id: &str,
    intents: &[RetrievalIntent],
    limit_per_intent: usize,
) -> StorageResult<Vec<RetrievedContextItem>> {
    let limit =
        i64::try_from(limit_per_intent).map_err(|_| StorageError::InvalidDerivationWrite {
            detail: format!("retrieval limit {limit_per_intent} exceeds Postgres BIGINT range"),
        })?;
    let mut items = Vec::new();

    for intent in intents {
        let query_text = intent.query_text.trim();
        if query_text.is_empty() {
            continue;
        }
        let query_mode = SearchQueryMode::detect(query_text);
        let tsquery = tsquery_sql(2, query_mode);

        let derived_type_filter = match intent.intent_type.as_str() {
            "memory_match" => "AND d.derived_object_type = 'memory'",
            "topic_lookup" => "AND d.derived_object_type = 'summary'",
            "contradiction_check" => "AND d.derived_object_type = 'memory'",
            "entity_lookup" => "AND d.derived_object_type = 'entity'",
            _ => "",
        };
        let rows = client
            .query(
                &format!(
                    "SELECT d.derived_object_type,
                            d.derived_object_id,
                            COALESCE(d.artifact_id, '') AS artifact_id,
                            d.title,
                            d.body_text,
                            ARRAY[]::text[] AS segment_ids,
                            (to_tsvector('english', COALESCE(d.title, '')) @@ {tsquery}) AS title_hit,
                            (to_tsvector('english', COALESCE(d.body_text, '')) @@ {tsquery}) AS body_hit,
                            ts_rank_cd(d.search_tsv, {tsquery}) AS rank_score
                     FROM oa_derived_object d
                     WHERE (d.artifact_id IS NULL OR d.artifact_id <> $1)
                       AND d.object_status = 'active'
                       {derived_type_filter}
                       AND d.search_tsv @@ {tsquery}
                     ORDER BY rank_score DESC, d.derived_object_id ASC
                     LIMIT $3"
                ),
                &[&artifact_id, &query_text, &limit],
            )
            .map_err(|source| map_pg_err(connection_string, source))?;

        for row in rows {
            let mut matched_fields = Vec::new();
            if row.get::<_, bool>(6) {
                matched_fields.push("title".to_string());
            }
            if row.get::<_, bool>(7) {
                matched_fields.push("body_text".to_string());
            }

            items.push(RetrievedContextItem {
                item_type: row.get::<_, String>(0),
                object_id: row.get(1),
                artifact_id: row.get(2),
                title: row.get(3),
                body_text: row.get(4),
                supporting_segment_ids: row.get::<_, Vec<String>>(5),
                retrieval_reason: intent.question.clone(),
                matched_fields,
                rank_score: (row.get::<_, f32>(8) * 1000.0) as i32,
            });
        }
    }

    Ok(items)
}

pub fn load_artifact_detail(
    client: &mut Client,
    connection_string: &str,
    artifact_id: &str,
    include_segments: bool,
) -> StorageResult<Option<ArtifactDetailView>> {
    let Some(artifact) = load_artifact_record(client, connection_string, artifact_id)? else {
        return Ok(None);
    };
    let (segment_count, segments) = if include_segments {
        let loaded = load_artifact_segments(client, connection_string, artifact_id)?;
        (loaded.len(), loaded)
    } else {
        (
            count_artifact_segments(client, connection_string, artifact_id)?,
            Vec::new(),
        )
    };

    Ok(Some(ArtifactDetailView {
        imported_note_metadata: imported_note::load_imported_note_metadata(
            client,
            connection_string,
            artifact_id,
            artifact.note_path.clone(),
        )?,
        inbound_note_links: imported_note::load_inbound_note_links(
            client,
            connection_string,
            artifact_id,
        )?,
        artifact_links: artifact_link::load_artifact_links(client, connection_string, artifact_id)?,
        segment_count,
        segments,
        artifact,
        derived_objects: load_artifact_detail_derived_objects(
            client,
            connection_string,
            artifact_id,
        )?,
    }))
}

fn count_artifact_segments(
    client: &mut Client,
    connection_string: &str,
    artifact_id: &str,
) -> StorageResult<usize> {
    let row = client
        .query_one(
            "SELECT COUNT(*) FROM oa_segment WHERE artifact_id = $1",
            &[&artifact_id],
        )
        .map_err(|source| map_pg_err(connection_string, source))?;
    let count: i64 = row.get(0);
    Ok(usize::try_from(count).unwrap_or(0))
}

fn load_artifact_record(
    client: &mut Client,
    connection_string: &str,
    artifact_id: &str,
) -> StorageResult<Option<ArtifactDetailRecord>> {
    let row = client
        .query_opt(
            "SELECT artifact_id, title, source_type, enrichment_status, source_conversation_key,
                    to_char(started_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') as started_at,
                    to_char(ended_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') as ended_at
             FROM oa_artifact
             WHERE artifact_id = $1",
            &[&artifact_id],
        )
        .map_err(|source| map_pg_err(connection_string, source))?;

    let Some(row) = row else {
        return Ok(None);
    };

    let source_type: String = row.get(2);
    let enrichment_status: String = row.get(3);
    Ok(Some(ArtifactDetailRecord {
        artifact_id: row.get(0),
        title: row.get(1),
        source_type: SourceType::parse(&source_type).ok_or_else(|| {
            StorageError::InvalidSourceType {
                artifact_id: artifact_id.to_string(),
                value: source_type,
            }
        })?,
        enrichment_status: EnrichmentStatus::parse(&enrichment_status).ok_or_else(|| {
            StorageError::InvalidEnrichmentStatus {
                artifact_id: artifact_id.to_string(),
                value: enrichment_status,
            }
        })?,
        note_path: row.get(4),
        started_at: row.get(5),
        ended_at: row.get(6),
    }))
}

fn load_artifact_segments(
    client: &mut Client,
    connection_string: &str,
    artifact_id: &str,
) -> StorageResult<Vec<ArtifactDetailSegment>> {
    let rows = client
        .query(
            "SELECT s.segment_id,
                    s.participant_id,
                    p.participant_role,
                    s.sequence_no,
                    s.text_content,
                    to_char(s.created_at_source, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') as created_at_source
             FROM oa_segment s
             LEFT JOIN oa_conversation_participant p ON p.participant_id = s.participant_id
             WHERE s.artifact_id = $1
             ORDER BY s.sequence_no ASC, s.segment_id ASC",
            &[&artifact_id],
        )
        .map_err(|source| map_pg_err(connection_string, source))?;

    let mut segments = Vec::with_capacity(rows.len());
    for row in rows {
        let participant_id = row.get::<_, Option<String>>(1);
        let participant_role = row
            .get::<_, Option<String>>(2)
            .map(|value| {
                ParticipantRole::parse(&value).ok_or_else(|| StorageError::InvalidParticipantRole {
                    participant_id: participant_id
                        .clone()
                        .unwrap_or_else(|| "unknown".to_string()),
                    value,
                })
            })
            .transpose()?;

        segments.push(ArtifactDetailSegment {
            segment_id: row.get(0),
            participant_id,
            participant_role,
            sequence_no: row.get(3),
            text_content: row.get(4),
            created_at_source: row.get(5),
        });
    }

    Ok(segments)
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

fn load_artifact_detail_derived_objects(
    client: &mut Client,
    connection_string: &str,
    artifact_id: &str,
) -> StorageResult<Vec<ArtifactDetailDerivedObject>> {
    let rows = client
        .query(
            "SELECT DISTINCT d.derived_object_id, d.derived_object_type, d.origin_kind,
                    d.title, d.body_text,
                    d.confidence_score::double precision AS confidence_score,
                    d.scope_id, d.scope_type, d.candidate_key, d.object_json::text,
                    to_char(d.created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS created_at,
                    to_char(d.valid_from, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_from,
                    to_char(d.valid_to, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_to
             FROM oa_derived_object d
             WHERE d.object_status = 'active'
               AND (
                    d.artifact_id = $1
                    OR EXISTS (
                        SELECT 1 FROM oa_object_support s
                        WHERE s.derived_object_id = d.derived_object_id
                          AND s.artifact_id = $1
                    )
               )
             ORDER BY d.derived_object_type ASC, d.derived_object_id ASC",
            &[&artifact_id],
        )
        .map_err(|source| map_pg_err(connection_string, source))?;

    let mut objects = Vec::with_capacity(rows.len());
    for row in rows {
        let derived_object_id: String = row.get(0);
        let derived_object_type_str: String = row.get(1);
        let derived_object_type =
            DerivedObjectType::parse(&derived_object_type_str).ok_or_else(|| {
                StorageError::InvalidDerivedObjectType {
                    artifact_id: artifact_id.to_string(),
                    value: derived_object_type_str,
                }
            })?;
        let origin_kind_str: String = row.get(2);
        let origin_kind = OriginKind::parse(&origin_kind_str).ok_or_else(|| {
            StorageError::InvalidDerivationWrite {
                detail: format!("invalid origin_kind {origin_kind_str} for {derived_object_id}"),
            }
        })?;
        let scope_type_str: String = row.get(7);
        let scope_type =
            ScopeType::parse(&scope_type_str).ok_or_else(|| StorageError::InvalidScopeType {
                artifact_id: artifact_id.to_string(),
                value: scope_type_str,
            })?;
        let object_json: Option<String> = row.get(9);
        let classifications =
            parse_summary_classifications(derived_object_type, object_json.as_deref());
        objects.push(ArtifactDetailDerivedObject {
            derived_object_id: derived_object_id.clone(),
            derived_object_type,
            origin_kind,
            title: row.get(3),
            body_text: row.get(4),
            confidence_score: row.try_get(5).map_err(|source| {
                StorageError::ReadDerivedObjectConfidenceScore {
                    artifact_id: artifact_id.to_string(),
                    derived_object_id: derived_object_id.clone(),
                    source: Box::new(source),
                }
            })?,
            scope_id: row.get(6),
            scope_type,
            candidate_key: row.get(8),
            classifications,
            created_at: row.get(10),
            valid_from: row.get(11),
            valid_to: row.get(12),
        });
    }

    Ok(objects)
}

fn map_derived_object_search_row(
    row: &postgres::Row,
    score: Option<f32>,
    similarity_score: Option<f32>,
) -> StorageResult<DerivedObjectSearchResult> {
    let derived_object_id: String = row.get(0);
    let artifact_id: Option<String> = row.get(1);
    let err_artifact_id = artifact_id.clone().unwrap_or_default();
    let derived_object_type_str: String = row.get(2);
    let origin_kind_str: String = row.get(3);
    let scope_type_str: String = row.get(4);
    Ok(DerivedObjectSearchResult {
        object_subtype: row.get(14),
        derived_object_id: derived_object_id.clone(),
        artifact_id,
        derived_object_type: DerivedObjectType::parse(&derived_object_type_str).ok_or_else(
            || StorageError::InvalidDerivedObjectType {
                artifact_id: err_artifact_id.clone(),
                value: derived_object_type_str,
            },
        )?,
        origin_kind: OriginKind::parse(&origin_kind_str).ok_or_else(|| {
            StorageError::InvalidDerivationWrite {
                detail: format!("invalid origin_kind {origin_kind_str} for {derived_object_id}"),
            }
        })?,
        scope_type: ScopeType::parse(&scope_type_str).ok_or_else(|| {
            StorageError::InvalidScopeType {
                artifact_id: err_artifact_id.clone(),
                value: scope_type_str,
            }
        })?,
        title: row.get(5),
        body_text: row.get(6),
        candidate_key: row.get(7),
        confidence_score: row.try_get(8).map_err(|source| {
            StorageError::ReadDerivedObjectConfidenceScore {
                artifact_id: err_artifact_id,
                derived_object_id: derived_object_id.clone(),
                source: Box::new(source),
            }
        })?,
        created_at: row.get(9),
        valid_from: row.get(10),
        valid_to: row.get(11),
        source_timestamp: row.get(12),
        support_count: row.get::<_, i64>(13).max(0) as usize,
        score,
        similarity_score,
    })
}

fn append_structured_object_filters<'a>(
    filters: &'a ObjectSearchFilters,
    scope: &'a Option<&str>,
    conditions: &mut Vec<String>,
    params: &mut Vec<&'a (dyn postgres::types::ToSql + Sync)>,
) {
    if let Some(value) = scope {
        params.push(value);
        conditions.push(format!("d.scope_type = ${}", params.len()));
    }
    for (predicate, value) in [
        (
            "d.derived_object_type = 'memory' AND d.object_json->>'memory_type'",
            filters.memory_type.as_ref(),
        ),
        (
            "d.derived_object_type = 'entity' AND d.object_json->>'entity_type'",
            filters.entity_type.as_ref(),
        ),
    ] {
        if let Some(value) = value {
            params.push(value);
            conditions.push(format!("{predicate} = ${}", params.len()));
        }
    }
}

pub fn search_objects(
    client: &mut Client,
    connection_string: &str,
    filters: &ObjectSearchFilters,
    limit: usize,
) -> StorageResult<Vec<DerivedObjectSearchResult>> {
    let limit = i64::try_from(limit).map_err(|_| StorageError::InvalidDerivationWrite {
        detail: format!("search limit {limit} exceeds Postgres BIGINT range"),
    })?;
    let query_mode = filters.query.as_deref().map(SearchQueryMode::detect);

    let mut params: Vec<&(dyn postgres::types::ToSql + Sync)> = Vec::new();
    let mut next_param = 1usize;

    let query_str: String = filters.query.clone().unwrap_or_default();
    let object_type_str: String = filters
        .object_type
        .as_ref()
        .map(|ot| ot.as_str().to_string())
        .unwrap_or_default();
    let candidate_key_str: String = filters.candidate_key.clone().unwrap_or_default();
    let artifact_id_str: String = filters.artifact_id.clone().unwrap_or_default();

    let mut conditions = vec!["d.object_status = 'active'".to_string()];

    let query_param_idx: Option<usize> = if filters.query.is_some() {
        let idx = next_param;
        params.push(&query_str);
        next_param += 1;
        let tsquery = tsquery_sql(
            idx,
            query_mode.expect("query mode should exist when query exists"),
        );
        conditions.push(format!("d.search_tsv @@ {tsquery}"));
        Some(idx)
    } else {
        None
    };

    if filters.object_type.is_some() {
        let idx = next_param;
        params.push(&object_type_str);
        next_param += 1;
        conditions.push(format!("d.derived_object_type = ${idx}"));
    }

    if filters.candidate_key.is_some() {
        let idx = next_param;
        params.push(&candidate_key_str);
        next_param += 1;
        conditions.push(format!("d.candidate_key = ${idx}"));
    }

    if filters.artifact_id.is_some() {
        let idx = next_param;
        params.push(&artifact_id_str);
        conditions.push(format!(
            "(d.artifact_id = ${idx} OR EXISTS (SELECT 1 FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id AND s.artifact_id = ${idx}))"
        ));
    }

    let scope = filters.scope_type.map(|scope| scope.as_str());
    append_structured_object_filters(filters, &scope, &mut conditions, &mut params);
    let limit_idx = params.len() + 1;
    params.push(&limit);

    let order_by = if let Some(idx) = query_param_idx {
        format!(
            "ts_rank_cd(d.search_tsv, {}) DESC, d.derived_object_id ASC",
            tsquery_sql(
                idx,
                query_mode.expect("query mode should exist when query exists")
            )
        )
    } else {
        "COALESCE(d.confidence_score, 0.0) DESC, d.derived_object_id ASC".to_string()
    };
    let score_sql = if let Some(idx) = query_param_idx {
        let tsquery = tsquery_sql(
            idx,
            query_mode.expect("query mode should exist when query exists"),
        );
        format!("ts_rank_cd(d.search_tsv, {tsquery})::real")
    } else {
        "NULL::real".to_string()
    };

    let sql = format!(
        "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                d.scope_type, d.title, d.body_text, d.candidate_key,
                d.confidence_score::double precision,
                to_char(d.created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS created_at,
                to_char(d.valid_from, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_from,
                to_char(d.valid_to, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_to,
                to_char(COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at), 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS source_timestamp,
                (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id)::bigint AS support_count,
                CASE d.derived_object_type WHEN 'memory' THEN d.object_json->>'memory_type'
                     WHEN 'entity' THEN d.object_json->>'entity_type' END AS object_subtype,
                {score_sql} AS score
         FROM oa_derived_object d
         LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
         WHERE {}
         ORDER BY {}
         LIMIT ${limit_idx}",
        conditions.join(" AND "),
        order_by
    );

    let rows = client
        .query(&sql, &params)
        .map_err(|source| map_pg_err(connection_string, source))?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        let score: Option<f32> = row.get(15);
        results.push(map_derived_object_search_row(&row, score, None)?);
    }

    Ok(results)
}

pub fn search_objects_by_embedding(
    client: &mut Client,
    connection_string: &str,
    filters: &ObjectSearchFilters,
    query_embedding: &[f32],
    limit: usize,
) -> StorageResult<Vec<DerivedObjectSearchResult>> {
    let limit = i64::try_from(limit).map_err(|_| StorageError::InvalidDerivationWrite {
        detail: format!("search limit {limit} exceeds Postgres BIGINT range"),
    })?;

    let mut params: Vec<&(dyn postgres::types::ToSql + Sync)> = Vec::new();
    let mut next_param = 1usize;
    let embedding_literal = vector_literal(query_embedding);

    let object_type_str: String = filters
        .object_type
        .as_ref()
        .map(|ot| ot.as_str().to_string())
        .unwrap_or_default();
    let candidate_key_str: String = filters.candidate_key.clone().unwrap_or_default();
    let artifact_id_str: String = filters.artifact_id.clone().unwrap_or_default();

    let mut conditions = vec![
        "d.object_status = 'active'".to_string(),
        "d.derived_object_type IN ('summary', 'memory', 'entity')".to_string(),
    ];

    if filters.object_type.is_some() {
        let idx = next_param;
        params.push(&object_type_str);
        next_param += 1;
        conditions.push(format!("d.derived_object_type = ${idx}"));
    }

    if filters.candidate_key.is_some() {
        let idx = next_param;
        params.push(&candidate_key_str);
        next_param += 1;
        conditions.push(format!("d.candidate_key = ${idx}"));
    }

    if filters.artifact_id.is_some() {
        let idx = next_param;
        params.push(&artifact_id_str);
        conditions.push(format!(
            "(d.artifact_id = ${idx} OR EXISTS (SELECT 1 FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id AND s.artifact_id = ${idx}))"
        ));
    }

    let scope = filters.scope_type.map(|scope| scope.as_str());
    append_structured_object_filters(filters, &scope, &mut conditions, &mut params);
    let limit_idx = params.len() + 1;
    params.push(&limit);

    let sql = format!(
        "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                d.scope_type, d.title, d.body_text, d.candidate_key,
                d.confidence_score::double precision,
                to_char(d.created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS created_at,
                to_char(d.valid_from, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_from,
                to_char(d.valid_to, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_to,
                to_char(COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at), 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS source_timestamp,
                (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id)::bigint AS support_count,
                CASE d.derived_object_type WHEN 'memory' THEN d.object_json->>'memory_type'
                     WHEN 'entity' THEN d.object_json->>'entity_type' END AS object_subtype,
                GREATEST(0::real, (1 - (e.embedding <=> '{embedding_literal}'::vector))::real) AS similarity_score
         FROM oa_derived_object_embedding e
         JOIN oa_derived_object d ON d.derived_object_id = e.derived_object_id
         LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
         WHERE {}
         ORDER BY e.embedding <=> '{embedding_literal}'::vector ASC, d.derived_object_id ASC
         LIMIT ${limit_idx}",
        conditions.join(" AND "),
    );

    let rows = client
        .query(&sql, &params)
        .map_err(|source| map_pg_err(connection_string, source))?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        let similarity: Option<f32> = row.get(15);
        results.push(map_derived_object_search_row(&row, similarity, similarity)?);
    }

    Ok(results)
}

pub fn load_active_objects_by_ids(
    client: &mut Client,
    connection_string: &str,
    derived_object_ids: &[String],
) -> StorageResult<Vec<DerivedObjectSearchResult>> {
    if derived_object_ids.is_empty() {
        return Ok(Vec::new());
    }

    let rows = client
        .query(
            "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                    d.scope_type, d.title, d.body_text, d.candidate_key,
                    d.confidence_score::double precision,
                    to_char(d.created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS created_at,
                    to_char(d.valid_from, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_from,
                    to_char(d.valid_to, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_to,
                    to_char(COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at), 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS source_timestamp,
                    (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id)::bigint AS support_count,
                    CASE d.derived_object_type WHEN 'memory' THEN d.object_json->>'memory_type'
                         WHEN 'entity' THEN d.object_json->>'entity_type' END AS object_subtype
             FROM oa_derived_object d
             LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
             WHERE d.object_status = 'active'
               AND d.derived_object_id = ANY($1)
             ORDER BY d.derived_object_id ASC",
            &[&derived_object_ids],
        )
        .map_err(|source| map_pg_err(connection_string, source))?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        results.push(map_derived_object_search_row(&row, None, None)?);
    }

    Ok(results)
}

pub fn load_active_objects_by_ids_for_artifact(
    client: &mut Client,
    connection_string: &str,
    derived_object_ids: &[String],
    artifact_id: &str,
) -> StorageResult<Vec<DerivedObjectSearchResult>> {
    if derived_object_ids.is_empty() {
        return Ok(Vec::new());
    }

    let rows = client
        .query(
            "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                    d.scope_type, d.title, d.body_text, d.candidate_key,
                    d.confidence_score::double precision,
                    to_char(d.created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS created_at,
                    to_char(d.valid_from, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_from,
                    to_char(d.valid_to, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_to,
                    to_char(COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at), 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS source_timestamp,
                    (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id)::bigint AS support_count,
                    CASE d.derived_object_type WHEN 'memory' THEN d.object_json->>'memory_type'
                         WHEN 'entity' THEN d.object_json->>'entity_type' END AS object_subtype
             FROM oa_derived_object d
             LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
             WHERE d.object_status = 'active'
               AND d.derived_object_id = ANY($1)
               AND (
                   d.artifact_id = $2
                   OR EXISTS (
                       SELECT 1 FROM oa_object_support s
                       WHERE s.derived_object_id = d.derived_object_id
                         AND s.artifact_id = $2
                   )
               )
             ORDER BY d.derived_object_id ASC",
            &[&derived_object_ids, &artifact_id],
        )
        .map_err(|source| map_pg_err(connection_string, source))?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        results.push(map_derived_object_search_row(&row, None, None)?);
    }

    Ok(results)
}

pub fn load_object_by_id(
    client: &mut Client,
    connection_string: &str,
    derived_object_id: &str,
) -> StorageResult<Option<DerivedObjectSearchResult>> {
    let row = client
        .query_opt(
            "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                    d.scope_type, d.title, d.body_text, d.candidate_key,
                    d.confidence_score::double precision,
                    to_char(d.created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS created_at,
                    to_char(d.valid_from, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_from,
                    to_char(d.valid_to, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_to,
                    to_char(CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at) ELSE COALESCE((SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS source_timestamp,
                    (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id)::bigint AS support_count,
                    CASE d.derived_object_type WHEN 'memory' THEN d.object_json->>'memory_type'
                         WHEN 'entity' THEN d.object_json->>'entity_type' END AS object_subtype
             FROM oa_derived_object d
             LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
             WHERE d.derived_object_id = $1",
            &[&derived_object_id],
        )
        .map_err(|source| map_pg_err(connection_string, source))?;

    row.as_ref()
        .map(|row| map_derived_object_search_row(row, None, None))
        .transpose()
}

pub fn load_supporting_artifacts(
    client: &mut Client,
    connection_string: &str,
    ids: &[String],
    limit: usize,
) -> StorageResult<Vec<SupportingArtifactSummary>> {
    if ids.is_empty() || limit == 0 {
        return Ok(vec![]);
    }
    let mut ids = ids.to_vec();
    ids.sort();
    ids.dedup();
    let rows = client
        .query(
            "SELECT s.derived_object_id, a.artifact_id, a.title, a.source_type, a.source_conversation_key,
                    to_char(a.started_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS started_at,
                    to_char(a.ended_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS ended_at,
                    to_char(a.captured_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS captured_at
             FROM oa_object_support s
             JOIN oa_artifact a ON a.artifact_id = s.artifact_id
             WHERE s.derived_object_id = ANY($1)
             UNION
             SELECT d.derived_object_id, a.artifact_id, a.title, a.source_type, a.source_conversation_key,
                    to_char(a.started_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS started_at,
                    to_char(a.ended_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS ended_at,
                    to_char(a.captured_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS captured_at
             FROM oa_derived_object d
             JOIN oa_artifact a ON a.artifact_id = d.artifact_id
             WHERE d.derived_object_id = ANY($1) AND d.artifact_id IS NOT NULL",
            &[&ids],
        )
        .map_err(|e| map_pg_err(connection_string, e))?;
    let mut grouped = std::collections::BTreeMap::<String, SupportingArtifactSummary>::new();
    for row in rows {
        let oid: String = row.get(0);
        let aid: String = row.get(1);
        let st: String = row.get(3);
        let src = SourceType::parse(&st).ok_or_else(|| StorageError::InvalidSourceType {
            artifact_id: aid.clone(),
            value: st,
        })?;
        let entry = grouped
            .entry(aid.clone())
            .or_insert_with(|| SupportingArtifactSummary {
                artifact_id: aid,
                title: row.get(2),
                source_type: src,
                note_path: row.get(4),
                started_at: row.get(5),
                ended_at: row.get(6),
                captured_at: row.get(7),
                supporting_object_ids: vec![],
            });
        entry.supporting_object_ids.push(oid)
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

pub fn find_related_by_candidate_keys(
    client: &mut Client,
    connection_string: &str,
    exclude_artifact_id: Option<&str>,
    exclude_object_id: Option<&str>,
    candidate_keys: &[String],
    limit: usize,
) -> StorageResult<Vec<DerivedObjectSearchResult>> {
    if candidate_keys.is_empty() {
        return Ok(Vec::new());
    }

    let limit = i64::try_from(limit).map_err(|_| StorageError::InvalidDerivationWrite {
        detail: format!("limit {limit} exceeds Postgres BIGINT range"),
    })?;

    let rows = if let Some(excluded_art) = exclude_artifact_id {
        let exclude_obj = exclude_object_id.map(str::to_string);
        client
            .query(
                "SELECT derived_object_id, artifact_id, derived_object_type, origin_kind,
                        scope_type, title, body_text, candidate_key, confidence_score,
                        created_at, valid_from, valid_to, source_timestamp, support_count, object_subtype
                 FROM (
                     SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                            d.scope_type, d.title, d.body_text, d.candidate_key,
                            d.confidence_score::double precision AS confidence_score,
                            to_char(d.created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS created_at,
                            to_char(d.valid_from, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_from,
                            to_char(d.valid_to, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_to,
                            to_char(COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at), 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS source_timestamp,
                            (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id)::bigint AS support_count,
                            CASE d.derived_object_type WHEN 'memory' THEN d.object_json->>'memory_type'
                                 WHEN 'entity' THEN d.object_json->>'entity_type' END AS object_subtype
                     FROM oa_derived_object d
                     JOIN oa_artifact a ON a.artifact_id = d.artifact_id
                     WHERE d.object_status = 'active'
                       AND d.candidate_key = ANY($1)
                       AND d.artifact_id IS NOT NULL
                       AND d.artifact_id <> $2
                       AND ($3::text IS NULL OR d.derived_object_id <> $3)
                     UNION ALL
                     SELECT DISTINCT d.derived_object_id, s.artifact_id AS artifact_id, d.derived_object_type, d.origin_kind,
                            d.scope_type, d.title, d.body_text, d.candidate_key,
                            d.confidence_score::double precision AS confidence_score,
                            to_char(d.created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS created_at,
                            to_char(d.valid_from, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_from,
                            to_char(d.valid_to, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_to,
                            to_char(COALESCE(sa.ended_at, sa.started_at, sa.created_at_source, sa.captured_at, d.valid_from, d.created_at), 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS source_timestamp,
                            (SELECT COUNT(DISTINCT s2.artifact_id) FROM oa_object_support s2 WHERE s2.derived_object_id = d.derived_object_id)::bigint AS support_count,
                            CASE d.derived_object_type WHEN 'memory' THEN d.object_json->>'memory_type'
                                 WHEN 'entity' THEN d.object_json->>'entity_type' END AS object_subtype
                     FROM oa_derived_object d
                     JOIN oa_object_support s ON s.derived_object_id = d.derived_object_id
                     JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id
                     WHERE d.object_status = 'active'
                       AND d.candidate_key = ANY($1)
                       AND d.artifact_id IS NULL
                       AND s.artifact_id <> $2
                       AND ($3::text IS NULL OR d.derived_object_id <> $3)
                 ) related
                 ORDER BY candidate_key ASC, derived_object_id ASC, artifact_id ASC
                 LIMIT $4",
                &[&candidate_keys, &excluded_art, &exclude_obj, &limit],
            )
            .map_err(|source| map_pg_err(connection_string, source))?
    } else {
        let exclude_obj = exclude_object_id.map(str::to_string);
        client
            .query(
                "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                        d.scope_type, d.title, d.body_text, d.candidate_key,
                        d.confidence_score::double precision,
                        to_char(d.created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS created_at,
                        to_char(d.valid_from, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_from,
                        to_char(d.valid_to, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_to,
                        to_char(COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at), 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS source_timestamp,
                        (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id)::bigint AS support_count,
                        CASE d.derived_object_type WHEN 'memory' THEN d.object_json->>'memory_type'
                             WHEN 'entity' THEN d.object_json->>'entity_type' END AS object_subtype
                 FROM oa_derived_object d
                 LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
                 WHERE d.object_status = 'active'
                   AND d.candidate_key = ANY($1)
                   AND ($2::text IS NULL OR d.derived_object_id <> $2)
                 ORDER BY d.candidate_key ASC, d.derived_object_id ASC
                 LIMIT $3",
                &[&candidate_keys, &exclude_obj, &limit],
            )
            .map_err(|source| map_pg_err(connection_string, source))?
    };

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        results.push(map_derived_object_search_row(&row, None, None)?);
    }

    Ok(results)
}

pub fn find_related_by_embedding(
    client: &mut Client,
    connection_string: &str,
    exclude_artifact_id: Option<&str>,
    exclude_object_id: Option<&str>,
    derived_object_type: DerivedObjectType,
    query_embedding: &[f32],
    limit: usize,
) -> StorageResult<Vec<DerivedObjectSearchResult>> {
    let limit = i64::try_from(limit).map_err(|_| StorageError::InvalidDerivationWrite {
        detail: format!("limit {limit} exceeds Postgres BIGINT range"),
    })?;
    let derived_object_type_str = derived_object_type.as_str().to_string();
    let embedding_literal = vector_literal(query_embedding);

    let mut params: Vec<&(dyn postgres::types::ToSql + Sync)> = vec![&derived_object_type_str];
    let mut conditions = vec![
        "d.object_status = 'active'".to_string(),
        "d.derived_object_type = $1".to_string(),
    ];
    let mut next_param = 2usize;

    let exclude_art_str = exclude_artifact_id.unwrap_or_default().to_string();
    let exclude_obj_str = exclude_object_id.unwrap_or_default().to_string();

    if exclude_artifact_id.is_some() {
        let idx = next_param;
        params.push(&exclude_art_str);
        next_param += 1;
        conditions.push(format!(
            "(d.artifact_id IS NULL OR d.artifact_id <> ${idx})"
        ));
    }
    if exclude_object_id.is_some() {
        let idx = next_param;
        params.push(&exclude_obj_str);
        next_param += 1;
        conditions.push(format!("d.derived_object_id <> ${idx}"));
    }
    let limit_idx = next_param;
    params.push(&limit);

    let sql = format!(
        "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.origin_kind,
                d.scope_type, d.title, d.body_text, d.candidate_key,
                d.confidence_score::double precision,
                to_char(d.created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS created_at,
                to_char(d.valid_from, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_from,
                to_char(d.valid_to, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS valid_to,
                to_char(COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at), 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS source_timestamp,
                (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id)::bigint AS support_count,
                CASE d.derived_object_type WHEN 'memory' THEN d.object_json->>'memory_type'
                     WHEN 'entity' THEN d.object_json->>'entity_type' END AS object_subtype,
                GREATEST(0::real, (1 - (e.embedding <=> '{embedding_literal}'::vector))::real) AS similarity_score
         FROM oa_derived_object_embedding e
         JOIN oa_derived_object d ON d.derived_object_id = e.derived_object_id
         LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
         WHERE {}
         ORDER BY e.embedding <=> '{embedding_literal}'::vector ASC, d.derived_object_id ASC
         LIMIT ${limit_idx}",
        conditions.join(" AND ")
    );

    let rows = client
        .query(&sql, &params)
        .map_err(|source| map_pg_err(connection_string, source))?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        let similarity: Option<f32> = row.get(15);
        results.push(map_derived_object_search_row(&row, similarity, similarity)?);
    }

    Ok(results)
}

pub fn get_related_objects(
    client: &mut Client,
    connection_string: &str,
    derived_object_id: &str,
    include_inactive: bool,
    limit: usize,
) -> StorageResult<Vec<GraphRelatedEntry>> {
    let limit_i64 = i64::try_from(limit).map_err(|_| StorageError::InvalidDerivationWrite {
        detail: format!("limit {limit} exceeds Postgres BIGINT range"),
    })?;

    let active_filter = if include_inactive {
        ""
    } else {
        "AND al.invalidated_at IS NULL AND d.object_status = 'active'"
    };
    let archive_sql = format!(
        "SELECT al.archive_link_id,
                CASE WHEN al.source_object_id = $1 THEN 'outgoing' ELSE 'incoming' END AS direction,
                d.derived_object_id, d.artifact_id, d.derived_object_type, d.object_status,
                d.title, d.body_text,
                al.link_type, al.predicate, al.confidence_score::double precision, al.rationale,
                to_char(COALESCE(al.valid_from, d.valid_from) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS valid_from,
                to_char(COALESCE(al.valid_to, d.valid_to) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS valid_to,
                to_char(al.invalidated_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.USOF') AS invalidated_at,
                CASE WHEN al.target_object_id = $1 AND al.link_type = 'about'
                        AND al.predicate = 'living_dossier' AND al.invalidated_at IS NULL
                        AND d.object_status = 'active' AND d.derived_object_type = 'summary'
                        AND d.scope_type = 'global' AND d.origin_kind = 'inferred'
                       AND d.artifact_id IS NULL AND d.scope_id = al.target_object_id
                        AND d.candidate_key = 'dossier:' || al.target_object_id
                       THEN 1 ELSE 0 END AS canonical_living_dossier, to_char(CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.captured_at, d.created_at) ELSE COALESCE(al.valid_from, (SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s1 JOIN oa_object_support s2 ON s2.artifact_id = s1.artifact_id JOIN oa_artifact sa ON sa.artifact_id = s1.artifact_id WHERE s1.derived_object_id = al.source_object_id AND s2.derived_object_id = al.target_object_id), (SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')
         FROM oa_archive_link al
         JOIN oa_derived_object d
           ON d.derived_object_id = CASE
                WHEN al.source_object_id = $1 THEN al.target_object_id
                ELSE al.source_object_id
              END
         LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
         WHERE (al.source_object_id = $1 OR al.target_object_id = $1)
           {active_filter}
         ORDER BY canonical_living_dossier DESC,
                      COALESCE(d.valid_from, CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.captured_at, d.created_at) ELSE COALESCE(al.valid_from, (SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s1 JOIN oa_object_support s2 ON s2.artifact_id = s1.artifact_id JOIN oa_artifact sa ON sa.artifact_id = s1.artifact_id WHERE s1.derived_object_id = al.source_object_id AND s2.derived_object_id = al.target_object_id), (SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END, al.created_at) DESC, al.archive_link_id ASC
         LIMIT $2"
    );

    let archive_rows = client
        .query(&archive_sql, &[&derived_object_id, &limit_i64])
        .map_err(|source| map_pg_err(connection_string, source))?;

    let mut results = Vec::with_capacity(archive_rows.len());
    let mut seen_link_ids = std::collections::HashSet::new();
    let mut seen_key_neighbors = std::collections::HashSet::new();

    for row in archive_rows {
        let archive_link_id: String = row.get(0);
        if !seen_link_ids.insert(archive_link_id.clone()) {
            continue;
        }
        let dir_str: String = row.get(1);
        let direction = if dir_str == "outgoing" {
            LinkDirection::Outgoing
        } else {
            LinkDirection::Incoming
        };
        let obj_id: String = row.get(2);
        let artifact_id: Option<String> = row.get(3);
        let err_artifact_id = artifact_id.clone().unwrap_or_default();
        let derived_object_type_str: String = row.get(4);
        let object_status_str: String = row.get(5);
        let link_type_str: String = row.get(8);
        let object_status = ObjectStatus::parse(&object_status_str).ok_or_else(|| {
            StorageError::InvalidDerivationWrite {
                detail: format!("invalid object_status {object_status_str} for {obj_id}"),
            }
        })?;
        let link_type = ArchiveLinkType::parse(&link_type_str).ok_or_else(|| {
            StorageError::InvalidDerivationWrite {
                detail: format!("invalid link_type {link_type_str} for {archive_link_id}"),
            }
        })?;

        seen_key_neighbors.insert(obj_id.clone());
        results.push(GraphRelatedEntry {
            archive_link_id: Some(archive_link_id),
            direction: Some(direction),
            derived_object_id: obj_id,
            artifact_id,
            derived_object_type: DerivedObjectType::parse(&derived_object_type_str).ok_or_else(
                || StorageError::InvalidDerivedObjectType {
                    artifact_id: err_artifact_id,
                    value: derived_object_type_str,
                },
            )?,
            object_status,
            title: row.get(6),
            body_text: row.get(7),
            relation_kind: "archive_link".to_string(),
            link_type: Some(link_type),
            predicate: row.get(9),
            confidence_score: row.get(10),
            rationale: row.get(11),
            valid_from: row.get(12),
            valid_to: row.get(13),
            invalidated_at: row.get(14),
            source_timestamp: row.get(16),
            canonical_living_dossier: row.get::<_, i32>(15) == 1,
        });
    }

    let remaining = limit.saturating_sub(results.len());
    if remaining > 0 {
        let remaining_i64 = i64::try_from(remaining).unwrap_or(limit_i64);
        let seen_ids: Vec<String> = seen_key_neighbors.iter().cloned().collect();
        let candidate_rows = client
            .query(
                "SELECT d.derived_object_id, d.artifact_id, d.derived_object_type, d.object_status,
                        d.title, d.body_text, to_char(CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.captured_at, d.created_at) ELSE COALESCE((SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'), to_char(d.valid_from AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'), to_char(d.valid_to AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')
                 FROM oa_derived_object source
                 JOIN oa_derived_object d
                   ON d.candidate_key = source.candidate_key
                  AND d.derived_object_id <> source.derived_object_id
                 LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
                 WHERE source.derived_object_id = $1
                   AND COALESCE(source.candidate_key, '') <> ''
                   AND d.object_status = 'active'
                   AND NOT (d.derived_object_id = ANY($3))
                 ORDER BY d.derived_object_id ASC
                 LIMIT $2",
                &[&derived_object_id, &remaining_i64, &seen_ids],
            )
            .map_err(|source| map_pg_err(connection_string, source))?;

        for row in candidate_rows {
            let obj_id: String = row.get(0);
            if !seen_key_neighbors.insert(obj_id.clone()) {
                continue;
            }
            let artifact_id: Option<String> = row.get(1);
            let err_artifact_id = artifact_id.clone().unwrap_or_default();
            let derived_object_type_str: String = row.get(2);
            let object_status_str: String = row.get(3);
            let object_status = ObjectStatus::parse(&object_status_str).ok_or_else(|| {
                StorageError::InvalidDerivationWrite {
                    detail: format!("invalid object_status {object_status_str} for {obj_id}"),
                }
            })?;
            results.push(GraphRelatedEntry {
                archive_link_id: None,
                direction: None,
                derived_object_id: obj_id,
                artifact_id,
                derived_object_type: DerivedObjectType::parse(&derived_object_type_str)
                    .ok_or_else(|| StorageError::InvalidDerivedObjectType {
                        artifact_id: err_artifact_id,
                        value: derived_object_type_str,
                    })?,
                object_status,
                title: row.get(4),
                body_text: row.get(5),
                relation_kind: "shared_candidate_key".to_string(),
                link_type: None,
                predicate: None,
                confidence_score: None,
                rationale: None,
                source_timestamp: row.get(6),
                valid_from: row.get(7),
                valid_to: row.get(8),
                invalidated_at: None,
                canonical_living_dossier: false,
            });
            if results.len() >= limit {
                break;
            }
        }
    }

    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::{escape_like_query, tsquery_sql, SearchQueryMode};

    #[test]
    fn escape_like_query_uses_unicode_lowercase_and_escapes_wildcards() {
        assert_eq!(escape_like_query("Ä_%\\Test"), "ä\\_\\%\\\\test");
    }

    #[test]
    fn plain_query_mode_is_default_for_natural_language_search() {
        assert_eq!(
            SearchQueryMode::detect("TBI spinal fracture injury"),
            SearchQueryMode::Plain
        );
    }

    #[test]
    fn operator_query_mode_detects_explicit_search_syntax() {
        assert_eq!(
            SearchQueryMode::detect("\"brain injury\" -smoking"),
            SearchQueryMode::Operator
        );
        assert_eq!(
            SearchQueryMode::detect("tbi OR fracture"),
            SearchQueryMode::Operator
        );
    }

    #[test]
    fn mixed_natural_language_punctuation_stays_plain() {
        assert_eq!(
            SearchQueryMode::detect("2023-10-29 - Example Meeting Note"),
            SearchQueryMode::Plain
        );
        assert_eq!(
            SearchQueryMode::detect("Ahab's \"Strike Through the Mask\" Speech"),
            SearchQueryMode::Plain
        );
    }

    #[test]
    fn plain_query_sql_uses_disjunctive_tsquery_expression() {
        assert_eq!(
            tsquery_sql(2, SearchQueryMode::Plain),
            "to_tsquery('english', replace(nullif(plainto_tsquery('english', $2)::text, ''), ' & ', ' | '))"
        );
    }

    #[test]
    fn operator_query_sql_uses_websearch_tsquery() {
        assert_eq!(
            tsquery_sql(3, SearchQueryMode::Operator),
            "websearch_to_tsquery('english', $3)"
        );
    }
}
