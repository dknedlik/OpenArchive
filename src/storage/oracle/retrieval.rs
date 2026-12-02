use std::collections::HashSet;

use oracledb::{Connection, Row, ToDbValue, Vector, VectorData};

use crate::config::OracleConfig;
use crate::db;
use crate::error::{StorageError, StorageResult};
use crate::storage::retrieval_read_store::{
    ArchiveSearchCandidate, ArchiveSearchReadStore, ArtifactDetailDerivedObject,
    ArtifactDetailReadStore, ArtifactDetailRecord, ArtifactDetailSegment, ArtifactDetailView,
    CrossArtifactReadStore, DerivedObjectLookupStore, DerivedObjectSearchResult,
    DerivedObjectSearchStore, GraphRelatedEntry, ObjectSearchFilters, SearchCandidateKind,
    SearchFilters, SupportingArtifactSummary,
};
use crate::storage::{
    ArchiveLinkType, ArchiveRetrievalStore, ArtifactLinkRecord, ArtifactLinkType,
    DerivedObjectType, EnrichmentStatus, LinkDirection, ObjectStatus, OriginKind, ParticipantRole,
    RetrievalIntent, RetrievedContextItem, ScopeType, SourceType, SummaryObjectJson,
};

use super::derivation::derivation_db_error;
use super::imported_note::{load_imported_note_metadata, load_inbound_note_links};
use super::{invalid_write, read_statement, OracleArchiveRetrievalStore};

/// Oracle 26ai read models backed by relational data and native vectors.
///
/// Lexical body queries use Oracle Text indexes synchronized on commit with
/// an empty stoplist; short metadata fields use bound substring tokens.
pub struct OracleRetrievalReadStore {
    config: OracleConfig,
}

impl OracleRetrievalReadStore {
    pub fn new(config: OracleConfig) -> Self {
        Self { config }
    }
}

type Binds<'a> = [(&'a str, &'a dyn ToDbValue)];

const OBJECT_FROM: &str =
    "oa_derived_object d LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id";
const ACTIVE: &str = "d.object_status = 'active'";
const ARTIFACT_MEMBERSHIP: &str = "(d.artifact_id = :artifact_id OR EXISTS (
        SELECT 1 FROM oa_object_support s
        WHERE s.derived_object_id = d.derived_object_id AND s.artifact_id = :artifact_id
    ))";
const OBJECT_FILTERS: &str = "(:object_type IS NULL OR d.derived_object_type = :object_type)
     AND (:scope_type IS NULL OR d.scope_type = :scope_type)
     AND (:memory_type IS NULL OR (d.derived_object_type = 'memory' AND JSON_VALUE(d.object_json, '$.memory_type') = :memory_type))
     AND (:entity_type IS NULL OR (d.derived_object_type = 'entity' AND JSON_VALUE(d.object_json, '$.entity_type') = :entity_type))
     AND (:candidate_key IS NULL OR d.candidate_key = :candidate_key)
     AND (:artifact_id IS NULL OR (d.artifact_id = :artifact_id OR EXISTS (
         SELECT 1 FROM oa_object_support s
         WHERE s.derived_object_id = d.derived_object_id AND s.artifact_id = :artifact_id
     )))";
const ARTIFACT_EXCLUSION: &str =
    "(:excluded_artifact IS NULL OR d.artifact_id IS NULL OR d.artifact_id <> :excluded_artifact)";
const OBJECT_EXCLUSION: &str =
    "(:excluded_object IS NULL OR d.derived_object_id <> :excluded_object)";
const DISTANCE: &str = "VECTOR_DISTANCE(e.embedding, :vec, COSINE)";
const IN_LIST_CHUNK: usize = 500;

fn utc(column: &str) -> String {
    format!("TO_CHAR(SYS_EXTRACT_UTC({column}), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9\"Z\"')")
}

fn sql_limit(limit: usize) -> StorageResult<i64> {
    i64::try_from(limit)
        .map_err(|_| invalid_write(format!("Oracle read limit out of range: {limit}")))
}

fn get<T: for<'a> oracledb::FromDbValue<'a>>(row: &Row, index: usize) -> StorageResult<T> {
    row.get(index)
        .map_err(|source| derivation_db_error("decode retrieval row", source))
}

fn query<T>(
    conn: &Connection,
    sql: &str,
    binds: &Binds<'_>,
    operation: &'static str,
    mut decode: impl FnMut(&Row) -> StorageResult<T>,
) -> StorageResult<Vec<T>> {
    let db_error = |source| derivation_db_error(operation, source);
    read_statement(conn, sql)
        .and_then(|statement| statement.query_named(binds))
        .map_err(db_error)?
        .map(|row| decode(&row.map_err(db_error)?))
        .collect()
}

fn object_type(value: String, artifact_id: Option<&str>) -> StorageResult<DerivedObjectType> {
    DerivedObjectType::parse(&value).ok_or_else(|| StorageError::InvalidDerivedObjectType {
        artifact_id: artifact_id.unwrap_or_default().to_string(),
        value,
    })
}

fn origin_kind(value: String) -> StorageResult<OriginKind> {
    OriginKind::parse(&value).ok_or_else(|| invalid_write(format!("invalid origin kind {value}")))
}

fn scope_type(value: String, artifact_id: Option<&str>) -> StorageResult<ScopeType> {
    ScopeType::parse(&value).ok_or_else(|| StorageError::InvalidScopeType {
        artifact_id: artifact_id.unwrap_or_default().to_string(),
        value,
    })
}

fn object_projection(artifact_id: &str) -> String {
    object_projection_with_timestamp(artifact_id, "COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at)")
}

fn object_projection_with_timestamp(artifact_id: &str, timestamp: &str) -> String {
    format!(
        "d.derived_object_id, {artifact_id} AS artifact_id, d.derived_object_type,
         d.origin_kind, d.scope_type, d.title, d.body_text, d.candidate_key, d.confidence_score,
         {} AS created_at, {} AS valid_from, {} AS valid_to, {} AS source_timestamp,
         (SELECT COUNT(DISTINCT s.artifact_id) FROM oa_object_support s WHERE s.derived_object_id = d.derived_object_id) AS support_count,
         CASE d.derived_object_type WHEN 'memory' THEN JSON_VALUE(d.object_json, '$.memory_type')
              WHEN 'entity' THEN JSON_VALUE(d.object_json, '$.entity_type') END AS object_subtype",
        utc("d.created_at"),
        utc("d.valid_from"),
        utc("d.valid_to"),
        utc(timestamp),
    )
}

fn decode_object(
    row: &Row,
    score: Option<f32>,
    similarity_score: Option<f32>,
) -> StorageResult<DerivedObjectSearchResult> {
    let artifact_id: Option<String> = get(row, 1)?;
    Ok(DerivedObjectSearchResult {
        object_subtype: get(row, 14)?,
        derived_object_id: get(row, 0)?,
        derived_object_type: object_type(get(row, 2)?, artifact_id.as_deref())?,
        origin_kind: origin_kind(get(row, 3)?)?,
        scope_type: scope_type(get(row, 4)?, artifact_id.as_deref())?,
        artifact_id,
        title: get(row, 5)?,
        body_text: get(row, 6)?,
        candidate_key: get(row, 7)?,
        confidence_score: get(row, 8)?,
        created_at: get(row, 9)?,
        valid_from: get(row, 10)?,
        valid_to: get(row, 11)?,
        source_timestamp: get(row, 12)?,
        support_count: get::<i64>(row, 13)?.max(0) as usize,
        score,
        similarity_score,
    })
}

// Metadata substring matching uses the same tokenization as indexed body queries.
const TOKENS: &str = "WITH tokens AS (
    SELECT token FROM JSON_TABLE(:tokens, '$[*]' COLUMNS (token VARCHAR2(4000) PATH '$'))
)";
const OBJECT_TOKEN_MATCH: &str = "
    INSTR(LOWER(d.title), q.token) > 0
    OR (d.derived_object_type = 'summary' AND EXISTS (
        SELECT 1 FROM JSON_TABLE(d.object_json, '$.classifications[*]' COLUMNS (
            tag_type VARCHAR2(4000) PATH '$.classification_type',
            tag_value VARCHAR2(4000) PATH '$.classification_value'
        )) c
        WHERE INSTR(LOWER(c.tag_type), q.token) > 0 OR INSTR(LOWER(c.tag_value), q.token) > 0
    ))";

fn search_tokens(query: &str) -> String {
    const MAX_TOKEN_JSON_BYTES: usize = 3800;
    let mut seen = HashSet::new();
    let mut json = String::from("[");
    for term in query
        .split(|c: char| !c.is_alphanumeric())
        .filter(|term| !term.is_empty())
    {
        // Lowercased alphanumeric text needs no JSON escaping.
        let token_limit = MAX_TOKEN_JSON_BYTES - 4; // brackets and quotes
        let mut token = String::new();
        for ch in term.chars().flat_map(char::to_lowercase) {
            if token.len() + ch.len_utf8() > token_limit {
                break;
            }
            token.push(ch);
        }
        let separator = usize::from(json.len() > 1);
        if json.len() + separator + token.len() + 3 > MAX_TOKEN_JSON_BYTES {
            continue;
        }
        if !seen.insert(token.clone()) {
            continue;
        }
        if separator > 0 {
            json.push(',');
        }
        json.push('"');
        json.push_str(&token);
        json.push('"');
    }
    json.push(']');
    json
}

// Brace escaping keeps user tokens literal, including Oracle Text operators.
fn oracle_text_query(query: &str) -> Option<String> {
    const MAX_QUERY_BYTES: usize = 3800;
    let tokens: Vec<String> = serde_json::from_str(&search_tokens(query))
        .expect("search_tokens always produces a JSON string array");
    let mut expression = String::new();
    for token in tokens {
        let separator = if expression.is_empty() { "" } else { " , " };
        if expression.len() + separator.len() + token.len() + 2 > MAX_QUERY_BYTES {
            continue;
        }
        expression.push_str(separator);
        expression.push('{');
        expression.push_str(&token);
        expression.push('}');
    }
    (!expression.is_empty()).then_some(expression)
}

fn token_count(matches: &str) -> String {
    format!("(SELECT COUNT(*) FROM tokens q WHERE {matches})")
}

impl ArchiveRetrievalStore for OracleRetrievalReadStore {
    fn retrieve_for_intents(
        &self,
        artifact_id: &str,
        intents: &[RetrievalIntent],
        limit_per_intent: usize,
    ) -> StorageResult<Vec<RetrievedContextItem>> {
        OracleArchiveRetrievalStore::new(self.config.clone()).retrieve_for_intents(
            artifact_id,
            intents,
            limit_per_intent,
        )
    }
}

fn artifact_filters(alias: &str) -> String {
    format!(
        "(:source_type IS NULL OR {alias}.source_type = :source_type)
         AND (:tag IS NULL OR EXISTS (
             SELECT 1 FROM oa_artifact_note_tag t
             WHERE t.artifact_id = {alias}.artifact_id AND t.normalized_tag = :tag
         ))
         AND (:alias IS NULL OR EXISTS (
             SELECT 1 FROM oa_artifact_note_alias na
             WHERE na.artifact_id = {alias}.artifact_id AND na.normalized_alias = :alias
         ))
         AND (:path_prefix IS NULL OR INSTR(LOWER({alias}.source_conversation_key), :path_prefix) = 1)"
    )
}

impl ArchiveSearchReadStore for OracleRetrievalReadStore {
    fn search_candidates(
        &self,
        query_text: &str,
        limit: usize,
        filters: &SearchFilters,
    ) -> StorageResult<Vec<ArchiveSearchCandidate>> {
        let query_text = query_text.trim();
        if query_text.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }

        let tokens = search_tokens(query_text);
        let ctx_query = oracle_text_query(query_text);
        if ctx_query.is_none() && filters.object_type.is_some() {
            return Ok(Vec::new());
        }
        let literal = query_text.to_lowercase();
        let limit = sql_limit(limit)?;
        let source_type = filters.source_type.map(|value| value.as_str());
        let tag = filters.tag.as_deref().map(str::to_lowercase);
        let alias = filters.alias.as_deref().map(str::to_lowercase);
        let path_prefix = filters.path_prefix.as_deref().map(str::to_lowercase);
        let derived_type = filters.object_type.map(|value| value.as_str());
        let mut binds: Vec<(&str, &dyn ToDbValue)> = vec![("row_limit", &limit)];
        if ctx_query.is_some() {
            binds.extend([
                ("tokens", &tokens as &dyn ToDbValue),
                ("ctx_query", &ctx_query),
            ]);
        }
        let direct_filter = artifact_filters("a");
        let has_artifact_filters =
            source_type.is_some() || tag.is_some() || alias.is_some() || path_prefix.is_some();
        let derived_artifact_filter = if has_artifact_filters {
            let support_filter = artifact_filters("sa");
            format!(
                "((d.artifact_id IS NOT NULL AND {direct_filter})
                 OR (d.artifact_id IS NULL AND EXISTS (
                     SELECT 1 FROM oa_object_support s
                     JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id
                     WHERE s.derived_object_id = d.derived_object_id AND {support_filter}
                 )))"
            )
        } else {
            "1 = 1".to_string()
        };
        if derived_type.is_none() || has_artifact_filters {
            binds.extend([
                ("source_type", &source_type as &dyn ToDbValue),
                ("tag", &tag),
                ("alias", &alias),
                ("path_prefix", &path_prefix),
            ]);
        }
        let derived_type_filter = if derived_type.is_some() {
            binds.push(("object_type", &derived_type));
            "AND d.derived_object_type = :object_type"
        } else {
            ""
        };
        let started = utc("a.started_at");
        let ended = utc("a.ended_at");
        let derived_rank = token_count(OBJECT_TOKEN_MATCH);
        let mut branches = Vec::new();
        if ctx_query.is_some() {
            for (hits, matching) in [
                (
                    "GREATEST(1, CEIL(SCORE(2) / 10))".to_string(),
                    "CONTAINS(d.body_text, :ctx_query, 2) > 0".to_string(),
                ),
                (
                    derived_rank,
                    format!("EXISTS (SELECT 1 FROM tokens q WHERE {OBJECT_TOKEN_MATCH})"),
                ),
            ] {
                branches.push(format!(
                    "SELECT d.artifact_id AS artifact_id, d.derived_object_id AS record_id,
                    'derived_object' AS match_kind, d.derived_object_type AS object_type,
                    CASE
                        WHEN d.title IS NOT NULL AND d.body_text IS NOT NULL
                        THEN d.title || ': ' || DBMS_LOB.SUBSTR(d.body_text, 200, 1)
                        ELSE COALESCE(d.title, DBMS_LOB.SUBSTR(d.body_text, 240, 1))
                    END AS snippet,
                    {started} AS started_at, {ended} AS ended_at,
                    260 AS base_score, {hits} AS hits
             FROM {OBJECT_FROM}
             WHERE {ACTIVE} AND {matching} AND {derived_artifact_filter} {derived_type_filter}"
                ));
            }
        }

        if derived_type.is_none() {
            binds.push(("literal", &literal));
            let title_rank = token_count("INSTR(LOWER(a.title), q.token) > 0");
            if ctx_query.is_some() {
                branches.push(format!(
                "SELECT a.artifact_id, a.artifact_id, 'artifact_title', NULL, a.title,
                        {started}, {ended}, 240, {title_rank}
                 FROM oa_artifact a
                 WHERE EXISTS (SELECT 1 FROM tokens q WHERE INSTR(LOWER(a.title), q.token) > 0) AND {direct_filter}"
            ));
                branches.push(format!(
                    "SELECT a.artifact_id, top_s.segment_id, 'segment', CAST(NULL AS VARCHAR2(64)),
                        DBMS_LOB.SUBSTR(s.text_content, 240, 1),
                        {started}, {ended}, 200, top_s.hits
                 FROM (
                     SELECT s.segment_id, s.artifact_id, GREATEST(1, CEIL(SCORE(1) / 10)) AS hits
                     FROM oa_segment s JOIN oa_artifact a ON a.artifact_id = s.artifact_id
                     WHERE CONTAINS(s.text_content, :ctx_query, 1) > 0 AND {direct_filter}
                     ORDER BY SCORE(1) DESC, s.segment_id ASC
                     FETCH FIRST :row_limit ROWS ONLY
                 ) top_s
                 JOIN oa_segment s ON s.segment_id = top_s.segment_id
                 JOIN oa_artifact a ON a.artifact_id = top_s.artifact_id"
                ));
            }
            branches.push(format!(
                "SELECT a.artifact_id, t.artifact_note_tag_id, 'note_tag', CAST(NULL AS VARCHAR2(64)), t.raw_tag,
                        {started}, {ended}, 380, 1
                 FROM oa_artifact_note_tag t JOIN oa_artifact a ON a.artifact_id = t.artifact_id
                 WHERE INSTR(LOWER(t.raw_tag), :literal) > 0 AND {direct_filter}
                 UNION ALL
                 SELECT a.artifact_id, na.artifact_note_alias_id, 'note_alias', CAST(NULL AS VARCHAR2(64)), na.alias_text,
                        {started}, {ended}, 340, 1
                 FROM oa_artifact_note_alias na JOIN oa_artifact a ON a.artifact_id = na.artifact_id
                 WHERE INSTR(LOWER(na.alias_text), :literal) > 0 AND {direct_filter}
                 UNION ALL
                 SELECT a.artifact_id, a.artifact_id, 'note_path', CAST(NULL AS VARCHAR2(64)), a.source_conversation_key,
                        {started}, {ended}, 300, 1
                 FROM oa_artifact a
                 WHERE INSTR(LOWER(a.source_conversation_key), :literal) > 0 AND {direct_filter}
                 UNION ALL
                 SELECT a.artifact_id, nl.artifact_note_link_id, 'external_link', CAST(NULL AS VARCHAR2(64)),
                        COALESCE(nl.display_text, nl.external_url, nl.raw_target),
                        {started}, {ended},
                        CASE WHEN LOWER(nl.external_url) = :literal THEN 395
                             WHEN INSTR(LOWER(nl.external_url), :literal) > 0 THEN 390
                             WHEN INSTR(LOWER(nl.display_text), :literal) > 0 THEN 250
                             ELSE 230 END, 1
                 FROM oa_artifact_note_link nl JOIN oa_artifact a ON a.artifact_id = nl.artifact_id
                 WHERE nl.resolution_status = 'external'
                   AND (INSTR(LOWER(nl.external_url), :literal) > 0
                     OR INSTR(LOWER(nl.display_text), :literal) > 0
                     OR INSTR(LOWER(nl.raw_target), :literal) > 0)
                   AND {direct_filter}"
            ));
        }
        let with = if ctx_query.is_some() {
            format!("{TOKENS},")
        } else {
            "WITH".to_string()
        };
        let sql = format!(
            "{with} matches (artifact_id, record_id, match_kind, object_type, snippet, started_at, ended_at, base_score, hits) AS ({}), ranked AS (
                SELECT m.*, base_score + hits * 10 AS score_hint,
                       ROW_NUMBER() OVER (
                           PARTITION BY record_id ORDER BY base_score + hits * 10 DESC, match_kind
                       ) AS record_rank
                FROM matches m WHERE hits > 0
            )
            SELECT artifact_id, record_id, match_kind, object_type, snippet,
                   started_at, ended_at, score_hint
            FROM ranked WHERE record_rank = 1
            ORDER BY score_hint DESC, artifact_id ASC NULLS FIRST, record_id ASC
            FETCH FIRST :row_limit ROWS ONLY",
            branches.join(" UNION ALL ")
        );
        let conn = db::connect(&self.config)?;
        query(&conn, &sql, &binds, "search archive", |row| {
            let artifact_id: Option<String> = get(row, 0)?;
            let match_kind = match get::<String>(row, 2)?.as_str() {
                "derived_object" => SearchCandidateKind::DerivedObject {
                    derived_type: object_type(get(row, 3)?, artifact_id.as_deref())?,
                },
                "artifact_title" => SearchCandidateKind::ArtifactTitle,
                "note_tag" => SearchCandidateKind::ImportedNoteTag,
                "note_alias" => SearchCandidateKind::ImportedNoteAlias,
                "note_path" => SearchCandidateKind::ImportedNotePath,
                "external_link" => SearchCandidateKind::ImportedExternalLink,
                "segment" => SearchCandidateKind::SegmentExcerpt,
                kind => return Err(invalid_write(format!("invalid search match kind {kind}"))),
            };
            Ok(ArchiveSearchCandidate {
                artifact_id,
                match_record_id: get(row, 1)?,
                match_kind,
                snippet: get::<Option<String>>(row, 4)?.unwrap_or_default(),
                started_at: get(row, 5)?,
                ended_at: get(row, 6)?,
                score_hint: get(row, 7)?,
            })
        })
    }
}

impl ArtifactDetailReadStore for OracleRetrievalReadStore {
    fn load_artifact_detail(
        &self,
        artifact_id: &str,
        include_segments: bool,
    ) -> StorageResult<Option<ArtifactDetailView>> {
        let conn = db::connect(&self.config)?;
        let sql = format!(
            "SELECT title, source_type, enrichment_status, source_conversation_key, {}, {},
                    (SELECT COUNT(*) FROM oa_segment s WHERE s.artifact_id = a.artifact_id)
             FROM oa_artifact a WHERE a.artifact_id = :artifact_id",
            utc("a.started_at"),
            utc("a.ended_at"),
        );
        let Some(row) = super::optional_row(&conn, &sql, &[&artifact_id], "load artifact detail")?
        else {
            return Ok(None);
        };
        let source_type = get::<String>(&row, 1)?;
        let enrichment_status = get::<String>(&row, 2)?;
        let artifact = ArtifactDetailRecord {
            artifact_id: artifact_id.to_string(),
            title: get(&row, 0)?,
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
            note_path: get(&row, 3)?,
            started_at: get(&row, 4)?,
            ended_at: get(&row, 5)?,
        };
        let segment_count = get(&row, 6)?;
        let binds: &Binds<'_> = &[("artifact_id", &artifact_id)];
        let segments = if include_segments {
            let sql = format!(
                "SELECT s.segment_id, s.participant_id, p.participant_role, s.sequence_no,
                        s.text_content, {}
                 FROM oa_segment s
                 LEFT JOIN oa_conversation_participant p ON p.participant_id = s.participant_id
                 WHERE s.artifact_id = :artifact_id
                 ORDER BY s.sequence_no, s.segment_id",
                utc("s.created_at_source"),
            );
            query(&conn, &sql, binds, "load artifact segments", |row| {
                let participant_id: Option<String> = get(row, 1)?;
                let participant_role = get::<Option<String>>(row, 2)?
                    .map(|value| {
                        ParticipantRole::parse(&value).ok_or_else(|| {
                            StorageError::InvalidParticipantRole {
                                participant_id: participant_id.clone().unwrap_or_default(),
                                value,
                            }
                        })
                    })
                    .transpose()?;
                Ok(ArtifactDetailSegment {
                    segment_id: get(row, 0)?,
                    participant_id,
                    participant_role,
                    sequence_no: get(row, 3)?,
                    text_content: get(row, 4)?,
                    created_at_source: get(row, 5)?,
                })
            })?
        } else {
            Vec::new()
        };
        let sql = format!(
            "SELECT d.derived_object_id, d.derived_object_type, d.origin_kind, d.title,
                    d.body_text, d.confidence_score, d.scope_id, d.scope_type, d.candidate_key,
                    CASE WHEN d.derived_object_type = 'summary' THEN d.object_json END,
                    {}, {}, {}
             FROM oa_derived_object d
             WHERE {ACTIVE} AND {ARTIFACT_MEMBERSHIP}
             ORDER BY d.derived_object_type, d.derived_object_id",
            utc("d.created_at"),
            utc("d.valid_from"),
            utc("d.valid_to"),
        );
        let derived_objects = query(&conn, &sql, binds, "load artifact derived objects", |row| {
            let classifications = get::<Option<String>>(row, 9)?
                .and_then(|json| serde_json::from_str::<SummaryObjectJson>(&json).ok())
                .map(|summary| summary.classifications)
                .unwrap_or_default();
            Ok(ArtifactDetailDerivedObject {
                derived_object_id: get(row, 0)?,
                derived_object_type: object_type(get(row, 1)?, Some(artifact_id))?,
                origin_kind: origin_kind(get(row, 2)?)?,
                title: get(row, 3)?,
                body_text: get(row, 4)?,
                confidence_score: get(row, 5)?,
                scope_id: get(row, 6)?,
                scope_type: scope_type(get(row, 7)?, Some(artifact_id))?,
                candidate_key: get(row, 8)?,
                classifications,
                created_at: get(row, 10)?,
                valid_from: get(row, 11)?,
                valid_to: get(row, 12)?,
            })
        })?;
        Ok(Some(ArtifactDetailView {
            imported_note_metadata: load_imported_note_metadata(
                &conn,
                artifact_id,
                artifact.note_path.clone(),
            )?,
            inbound_note_links: load_inbound_note_links(&conn, artifact_id)?,
            artifact_links: load_artifact_links(&conn, artifact_id)?,
            artifact,
            segment_count,
            segments,
            derived_objects,
        }))
    }
}

fn load_artifact_links(
    conn: &Connection,
    artifact_id: &str,
) -> StorageResult<Vec<ArtifactLinkRecord>> {
    query(
        conn,
        "SELECT l.artifact_link_id, l.source_artifact_id, src.title, src.source_conversation_key,
                l.target_artifact_id, tgt.title, tgt.source_conversation_key, l.link_type, l.link_value
         FROM oa_artifact_link l
         JOIN oa_artifact src ON src.artifact_id = l.source_artifact_id
         JOIN oa_artifact tgt ON tgt.artifact_id = l.target_artifact_id
         WHERE l.source_artifact_id = :artifact_id OR l.target_artifact_id = :artifact_id
         ORDER BY l.link_type, l.link_value, l.source_artifact_id, l.target_artifact_id, l.artifact_link_id",
        &[("artifact_id", &artifact_id)],
        "load artifact links",
        |row| {
            let source_artifact_id: String = get(row, 1)?;
            let link_type: String = get(row, 7)?;
            let link_type = ArtifactLinkType::parse(&link_type).ok_or_else(|| StorageError::InvalidArtifactLinkType {
                artifact_id: source_artifact_id.clone(),
                value: link_type,
            })?;
            Ok(ArtifactLinkRecord {
                artifact_link_id: get(row, 0)?,
                source_artifact_id,
                source_title: get(row, 2)?,
                source_note_path: get(row, 3)?,
                target_artifact_id: get(row, 4)?,
                target_title: get(row, 5)?,
                target_note_path: get(row, 6)?,
                link_type,
                link_value: get(row, 8)?,
            })
        },
    )
}

fn graph_neighbor(row: &Row) -> StorageResult<GraphRelatedEntry> {
    let artifact_id: Option<String> = get(row, 1)?;
    let status: String = get(row, 3)?;
    Ok(GraphRelatedEntry {
        archive_link_id: None,
        direction: None,
        derived_object_id: get(row, 0)?,
        derived_object_type: object_type(get(row, 2)?, artifact_id.as_deref())?,
        artifact_id,
        object_status: ObjectStatus::parse(&status)
            .ok_or_else(|| invalid_write(format!("invalid object status {status}")))?,
        title: get(row, 4)?,
        body_text: get(row, 5)?,
        relation_kind: "shared_candidate_key".to_string(),
        link_type: None,
        predicate: None,
        confidence_score: None,
        rationale: None,
        valid_from: None,
        valid_to: None,
        invalidated_at: None,
        source_timestamp: None,
        canonical_living_dossier: false,
    })
}

const NEIGHBOR: &str =
    "d.derived_object_id, d.artifact_id, d.derived_object_type, d.object_status, d.title, d.body_text";
const EDGE_NEIGHBOR: &str =
    "CASE WHEN l.source_object_id = :object_id THEN l.target_object_id ELSE l.source_object_id END";
const INCIDENT_EDGE: &str = "(l.source_object_id = :object_id OR l.target_object_id = :object_id)";
const EMBEDDING_JOIN: &str =
    "JOIN oa_derived_object_embedding e ON e.derived_object_id = d.derived_object_id";

fn decode_similarity(row: &Row) -> StorageResult<DerivedObjectSearchResult> {
    let similarity = get::<Option<f64>>(row, 15)?.map(|distance| (1.0 - distance).max(0.0) as f32);
    decode_object(row, similarity, similarity)
}

impl DerivedObjectSearchStore for OracleRetrievalReadStore {
    fn load_object_by_id(&self, id: &str) -> StorageResult<Option<DerivedObjectSearchResult>> {
        <Self as DerivedObjectLookupStore>::load_object_by_id(self, id)
    }
    fn load_supporting_artifacts(
        &self,
        ids: &[String],
        limit: usize,
    ) -> StorageResult<Vec<SupportingArtifactSummary>> {
        if ids.is_empty() || limit == 0 {
            return Ok(vec![]);
        }
        let mut ids = ids.to_vec();
        ids.sort();
        ids.dedup();
        let conn = db::connect(&self.config)?;
        let mut grouped = std::collections::BTreeMap::<String, SupportingArtifactSummary>::new();
        for chunk in ids.chunks(IN_LIST_CHUNK) {
            let placeholders = chunk
                .iter()
                .enumerate()
                .map(|(i, _)| format!(":id{i}"))
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT s.derived_object_id, a.artifact_id, a.title, a.source_type, a.source_conversation_key, {}, {}, {}
                 FROM oa_object_support s
                 JOIN oa_artifact a ON a.artifact_id = s.artifact_id
                 WHERE s.derived_object_id IN ({placeholders})
                 UNION
                 SELECT d.derived_object_id, a.artifact_id, a.title, a.source_type, a.source_conversation_key, {}, {}, {}
                 FROM oa_derived_object d
                 JOIN oa_artifact a ON a.artifact_id = d.artifact_id
                 WHERE d.derived_object_id IN ({placeholders}) AND d.artifact_id IS NOT NULL",
                utc("a.started_at"),
                utc("a.ended_at"),
                utc("a.captured_at"),
                utc("a.started_at"),
                utc("a.ended_at"),
                utc("a.captured_at"),
            );
            let names = chunk
                .iter()
                .enumerate()
                .map(|(i, _)| format!("id{i}"))
                .collect::<Vec<_>>();
            let binds = names
                .iter()
                .zip(chunk)
                .map(|(name, s)| (name.as_str(), s as &dyn ToDbValue))
                .collect::<Vec<_>>();
            let rows = query(&conn, &sql, &binds, "load supporting artifacts", |r| {
                Ok((
                    get::<String>(r, 0)?,
                    get::<String>(r, 1)?,
                    get::<Option<String>>(r, 2)?,
                    get::<String>(r, 3)?,
                    get::<Option<String>>(r, 4)?,
                    get::<Option<String>>(r, 5)?,
                    get::<Option<String>>(r, 6)?,
                    get::<Option<String>>(r, 7)?,
                ))
            })?;
            for (oid, aid, title, st, path, start, end, captured) in rows {
                let source =
                    SourceType::parse(&st).ok_or_else(|| StorageError::InvalidSourceType {
                        artifact_id: aid.clone(),
                        value: st,
                    })?;
                let entry =
                    grouped
                        .entry(aid.clone())
                        .or_insert_with(|| SupportingArtifactSummary {
                            artifact_id: aid,
                            title,
                            source_type: source,
                            note_path: path,
                            started_at: start,
                            ended_at: end,
                            captured_at: captured,
                            supporting_object_ids: vec![],
                        });
                entry.supporting_object_ids.push(oid)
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
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = sql_limit(limit)?;
        let raw_query = filters.query.as_deref().map(str::trim).unwrap_or_default();
        let tokens = search_tokens(raw_query);
        let ctx_query = oracle_text_query(raw_query);
        if !raw_query.is_empty() && ctx_query.is_none() {
            return Ok(Vec::new());
        }
        let object_type = filters.object_type.map(|value| value.as_str());
        let scope_type = filters.scope_type.map(|value| value.as_str());
        let mut binds: Vec<(&str, &dyn ToDbValue)> = vec![
            ("object_type", &object_type),
            ("scope_type", &scope_type),
            ("memory_type", &filters.memory_type),
            ("entity_type", &filters.entity_type),
            ("candidate_key", &filters.candidate_key),
            ("artifact_id", &filters.artifact_id),
            ("row_limit", &limit),
        ];
        let projection = object_projection("d.artifact_id");
        let sql = if raw_query.is_empty() {
            format!(
                "SELECT {projection}, NULL AS score FROM {OBJECT_FROM}
                 WHERE {ACTIVE} AND {OBJECT_FILTERS}
                 ORDER BY NVL(confidence_score, 0) DESC, d.derived_object_id
                 FETCH FIRST :row_limit ROWS ONLY"
            )
        } else {
            binds.extend([
                ("tokens", &tokens as &dyn ToDbValue),
                ("ctx_query", &ctx_query),
            ]);
            let title_rank = token_count(OBJECT_TOKEN_MATCH);
            format!(
                "{TOKENS}, hits AS (
                     SELECT d.derived_object_id, GREATEST(1, CEIL(SCORE(1) / 10)) AS score
                     FROM oa_derived_object d
                     WHERE {ACTIVE} AND CONTAINS(d.body_text, :ctx_query, 1) > 0 AND {OBJECT_FILTERS}
                     UNION ALL
                     SELECT d.derived_object_id, {title_rank} AS score
                     FROM oa_derived_object d
                     WHERE {ACTIVE} AND {OBJECT_FILTERS}
                       AND EXISTS (SELECT 1 FROM tokens q WHERE {OBJECT_TOKEN_MATCH})
                 ), ranked AS (
                     SELECT derived_object_id, SUM(score) AS score FROM hits
                     GROUP BY derived_object_id
                     ORDER BY score DESC, derived_object_id
                     FETCH FIRST :row_limit ROWS ONLY
                 )
                 SELECT {projection}, r.score FROM ranked r
                 JOIN oa_derived_object d ON d.derived_object_id = r.derived_object_id
                 LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
                 ORDER BY r.score DESC, d.derived_object_id"
            )
        };
        let conn = db::connect(&self.config)?;
        query(&conn, &sql, &binds, "search derived objects", |row| {
            decode_object(row, get(row, 15)?, None)
        })
    }

    fn search_objects_by_embedding(
        &self,
        filters: &ObjectSearchFilters,
        query_embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        if limit == 0 || query_embedding.is_empty() {
            return Ok(Vec::new());
        }
        let limit = sql_limit(limit)?;
        let vector = Vector::Dense(VectorData::Float32(query_embedding.to_vec()));
        let object_type = filters.object_type.map(|value| value.as_str());
        let scope_type = filters.scope_type.map(|value| value.as_str());
        let sql = format!(
            "SELECT {}, {DISTANCE} AS distance
             FROM {OBJECT_FROM} {EMBEDDING_JOIN}
             WHERE {ACTIVE} AND {OBJECT_FILTERS}
             ORDER BY distance, d.derived_object_id FETCH FIRST :row_limit ROWS ONLY",
            object_projection("d.artifact_id"),
        );
        let conn = db::connect(&self.config)?;
        query(
            &conn,
            &sql,
            &[
                ("vec", &vector),
                ("object_type", &object_type),
                ("scope_type", &scope_type),
                ("memory_type", &filters.memory_type),
                ("entity_type", &filters.entity_type),
                ("candidate_key", &filters.candidate_key),
                ("artifact_id", &filters.artifact_id),
                ("row_limit", &limit),
            ],
            "search Oracle vectors",
            decode_similarity,
        )
    }

    fn get_related_objects(
        &self,
        derived_object_id: &str,
        include_inactive: bool,
        limit: usize,
    ) -> StorageResult<Vec<GraphRelatedEntry>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let row_limit = sql_limit(limit)?;
        let active_filter = if include_inactive {
            String::new()
        } else {
            format!("AND l.invalidated_at IS NULL AND {ACTIVE}")
        };
        let sql = format!(
            "SELECT {NEIGHBOR}, l.archive_link_id,
                    CASE WHEN l.source_object_id = :object_id THEN 'outgoing' ELSE 'incoming' END,
                    l.link_type, l.predicate, l.confidence_score, l.rationale, {}, {}, {},
                    CASE WHEN l.target_object_id = :object_id AND l.link_type = 'about'
                        AND l.predicate = 'living_dossier' AND l.invalidated_at IS NULL
                        AND d.object_status = 'active' AND d.derived_object_type = 'summary'
                        AND d.scope_type = 'global' AND d.origin_kind = 'inferred'
                       AND d.artifact_id IS NULL AND d.scope_id = l.target_object_id
                        AND d.candidate_key = 'dossier:' || l.target_object_id
                       THEN 1 ELSE 0 END AS canonical_living_dossier, {}
             FROM oa_archive_link l
             JOIN oa_derived_object d ON d.derived_object_id = {EDGE_NEIGHBOR}
             LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
             WHERE {INCIDENT_EDGE} {active_filter}
             ORDER BY canonical_living_dossier DESC,
                      COALESCE(d.valid_from, CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.captured_at, d.created_at) ELSE COALESCE(l.valid_from, (SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s1 JOIN oa_object_support s2 ON s2.artifact_id = s1.artifact_id JOIN oa_artifact sa ON sa.artifact_id = s1.artifact_id WHERE s1.derived_object_id = l.source_object_id AND s2.derived_object_id = l.target_object_id), (SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END, l.created_at) DESC, l.archive_link_id
             FETCH FIRST :row_limit ROWS ONLY",
            utc("COALESCE(l.valid_from, d.valid_from)"),
            utc("COALESCE(l.valid_to, d.valid_to)"),
            utc("l.invalidated_at"),
            utc("CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.captured_at, d.created_at) ELSE COALESCE(l.valid_from, (SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s1 JOIN oa_object_support s2 ON s2.artifact_id = s1.artifact_id JOIN oa_artifact sa ON sa.artifact_id = s1.artifact_id WHERE s1.derived_object_id = l.source_object_id AND s2.derived_object_id = l.target_object_id), (SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END"),
        );
        let conn = db::connect(&self.config)?;
        // Each primary-key edge appears once, even when the neighbor has other edges.
        let mut results = query(
            &conn,
            &sql,
            &[("object_id", &derived_object_id), ("row_limit", &row_limit)],
            "load archive graph edges",
            |row| {
                let mut neighbor = graph_neighbor(row)?;
                let link_type: String = get(row, 8)?;
                neighbor.archive_link_id = get(row, 6)?;
                neighbor.direction = Some(if get::<String>(row, 7)? == "outgoing" {
                    LinkDirection::Outgoing
                } else {
                    LinkDirection::Incoming
                });
                neighbor.relation_kind = "archive_link".to_string();
                neighbor.link_type = Some(ArchiveLinkType::parse(&link_type).ok_or_else(|| {
                    invalid_write(format!("invalid archive link type {link_type}"))
                })?);
                neighbor.predicate = get(row, 9)?;
                neighbor.confidence_score = get(row, 10)?;
                neighbor.rationale = get(row, 11)?;
                neighbor.valid_from = get(row, 12)?;
                neighbor.valid_to = get(row, 13)?;
                neighbor.invalidated_at = get(row, 14)?;
                neighbor.source_timestamp = get(row, 16)?;
                neighbor.canonical_living_dossier = get::<i32>(row, 15)? == 1;
                Ok(neighbor)
            },
        )?;

        if results.len() < limit {
            let remaining_needed = limit - results.len();
            let explicit_neighbors: HashSet<String> = results
                .iter()
                .map(|entry| entry.derived_object_id.clone())
                .collect();
            let mut explicit_sorted: Vec<&String> = explicit_neighbors.iter().collect();
            explicit_sorted.sort_unstable();
            if explicit_sorted.len() <= IN_LIST_CHUNK {
                let remaining = sql_limit(remaining_needed)?;
                let names: Vec<String> = (0..explicit_sorted.len())
                    .map(|index| format!("ex{index}"))
                    .collect();
                let mut binds: Vec<(&str, &dyn ToDbValue)> =
                    vec![("object_id", &derived_object_id), ("remaining", &remaining)];
                let exclude_clause = if names.is_empty() {
                    String::new()
                } else {
                    let placeholders = names
                        .iter()
                        .map(|name| format!(":{name}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    for (name, id) in names.iter().zip(&explicit_sorted) {
                        binds.push((name.as_str(), *id as &dyn ToDbValue));
                    }
                    format!("AND d.derived_object_id NOT IN ({placeholders})")
                };
                let sql = format!(
                    "SELECT {NEIGHBOR}, {}, {}, {}
                     FROM oa_derived_object src
                     JOIN oa_derived_object d ON d.candidate_key = src.candidate_key
                         AND d.derived_object_id <> src.derived_object_id
                     LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
                     WHERE src.derived_object_id = :object_id AND {ACTIVE}
                       {exclude_clause}
                     ORDER BY d.derived_object_id FETCH FIRST :remaining ROWS ONLY",
                    utc("CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.captured_at, d.created_at) ELSE COALESCE((SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END"),
                    utc("d.valid_from"),
                    utc("d.valid_to")
                );
                results.extend(query(
                    &conn,
                    &sql,
                    &binds,
                    "load shared-key graph neighbors",
                    |row| {
                        let mut neighbor = graph_neighbor(row)?;
                        neighbor.source_timestamp = get(row, 6)?;
                        neighbor.valid_from = get(row, 7)?;
                        neighbor.valid_to = get(row, 8)?;
                        Ok(neighbor)
                    },
                )?);
            } else {
                // When explicit neighbors exceed IN_LIST_CHUNK, avoid large SQL IN/JSON binds
                // by fetching bounded candidates and filtering explicit neighbors in Rust.
                let fetch_limit = sql_limit(limit)?;
                let sql = format!(
                    "SELECT {NEIGHBOR}, {}, {}, {}
                     FROM oa_derived_object src
                     JOIN oa_derived_object d ON d.candidate_key = src.candidate_key
                         AND d.derived_object_id <> src.derived_object_id
                     LEFT JOIN oa_artifact a ON a.artifact_id = d.artifact_id
                     WHERE src.derived_object_id = :object_id AND {ACTIVE}
                     ORDER BY d.derived_object_id FETCH FIRST :fetch_limit ROWS ONLY",
                    utc("CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.captured_at, d.created_at) ELSE COALESCE((SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END"),
                    utc("d.valid_from"),
                    utc("d.valid_to")
                );
                let candidates = query(
                    &conn,
                    &sql,
                    &[
                        ("object_id", &derived_object_id),
                        ("fetch_limit", &fetch_limit),
                    ],
                    "load shared-key graph neighbors",
                    |row| {
                        let mut neighbor = graph_neighbor(row)?;
                        neighbor.source_timestamp = get(row, 6)?;
                        neighbor.valid_from = get(row, 7)?;
                        neighbor.valid_to = get(row, 8)?;
                        Ok(neighbor)
                    },
                )?;
                for candidate in candidates {
                    if explicit_neighbors.contains(&candidate.derived_object_id) {
                        continue;
                    }
                    results.push(candidate);
                    if results.len() >= limit {
                        break;
                    }
                }
            }
        }
        Ok(results)
    }
}

impl OracleRetrievalReadStore {
    fn load_active_by_ids(
        &self,
        ids: &[String],
        artifact_id: Option<&str>,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let conn = db::connect(&self.config)?;
        let projection = object_projection("d.artifact_id");
        let mut ids: Vec<&String> = ids.iter().collect();
        ids.sort_unstable();
        ids.dedup();
        let mut results = Vec::new();
        for chunk in ids.chunks(IN_LIST_CHUNK) {
            let names: Vec<String> = (0..chunk.len()).map(|index| format!("id{index}")).collect();
            let placeholders = names
                .iter()
                .map(|name| format!(":{name}"))
                .collect::<Vec<_>>()
                .join(", ");
            let mut binds: Vec<(&str, &dyn ToDbValue)> = names
                .iter()
                .zip(chunk)
                .map(|(name, id)| (name.as_str(), *id as &dyn ToDbValue))
                .collect();
            let membership = if artifact_id.is_some() {
                binds.push(("artifact_id", &artifact_id));
                format!("AND {ARTIFACT_MEMBERSHIP}")
            } else {
                String::new()
            };
            let sql = format!(
                "SELECT {projection} FROM {OBJECT_FROM}
                 WHERE {ACTIVE} AND d.derived_object_id IN ({placeholders}) {membership}
                 ORDER BY d.derived_object_id"
            );
            results.extend(query(
                &conn,
                &sql,
                &binds,
                "load derived object IDs",
                |row| decode_object(row, None, None),
            )?);
        }
        Ok(results)
    }
}

impl DerivedObjectLookupStore for OracleRetrievalReadStore {
    fn load_active_objects_by_ids(
        &self,
        derived_object_ids: &[String],
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        self.load_active_by_ids(derived_object_ids, None)
    }

    fn load_active_objects_by_ids_for_artifact(
        &self,
        derived_object_ids: &[String],
        artifact_id: &str,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        self.load_active_by_ids(derived_object_ids, Some(artifact_id))
    }

    fn load_object_by_id(
        &self,
        derived_object_id: &str,
    ) -> StorageResult<Option<DerivedObjectSearchResult>> {
        let conn = db::connect(&self.config)?;
        let sql = format!(
            "SELECT {} FROM {OBJECT_FROM} WHERE d.derived_object_id = :object_id",
            object_projection_with_timestamp("d.artifact_id", "CASE WHEN d.artifact_id IS NOT NULL THEN COALESCE(a.ended_at, a.started_at, a.created_at_source, a.captured_at, d.valid_from, d.created_at) ELSE COALESCE((SELECT MAX(COALESCE(sa.ended_at, sa.started_at, sa.captured_at)) FROM oa_object_support s JOIN oa_artifact sa ON sa.artifact_id = s.artifact_id WHERE s.derived_object_id = d.derived_object_id), d.created_at) END"),
        );
        super::optional_row(&conn, &sql, &[&derived_object_id], "load derived object")?
            .map(|row| decode_object(&row, None, None))
            .transpose()
    }
}

impl CrossArtifactReadStore for OracleRetrievalReadStore {
    fn find_related_by_candidate_keys(
        &self,
        exclude_artifact_id: Option<&str>,
        exclude_object_id: Option<&str>,
        candidate_keys: &[String],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        if limit == 0 || candidate_keys.is_empty() {
            return Ok(Vec::new());
        }
        let row_limit = sql_limit(limit)?;
        let mut keys: Vec<&String> = candidate_keys.iter().collect();
        keys.sort_unstable();
        keys.dedup();

        let conn = db::connect(&self.config)?;
        let mut results = Vec::new();
        for chunk in keys.chunks(IN_LIST_CHUNK) {
            let names: Vec<String> = (0..chunk.len()).map(|index| format!("k{index}")).collect();
            let placeholders = names
                .iter()
                .map(|name| format!(":{name}"))
                .collect::<Vec<_>>()
                .join(", ");
            let mut binds: Vec<(&str, &dyn ToDbValue)> = names
                .iter()
                .zip(chunk)
                .map(|(name, key)| (name.as_str(), *key as &dyn ToDbValue))
                .collect();
            binds.push(("excluded_object", &exclude_object_id));
            binds.push(("row_limit", &row_limit));

            let matching =
                format!("{ACTIVE} AND {OBJECT_EXCLUSION} AND d.candidate_key IN ({placeholders})");
            let sql = if exclude_artifact_id.is_some() {
                binds.push(("excluded_artifact", &exclude_artifact_id));
                // Support can have multiple origins per object and artifact. Deduplicate
                // their IDs before joining back to fetch the object's CLOB body.
                format!(
                    "WITH matched AS (
                         SELECT d.derived_object_id, d.artifact_id FROM oa_derived_object d
                         WHERE {matching}
                     ), related AS (
                         SELECT derived_object_id, artifact_id FROM matched
                         WHERE artifact_id <> :excluded_artifact
                         UNION ALL
                         SELECT m.derived_object_id, s.artifact_id
                         FROM matched m JOIN oa_object_support s ON s.derived_object_id = m.derived_object_id
                         WHERE m.artifact_id IS NULL AND s.artifact_id <> :excluded_artifact
                         GROUP BY m.derived_object_id, s.artifact_id
                     )
                     SELECT {} FROM related r
                     JOIN oa_derived_object d ON d.derived_object_id = r.derived_object_id
                     JOIN oa_artifact a ON a.artifact_id = r.artifact_id
                     ORDER BY d.candidate_key, d.derived_object_id, r.artifact_id
                     FETCH FIRST :row_limit ROWS ONLY",
                    object_projection("r.artifact_id"),
                )
            } else {
                format!(
                    "SELECT {} FROM {OBJECT_FROM} WHERE {matching}
                     ORDER BY d.candidate_key, d.derived_object_id
                     FETCH FIRST :row_limit ROWS ONLY",
                    object_projection("d.artifact_id"),
                )
            };
            results.extend(query(
                &conn,
                &sql,
                &binds,
                "find related candidate keys",
                |row| decode_object(row, None, None),
            )?);
        }
        if keys.len() > IN_LIST_CHUNK {
            results.sort_by(|left, right| {
                left.candidate_key
                    .cmp(&right.candidate_key)
                    .then_with(|| left.derived_object_id.cmp(&right.derived_object_id))
                    .then_with(|| left.artifact_id.cmp(&right.artifact_id))
            });
            results.truncate(limit);
        }
        Ok(results)
    }

    fn find_related_by_embedding(
        &self,
        exclude_artifact_id: Option<&str>,
        exclude_object_id: Option<&str>,
        derived_object_type: DerivedObjectType,
        query_embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<DerivedObjectSearchResult>> {
        if limit == 0 || query_embedding.is_empty() {
            return Ok(Vec::new());
        }
        let limit = sql_limit(limit)?;
        let vector = Vector::Dense(VectorData::Float32(query_embedding.to_vec()));
        let sql = format!(
            "SELECT {}, {DISTANCE} AS distance
             FROM {OBJECT_FROM} {EMBEDDING_JOIN}
             WHERE {ACTIVE} AND d.derived_object_type = :object_type
               AND {ARTIFACT_EXCLUSION} AND {OBJECT_EXCLUSION}
             ORDER BY distance, d.derived_object_id FETCH FIRST :row_limit ROWS ONLY",
            object_projection("d.artifact_id"),
        );
        let conn = db::connect(&self.config)?;
        query(
            &conn,
            &sql,
            &[
                ("vec", &vector),
                ("object_type", &derived_object_type.as_str()),
                ("excluded_artifact", &exclude_artifact_id),
                ("excluded_object", &exclude_object_id),
                ("row_limit", &limit),
            ],
            "find related Oracle vectors",
            decode_similarity,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{oracle_text_query, search_tokens};

    #[test]
    fn oracle_text_queries_escape_and_deduplicate_tokens() {
        for (input, expected) in [
            ("Kristin Lavransdatter", Some("{kristin} , {lavransdatter}")),
            (
                "OR AND NOT about near",
                Some("{or} , {and} , {not} , {about} , {near}"),
            ),
            ("---", None),
            ("   ", None),
            ("", None),
            ("C++ / Rust!", Some("{c} , {rust}")),
            ("Rust rust RUST c C", Some("{rust} , {c}")),
            (r"{OR} \ & | ~ % _", Some("{or}")),
        ] {
            assert_eq!(oracle_text_query(input).as_deref(), expected, "{input}");
        }
    }

    #[test]
    fn oracle_text_queries_bound_bytes_and_preserve_complete_tokens() {
        for input in [
            "a".repeat(10000),
            "界".repeat(10000),
            (0..2000).map(|i| format!("word{i} ")).collect::<String>(),
        ] {
            let expression = oracle_text_query(&input).unwrap();
            assert!(expression.len() <= 3800);
            let mut seen = std::collections::HashSet::new();
            for term in expression.split(" , ") {
                let token = term.strip_prefix('{').unwrap().strip_suffix('}').unwrap();
                assert!(!token.is_empty());
                assert!(token.chars().all(char::is_alphanumeric));
                assert!(seen.insert(token));
            }
        }
        assert_eq!(
            oracle_text_query(&"a".repeat(10000)),
            Some(format!("{{{}}}", "a".repeat(3796)))
        );
    }

    #[test]
    fn search_tokens_respect_the_oracle_json_bind_byte_budget() {
        let oversized = "界".repeat(2000);
        let serialized = search_tokens(&format!("{oversized} overflow"));
        assert_eq!(serialized.len(), 3799);
        let tokens: Vec<String> = serde_json::from_str(&serialized).unwrap();
        assert_eq!(tokens, ["界".repeat(1265)]);

        let large = "é".repeat(1893);
        let serialized = search_tokens(&format!("A a {large} overflow 中"));
        assert!(serialized.len() <= 3800);
        let tokens: Vec<String> = serde_json::from_str(&serialized).unwrap();
        assert_eq!(tokens, ["a".to_string(), large, "中".to_string()]);
    }
}
