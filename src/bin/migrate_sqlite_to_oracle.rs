#![deny(warnings)]

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, Write};
use std::path::PathBuf;

use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, NaiveDateTime};
use clap::Parser;
use open_archive::config::{
    expand_home_path, AppConfig, OracleConfig, QdrantConfig, VectorStoreConfig,
};
use open_archive::qdrant_sidecar::{ensure_managed_qdrant, ManagedQdrantHandle};
use oracledb::{Connection, ToDbValue, Vector, VectorData};
use reqwest::blocking::Client;
use rusqlite::{Connection as Sqlite, OpenFlags};
use serde::Deserialize;
use serde_json::{json, Value};

const BYTE_BUDGET: usize = 512 * 1024;
const EMBEDDINGS: &str = "oa_derived_object_embedding";

#[derive(Parser)]
#[command(about = "Copy an OpenArchive SQLite and Qdrant archive to Oracle")]
struct Args {
    #[arg(long, default_value = "~/.open_archive/open_archive.db", value_parser = expand_home_path)]
    sqlite_path: PathBuf,
    #[arg(long, default_value = "http://127.0.0.1:6333")]
    qdrant_url: String,
    #[arg(long, default_value = "open_archive")]
    qdrant_collection: String,
    #[arg(long)]
    manage_qdrant: bool,
    #[arg(long)]
    target_storage_provider: Option<String>,
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..))]
    batch_size: u32,
    #[arg(long)]
    resume: bool,
    #[arg(long)]
    skip_vectors: bool,
    #[arg(long, conflicts_with = "verify_only")]
    dry_run: bool,
    #[arg(long)]
    verify_only: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Text,
    Clob,
    Integer,
    Double,
    Timestamp,
}

struct Table {
    name: &'static str,
    columns: &'static [(&'static str, Kind)],
    key_len: usize,
    parent: Option<&'static str>,
}

macro_rules! table {
    ($name:ident, $key_len:literal, $parent:expr; $($column:ident : $kind:ident),+ $(,)?) => {
        Table {
            name: stringify!($name),
            columns: &[$((stringify!($column), Kind::$kind)),+],
            key_len: $key_len,
            parent: $parent,
        }
    };
}

const TABLES: &[Table] = &[
    table!(oa_object_ref, 1, None;
        object_id: Text, object_kind: Text, storage_provider: Text,
        storage_key: Text, mime_type: Text, size_bytes: Integer,
        sha256: Text, created_at: Timestamp,
    ),
    table!(oa_import, 1, None;
        import_id: Text, source_type: Text, import_status: Text,
        payload_object_id: Text, source_filename: Text, source_content_hash: Text,
        conversation_count_detected: Integer, conversation_count_imported: Integer, conversation_count_failed: Integer,
        created_at: Timestamp, completed_at: Timestamp, error_message: Clob,
    ),
    table!(oa_artifact, 1, None;
        artifact_id: Text, import_id: Text, artifact_class: Text,
        source_type: Text, artifact_status: Text, enrichment_status: Text,
        source_conversation_key: Text, source_conversation_hash: Text, session_key: Text,
        title: Text, created_at_source: Timestamp, captured_at: Timestamp,
        started_at: Timestamp, ended_at: Timestamp, primary_language: Text,
        content_hash_version: Text, content_facets_json: Clob, normalization_version: Text,
        error_message: Clob,
    ),
    table!(oa_conversation_participant, 1, None;
        participant_id: Text, artifact_id: Text, participant_role: Text,
        display_name: Text, provider_name: Text, model_name: Text,
        source_participant_key: Text, sequence_no: Integer, created_at: Timestamp,
    ),
    table!(oa_segment, 1, Some("parent_segment_id");
        segment_id: Text, artifact_id: Text, participant_id: Text,
        segment_type: Text, source_segment_key: Text, parent_segment_id: Text,
        sequence_no: Integer, created_at_source: Timestamp, text_content: Clob,
        text_content_hash: Text, locator_json: Clob, visibility_status: Text,
        unsupported_content_json: Clob, created_at: Timestamp,
    ),
    table!(oa_enrichment_job, 1, Some("spawned_by_job_id");
        job_id: Text, artifact_id: Text, job_type: Text,
        job_status: Text, attempt_count: Integer, max_attempts: Integer,
        priority_no: Integer, claimed_by: Text, claimed_at: Timestamp,
        available_at: Timestamp, payload_json: Clob, last_error_message: Clob,
        created_at: Timestamp, completed_at: Timestamp, enrichment_tier: Text,
        spawned_by_job_id: Text, required_capabilities: Text,
    ),
    table!(oa_derivation_run, 1, None;
        derivation_run_id: Text, artifact_id: Text, job_id: Text,
        run_type: Text, pipeline_name: Text, pipeline_version: Text,
        provider_name: Text, model_name: Text, prompt_version: Text,
        run_status: Text, input_scope_type: Text, input_scope_json: Clob,
        started_at: Timestamp, completed_at: Timestamp, error_message: Clob,
    ),
    table!(oa_derived_object, 1, None;
        derived_object_id: Text, artifact_id: Text, derivation_run_id: Text,
        derived_object_type: Text, origin_kind: Text, object_status: Text,
        confidence_score: Double, confidence_label: Text, scope_type: Text,
        scope_id: Text, title: Text, body_text: Clob,
        object_json: Clob, valid_from: Timestamp, valid_to: Timestamp,
        created_at: Timestamp,
    ),
    table!(oa_object_support, 1, None;
        support_id: Text, derived_object_id: Text, artifact_id: Text,
        derivation_run_id: Text, segment_id: Text, origin_kind: Text,
        created_at: Timestamp,
    ),
    table!(oa_archive_link, 1, None;
        archive_link_id: Text, source_object_id: Text, target_object_id: Text,
        link_type: Text, predicate: Text, confidence_score: Double,
        rationale: Clob, origin_kind: Text, contributed_by: Text,
        valid_from: Timestamp, valid_to: Timestamp, invalidated_at: Timestamp,
        created_at: Timestamp,
    ),
    table!(oa_link_support, 1, None;
        link_support_id: Text, archive_link_id: Text, artifact_id: Text,
        derivation_run_id: Text, origin_kind: Text, created_at: Timestamp,
    ),
    table!(oa_artifact_extraction_result, 1, None;
        extraction_result_id: Text, artifact_id: Text, job_id: Text,
        pipeline_name: Text, pipeline_version: Text, result_json: Clob,
        created_at: Timestamp,
    ),
    table!(oa_reconciliation_decision, 1, None;
        reconciliation_decision_id: Text, artifact_id: Text, job_id: Text,
        extraction_result_id: Text, pipeline_name: Text, pipeline_version: Text,
        decision_kind: Text, target_kind: Text, target_key: Text,
        matched_object_id: Text, rationale: Clob, decision_json: Clob,
        created_at: Timestamp,
    ),
    table!(oa_enrichment_batch, 1, None;
        provider_batch_id: Text, provider_name: Text, stage_name: Text,
        phase_name: Text, owner_worker_id: Text, batch_status: Text,
        context_json: Clob, submitted_at: Timestamp, completed_at: Timestamp,
        last_error_message: Clob,
    ),
    table!(oa_enrichment_batch_job, 2, None;
        provider_batch_id: Text, job_id: Text, job_order: Integer,
    ),
    table!(oa_review_decision, 1, None;
        review_decision_id: Text, item_id: Text, item_kind: Text,
        artifact_id: Text, derived_object_id: Text, decision_status: Text,
        note_text: Clob, decided_by: Text, created_at: Timestamp,
    ),
    table!(oa_artifact_note_property, 1, None;
        artifact_note_property_id: Text, artifact_id: Text, property_key: Text,
        value_kind: Text, value_text: Clob, value_json: Clob,
        sequence_no: Integer, created_at: Timestamp,
    ),
    table!(oa_artifact_note_tag, 1, None;
        artifact_note_tag_id: Text, artifact_id: Text, raw_tag: Text,
        normalized_tag: Text, tag_path: Text, source_kind: Text,
        sequence_no: Integer, created_at: Timestamp,
    ),
    table!(oa_artifact_note_alias, 1, None;
        artifact_note_alias_id: Text, artifact_id: Text, alias_text: Text,
        normalized_alias: Text, sequence_no: Integer, created_at: Timestamp,
    ),
    table!(oa_artifact_note_link, 1, None;
        artifact_note_link_id: Text, artifact_id: Text, source_segment_id: Text,
        link_kind: Text, target_kind: Text, raw_target: Text,
        normalized_target: Text, display_text: Text, target_path: Text,
        target_heading: Text, target_block: Text, external_url: Text,
        resolved_artifact_id: Text, resolution_status: Text, locator_json: Clob,
        sequence_no: Integer, created_at: Timestamp,
    ),
    table!(oa_artifact_link, 1, None;
        artifact_link_id: Text, source_artifact_id: Text, target_artifact_id: Text,
        link_type: Text, link_value: Text, created_at: Timestamp,
    ),
];

fn normalize_timestamp_for_oracle(raw: &str) -> Result<String> {
    const FORMAT: &str = "%Y-%m-%dT%H:%M:%S%.9f%:z";
    if let Ok(timestamp) = DateTime::parse_from_rfc3339(raw) {
        let offset_secs = timestamp.offset().local_minus_utc();
        // Oracle TIMESTAMP WITH TIME ZONE rejects offsets outside -12:00..=+14:00 (ORA-01874).
        if !(-12 * 3600..=14 * 3600).contains(&offset_secs) {
            return Ok(timestamp.to_utc().format(FORMAT).to_string());
        }
        return Ok(timestamp.format(FORMAT).to_string());
    }
    let timestamp = NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f")
        .with_context(|| format!("invalid timestamp {raw:?}"))?;
    Ok(timestamp.and_utc().format(FORMAT).to_string())
}

type Key = Vec<String>;

fn topological_order(graph: &[(String, Option<String>)]) -> Result<Vec<usize>> {
    let index: HashMap<_, _> = graph
        .iter()
        .enumerate()
        .map(|(i, (id, _))| (id, i))
        .collect();
    ensure!(index.len() == graph.len(), "duplicate IDs in parent graph");
    let mut children = vec![Vec::new(); graph.len()];
    let mut ready = VecDeque::new();
    for (i, (id, parent)) in graph.iter().enumerate() {
        if let Some(parent) = parent {
            let parent_index = index
                .get(parent)
                .with_context(|| format!("{id:?} references missing parent {parent:?}"))?;
            children[*parent_index].push(i);
        } else {
            ready.push_back(i);
        }
    }

    let mut ordered = Vec::with_capacity(graph.len());
    while let Some(i) = ready.pop_front() {
        ordered.push(i);
        ready.extend(children[i].iter().copied());
    }
    ensure!(ordered.len() == graph.len(), "cycle in parent graph");
    Ok(ordered)
}

enum Cell {
    Text(Option<String>),
    Integer(Option<i64>),
    Double(Option<f64>),
    EmptyClob,
}

impl Cell {
    fn bind(&self) -> Option<&dyn ToDbValue> {
        match self {
            Self::Text(value) => Some(value),
            Self::Integer(value) => Some(value),
            Self::Double(value) => Some(value),
            Self::EmptyClob => None,
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Self::Text(Some(value)) => value.len() + 8,
            _ => 8,
        }
    }
}

fn read_cells(row: &rusqlite::Row<'_>, table: &Table, rewrite: Option<&str>) -> Result<Vec<Cell>> {
    table
        .columns
        .iter()
        .enumerate()
        .map(|(i, &(column, kind))| {
            let result = match kind {
                Kind::Timestamp => Cell::Text(
                    row.get::<_, Option<String>>(i)?
                        .as_deref()
                        .map(normalize_timestamp_for_oracle)
                        .transpose()
                        .with_context(|| format!("{}.{}", table.name, column))?,
                ),
                Kind::Integer => Cell::Integer(row.get(i)?),
                Kind::Double => Cell::Double(row.get(i)?),
                Kind::Clob | Kind::Text => {
                    let value = match rewrite {
                        Some(provider) if column == "storage_provider" => Some(provider.to_owned()),
                        _ => row.get::<_, Option<String>>(i)?,
                    };
                    if kind == Kind::Clob && value.as_deref() == Some("") {
                        Cell::EmptyClob
                    } else {
                        Cell::Text(value)
                    }
                }
            };
            Ok(result)
        })
        .collect()
}

fn column_list(columns: &[(&str, Kind)]) -> String {
    columns
        .iter()
        .map(|&(name, _)| name)
        .collect::<Vec<_>>()
        .join(", ")
}

fn insert_sql(table: &Table, row: &[Cell]) -> String {
    let mut bind = 0;
    let values = table
        .columns
        .iter()
        .zip(row)
        .map(|(&(_, kind), cell)| {
            if matches!(cell, Cell::EmptyClob) {
                return "EMPTY_CLOB()".to_owned();
            }
            bind += 1;
            if kind == Kind::Timestamp {
                format!("TO_TIMESTAMP_TZ(:{bind}, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9TZH:TZM')")
            } else {
                // Direct character binds to CLOB columns support values beyond VARCHAR2's SQL limit.
                format!(":{bind}")
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "INSERT INTO {} ({}) VALUES ({values})",
        table.name,
        column_list(table.columns)
    )
}

fn batch_full(len: usize, bytes: usize, next_bytes: usize, limit: usize) -> bool {
    len > 0 && (len >= limit || bytes.saturating_add(next_bytes) > BYTE_BUDGET)
}

fn execute_batch(conn: &Connection, sql: &str, rows: &[&[&dyn ToDbValue]]) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    if let Err(error) = conn.execute_batch(sql, rows) {
        if let Err(rollback) = conn.rollback() {
            eprintln!("Oracle rollback failed: {rollback}");
        }
        return Err(error.into());
    }
    conn.commit().context("commit Oracle batch")
}

fn flush_rows(conn: &Connection, table: &Table, rows: &mut Vec<Vec<Cell>>) -> Result<()> {
    if let Some(first) = rows.first() {
        let params: Vec<Vec<_>> = rows
            .iter()
            .map(|row| row.iter().filter_map(Cell::bind).collect())
            .collect();
        let binds: Vec<_> = params.iter().map(Vec::as_slice).collect();
        execute_batch(conn, &insert_sql(table, first), &binds)?;
        rows.clear();
    }
    Ok(())
}

fn load_oracle_keys(conn: &Connection, table: &Table) -> Result<HashSet<Key>> {
    let sql = format!(
        "SELECT {} FROM {}",
        column_list(&table.columns[..table.key_len]),
        table.name
    );
    conn.statement(&sql)?
        .fetch_array_size(1000)
        .build()?
        .query(&[])?
        .map(|row| {
            let row = row?;
            (0..table.key_len).map(|i| row.get::<String>(i)).collect()
        })
        .collect::<std::result::Result<_, oracledb::Error>>()
        .map_err(Into::into)
}

fn sqlite_key(row: &rusqlite::Row<'_>, len: usize) -> rusqlite::Result<Key> {
    (0..len).map(|i| row.get(i)).collect()
}

fn visit_source_rows(
    source: &Sqlite,
    table: &Table,
    mut visit: impl FnMut(&rusqlite::Row<'_>) -> Result<()>,
) -> Result<()> {
    let select = format!("SELECT {} FROM {}", column_list(table.columns), table.name);
    if let Some(parent) = table.parent {
        let id = table.columns[0].0;
        let graph = source
            .prepare(&format!("SELECT {id}, {parent} FROM {}", table.name))?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let order = topological_order(&graph)?;
        let mut statement = source.prepare(&format!("{select} WHERE {id} = ?1"))?;
        for i in order {
            let mut rows = statement.query([&graph[i].0])?;
            visit(
                rows.next()?
                    .context("source row disappeared from snapshot")?,
            )?;
        }
    } else {
        let mut statement = source.prepare(&select)?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            visit(row)?;
        }
    }
    Ok(())
}

fn progress(name: &str, done: usize, total: usize) -> io::Result<()> {
    let mut out = io::stdout().lock();
    writeln!(out, "migrating {name}: {done}/{total}")?;
    out.flush()
}

fn copy_table(
    source: &Sqlite,
    conn: &Connection,
    table: &Table,
    total: usize,
    existing_count: usize,
    args: &Args,
) -> Result<()> {
    let existing = if args.resume && existing_count != 0 {
        if table.name == "oa_object_ref" {
            if let Some(target_provider) = args.target_storage_provider.as_deref() {
                let mismatched: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM oa_object_ref WHERE storage_provider <> :1",
                        &[&target_provider],
                    )
                    .and_then(|row| row.get(0))
                    .context("check existing oa_object_ref storage_provider before resume")?;
                ensure!(
                    mismatched == 0,
                    "cannot --resume with --target-storage-provider={target_provider:?}: {mismatched} existing oa_object_ref row(s) have a different storage_provider"
                );
            }
        }
        load_oracle_keys(conn, table)?
    } else {
        HashSet::new()
    };
    let mut batch = Vec::<Vec<Cell>>::new();
    let mut bytes = 0;
    let mut done = 0;
    let mut skipped = 0;
    progress(table.name, done, total)?;
    visit_source_rows(source, table, |row| {
        if !existing.is_empty() && existing.contains(&sqlite_key(row, table.key_len)?) {
            skipped += 1;
            done += 1;
            return Ok(());
        }
        let cells = read_cells(row, table, args.target_storage_provider.as_deref())?;
        let row_bytes = cells.iter().map(Cell::bytes).sum();
        let different_empty_clobs = batch.first().is_some_and(|first| {
            first
                .iter()
                .zip(&cells)
                .any(|(a, b)| a.bind().is_none() != b.bind().is_none())
        });
        if batch_full(batch.len(), bytes, row_bytes, args.batch_size as usize)
            || different_empty_clobs
        {
            flush_rows(conn, table, &mut batch)?;
            progress(table.name, done, total)?;
            bytes = 0;
        }
        batch.push(cells);
        bytes += row_bytes;
        done += 1;
        Ok(())
    })?;
    flush_rows(conn, table, &mut batch)?;
    if total != 0 {
        progress(table.name, done, total)?;
    }
    if skipped != 0 {
        println!("{}: {skipped} existing primary keys skipped", table.name);
    }
    Ok(())
}

const MERGE_EMBEDDING: &str = "
    MERGE INTO oa_derived_object_embedding t
    USING (
        SELECT :1 derived_object_id, :2 artifact_id, :3 scope_type,
               :4 derived_object_type, :5 embedding_provider, :6 embedding_model,
               :7 content_text_hash, :8 embedding
        FROM dual
    ) s ON (t.derived_object_id = s.derived_object_id)
    WHEN MATCHED THEN UPDATE SET
        t.artifact_id = s.artifact_id, t.scope_type = s.scope_type,
        t.derived_object_type = s.derived_object_type,
        t.embedding_provider = s.embedding_provider, t.embedding_model = s.embedding_model,
        t.content_text_hash = s.content_text_hash, t.embedding = s.embedding,
        t.updated_at = SYSTIMESTAMP
    WHEN NOT MATCHED THEN INSERT
        (derived_object_id, artifact_id, scope_type, derived_object_type,
         embedding_provider, embedding_model, content_text_hash, embedding)
    VALUES (s.derived_object_id, s.artifact_id, s.scope_type, s.derived_object_type,
            s.embedding_provider, s.embedding_model, s.content_text_hash, s.embedding)";

#[derive(Deserialize)]
struct ScrollResponse {
    result: ScrollPage,
}

#[derive(Deserialize)]
struct ScrollPage {
    points: Vec<Point>,
    next_page_offset: Option<Value>,
}

#[derive(Deserialize)]
struct Point {
    // Decode the ID first so even a stale orphan with incomplete metadata can be skipped.
    payload: Value,
    vector: Value,
}

#[derive(Deserialize)]
struct EmbeddingPayload {
    derived_object_id: String,
    artifact_id: Option<String>,
    scope_type: String,
    derived_object_type: String,
    embedding_provider: String,
    embedding_model: String,
    content_text_hash: String,
}

impl Point {
    fn derived_object_id(&self) -> Result<&str> {
        self.payload["derived_object_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .context("Qdrant point is missing payload.derived_object_id")
    }

    fn into_embedding(self) -> Result<(EmbeddingPayload, Vector)> {
        let payload = serde_json::from_value(self.payload).context("decode Qdrant payload")?;
        let vector: Vec<f32> =
            serde_json::from_value(self.vector).context("decode dense Qdrant vector")?;
        ensure!(
            !vector.is_empty() && vector.iter().all(|value| value.is_finite()),
            "Qdrant vector is empty or contains a non-finite FLOAT32 value"
        );
        Ok((payload, Vector::Dense(VectorData::Float32(vector))))
    }
}

fn upsert_embeddings(conn: &Connection, embeddings: &[(EmbeddingPayload, Vector)]) -> Result<()> {
    let params: Vec<[&dyn ToDbValue; 8]> = embeddings
        .iter()
        .map(|(payload, vector)| {
            [
                &payload.derived_object_id as &dyn ToDbValue,
                &payload.artifact_id,
                &payload.scope_type,
                &payload.derived_object_type,
                &payload.embedding_provider,
                &payload.embedding_model,
                &payload.content_text_hash,
                vector,
            ]
        })
        .collect();
    let binds: Vec<_> = params.iter().map(|row| row.as_slice()).collect();
    execute_batch(conn, MERGE_EMBEDDING, &binds)
}

struct Qdrant {
    client: Client,
    scroll_url: reqwest::Url,
    _sidecar: Option<ManagedQdrantHandle>,
}

impl Qdrant {
    fn connect(args: &Args) -> Result<Self> {
        let mut config = QdrantConfig::from_env()?;
        config.url.clone_from(&args.qdrant_url);
        config.collection_name.clone_from(&args.qdrant_collection);
        let client = Client::builder().timeout(config.request_timeout).build()?;
        let mut sidecar = None;
        if args.manage_qdrant {
            let healthy = ["readyz", "healthz"].iter().any(|endpoint| {
                client
                    .get(format!("{}/{endpoint}", config.url.trim_end_matches('/')))
                    .send()
                    .is_ok_and(|response| response.status().is_success())
            });
            if !healthy {
                config.managed.enabled = true;
                let mut app = AppConfig::load()?;
                if let VectorStoreConfig::Qdrant(configured) = &app.vector_store {
                    config.managed = configured.managed.clone();
                    config.managed.enabled = true;
                }
                app.vector_store = VectorStoreConfig::Qdrant(Box::new(config.clone()));
                sidecar = ensure_managed_qdrant(&mut app)?;
                if let VectorStoreConfig::Qdrant(runtime) = app.vector_store {
                    config = *runtime;
                }
            }
        }
        let mut scroll_url = reqwest::Url::parse(&config.url).context("invalid Qdrant URL")?;
        scroll_url
            .path_segments_mut()
            .map_err(|()| anyhow::anyhow!("Qdrant URL cannot be a base URL"))?
            .pop_if_empty()
            .extend(["collections", &config.collection_name, "points", "scroll"]);
        Ok(Self {
            client,
            scroll_url,
            _sidecar: sidecar,
        })
    }

    fn page(&self, limit: u32, offset: Option<&Value>) -> Result<ScrollPage> {
        let mut request = json!({"limit": limit, "with_payload": true, "with_vector": true});
        if let Some(offset) = offset {
            request["offset"] = offset.clone();
        }
        let response: ScrollResponse = self
            .client
            .post(self.scroll_url.clone())
            .json(&request)
            .send()?
            .error_for_status()?
            .json()?;
        Ok(response.result)
    }
}

struct VectorCounts {
    expected: usize,
    active_embeddable: usize,
}

fn scroll_vectors(
    source: &Sqlite,
    target: Option<&Connection>,
    mut fetch_page: impl FnMut(Option<&Value>) -> Result<ScrollPage>,
) -> Result<VectorCounts> {
    let mut statement = source.prepare(
        "SELECT derived_object_id, object_status, title, body_text FROM oa_derived_object",
    )?;
    let mut rows = statement.query([])?;
    let mut ids = HashSet::new();
    let mut active_embeddable = 0;
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let status: String = row.get(1)?;
        let title: Option<String> = row.get(2)?;
        let body: Option<String> = row.get(3)?;
        if status == "active"
            && [title, body]
                .iter()
                .flatten()
                .any(|text| !text.trim().is_empty())
        {
            active_embeddable += 1;
        }
        ids.insert(id);
    }

    let mut offsets = HashSet::new();
    let mut seen = HashSet::new();
    let mut orphan_count = 0;
    let mut offset = None;
    loop {
        let page = fetch_page(offset.as_ref()).context("scroll Qdrant collection")?;
        let mut embeddings = Vec::new();
        for point in page.points {
            let id = point.derived_object_id()?;
            if !ids.contains(id) {
                orphan_count += 1;
                continue;
            }
            ensure!(
                seen.insert(id.to_owned()),
                "duplicate Qdrant derived_object_id {id:?}"
            );
            let embedding = point.into_embedding()?;
            if target.is_some() {
                embeddings.push(embedding);
            }
        }
        if let Some(conn) = target {
            for chunk in embeddings.chunks(100) {
                upsert_embeddings(conn, chunk).context("upsert Oracle embeddings")?;
            }
            let mut out = io::stdout().lock();
            writeln!(out, "migrating {EMBEDDINGS}: {} vectors", seen.len())?;
            out.flush()?;
        }
        let Some(next) = page.next_page_offset else {
            break;
        };
        ensure!(
            next.is_u64() || next.is_string(),
            "invalid Qdrant scroll offset {next}"
        );
        ensure!(
            offsets.insert(next.clone()),
            "Qdrant scroll repeated offset {next}"
        );
        offset = Some(next);
    }
    println!(
        "Qdrant: {} non-orphan vectors, {orphan_count} orphan points skipped",
        seen.len()
    );
    Ok(VectorCounts {
        expected: seen.len(),
        active_embeddable,
    })
}

fn oracle_tables(conn: &Connection) -> Result<HashSet<String>> {
    let mut tables = HashSet::new();
    for row in conn.query("SELECT LOWER(table_name) FROM user_tables", &[])? {
        tables.insert(row?.get(0)?);
    }
    Ok(tables)
}

fn oracle_counts(
    conn: &Connection,
    tables: &HashSet<String>,
    include_vectors: bool,
) -> Result<HashMap<String, usize>> {
    let sql = TABLES
        .iter()
        .map(|table| table.name)
        .chain(include_vectors.then_some(EMBEDDINGS))
        .filter(|name| tables.contains(*name))
        .map(|name| format!("SELECT '{name}', COUNT(*) FROM {name}"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let mut counts = HashMap::new();
    if !sql.is_empty() {
        for row in conn
            .statement(&sql)?
            .prefetch_rows(32)
            .build()?
            .query(&[])?
        {
            let row = row?;
            counts.insert(row.get(0)?, row.get(1)?);
        }
    }
    Ok(counts)
}

fn print_counts(
    source: &[usize],
    target: &HashMap<String, usize>,
    vectors: Option<&VectorCounts>,
) -> bool {
    println!("{:<32} {:>10} {:>10}", "Table", "Source", "Oracle");
    let mut counts_match = true;
    for (name, count) in TABLES
        .iter()
        .map(|table| table.name)
        .zip(source.iter().copied())
        .chain(vectors.map(|vectors| (EMBEDDINGS, vectors.expected)))
    {
        let oracle = target.get(name).copied();
        counts_match &= oracle == Some(count);
        let target_count = oracle.map_or_else(|| "missing".to_owned(), |n| n.to_string());
        println!("{name:<32} {count:>10} {target_count:>10}");
    }
    if let Some(vectors) = vectors {
        println!(
            "Active embeddable SQLite objects: {}",
            vectors.active_embeddable
        );
        counts_match &= target
            .get(EMBEDDINGS)
            .is_some_and(|&count| count >= vectors.active_embeddable);
    }
    counts_match
}

fn reject_nonempty(counts: &HashMap<String, usize>, resume: bool) -> Result<()> {
    if !resume {
        let nonempty: Vec<_> = TABLES
            .iter()
            .filter(|table| counts.get(table.name).is_some_and(|&count| count != 0))
            .map(|table| table.name)
            .collect();
        ensure!(nonempty.is_empty(), "Oracle target has non-empty tables ({}); rerun with --resume to skip existing primary keys", nonempty.join(", "));
    }
    Ok(())
}

fn dry_run_readiness(
    conn: &Connection,
    counts: &HashMap<String, usize>,
    tables: &HashSet<String>,
    args: &Args,
) -> Result<()> {
    let mut versions = HashSet::<String>::new();
    if tables.contains("oa_schema_migration") {
        for row in conn.query("SELECT version FROM oa_schema_migration", &[])? {
            versions.insert(row?.get(0)?);
        }
    }
    let pending: Vec<_> = ["001", "002"]
        .into_iter()
        .filter(|version| !versions.contains(*version))
        .collect();
    if pending.is_empty() && counts.len() == TABLES.len() + usize::from(!args.skip_vectors) {
        println!("Oracle target schema is present through V002.");
    } else if !pending.is_empty() {
        println!("Oracle migration history is missing versions {}. Write mode applies pending migrations.", pending.join(", "));
    } else {
        bail!("Oracle migration history is current but required tables are missing");
    }
    reject_nonempty(counts, args.resume)
}

fn main() -> Result<()> {
    let args = Args::parse();
    let _ = dotenvy::dotenv();
    let mut source =
        Sqlite::open_with_flags(&args.sqlite_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .with_context(|| format!("open SQLite source {}", args.sqlite_path.display()))?;
    let snapshot = source.transaction()?;
    let source_counts = TABLES
        .iter()
        .map(|table| {
            snapshot
                .query_row(&format!("SELECT COUNT(*) FROM {}", table.name), [], |row| {
                    row.get::<_, usize>(0)
                })
                .with_context(|| format!("count SQLite {}", table.name))
        })
        .collect::<Result<Vec<_>>>()?;

    let config = OracleConfig::from_env()?;
    let conn = open_archive::db::connect(&config)?;
    let tables = oracle_tables(&conn)?;
    let counts = oracle_counts(&conn, &tables, !args.skip_vectors)?;
    let write = !args.dry_run && !args.verify_only;
    if write {
        reject_nonempty(&counts, args.resume)?;
    }
    let qdrant = if args.skip_vectors {
        None
    } else {
        Some(Qdrant::connect(&args)?)
    };

    if write {
        drop(conn);
        open_archive::migrations::oracle::migrate(&config).context("apply Oracle migrations")?;
        let conn = open_archive::db::connect(&config)?;
        let tables = oracle_tables(&conn)?;
        let counts = oracle_counts(&conn, &tables, !args.skip_vectors)?;
        ensure!(
            counts.len() == TABLES.len() + usize::from(!args.skip_vectors),
            "Oracle migrations left required tables missing"
        );
        reject_nonempty(&counts, args.resume)?;
        for (table, &total) in TABLES.iter().zip(&source_counts) {
            copy_table(&snapshot, &conn, table, total, counts[table.name], &args)
                .with_context(|| format!("copy {}", table.name))?;
        }
        let vectors = qdrant
            .as_ref()
            .map(|qdrant| {
                scroll_vectors(&snapshot, Some(&conn), |offset| {
                    qdrant.page(args.batch_size, offset)
                })
            })
            .transpose()?;
        let counts = oracle_counts(&conn, &tables, !args.skip_vectors)?;
        ensure!(
            print_counts(&source_counts, &counts, vectors.as_ref()),
            "Oracle migration parity verification failed"
        );
    } else {
        let vectors = qdrant
            .as_ref()
            .map(|qdrant| {
                scroll_vectors(&snapshot, None, |offset| {
                    qdrant.page(args.batch_size, offset)
                })
            })
            .transpose()?;
        let matches = print_counts(&source_counts, &counts, vectors.as_ref());
        if args.dry_run {
            dry_run_readiness(&conn, &counts, &tables, &args)?;
        } else {
            ensure!(matches, "Oracle migration parity verification failed");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SQLITE_V1: &str = include_str!("../../sql/sqlite/migrations/V001__current_schema.sql");
    const SQLITE_V2: &str = include_str!("../../sql/sqlite/migrations/V002__living_dossiers.sql");
    const ORACLE_V1: &str = include_str!("../../sql/oracle/migrations/V001__current_schema.sql");

    #[test]
    fn normalizes_timestamps_without_losing_offsets_or_nanoseconds() {
        for (input, expected) in [
            (
                "2026-01-02T03:04:05Z",
                "2026-01-02T03:04:05.000000000+00:00",
            ),
            (
                "2026-01-02T03:04:05.123456789+00:00",
                "2026-01-02T03:04:05.123456789+00:00",
            ),
            (
                "2026-01-02T03:04:05.01-05:30",
                "2026-01-02T03:04:05.010000000-05:30",
            ),
            (
                "2026-01-02T03:04:05+05:45",
                "2026-01-02T03:04:05.000000000+05:45",
            ),
            (
                "2026-01-02T03:04:05+23:00",
                "2026-01-01T04:04:05.000000000+00:00",
            ),
            ("2026-01-02 03:04:05", "2026-01-02T03:04:05.000000000+00:00"),
            (
                "2026-01-02 03:04:05.000000001",
                "2026-01-02T03:04:05.000000001+00:00",
            ),
        ] {
            assert_eq!(normalize_timestamp_for_oracle(input).unwrap(), expected);
        }
        assert!(normalize_timestamp_for_oracle("2026-02-30 03:04:05").is_err());
        assert!(normalize_timestamp_for_oracle("bad timestamp").is_err());
    }

    #[test]
    fn parent_precedes_children_and_grandchildren() {
        let graph = [
            ("grandchild".into(), Some("child".into())),
            ("child".into(), Some("root".into())),
            ("root".into(), None),
            ("sibling".into(), Some("root".into())),
            ("other".into(), None),
        ];
        assert_eq!(topological_order(&graph).unwrap(), [2, 4, 1, 3, 0]);
        assert!(topological_order(&[]).unwrap().is_empty());
    }

    #[test]
    fn rejects_missing_parents_cycles_and_duplicate_keys() {
        for (graph, message) in [
            (vec![("a".into(), Some("missing".into()))], "missing parent"),
            (vec![("a".into(), Some("a".into()))], "cycle"),
            (
                vec![
                    ("a".into(), Some("b".into())),
                    ("b".into(), Some("a".into())),
                ],
                "cycle",
            ),
            (
                vec![("a".into(), None), ("a".into(), None)],
                "duplicate IDs",
            ),
        ] {
            assert!(topological_order(&graph)
                .unwrap_err()
                .to_string()
                .contains(message));
        }
    }

    #[test]
    fn source_row_visitor_orders_both_self_referencing_tables() {
        let source = Sqlite::open_in_memory().unwrap();
        for table in TABLES.iter().filter(|table| table.parent.is_some()) {
            let key = table.columns[0].0;
            let parent = table.parent.unwrap();
            source
                .execute_batch(&format!(
                    "CREATE TABLE {} ({});
                 INSERT INTO {} ({key}, {parent}) VALUES ('a', 'b'), ('b', 'c'), ('c', NULL);",
                    table.name,
                    column_list(table.columns),
                    table.name
                ))
                .unwrap();
            let mut ids = Vec::new();
            visit_source_rows(&source, table, |row| {
                ids.push(row.get::<_, String>(0)?);
                Ok(())
            })
            .unwrap();
            assert_eq!(ids, ["c", "b", "a"]);
        }
    }

    fn scroll_json(offset: Value) -> Value {
        json!({"result": {"next_page_offset": offset, "points": [{
            "id": "b0e76f63-08d4-4f21-a138-21d66274ff4c",
            "vector": [0.25, -0.5, 1.0],
            "payload": {
                "derived_object_id": "obj_1", "scope_type": "global",
                "derived_object_type": "entity", "embedding_provider": "test-provider",
                "embedding_model": "test-model", "content_text_hash": "abc"
            }
        }]}})
    }

    #[test]
    fn decodes_qdrant_payload_vectors_and_both_offset_types() {
        for offset in [
            json!(42),
            json!("b0e76f63-08d4-4f21-a138-21d66274ff4c"),
            Value::Null,
        ] {
            let response: ScrollResponse =
                serde_json::from_value(scroll_json(offset.clone())).unwrap();
            assert_eq!(
                response.result.next_page_offset,
                (!offset.is_null()).then_some(offset)
            );
            let point = response.result.points.into_iter().next().unwrap();
            assert_eq!(point.derived_object_id().unwrap(), "obj_1");
            let (payload, vector) = point.into_embedding().unwrap();
            assert_eq!(payload.derived_object_id, "obj_1");
            assert_eq!(payload.artifact_id, None);
            assert_eq!(payload.scope_type, "global");
            assert_eq!(payload.derived_object_type, "entity");
            assert_eq!(payload.embedding_provider, "test-provider");
            assert_eq!(payload.embedding_model, "test-model");
            assert_eq!(payload.content_text_hash, "abc");
            let Vector::Dense(VectorData::Float32(values)) = vector else {
                panic!("expected FLOAT32 vector")
            };
            assert_eq!(values, [0.25, -0.5, 1.0]);
        }

        let mut response = scroll_json(Value::Null);
        response["result"]["points"][0]["payload"]["artifact_id"] = json!("artifact_1");
        let response: ScrollResponse = serde_json::from_value(response).unwrap();
        let (payload, _) = response
            .result
            .points
            .into_iter()
            .next()
            .unwrap()
            .into_embedding()
            .unwrap();
        assert_eq!(payload.artifact_id.as_deref(), Some("artifact_1"));
    }

    #[test]
    fn rejects_unusable_qdrant_points() {
        let point = Point {
            payload: Value::Null,
            vector: json!([0.25]),
        };
        assert!(point.derived_object_id().is_err());
        for vector in [json!([]), json!({"named": [0.5]}), json!([1e100])] {
            let mut response = scroll_json(Value::Null);
            response["result"]["points"][0]["vector"] = vector;
            let response: ScrollResponse = serde_json::from_value(response).unwrap();
            assert!(response
                .result
                .points
                .into_iter()
                .next()
                .unwrap()
                .into_embedding()
                .is_err());
        }
    }

    #[test]
    fn scroll_counts_non_orphans_and_passes_the_cursor_to_qdrant() {
        let source = Sqlite::open_in_memory().unwrap();
        source.execute_batch(
            "CREATE TABLE oa_derived_object (derived_object_id, object_status, title, body_text);
             INSERT INTO oa_derived_object VALUES ('obj_1', 'active', NULL, 'body'),
                 ('blank', 'active', '  ', NULL), ('old', 'superseded', 'title', NULL);",
        ).unwrap();

        let mut pages = [
            (None, scroll_json(json!(123))),
            (
                Some(json!(123)),
                json!({"result": {"next_page_offset": null, "points": [
                    {"payload": {"derived_object_id": "deleted"}, "vector": null}
                ]}}),
            ),
        ]
        .into_iter();
        let counts = scroll_vectors(&source, None, |offset| {
            let (expected_offset, response) = pages.next().unwrap();
            assert_eq!(offset, expected_offset.as_ref());
            Ok(serde_json::from_value::<ScrollResponse>(response)?.result)
        })
        .unwrap();
        assert!(pages.next().is_none());
        assert_eq!(counts.expected, 1);
        assert_eq!(counts.active_embeddable, 1);
    }

    #[test]
    fn batch_limits_allow_exact_budget_and_isolate_an_oversized_row() {
        assert!(!batch_full(0, 0, BYTE_BUDGET + 1, 100));
        assert!(batch_full(1, BYTE_BUDGET + 1, 1, 100));
        assert!(!batch_full(99, BYTE_BUDGET - 1, 1, 100));
        assert!(batch_full(99, BYTE_BUDGET - 1, 2, 100));
        assert!(batch_full(100, 1000, 1, 100));
        assert_eq!(Cell::Text(Some("é".into())).bytes(), 10);
    }

    #[test]
    fn insert_keeps_nulls_typed_and_empty_clobs_distinct() {
        let table = TABLES
            .iter()
            .find(|table| table.name == "oa_artifact_note_property")
            .unwrap();
        let source = Sqlite::open_in_memory().unwrap();
        let mut statement = source
            .prepare("SELECT 'p', 'a', 'key', 'null', '', 'null', 4, '2026-01-02 03:04:05'")
            .unwrap();
        let cells = read_cells(
            statement.query([]).unwrap().next().unwrap().unwrap(),
            table,
            None,
        )
        .unwrap();
        assert!(matches!(cells[4], Cell::EmptyClob));
        assert!(matches!(cells[6], Cell::Integer(Some(4))));
        assert!(insert_sql(table, &cells).ends_with(
            r#"VALUES (:1, :2, :3, :4, EMPTY_CLOB(), :5, :6, TO_TIMESTAMP_TZ(:7, 'YYYY-MM-DD"T"HH24:MI:SS.FF9TZH:TZM'))"#
        ));
        assert_eq!(cells.iter().filter_map(Cell::bind).count(), 7);
        assert_eq!(
            Cell::Text(None).bind().unwrap().db_type(),
            oracledb::DB_TYPE_VARCHAR
        );
        assert_eq!(
            Cell::Double(None).bind().unwrap().db_type(),
            oracledb::DB_TYPE_BINARY_DOUBLE
        );
    }

    #[test]
    fn storage_rewrite_only_changes_provider() {
        let table = &TABLES[0];
        let source = Sqlite::open_in_memory().unwrap();
        let mut statement = source.prepare(
            "SELECT 'oid', 'import_payload', 'local_fs', 'key', 'text/plain', 9, 'hash', '2026-01-02T03:04:05Z'"
        ).unwrap();
        let cells = read_cells(
            statement.query([]).unwrap().next().unwrap().unwrap(),
            table,
            Some("s3"),
        )
        .unwrap();
        assert!(matches!(&cells[2], Cell::Text(Some(v)) if v == "s3"));
        assert!(matches!(&cells[3], Cell::Text(Some(v)) if v == "key"));
    }

    #[test]
    fn mappings_match_both_migration_schemas_in_foreign_key_order() {
        let source = Sqlite::open_in_memory().unwrap();
        source.execute_batch(SQLITE_V1).unwrap();
        source.execute_batch(SQLITE_V2).unwrap();
        assert_eq!(TABLES.len(), 21);
        let names: HashSet<String> = source.prepare(
            "SELECT name FROM pragma_table_list WHERE schema = 'main' AND type = 'table' AND substr(name, 1, 3) = 'oa_'"
        ).unwrap().query_map([], |row| row.get(0)).unwrap()
            .collect::<rusqlite::Result<_>>().unwrap();
        assert_eq!(
            names,
            TABLES.iter().map(|table| table.name.to_owned()).collect()
        );

        let mut preceding = HashSet::new();
        for table in TABLES {
            let sqlite_columns = source.prepare(&format!(
                "SELECT name, type, pk FROM pragma_table_xinfo('{}') WHERE hidden = 0 ORDER BY cid", table.name
            )).unwrap().query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, usize>(2)?)))
                .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();

            let oracle_ddl = ORACLE_V1
                .split_once(&format!("CREATE TABLE {} (\n", table.name))
                .unwrap()
                .1
                .split_once("\n);")
                .unwrap()
                .0;
            let oracle_columns = oracle_ddl
                .lines()
                .filter_map(|line| {
                    let mut parts = line.strip_prefix("    ")?.split_whitespace();
                    let column = parts.next()?;
                    let kind = match parts.next()?.trim_end_matches(',').split('(').next()? {
                        "VARCHAR2" if column == "candidate_key" => return None,
                        "VARCHAR2" => Kind::Text,
                        "CLOB" => Kind::Clob,
                        "INTEGER" | "NUMBER" => Kind::Integer,
                        "BINARY_DOUBLE" => Kind::Double,
                        "TIMESTAMP" => {
                            assert!(line.contains("TIMESTAMP(9) WITH TIME ZONE"));
                            Kind::Timestamp
                        }
                        _ => return None,
                    };
                    Some((column, kind))
                })
                .collect::<Vec<_>>();
            assert_eq!(table.columns, oracle_columns, "{}", table.name);
            assert_eq!(table.columns.len(), sqlite_columns.len(), "{}", table.name);
            for (i, (&(name, kind), (source_name, source_type, pk))) in
                table.columns.iter().zip(sqlite_columns).enumerate()
            {
                assert_eq!(name, source_name);
                assert_eq!(
                    source_type,
                    match kind {
                        Kind::Text | Kind::Clob | Kind::Timestamp => "TEXT",
                        Kind::Integer => "INTEGER",
                        Kind::Double => "REAL",
                    }
                );
                assert_eq!(pk, if i < table.key_len { i + 1 } else { 0 });
            }

            let fks = source
                .prepare(&format!(
                    "SELECT \"table\", \"from\" FROM pragma_foreign_key_list('{}')",
                    table.name
                ))
                .unwrap()
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            for (referenced, column) in fks {
                if referenced == table.name {
                    assert_eq!(table.parent, Some(column.as_str()));
                } else {
                    assert!(
                        preceding.contains(referenced.as_str()),
                        "{} references {referenced}",
                        table.name
                    );
                }
            }
            preceding.insert(table.name);
        }
    }

    #[test]
    fn resume_guard_lists_nonempty_tables_and_composite_keys_are_distinct() {
        let counts = HashMap::from([("oa_segment".to_owned(), 4), ("oa_import".to_owned(), 1)]);
        let error = reject_nonempty(&counts, false).unwrap_err().to_string();
        for text in ["oa_segment", "oa_import", "--resume"] {
            assert!(error.contains(text));
        }
        assert!(reject_nonempty(&counts, true).is_ok());

        let source = Sqlite::open_in_memory().unwrap();
        let mut statement = source
            .prepare("SELECT 'batch', 'job1' UNION ALL SELECT 'batch', 'job2'")
            .unwrap();
        let keys = statement
            .query_map([], |row| sqlite_key(row, 2))
            .unwrap()
            .collect::<rusqlite::Result<HashSet<_>>>()
            .unwrap();
        assert_eq!(keys.len(), 2);
    }

    #[test]
    fn cli_rejects_zero_batch_and_conflicting_modes() {
        assert!(Args::try_parse_from(["migrate", "--batch-size", "0"]).is_err());
        assert!(Args::try_parse_from(["migrate", "--dry-run", "--verify-only"]).is_err());
        let args = Args::try_parse_from(["migrate"]).unwrap();
        assert_eq!(args.batch_size, 100);
        assert_eq!(args.qdrant_collection, "open_archive");
        assert!(args.sqlite_path.is_absolute());
    }
}
