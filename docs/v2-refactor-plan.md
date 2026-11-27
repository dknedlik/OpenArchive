# OpenArchive V2 Refactor Plan

Living architectural spec and phase tracker for evolving OpenArchive from a
batch-import archive into a provider-neutral, multi-LLM (Claude, Gemini, etc.)
personal memory and archive system running locally (SQLite + Qdrant) and on OCI
(Oracle ADB 26ai), while keeping Postgres up to date.

> **Rules for keeping this doc current**
> - Update checkboxes and the Backend Parity Matrix as each milestone lands.
> - Keep `docs/domain-model.md` and `docs/architecture.md` describing *shipped*
>   behavior; update them at the close of each phase.
> - No backward-compatible migrations for legacy local/dev data are required
>   during Phases 1–2; clean baseline schemas are preferred.

---

## Locked Architecture Invariants

These constraints were pressure-tested against the live codebase (including an
independent read-only architecture review) and govern all phases below.

### 1. Three Derived Node Types
- `DerivedObjectType` keeps only: **`Summary`**, **`Memory`**, **`Entity`**.
- **Demote `Classification` to metadata**: store extracted classification tags
  on `SummaryObjectJson`, expose them on read projections for context-pack
  assembly, and make classification terms available to lexical search.
- **Collapse `Relationship` nodes into `oa_archive_link` edges**: extracted
  entity/object relationships persist as typed graph edges rather than separate
  `oa_derived_object` rows.

### 2. Stable Canonical `Entity` Identity vs. Episodic Assertions
- **Episodic objects** (`Memory`, artifact `Summary`) belong to an
  `artifact_id` (an imported artifact or a synthetic `mcp_live` session
  artifact).
- **Canonical / global objects** (`Entity`, future Living Dossier `Summary`)
  use `ScopeType::Global` and `artifact_id = None`.
- **Stable entity identity**: canonical `Entity` rows keep a stable
  `derived_object_id` across enrichment and writeback updates—never supersede an
  entity node merely to add new description text (which would orphan inbound
  `About` edges). Evolving facts attach as versioned `Memory` / `Summary` nodes
  linked via `About -> entity_id`.
- **Canonical key hygiene**: normalize `entity_type` *before* constructing
  `entity_key` (fixes raw-type key fragmentation). Do not auto-merge canonical
  entities purely on embedding similarity (`>= 0.90`); require exact canonical
  key match or explicit merge.

### 3. Many-to-Many Provenance & Support (`oa_object_support`)
- Shared global entities (and shared edges where applicable) cannot rely on a
  single `oa_derived_object.derivation_run_id` or `artifact_id` for provenance.
- Introduce `oa_object_support(support_id, derived_object_id, artifact_id,
  derivation_run_id, segment_id, origin_kind, created_at)` so:
  - `store_entity(artifact_id=...)` attaches cleanly to an artifact even before
    a summary exists.
  - Re-enriching artifact A replaces only A's support rows without affecting
    artifact B's support.
  - Cross-artifact discovery traverses entity support without generating
    quadratic $O(N^2)$ `oa_artifact_link` cliques.

### 4. Typed, Directed, Temporally Clean `ArchiveLink`
- Replace free-form `link_type: String` with bounded `ArchiveLinkType` in two
  families:
  - **Epistemic**: `Supersedes`, `Contradicts`, `Supports`, `Refines`
  - **Structural**: `About`, `PartOf`, `DependsOn`, `RelatedTo`
- **Preserve original predicate + direction**: store optional raw `predicate`
  alongside `ArchiveLinkType`; normalize inverse predicates (e.g.,
  `replaced_by`, `contains`) by explicitly reversing `(source, target)`
  endpoints instead of silently flipping meaning.
- **Separate DB revision state from factual validity**:
  - `oa_derived_object`: `object_status` (`active | superseded | rejected |
    failed`) tracks revision state; optional `valid_from` / `valid_to` track
    real-world factual validity (do not blindly stamp `valid_to = now` on error
    corrections).
  - `oa_archive_link`: `invalidated_at` tracks DB edge retirement; optional
    `valid_from` / `valid_to` track factual validity.
  - Active edge uniqueness uses a conditional unique index **`WHERE
    invalidated_at IS NULL`** (Oracle 26ai: function-based unique index), so
    retired edges remain in history while active duplicates are prevented.
- **Single supersession source of truth**: drop
  `oa_derived_object.supersedes_derived_object_id`. Standardize
  `new --Supersedes--> old` in `oa_archive_link`, committed atomically with
  `object_status = 'superseded'` on the replaced object.
- **Graph traversal (`get_related_objects`)**: deduplicate by
  `archive_link_id` (not neighbor `derived_object_id`), return
  `archive_link_id`, `direction` (`Outgoing | Incoming`), `predicate`,
  `valid_from`, `valid_to`, and support an optional history mode so `Supersedes`
  edges to inactive predecessors remain inspectable.

### 5. Atomic Live Writeback, Shared Taxonomy, & Narrow Re-Enrichment
- **Shared domain taxonomy** (used by both MCP input validation and extraction
  cleanup):
  - `memory_type`: `personal_fact | preference | project_fact | ongoing_state |
    decision | reference`
  - `entity_type`: `person | organization | project | system | technology |
    concept | location | product | health | event`
- **Synthetic `mcp_live` session artifacts**: `oa_artifact.import_id` is
  nullable; live `store_memory` calls omitting `artifact_id` auto-bind to an
  idempotent `SourceType::McpLive` artifact keyed by an explicit unique session
  identity (`session_key`, defaulting to `live:<contributor>:<YYYY-MM-DD>` UTC).
- **Atomic write-time gating (`ADD / UPDATE / SUPERSEDE / NOOP`) + job enqueue**:
  - Execute gating, object/support/edge persistence, predecessor retirement, and
    downstream job insertion (`DerivedObjectEmbed` + `ObjectReconcile`) in **one
    atomic DB transaction**.
  - Distinguish exact content hash (`NOOP` / new support) from caller-provided
    stable `candidate_key` (`UPDATE`) and explicit `supersedes_object_id`
    (`SUPERSEDE`).
- **Pipeline-owned re-enrichment**: `write_derivation_attempt` supersedes only
  pipeline-owned (`origin_kind = 'inferred'`) objects on the artifact—never
  independent user- or agent-authored MCP memories attached to that artifact.
- **Object-scoped reconciliation (`JobType::ObjectReconcile`)**: targets a
  single `derived_object_id` (with `oa_enrichment_job.artifact_id` nullable for
  global jobs), excludes `derived_object_id <> $1` rather than the entire
  artifact so sibling memories in the same daily live session reconcile cleanly.

### 6. Unified Read Models & Null-Safe Retrieval
- Unify `ArtifactDetailView` and `ArtifactContextPackMaterial` into
  `ArtifactDetailView` + `ArtifactDetailReadStore` (drop
  `ArtifactContextPackReadStore` and `ArtifactContextDerivedObject`; include
  segment counts without forcing unbounded segment-body reads for context packs).
- Unify `DerivedObjectSearchResult`, `RelatedDerivedObject`, and
  `RelatedDerivedObjectEmbeddingMatch` into `DerivedObjectSearchResult` while
  keeping score meaning explicit (vector cosine similarity vs. blended search
  score) and exposing `origin_kind`, `created_at`, `valid_from`, `valid_to`, and
  `source_timestamp`.
- Keep global objects (`artifact_id = None`) safe in `archive_search` (do not
  collapse all global semantic hits into one `None` bucket) and in Qdrant
  payload filters (explicit scope field + documented null/omitted artifact
  convention).
- Drop unused `oa_context_pack_cache` table (and remove its reference from
  `src/bin/snapshot_postgres_corpus.rs`).

---

## Phased Plan & "Done When" Gates

### Phase 1 — Core Data Model, Live Writeback & Unified Read Models (SQLite + Postgres)
- [x] **1A. Domain & storage types**: 3-node `DerivedObjectType`, `ScopeType::Global`, `ArchiveLinkType` + `ArchiveLinkFamily` + `LinkDirection` + predicate normalization with endpoint reversal, shared `memory_type` / `entity_type` normalizers, `SourceType::McpLive`, `JobType::ObjectReconcile`, drop `supersedes_derived_object_id`, unified read-model DTOs.
- [x] **1B. Baseline schemas (SQLite + Postgres)**: update `sql/sqlite/migrations/V001__current_schema.sql` and Postgres schema/migrations for nullable `import_id` / `artifact_id`, `oa_object_support`, `predicate` + `valid_from` + `valid_to` + `invalidated_at` + partial active unique index on `oa_archive_link`, `valid_from` + `valid_to` on `oa_derived_object`, drop `supersedes_derived_object_id` and `oa_context_pack_cache`.
- [x] **1C. Storage adapters (SQLite + Postgres + compile-clean Oracle)**: implement unified `ArtifactDetailReadStore`, null-safe search/lookup/cross-artifact stores, directed multi-edge `get_related_objects` (+ history flag), atomic `WritebackStore` (live session resolution, gating, support writes, atomic job enqueueing), pipeline-owned-only supersession in `write_derivation_attempt`, Qdrant global-scope payload handling.
- [x] **1D. Enrichment worker & extraction/reconcile updates**: canonical `Entity` resolution + `oa_object_support`, relationship-to-`ArchiveLink` emission with predicate & endpoint normalization, classifications stored on `SummaryObjectJson`, `ObjectReconcile` job execution + worker dispatch, fix raw-type entity key bug.
- [x] **1E. MCP surface updates**: optional `artifact_id` + `session_key` + `supersedes_object_id` on `store_memory`, optional supporting `artifact_id` on canonical `store_entity`, constrained `memory_type` / `entity_type` / `ArchiveLinkType` schemas, directed edge output on `get_related`, structured writeback outcome (`added | updated | superseded | noop`).
- [x] **1F. Shared contract tests & Phase 1 closeout**:
  - Contract tests covering: stable canonical entity identity across updates, atomic writeback gating (`ADD / UPDATE / SUPERSEDE / NOOP`) + enqueued embed/reconcile jobs, live memories surviving artifact re-enrichment, multi-artifact support withdrawal, multi-edge + directed + history graph traversal, edge invalidation + re-establishment, global objects in lexical/vector/archive search.
  - `make verify` passes (fmt, clippy `--all-targets -D warnings`, unit + integration tests).
  - Update `docs/domain-model.md` to match shipped Phase 1 model.

### Phase 2 — Oracle ADB 26ai Parity
- [x] **2A. Driver evaluation**: evaluated `oracle = "0.6"` (ODPI-C) vs. Oracle's official pure-Rust thin driver `oracledb = "=26.0.0-beta.6"` via live spike against ADB 26ai (`23.26.4.1.0`); locked pinned `oracledb = "=26.0.0-beta.6"` (synchronous API, zero Instant Client, verified mTLS `ewallet.pem`, pooling, call timeouts, native `VECTOR` + `VECTOR_DISTANCE`, `JSON`, >4KB `CLOB`, `RETURNING INTO`, `MERGE`, `SKIP LOCKED`, and Oracle Text `CONTEXT`/`CTX_DDL`).
- [x] **2B. Oracle 26ai baseline DDL**: replaced legacy `V001`–`V014` with clean `sql/oracle/migrations/V001__current_schema.sql` aligned to the finalized Phase 1 schema, using native `VECTOR(*, FLOAT32)`, `oa_object_support` / `oa_link_support`, virtual `candidate_key`, function-based conditional unique indexes (active links, single-pointer `Supersedes` target, active global entity key), and `oa_memory_writeback_lock`.
- [x] **2C. Implement missing Oracle stores**: implemented `OracleWritebackStore`, `OracleDerivedObjectEmbeddingStore` (native 26ai `VECTOR`, `VectorStoreConfig::OracleNative` default for Oracle), `OracleReviewStore`, and `OracleRetrievalReadStore` (all 6 read traits + native `VECTOR_DISTANCE(..., COSINE)`), ported all existing Oracle stores/driver/config/migrations to `oracledb`, removed Instant Client from `Dockerfile`/`Makefile`, and wired the full Oracle V2 stack in `src/bootstrap.rs`.
- [x] **2D. Live Oracle ADB verification**: passed full `make verify` (296/296) and all 32 Oracle integration tests (`make test-oracle-integration`, including 13 V2 data-model contract tests + >4 KB CLOB & native vector regressions) plus live CLI `oracle-check`/`migrate`/`migrate-check`/`status`/`doctor` over mTLS against remote OCI ADB 26ai (`cleanengine_low`, `23.26.4.1.0`) in an isolated `OPEN_ARCHIVE` schema.

### Phase 3 — Enrichment Pipeline & Retrieval Quality
- [x] **3A. Single-pass structured extraction**: collapsed Stage 1 + Stage 2 in `src/processor/extraction_pipeline.rs` into one native structured-output call (`extraction-pipeline-v2`); added typed `ProcessorError::TruncatedInferenceOutput` across Gemini, Gemini Batch, OpenAI, Anthropic, Grok, and OCI with bounded single-retry budget escalation; enabled native `GeminiArtifactBatchProcessor` with serialized byte-cap splitting, bounded expiry/error-aware polling, per-item error/429 classification, and unkeyed/duplicate-key safety.
- [x] **3B. Time- and origin-aware ranking**: exposed distinct `support_count` from `oa_object_support` across SQLite, Postgres, and Oracle read models and blended parse-safe recency (`valid_from` / `source_timestamp` / `created_at` with future-validity guard and `valid_to` expiry damping), `origin_kind`, and corroboration with lexical + vector similarity in `src/app/search.rs`.
- [x] **3C. Subject-centric context retrieval**: added `SubjectContextService`, cross-backend `load_supporting_artifacts`, and `get_entity_context` / `get_topic_context` MCP tools powered by canonical entities, `oa_object_support`, and typed `ArchiveLink` neighborhoods with multibyte-safe excerpt caps and readable text summaries.

### Phase 4 — Remote Multi-Provider MCP Edge & Consolidation
- [x] **4A. Remote Streamable HTTP MCP + OAuth 2.1**: shipped opt-in synchronous HTTP with bounded ingress, strict JSON-RPC envelopes, owner consent and S256 PKCE, CIMD and bounded DCR, issuer/resource-bound refresh rotation, and durable token-family revocation.
- [x] **4B. Background consolidation ("Living Dossiers")**: reconciliation and periodic discovery enqueue deduplicated jobs that summarize active linked memories of a canonical entity. Dossiers are global inferred summaries with artifact and memory support, atomic revision history, CLI controls, and MCP entity-context surfacing.

---

## Backend Parity Matrix

| Capability / Store Trait | SQLite (Local) | Postgres | Oracle ADB 26ai |
|---|---|---|---|
| `ImportWriteStore` / `ArtifactReadStore` | V1 Done | V1 Done | V2 Done |
| `EnrichmentJobLifecycleStore` (+ `ObjectReconcile`, `EntityConsolidate`) | V2 Done | V2 Done | V2 Done |
| `ConsolidationStore` (dossier discovery, support, and revisions) | V2 Done | V2 Done | V2 Done |
| `DerivedMetadataWriteStore` (3-node + `oa_object_support`) | V2 Done | V2 Done | V2 Done |
| `ArchiveSearchReadStore` / `ArtifactDetailReadStore` (unified) | V2 Done | V2 Done | V2 Done |
| `DerivedObjectSearchStore` / `CrossArtifactReadStore` | V2 Done | V2 Done | V2 Done |
| `WritebackStore` (atomic live writeback + gating) | V2 Done | V2 Done | V2 Done |
| `ReviewStore` | V1 Done | V1 Done | V2 Done |
| Vector Embeddings (`DerivedObjectEmbeddingStore`) | Qdrant (V2 Done) | pgvector (V2 Done) | Native `VECTOR` (V2 Done) |

---

## Explicitly Deferred (Do Not Pull Into Phase 1–2)

- Automatic fuzzy / embedding-only entity merging (keep canonical resolution conservative; add explicit merge/redirect tooling later).
- Full SQL:2011 "as-of transaction time Y" historical query API (Phase 1 separates revision state from factual validity so this remains possible later without schema rework).
- Segment-level evidence extraction/citation prompts (`oa_object_support.segment_id` is nullable and ready when needed).
- Full background vector GC daemon (Phase 1 relies on authoritative relational hydration + delete-by-id on retirement where supported).
- Generic plugin frameworks or async-ifying the core application layer (preserve `AGENTS.md` sync Rust core).
