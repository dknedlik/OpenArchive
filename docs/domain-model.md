# OpenArchive Domain Model

## Overview

OpenArchive models a local-first personal archive and multi-LLM memory graph.

The core domain splits into four layers:

- canonical archive records (imported conversations/documents and synthetic `mcp_live` sessions)
- provenance and evidence (`oa_derivation_run` and many-to-many `oa_object_support`)
- typed derived knowledge (3 node types + 8 directed graph edge types)
- retrieval-facing projections (lexical, semantic, temporal, and graph views)

## Canonical Archive

The canonical archive is the stable stored record of archived and live material.

Key objects:

- `Import`: one batch import operation and its raw source payload (optional for `mcp_live` session artifacts)
- `Artifact`: the top-level archived unit or daily `mcp_live` session container (`session_key`)
- `Participant`: named or role-based participants attached to an artifact
- `Segment`: ordered source passages used for provenance and enrichment

Supported source types:

- `chatgpt_export`
- `claude_export`
- `grok_export`
- `gemini_takeout`
- `text_file`
- `markdown_file`
- `obsidian_vault`
- `mcp_live` (synthetic daily/session containers created atomically during live MCP writeback)

## Raw Payload Preservation

OpenArchive preserves raw import payload bytes in object storage (local filesystem or S3-compatible), separately from the relational database.

That gives the system:

- auditability
- reprocessing ability
- clean separation between large objects and queryable metadata

## Derived Knowledge Graph

The knowledge graph uses **3 first-class node types** in `oa_derived_object`:

- `summary`: artifact-scoped summary or global Living Dossier carrying inline structured `classifications` tags (`SummaryObjectJson.classifications`), searchable by lexical query
- `memory`: atomic durable fact, preference, decision, ongoing state, project fact, or reference (`personal_fact`, `preference`, `project_fact`, `ongoing_state`, `reference`, `decision`)
- `entity`: **global canonical** named entity (`scope_type = 'global'`, `artifact_id = NULL`, unique active key) across canonical categories (`person`, `organization`, `project`, `software`, `technology`, `place`, `medical_condition`, `brand`, `concept`, `event`, `product`, `other`)

### Stable Canonical Entity Identity

Canonical `entity` nodes keep one stable `derived_object_id` across updates. Updating an entity's description modifies it in place rather than superseding it, so inbound `about` and structural edges never orphan. Entities are never blindly auto-merged purely on embedding similarity.

### Living Dossiers

A Living Dossier is an inferred global `summary` with `artifact_id = NULL`,
`scope_id` equal to the canonical entity ID, and candidate key
`dossier:<entity_id>`. Its active `about` edge to the entity carries the
`living_dossier` predicate. Each selected active memory has a `supports` edge
to the dossier with the `consolidated_into` predicate. The dossier records
distinct supporting artifacts, a fingerprint of its active evidence, and
source memory IDs and at least one cited memory ID. The fingerprint covers
linked eligible memories and their validity windows, including About-edge
validity. Future-only and expired evidence is excluded.

When the fingerprint changes, the next revision supersedes the previous
summary and retires its `about` and `supports` edges in the same transaction.
When the eligible memory count falls below the configured minimum, the worker
supersedes the active dossier and invalidates its edges without creating a
revision. Historic dossier evidence survives artifact re-enrichment. The canonical
entity and its source memories keep their independent identity and lifecycle.
`get_entity_context` returns the current dossier in `living_dossier` and can
include superseded dossier summaries with `include_history`.

### Typed Directed Edges (`oa_archive_link`)

Relationships between nodes are first-class directed edges with two families and 8 canonical types:

- **Epistemic**: `supersedes`, `contradicts`, `supports`, `refines`
- **Structural**: `about`, `part_of`, `depends_on`, `related_to`

Edges also support:

- optional raw `predicate` label (e.g. `works_at`, `uses`, `decided_by`)
- bi-temporal factual validity (`valid_from`, `valid_to`)
- soft revision retirement (`invalidated_at`), separate from factual validity, enforced by a partial unique index (`WHERE invalidated_at IS NULL`) so invalidated edges remain in history and can be re-established later

Supersession uses a single pointer: `new --supersedes--> old` in `oa_archive_link`, committed atomically with `object_status = 'superseded'` on `old`.

## Provenance And Support (`oa_object_support`)

Derived knowledge stays grounded in source artifacts via:

- `oa_derivation_run`: records pipeline/provider/model or agent writeback runs
- `oa_object_support`: many-to-many `(derived_object_id, artifact_id, derivation_run_id, segment_id, origin_kind)` linking canonical entities, memories, and global dossiers to the artifacts that support them
- `origin_kind` (`inferred`, `deterministic`, `agent_contributed`, `user_authored`, `explicit`): pipeline re-enrichment only supersedes `inferred` objects and replaces `inferred` support rows, preserving live agent/user writebacks attached to imported artifacts

## Live Writeback And Curation

MCP clients can read and write memory across sessions without requiring a pre-existing imported artifact:

- `store_memory`: optional `artifact_id` (falls back to a synthetic `mcp_live` session artifact keyed by `session_key`), atomic write-time gating (`SUPERSEDE` > `NOOP` on content fingerprint > `UPDATE` on caller `candidate_key` > `ADD`), and same-transaction enqueueing of `derived_object_embed` and `object_reconcile` jobs
- `store_entity`: global canonical entity upsert with optional `artifact_id` support attachment
- `link_objects`: typed directed edges with optional `predicate` and temporal validity
- `update_object`: mark objects `superseded` (emitting `new --supersedes--> old`) or `rejected`

## Retrieval-Facing Projections

The archive exposes unified retrieval contracts over SQLite (+ Qdrant), Postgres (+ pgvector or Qdrant), and Oracle ADB 26ai (+ native `VECTOR` or Qdrant):

- archive search (`search_archive`) with recency-aware ranking and semantic fallback
- artifact detail and compact context packs (`get_artifact`, `get_context_pack`) backed by a single `ArtifactDetailReadStore`
- Oracle derived-object lexical search uses `JSON_TABLE` for tokens and summary classifications, with case-insensitive `INSTR` matching on titles, bodies, and classification fields, including global Living Dossiers
- derived-object lexical + semantic search (`search_objects`) including global entities, summary classification tags, distinct `support_count` corroboration, and recency/origin/validity-aware ranking
- subject-centric cross-artifact context (`get_entity_context`, `get_topic_context`) combining canonical entities, `oa_object_support` supporting artifacts, and 1-hop typed `ArchiveLink` neighborhoods
- chronological timelines (`get_timeline`)
- directed multi-edge graph traversal (`get_related`, with optional `include_inactive` for supersession/invalidation history)
