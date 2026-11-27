# OpenArchive Architecture

## Current Shape

OpenArchive is a synchronous Rust application with explicit boundaries between:

- transport adapters
- application services
- relational persistence
- object storage
- inference and embeddings

The composition root is:

- `src/main.rs`
- `src/bootstrap.rs`

Those files wire providers into application-facing services. Provider-specific
branching belongs there, not inside domain logic or request handlers.

## Mainline Deployment

The default deployment shape is local-first:

- direct host startup with `cargo run --bin open_archive -- serve`
- SQLite as the default relational backend
- Qdrant as the default vector store, managed as a colocated native sidecar
- local filesystem object storage for raw payloads
- hosted inference providers or stub inference
- MCP as the primary external interface

Optional provider paths:

- bundled Qdrant binary in installer artifacts, with release-download fallback
  for source builds
- Postgres as alternate relational backend (with pgvector)
- Oracle ADB 26ai as a cloud relational + native `VECTOR` backend via the pure-Rust `oracledb` thin driver (mTLS wallet support, no Oracle Instant Client required)
- S3-compatible object storage instead of local filesystem storage

## Transport Surfaces

OpenArchive has two transport layers today.

### HTTP

HTTP is intentionally small and import-oriented:

- `POST /imports/chatgpt`
- `POST /imports/claude`
- `POST /imports/grok`
- `POST /imports/gemini`
- `GET /artifacts`

This surface exists for ingestion and simple listing, not as the main product
API.

### MCP

MCP is the primary consumer interface.

The current MCP surface includes:

- archive search
- artifact detail retrieval
- artifact context packs
- imported note metadata and note-link retrieval
- derived-object search
- artifact listing and timeline views
- related-object traversal
- writeback of memories, entities, links, and object status changes

MCP is a transport adapter over application services. The application core
should not become MCP-protocol-shaped.

## Storage Boundaries

OpenArchive keeps relational state and object storage separate.

### Relational store

The relational layer holds:

- imports and artifacts
- segments and participants
- derivation and evidence state
- durable enrichment jobs
- retrieval-facing read models
- derived objects and archive links

### Object storage

The object layer holds:

- raw import payload bytes
- other large objects that should not live in relational rows

The relational database stores references to managed objects, not host
filesystem paths and not raw payload blobs.

## Application Layer

The application layer lives under `src/app/`.

It owns the use cases that transports call into:

- imports
- artifact queries
- archive retrieval
- archive search
- artifact detail
- context pack assembly
- object search
- writeback

Transport adapters should stay thin. They should parse requests, call the app
layer, and serialize responses.

## Enrichment Pipeline

The enrichment pipeline is durable and database-backed.

Current job flow:

1. import writes canonical archive rows and enqueues work
2. structural link writes deterministic artifact links available at import time
3. extract produces summaries, classifications, memories, entities, and
   relationships
4. reconcile performs deterministic key matching, embedding-based candidate
   lookup, and narrow ambiguous-case adjudication
5. optional embedding jobs create vectors for derived-object search

Execution modes:

- `direct`: workers execute provider calls directly
- `batch`: workers execute the same extraction and reconcile stages through
  provider batch processors without blocking a thread on completion

### Background consolidation

Artifact reconciliation links memories to canonical entities when the memory
text names the entity. Artifact and object reconciliation check the entities
affected by their graph changes. A periodic sweep also scans bounded pages of
canonical entities for eligible dossiers. Both paths enqueue a durable
`entity_consolidate` job when the active memory set meets the configured
threshold and differs from the current dossier, or when an active dossier
needs retirement because its eligible memory count fell below the threshold.

A dedicated synchronous worker handles consolidation in either inference mode.
The `ConsolidationStore` loads bounded evidence and the prior dossier before
the processor calls inference. It then rechecks the fingerprint in the
derivation transaction and writes the global summary, support rows, graph
revision, and optional embedding job together. SQLite, Postgres, and Oracle
share the fingerprint and persistence rules. Retirement preserves history and
requires no inference. After a job completes, the worker checks for changes
that arrived while the job held the active-job slot.

The pipeline must remain:

- durable across restarts
- inspectable with ordinary SQL
- idempotent enough to recover safely
- bounded in thread count and request handling

## Provider Model

OpenArchive uses a bounded provider model rather than a generic plugin system.

Rules:

- providers implement concern-specific traits
- config selects explicit provider types
- bootstrap assembles the configured services
- domain and request-handling code do not branch on provider type

Current provider families:

- relational storage: SQLite, Postgres, Oracle
- vector storage: Qdrant, Postgres pgvector, Oracle native `VECTOR`, disabled
- object storage: local filesystem, S3-compatible
- inference: stub, OpenAI, Gemini, Anthropic, Grok
- embeddings: disabled, stub, Gemini, OpenAI

## Remote MCP

`open_archive serve` resolves remote OAuth secrets and mounts the optional
Streamable HTTP adapter over the same application dispatcher used by stdio MCP.
Synchronous workers enforce an absolute request-read deadline and reject remote
bodies larger than 1 MiB at ingress. Each HTTP connection serves one request.
A reverse proxy terminates TLS for public deployments.

OAuth binds grants to the configured issuer and MCP resource. Owner consent and
S256 PKCE authorize code exchange. The owner-only state file persists approved
registrations, refresh hashes, and family revocations through atomic replacement.
CIMD fetches check and pin all DNS results and disable redirects. Dynamic client
registrations expire before approval, and consent slots are capped per client.

## Architectural Constraints

The following constraints are intentional and should not be eroded casually:

- synchronous Rust by default
- no async runtime in the application core without demonstrated need
- raw payload bytes stay out of the relational layer
- provider-specific branching stays out of the app and domain layers
- MCP remains an adapter, not the shape of the core
- retrieval contracts are artifact- and object-aware, not only vector search
