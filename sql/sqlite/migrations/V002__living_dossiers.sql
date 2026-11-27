CREATE TABLE oa_enrichment_job_v002 (
    job_id TEXT PRIMARY KEY,
    artifact_id TEXT REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    job_type TEXT NOT NULL CHECK (
        job_type IN ('artifact_preprocess', 'artifact_extract', 'artifact_reconcile', 'object_reconcile', 'derived_object_embed', 'entity_consolidate')
    ),
    job_status TEXT NOT NULL CHECK (
        job_status IN ('pending', 'running', 'completed', 'partial', 'failed', 'retryable')
    ),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts > 0),
    priority_no INTEGER NOT NULL DEFAULT 100 CHECK (priority_no >= 0),
    claimed_by TEXT,
    claimed_at TEXT,
    available_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    payload_json TEXT NOT NULL,
    last_error_message TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    completed_at TEXT,
    enrichment_tier TEXT NOT NULL DEFAULT 'default' CHECK (enrichment_tier = 'default'),
    spawned_by_job_id TEXT REFERENCES oa_enrichment_job(job_id),
    required_capabilities TEXT NOT NULL DEFAULT '["text"]',
    CHECK (
        (claimed_by IS NULL AND claimed_at IS NULL) OR
        (claimed_by IS NOT NULL AND claimed_at IS NOT NULL)
    )
);

INSERT INTO oa_enrichment_job_v002 SELECT * FROM oa_enrichment_job;
DROP TABLE oa_enrichment_job;
ALTER TABLE oa_enrichment_job_v002 RENAME TO oa_enrichment_job;

CREATE INDEX ix_oa_enrichment_job_artifact_id ON oa_enrichment_job(artifact_id);
CREATE INDEX ix_oa_enrichment_job_available_at ON oa_enrichment_job(available_at);
CREATE INDEX ix_oa_enrichment_job_status ON oa_enrichment_job(job_status);
CREATE INDEX ix_oa_enrichment_job_tier_status
    ON oa_enrichment_job(enrichment_tier, job_status, available_at);
CREATE INDEX ix_oa_enrichment_job_spawned_by
    ON oa_enrichment_job(spawned_by_job_id) WHERE spawned_by_job_id IS NOT NULL;

CREATE TABLE oa_derivation_run_v002 (
    derivation_run_id TEXT PRIMARY KEY,
    artifact_id TEXT REFERENCES oa_artifact(artifact_id) ON DELETE SET NULL,
    job_id TEXT REFERENCES oa_enrichment_job(job_id) ON DELETE SET NULL,
    run_type TEXT NOT NULL CHECK (
        run_type IN (
            'artifact_extraction',
            'archive_retrieval',
            'artifact_reconciliation',
            'context_pack_assembly',
            'agent_contributed', 'entity_consolidation'
        )
    ),
    pipeline_name TEXT NOT NULL,
    pipeline_version TEXT NOT NULL,
    provider_name TEXT,
    model_name TEXT,
    prompt_version TEXT,
    run_status TEXT NOT NULL CHECK (run_status IN ('running', 'completed', 'failed')),
    input_scope_type TEXT NOT NULL CHECK (input_scope_type IN ('artifact', 'segment_window', 'artifact_reduce', 'global')),
    input_scope_json TEXT NOT NULL,
    started_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    completed_at TEXT,
    error_message TEXT
);

INSERT INTO oa_derivation_run_v002 SELECT * FROM oa_derivation_run;
DROP TABLE oa_derivation_run;
ALTER TABLE oa_derivation_run_v002 RENAME TO oa_derivation_run;

CREATE INDEX ix_oa_derivation_run_artifact_id ON oa_derivation_run(artifact_id);
CREATE INDEX ix_oa_derivation_run_job_id ON oa_derivation_run(job_id);

CREATE UNIQUE INDEX ux_oa_job_active_consolidation
    ON oa_enrichment_job(json_extract(payload_json, '$.entity_id'))
    WHERE job_type = 'entity_consolidate' AND job_status IN ('pending', 'running', 'retryable');
