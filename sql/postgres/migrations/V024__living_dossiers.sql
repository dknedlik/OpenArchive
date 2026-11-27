ALTER TABLE oa_enrichment_job DROP CONSTRAINT ck_oa_job_type;
ALTER TABLE oa_enrichment_job ADD CONSTRAINT ck_oa_job_type CHECK (job_type IN ('artifact_preprocess', 'artifact_extract', 'artifact_reconcile', 'object_reconcile', 'derived_object_embed', 'entity_consolidate'));

ALTER TABLE oa_derivation_run DROP CONSTRAINT ck_oa_derivation_run_type;
ALTER TABLE oa_derivation_run ADD CONSTRAINT ck_oa_derivation_run_type CHECK (run_type IN ('artifact_extraction', 'archive_retrieval', 'artifact_reconciliation', 'context_pack_assembly', 'agent_contributed', 'entity_consolidation'));

ALTER TABLE oa_derivation_run DROP CONSTRAINT oa_derivation_run_input_scope_type_check;
ALTER TABLE oa_derivation_run ADD CONSTRAINT oa_derivation_run_input_scope_type_check CHECK (input_scope_type IN ('artifact', 'segment_window', 'artifact_reduce', 'global'));

CREATE UNIQUE INDEX IF NOT EXISTS ux_oa_job_active_consolidation
    ON oa_enrichment_job ((payload_json ->> 'entity_id'))
    WHERE job_type = 'entity_consolidate' AND job_status IN ('pending', 'running', 'retryable');
