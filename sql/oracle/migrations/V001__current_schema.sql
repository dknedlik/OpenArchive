CREATE TABLE oa_object_ref (
    object_id VARCHAR2(128 CHAR) PRIMARY KEY,
    object_kind VARCHAR2(40 CHAR) NOT NULL CHECK (object_kind IN ('import_payload', 'canonical_source_copy')),
    storage_provider VARCHAR2(40 CHAR) NOT NULL,
    storage_key VARCHAR2(1024 CHAR) NOT NULL,
    mime_type VARCHAR2(255 CHAR) NOT NULL,
    size_bytes NUMBER(19) NOT NULL CHECK (size_bytes >= 0),
    sha256 VARCHAR2(64 CHAR) NOT NULL UNIQUE,
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
);

CREATE TABLE oa_import (
    import_id VARCHAR2(128 CHAR) PRIMARY KEY,
    source_type VARCHAR2(40 CHAR) NOT NULL CHECK (
        source_type IN (
            'chatgpt_export',
            'claude_export',
            'grok_export',
            'gemini_takeout',
            'text_file',
            'markdown_file',
            'obsidian_vault',
            'mcp_live'
        )
    ),
    import_status VARCHAR2(32 CHAR) NOT NULL CHECK (
        import_status IN ('pending', 'parsing', 'completed', 'completed_with_errors', 'failed')
    ),
    payload_object_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_object_ref(object_id),
    source_filename VARCHAR2(1024 CHAR),
    source_content_hash VARCHAR2(64 CHAR) NOT NULL,
    conversation_count_detected INTEGER DEFAULT 0 NOT NULL CHECK (conversation_count_detected >= 0),
    conversation_count_imported INTEGER DEFAULT 0 NOT NULL CHECK (conversation_count_imported >= 0),
    conversation_count_failed INTEGER DEFAULT 0 NOT NULL CHECK (conversation_count_failed >= 0),
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    completed_at TIMESTAMP(9) WITH TIME ZONE,
    error_message CLOB,
    CHECK (conversation_count_imported + conversation_count_failed <= conversation_count_detected)
);

CREATE INDEX ix_oa_import_source_content_hash ON oa_import(source_content_hash);

CREATE TABLE oa_artifact (
    artifact_id VARCHAR2(128 CHAR) PRIMARY KEY,
    import_id VARCHAR2(128 CHAR) REFERENCES oa_import(import_id),
    artifact_class VARCHAR2(32 CHAR) NOT NULL CHECK (artifact_class IN ('conversation', 'document')),
    source_type VARCHAR2(40 CHAR) NOT NULL CHECK (
        source_type IN (
            'chatgpt_export',
            'claude_export',
            'grok_export',
            'gemini_takeout',
            'text_file',
            'markdown_file',
            'obsidian_vault',
            'mcp_live'
        )
    ),
    artifact_status VARCHAR2(32 CHAR) NOT NULL CHECK (artifact_status IN ('captured', 'normalized', 'failed')),
    enrichment_status VARCHAR2(32 CHAR) NOT NULL CHECK (
        enrichment_status IN ('pending', 'running', 'completed', 'partial', 'failed')
    ),
    source_conversation_key VARCHAR2(1024 CHAR),
    source_conversation_hash VARCHAR2(64 CHAR) NOT NULL,
    session_key VARCHAR2(255 CHAR),
    title VARCHAR2(1024 CHAR),
    created_at_source TIMESTAMP(9) WITH TIME ZONE,
    captured_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    started_at TIMESTAMP(9) WITH TIME ZONE,
    ended_at TIMESTAMP(9) WITH TIME ZONE,
    primary_language VARCHAR2(32 CHAR),
    content_hash_version VARCHAR2(32 CHAR) NOT NULL,
    content_facets_json CLOB NOT NULL,
    normalization_version VARCHAR2(64 CHAR) NOT NULL,
    error_message CLOB,
    UNIQUE (source_type, content_hash_version, source_conversation_hash),
    CHECK (ended_at >= started_at)
);

CREATE INDEX ix_oa_artifact_import_id ON oa_artifact(import_id);
CREATE INDEX ix_oa_artifact_enrichment_status ON oa_artifact(enrichment_status);
CREATE INDEX ix_oa_artifact_captured_at ON oa_artifact(captured_at);
CREATE INDEX ix_oa_artifact_source_conversation_key ON oa_artifact(source_conversation_key);
CREATE UNIQUE INDEX ux_oa_artifact_session_key
    ON oa_artifact(session_key);

CREATE TABLE oa_conversation_participant (
    participant_id VARCHAR2(128 CHAR) PRIMARY KEY,
    artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    participant_role VARCHAR2(32 CHAR) NOT NULL CHECK (
        participant_role IN ('user', 'assistant', 'system', 'tool', 'unknown')
    ),
    display_name VARCHAR2(255 CHAR),
    provider_name VARCHAR2(255 CHAR),
    model_name VARCHAR2(255 CHAR),
    source_participant_key VARCHAR2(255 CHAR),
    sequence_no INTEGER NOT NULL CHECK (sequence_no >= 0),
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    UNIQUE (artifact_id, sequence_no)
);

CREATE INDEX ix_oa_conversation_participant_artifact_id
    ON oa_conversation_participant(artifact_id);

CREATE TABLE oa_segment (
    segment_id VARCHAR2(128 CHAR) PRIMARY KEY,
    artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    participant_id VARCHAR2(128 CHAR) REFERENCES oa_conversation_participant(participant_id),
    segment_type VARCHAR2(32 CHAR) NOT NULL CHECK (segment_type IN ('content_block', 'content_window')),
    source_segment_key VARCHAR2(255 CHAR),
    parent_segment_id VARCHAR2(128 CHAR) REFERENCES oa_segment(segment_id),
    sequence_no INTEGER NOT NULL CHECK (sequence_no >= 0),
    created_at_source TIMESTAMP(9) WITH TIME ZONE,
    text_content CLOB,
    text_content_hash VARCHAR2(64 CHAR),
    locator_json CLOB,
    visibility_status VARCHAR2(32 CHAR) NOT NULL CHECK (
        visibility_status IN ('visible', 'hidden', 'skipped_unsupported')
    ),
    unsupported_content_json CLOB,
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    UNIQUE (artifact_id, sequence_no, segment_type),
    CHECK (segment_type <> 'content_block' OR text_content IS NOT NULL)
);

CREATE INDEX ix_oa_segment_artifact_id ON oa_segment(artifact_id);
CREATE INDEX ix_oa_segment_participant_id ON oa_segment(participant_id);

CREATE TABLE oa_enrichment_job (
    job_id VARCHAR2(128 CHAR) PRIMARY KEY,
    artifact_id VARCHAR2(128 CHAR) REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    job_type VARCHAR2(40 CHAR) NOT NULL CHECK (
        job_type IN ('artifact_preprocess', 'artifact_extract', 'artifact_reconcile', 'object_reconcile', 'derived_object_embed')
    ),
    job_status VARCHAR2(32 CHAR) NOT NULL CHECK (
        job_status IN ('pending', 'running', 'completed', 'partial', 'failed', 'retryable')
    ),
    attempt_count INTEGER DEFAULT 0 NOT NULL CHECK (attempt_count >= 0),
    max_attempts INTEGER DEFAULT 3 NOT NULL CHECK (max_attempts > 0),
    priority_no INTEGER DEFAULT 100 NOT NULL CHECK (priority_no >= 0),
    claimed_by VARCHAR2(255 CHAR),
    claimed_at TIMESTAMP(9) WITH TIME ZONE,
    available_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    payload_json CLOB NOT NULL,
    last_error_message CLOB,
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    completed_at TIMESTAMP(9) WITH TIME ZONE,
    enrichment_tier VARCHAR2(32 CHAR) DEFAULT 'default' NOT NULL CHECK (enrichment_tier = 'default'),
    spawned_by_job_id VARCHAR2(128 CHAR) REFERENCES oa_enrichment_job(job_id),
    required_capabilities VARCHAR2(4000 CHAR) DEFAULT '["text"]' NOT NULL,
    CHECK (
        (claimed_by IS NULL AND claimed_at IS NULL) OR
        (claimed_by IS NOT NULL AND claimed_at IS NOT NULL)
    )
);

CREATE INDEX ix_oa_enrichment_job_artifact_id ON oa_enrichment_job(artifact_id);
CREATE INDEX ix_oa_enrichment_job_available_at ON oa_enrichment_job(available_at);
CREATE INDEX ix_oa_enrichment_job_status ON oa_enrichment_job(job_status);
CREATE INDEX ix_oa_enrichment_job_tier_status
    ON oa_enrichment_job(enrichment_tier, job_status, available_at);
CREATE INDEX ix_oa_enrichment_job_spawned_by
    ON oa_enrichment_job(spawned_by_job_id);

CREATE TABLE oa_derivation_run (
    derivation_run_id VARCHAR2(128 CHAR) PRIMARY KEY,
    artifact_id VARCHAR2(128 CHAR) REFERENCES oa_artifact(artifact_id) ON DELETE SET NULL,
    job_id VARCHAR2(128 CHAR) REFERENCES oa_enrichment_job(job_id) ON DELETE SET NULL,
    run_type VARCHAR2(40 CHAR) NOT NULL CHECK (
        run_type IN (
            'artifact_extraction',
            'archive_retrieval',
            'artifact_reconciliation',
            'context_pack_assembly',
            'agent_contributed'
        )
    ),
    pipeline_name VARCHAR2(255 CHAR) NOT NULL,
    pipeline_version VARCHAR2(255 CHAR) NOT NULL,
    provider_name VARCHAR2(255 CHAR),
    model_name VARCHAR2(255 CHAR),
    prompt_version VARCHAR2(64 CHAR),
    run_status VARCHAR2(32 CHAR) NOT NULL CHECK (run_status IN ('running', 'completed', 'failed')),
    input_scope_type VARCHAR2(32 CHAR) NOT NULL CHECK (input_scope_type IN ('artifact', 'segment_window', 'artifact_reduce')),
    input_scope_json CLOB NOT NULL,
    started_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    completed_at TIMESTAMP(9) WITH TIME ZONE,
    error_message CLOB
);

CREATE INDEX ix_oa_derivation_run_artifact_id ON oa_derivation_run(artifact_id);
CREATE INDEX ix_oa_derivation_run_job_id ON oa_derivation_run(job_id);

CREATE TABLE oa_derived_object (
    derived_object_id VARCHAR2(128 CHAR) PRIMARY KEY,
    artifact_id VARCHAR2(128 CHAR) REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    derivation_run_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_derivation_run(derivation_run_id),
    derived_object_type VARCHAR2(32 CHAR) NOT NULL CHECK (
        derived_object_type IN ('summary', 'memory', 'entity')
    ),
    origin_kind VARCHAR2(32 CHAR) NOT NULL CHECK (
        origin_kind IN ('explicit', 'deterministic', 'inferred', 'user_confirmed', 'agent_contributed')
    ),
    object_status VARCHAR2(32 CHAR) NOT NULL CHECK (object_status IN ('active', 'superseded', 'failed', 'rejected')),
    confidence_score BINARY_DOUBLE,
    confidence_label VARCHAR2(32 CHAR),
    scope_type VARCHAR2(32 CHAR) NOT NULL CHECK (scope_type IN ('artifact', 'segment', 'global')),
    scope_id VARCHAR2(512 CHAR) NOT NULL,
    title VARCHAR2(1024 CHAR),
    body_text CLOB,
    object_json CLOB CHECK (object_json IS JSON),
    valid_from TIMESTAMP(9) WITH TIME ZONE,
    valid_to TIMESTAMP(9) WITH TIME ZONE,
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    candidate_key VARCHAR2(512 CHAR) GENERATED ALWAYS AS (JSON_VALUE(object_json, '$.candidate_key' RETURNING VARCHAR2(512 CHAR))) VIRTUAL,
    CHECK (confidence_score IS NULL OR (confidence_score >= 0.0 AND confidence_score <= 1.0)),
    CHECK (
        (derived_object_type = 'entity' AND scope_type = 'global' AND artifact_id IS NULL) OR
        (derived_object_type = 'memory' AND scope_type IN ('artifact', 'segment') AND artifact_id IS NOT NULL) OR
        (derived_object_type = 'summary' AND (
            (scope_type = 'global' AND artifact_id IS NULL) OR
            (scope_type IN ('artifact', 'segment') AND artifact_id IS NOT NULL)
        ))
    )
);

CREATE INDEX ix_oa_derived_object_artifact_id ON oa_derived_object(artifact_id);
CREATE INDEX ix_oa_derived_object_run_id ON oa_derived_object(derivation_run_id);
CREATE INDEX ix_oa_derived_object_type ON oa_derived_object(derived_object_type);
CREATE INDEX ix_oa_derived_object_candidate_key
    ON oa_derived_object(candidate_key);
CREATE INDEX ix_oa_derived_object_fingerprint
    ON oa_derived_object (
        JSON_VALUE(object_json, '$.content_fingerprint' RETURNING VARCHAR2(128 CHAR))
    );
CREATE UNIQUE INDEX ux_oa_derived_object_global_entity_key
    ON oa_derived_object (
        CASE WHEN derived_object_type = 'entity' AND scope_type = 'global' AND object_status = 'active'
            THEN JSON_VALUE(object_json, '$.candidate_key' RETURNING VARCHAR2(512 CHAR)) END
    );

CREATE TABLE oa_memory_writeback_lock (
    lock_bucket NUMBER(5) PRIMARY KEY
);

CREATE TABLE oa_derived_object_embedding (
    derived_object_id VARCHAR2(128 CHAR) PRIMARY KEY REFERENCES oa_derived_object(derived_object_id) ON DELETE CASCADE,
    artifact_id VARCHAR2(128 CHAR) REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    scope_type VARCHAR2(32 CHAR) NOT NULL CHECK (scope_type IN ('artifact', 'segment', 'global')),
    derived_object_type VARCHAR2(32 CHAR) NOT NULL CHECK (derived_object_type IN ('summary', 'memory', 'entity')),
    embedding_provider VARCHAR2(128 CHAR) NOT NULL,
    embedding_model VARCHAR2(255 CHAR) NOT NULL,
    content_text_hash VARCHAR2(128 CHAR) NOT NULL,
    embedding VECTOR(*, FLOAT32) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
);

CREATE INDEX ix_oa_derived_object_embedding_artifact ON oa_derived_object_embedding(artifact_id);

CREATE TABLE oa_object_support (
    support_id VARCHAR2(128 CHAR) PRIMARY KEY,
    derived_object_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_derived_object(derived_object_id) ON DELETE CASCADE,
    artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    derivation_run_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_derivation_run(derivation_run_id),
    segment_id VARCHAR2(128 CHAR) REFERENCES oa_segment(segment_id) ON DELETE SET NULL,
    origin_kind VARCHAR2(32 CHAR) NOT NULL CHECK (
        origin_kind IN ('explicit', 'deterministic', 'inferred', 'user_confirmed', 'agent_contributed')
    ),
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    UNIQUE (derived_object_id, artifact_id, origin_kind)
);

CREATE INDEX ix_oa_object_support_object_id ON oa_object_support(derived_object_id);
CREATE INDEX ix_oa_object_support_artifact_id ON oa_object_support(artifact_id);
CREATE INDEX ix_oa_object_support_run_id ON oa_object_support(derivation_run_id);

CREATE TABLE oa_archive_link (
    archive_link_id VARCHAR2(128 CHAR) PRIMARY KEY,
    source_object_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_derived_object(derived_object_id) ON DELETE CASCADE,
    target_object_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_derived_object(derived_object_id) ON DELETE CASCADE,
    link_type VARCHAR2(32 CHAR) NOT NULL CHECK (
        link_type IN ('supersedes', 'contradicts', 'supports', 'refines', 'about', 'part_of', 'depends_on', 'related_to')
    ),
    predicate VARCHAR2(128 CHAR),
    confidence_score BINARY_DOUBLE,
    rationale CLOB,
    origin_kind VARCHAR2(32 CHAR) DEFAULT 'agent_contributed' NOT NULL,
    contributed_by VARCHAR2(255 CHAR),
    valid_from TIMESTAMP(9) WITH TIME ZONE,
    valid_to TIMESTAMP(9) WITH TIME ZONE,
    invalidated_at TIMESTAMP(9) WITH TIME ZONE,
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    CHECK (source_object_id <> target_object_id)
);

CREATE UNIQUE INDEX ux_oa_archive_link_active
    ON oa_archive_link (
        CASE WHEN invalidated_at IS NULL THEN source_object_id END,
        CASE WHEN invalidated_at IS NULL THEN target_object_id END,
        CASE WHEN invalidated_at IS NULL THEN link_type END
    );
CREATE UNIQUE INDEX ux_oa_archive_link_supersedes_target
    ON oa_archive_link (
        CASE WHEN link_type = 'supersedes' AND invalidated_at IS NULL THEN target_object_id END
    );
CREATE INDEX ix_oa_archive_link_source ON oa_archive_link(source_object_id);
CREATE INDEX ix_oa_archive_link_target ON oa_archive_link(target_object_id);
CREATE INDEX ix_oa_archive_link_type ON oa_archive_link(link_type);

CREATE TABLE oa_link_support (
    link_support_id VARCHAR2(128 CHAR) PRIMARY KEY,
    archive_link_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_archive_link(archive_link_id) ON DELETE CASCADE,
    artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    derivation_run_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_derivation_run(derivation_run_id),
    origin_kind VARCHAR2(32 CHAR) NOT NULL CHECK (
        origin_kind IN ('explicit', 'deterministic', 'inferred', 'user_confirmed', 'agent_contributed')
    ),
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    UNIQUE (archive_link_id, artifact_id, origin_kind)
);

CREATE INDEX ix_oa_link_support_link_id ON oa_link_support(archive_link_id);
CREATE INDEX ix_oa_link_support_artifact_id ON oa_link_support(artifact_id);
CREATE INDEX ix_oa_link_support_run_id ON oa_link_support(derivation_run_id);

CREATE TABLE oa_artifact_extraction_result (
    extraction_result_id VARCHAR2(128 CHAR) PRIMARY KEY,
    artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    job_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_enrichment_job(job_id) ON DELETE CASCADE,
    pipeline_name VARCHAR2(255 CHAR) NOT NULL,
    pipeline_version VARCHAR2(255 CHAR) NOT NULL,
    result_json CLOB NOT NULL,
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
);

CREATE INDEX ix_oa_artifact_extraction_result_artifact_id
    ON oa_artifact_extraction_result(artifact_id);
CREATE INDEX ix_oa_artifact_extraction_result_job_id
    ON oa_artifact_extraction_result(job_id);

CREATE TABLE oa_reconciliation_decision (
    reconciliation_decision_id VARCHAR2(128 CHAR) PRIMARY KEY,
    artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    job_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_enrichment_job(job_id) ON DELETE CASCADE,
    extraction_result_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact_extraction_result(extraction_result_id) ON DELETE CASCADE,
    pipeline_name VARCHAR2(255 CHAR) NOT NULL,
    pipeline_version VARCHAR2(255 CHAR) NOT NULL,
    decision_kind VARCHAR2(32 CHAR) NOT NULL,
    target_kind VARCHAR2(32 CHAR) NOT NULL,
    target_key VARCHAR2(255 CHAR) NOT NULL,
    matched_object_id VARCHAR2(128 CHAR),
    rationale CLOB,
    decision_json CLOB NOT NULL,
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
);

CREATE INDEX ix_oa_reconciliation_decision_artifact_id
    ON oa_reconciliation_decision(artifact_id);

CREATE TABLE oa_enrichment_batch (
    provider_batch_id VARCHAR2(255 CHAR) PRIMARY KEY,
    provider_name VARCHAR2(255 CHAR) NOT NULL,
    stage_name VARCHAR2(255 CHAR) NOT NULL,
    phase_name VARCHAR2(255 CHAR) NOT NULL,
    owner_worker_id VARCHAR2(128 CHAR) NOT NULL,
    batch_status VARCHAR2(32 CHAR) DEFAULT 'running' NOT NULL CHECK (batch_status IN ('running', 'completed', 'failed')),
    context_json CLOB,
    submitted_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    completed_at TIMESTAMP(9) WITH TIME ZONE,
    last_error_message CLOB
);

CREATE INDEX ix_oa_enrichment_batch_stage_status
    ON oa_enrichment_batch(stage_name, batch_status, submitted_at);

CREATE TABLE oa_enrichment_batch_job (
    provider_batch_id VARCHAR2(255 CHAR) NOT NULL REFERENCES oa_enrichment_batch(provider_batch_id) ON DELETE CASCADE,
    job_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_enrichment_job(job_id) ON DELETE CASCADE,
    job_order INTEGER NOT NULL,
    PRIMARY KEY (provider_batch_id, job_id),
    UNIQUE (provider_batch_id, job_order)
);

CREATE INDEX ix_oa_enrichment_batch_job_job_id ON oa_enrichment_batch_job(job_id);

CREATE TABLE oa_review_decision (
    review_decision_id VARCHAR2(128 CHAR) PRIMARY KEY,
    item_id VARCHAR2(256 CHAR) NOT NULL,
    item_kind VARCHAR2(32 CHAR) NOT NULL CHECK (
        item_kind IN (
            'artifact_needs_attention',
            'artifact_missing_summary',
            'object_low_confidence',
            'candidate_key_collision',
            'object_missing_evidence'
        )
    ),
    artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    derived_object_id VARCHAR2(128 CHAR) REFERENCES oa_derived_object(derived_object_id) ON DELETE CASCADE,
    decision_status VARCHAR2(32 CHAR) NOT NULL CHECK (decision_status IN ('noted', 'dismissed', 'resolved')),
    note_text CLOB,
    decided_by VARCHAR2(255 CHAR),
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
);

CREATE INDEX ix_oa_review_decision_artifact_id ON oa_review_decision(artifact_id);
CREATE INDEX ix_oa_review_decision_derived_object_id ON oa_review_decision(derived_object_id);
CREATE INDEX ix_oa_review_decision_item_id ON oa_review_decision(item_id, created_at DESC);
CREATE INDEX ix_oa_review_decision_item_status ON oa_review_decision(item_id, decision_status);

CREATE TABLE oa_artifact_note_property (
    artifact_note_property_id VARCHAR2(128 CHAR) PRIMARY KEY,
    artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    property_key VARCHAR2(255 CHAR) NOT NULL,
    value_kind VARCHAR2(32 CHAR) NOT NULL CHECK (
        value_kind IN ('string', 'number', 'boolean', 'date', 'datetime', 'list', 'null', 'json')
    ),
    value_text CLOB,
    value_json CLOB NOT NULL,
    sequence_no INTEGER NOT NULL CHECK (sequence_no >= 0),
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    UNIQUE (artifact_id, sequence_no)
);

CREATE INDEX ix_oa_artifact_note_property_artifact_id
    ON oa_artifact_note_property(artifact_id);
CREATE INDEX ix_oa_artifact_note_property_key
    ON oa_artifact_note_property(property_key);

CREATE TABLE oa_artifact_note_tag (
    artifact_note_tag_id VARCHAR2(128 CHAR) PRIMARY KEY,
    artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    raw_tag VARCHAR2(255 CHAR) NOT NULL,
    normalized_tag VARCHAR2(255 CHAR) NOT NULL,
    tag_path VARCHAR2(255 CHAR) NOT NULL,
    source_kind VARCHAR2(32 CHAR) NOT NULL CHECK (source_kind IN ('frontmatter', 'inline')),
    sequence_no INTEGER NOT NULL CHECK (sequence_no >= 0),
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    UNIQUE (artifact_id, sequence_no)
);

CREATE INDEX ix_oa_artifact_note_tag_artifact_id ON oa_artifact_note_tag(artifact_id);
CREATE INDEX ix_oa_artifact_note_tag_normalized ON oa_artifact_note_tag(normalized_tag);

CREATE TABLE oa_artifact_note_alias (
    artifact_note_alias_id VARCHAR2(128 CHAR) PRIMARY KEY,
    artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    alias_text VARCHAR2(4000 CHAR) NOT NULL,
    normalized_alias VARCHAR2(4000 BYTE) NOT NULL,
    sequence_no INTEGER NOT NULL CHECK (sequence_no >= 0),
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    UNIQUE (artifact_id, sequence_no)
);

CREATE INDEX ix_oa_artifact_note_alias_artifact_id ON oa_artifact_note_alias(artifact_id);
CREATE INDEX ix_oa_artifact_note_alias_normalized ON oa_artifact_note_alias(normalized_alias);

CREATE TABLE oa_artifact_note_link (
    artifact_note_link_id VARCHAR2(128 CHAR) PRIMARY KEY,
    artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    source_segment_id VARCHAR2(128 CHAR) REFERENCES oa_segment(segment_id) ON DELETE SET NULL,
    link_kind VARCHAR2(32 CHAR) NOT NULL CHECK (link_kind IN ('link', 'embed')),
    target_kind VARCHAR2(32 CHAR) NOT NULL CHECK (target_kind IN ('note', 'heading', 'block', 'external', 'attachment')),
    raw_target VARCHAR2(4000 CHAR) NOT NULL,
    normalized_target VARCHAR2(4000 BYTE),
    display_text VARCHAR2(4000 CHAR),
    target_path VARCHAR2(4000 CHAR),
    target_heading VARCHAR2(4000 CHAR),
    target_block VARCHAR2(4000 CHAR),
    external_url VARCHAR2(4000 CHAR),
    resolved_artifact_id VARCHAR2(128 CHAR) REFERENCES oa_artifact(artifact_id) ON DELETE SET NULL,
    resolution_status VARCHAR2(32 CHAR) NOT NULL CHECK (resolution_status IN ('resolved', 'unresolved', 'external')),
    locator_json CLOB,
    sequence_no INTEGER NOT NULL CHECK (sequence_no >= 0),
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    UNIQUE (artifact_id, sequence_no)
);

CREATE INDEX ix_oa_artifact_note_link_artifact_id ON oa_artifact_note_link(artifact_id);
CREATE INDEX ix_oa_artifact_note_link_resolved_artifact_id ON oa_artifact_note_link(resolved_artifact_id);
CREATE INDEX ix_oa_artifact_note_link_normalized_target ON oa_artifact_note_link(normalized_target);

CREATE TABLE oa_artifact_link (
    artifact_link_id VARCHAR2(128 CHAR) PRIMARY KEY,
    source_artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    target_artifact_id VARCHAR2(128 CHAR) NOT NULL REFERENCES oa_artifact(artifact_id) ON DELETE CASCADE,
    link_type VARCHAR2(32 CHAR) NOT NULL CHECK (link_type IN ('wikilink', 'shared_tag', 'alias', 'reconciled_object')),
    link_value VARCHAR2(4000 BYTE) NOT NULL,
    created_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    UNIQUE (source_artifact_id, target_artifact_id, link_type, link_value),
    CHECK (source_artifact_id <> target_artifact_id)
);

CREATE INDEX ix_oa_artifact_link_source ON oa_artifact_link(source_artifact_id);
CREATE INDEX ix_oa_artifact_link_target ON oa_artifact_link(target_artifact_id);
CREATE INDEX ix_oa_artifact_link_type ON oa_artifact_link(link_type);
