-- V2 data model refactor:
-- 1. Support synthetic mcp_live session artifacts (nullable import_id + unique session_key)
-- 2. Simplify DerivedObjectType to summary | memory | entity
-- 3. Add global scope, nullable artifact_id on derived objects / runs / jobs / embeddings,
--    and factual validity columns (valid_from, valid_to)
-- 4. Drop dual supersession column supersedes_derived_object_id and unused oa_context_pack_cache
-- 5. Add oa_object_support many-to-many evidence table
-- 6. Upgrade oa_archive_link to 8 typed predicates, raw predicate, factual validity,
--    invalidated_at revision retirement, and active-only partial unique index
-- 7. Include summary classification metadata in oa_derived_object.search_tsv

-- 1. Source types & live session artifacts
ALTER TABLE oa_import
    DROP CONSTRAINT IF EXISTS oa_import_source_type_check;
ALTER TABLE oa_import
    ADD CONSTRAINT oa_import_source_type_check CHECK (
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
    );

ALTER TABLE oa_artifact
    ALTER COLUMN import_id DROP NOT NULL;

ALTER TABLE oa_artifact
    ADD COLUMN IF NOT EXISTS session_key TEXT;

CREATE UNIQUE INDEX IF NOT EXISTS ux_oa_artifact_session_key
    ON oa_artifact (session_key)
    WHERE session_key IS NOT NULL;

ALTER TABLE oa_artifact
    DROP CONSTRAINT IF EXISTS oa_artifact_source_type_check;
ALTER TABLE oa_artifact
    ADD CONSTRAINT oa_artifact_source_type_check CHECK (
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
    );

-- 2. Nullable artifact_id and object_reconcile job type on oa_enrichment_job
ALTER TABLE oa_enrichment_job
    ALTER COLUMN artifact_id DROP NOT NULL;

ALTER TABLE oa_enrichment_job
    DROP CONSTRAINT IF EXISTS ck_oa_job_type;
ALTER TABLE oa_enrichment_job
    ADD CONSTRAINT ck_oa_job_type CHECK (
        job_type IN (
            'artifact_preprocess',
            'artifact_extract',
            'artifact_reconcile',
            'object_reconcile',
            'derived_object_embed'
        )
    );

-- 3. Nullable artifact_id on oa_derivation_run (SET NULL on artifact delete so
--    global canonical objects keep their provenance run)
ALTER TABLE oa_derivation_run
    ALTER COLUMN artifact_id DROP NOT NULL;

DO $$
DECLARE
    fk_name TEXT;
BEGIN
    SELECT tc.constraint_name INTO fk_name
    FROM information_schema.table_constraints tc
    JOIN information_schema.key_column_usage kcu
      ON tc.constraint_name = kcu.constraint_name
     AND tc.table_schema = kcu.table_schema
    WHERE tc.table_name = 'oa_derivation_run'
      AND tc.constraint_type = 'FOREIGN KEY'
      AND kcu.column_name = 'artifact_id'
    LIMIT 1;
    IF fk_name IS NOT NULL THEN
        EXECUTE format('ALTER TABLE oa_derivation_run DROP CONSTRAINT %I', fk_name);
    END IF;
END $$;

ALTER TABLE oa_derivation_run
    ADD CONSTRAINT fk_oa_derivation_run_artifact
    FOREIGN KEY (artifact_id) REFERENCES oa_artifact (artifact_id) ON DELETE SET NULL;

DO $$
DECLARE
    fk_name TEXT;
BEGIN
    SELECT tc.constraint_name INTO fk_name
    FROM information_schema.table_constraints tc
    JOIN information_schema.key_column_usage kcu
      ON tc.constraint_name = kcu.constraint_name
     AND tc.table_schema = kcu.table_schema
    WHERE tc.table_name = 'oa_derivation_run'
      AND tc.constraint_type = 'FOREIGN KEY'
      AND kcu.column_name = 'job_id'
    LIMIT 1;
    IF fk_name IS NOT NULL THEN
        EXECUTE format('ALTER TABLE oa_derivation_run DROP CONSTRAINT %I', fk_name);
    END IF;
END $$;

ALTER TABLE oa_derivation_run
    ADD CONSTRAINT fk_oa_derivation_run_job
    FOREIGN KEY (job_id) REFERENCES oa_enrichment_job (job_id) ON DELETE SET NULL;

-- 4. Simplify oa_derived_object
ALTER TABLE oa_derived_object
    ALTER COLUMN artifact_id DROP NOT NULL;

ALTER TABLE oa_derived_object
    DROP COLUMN IF EXISTS supersedes_derived_object_id;

ALTER TABLE oa_derived_object
    ADD COLUMN IF NOT EXISTS valid_from TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS valid_to TIMESTAMPTZ;

ALTER TABLE oa_derived_object
    DROP CONSTRAINT IF EXISTS ck_oa_derived_object_type;
ALTER TABLE oa_derived_object
    ADD CONSTRAINT ck_oa_derived_object_type CHECK (
        derived_object_type IN ('summary', 'memory', 'entity')
    );

ALTER TABLE oa_derived_object
    DROP CONSTRAINT IF EXISTS oa_derived_object_scope_type_check;
ALTER TABLE oa_derived_object
    ADD CONSTRAINT oa_derived_object_scope_type_check CHECK (
        scope_type IN ('artifact', 'segment', 'global')
    );

ALTER TABLE oa_derived_object
    DROP CONSTRAINT IF EXISTS ck_oa_derived_object_scope_artifact;
ALTER TABLE oa_derived_object
    ADD CONSTRAINT ck_oa_derived_object_scope_artifact CHECK (
        (derived_object_type = 'entity' AND scope_type = 'global' AND artifact_id IS NULL) OR
        (derived_object_type = 'memory' AND scope_type IN ('artifact', 'segment') AND artifact_id IS NOT NULL) OR
        (derived_object_type = 'summary' AND (
            (scope_type = 'global' AND artifact_id IS NULL) OR
            (scope_type IN ('artifact', 'segment') AND artifact_id IS NOT NULL)
        ))
    );

CREATE UNIQUE INDEX IF NOT EXISTS ux_oa_derived_object_global_entity_key
    ON oa_derived_object (candidate_key)
    WHERE derived_object_type = 'entity'
      AND scope_type = 'global'
      AND object_status = 'active'
      AND candidate_key IS NOT NULL
      AND candidate_key <> '';

-- Rebuild search_tsv as trigger-maintained so Summary classification metadata stays indexed
DROP INDEX IF EXISTS ix_oa_derived_object_search_tsv;
ALTER TABLE oa_derived_object DROP COLUMN IF EXISTS search_tsv;
ALTER TABLE oa_derived_object ADD COLUMN search_tsv tsvector;

CREATE OR REPLACE FUNCTION oa_derived_object_refresh_search_tsv()
RETURNS trigger AS $$
DECLARE
    classifications_text TEXT;
BEGIN
    SELECT COALESCE(string_agg(elem->>'classification_value', ' '), '')
      INTO classifications_text
      FROM jsonb_array_elements(COALESCE(NEW.object_json->'classifications', '[]'::jsonb)) elem;
    NEW.search_tsv :=
        setweight(to_tsvector('english', COALESCE(NEW.title, '')), 'A') ||
        setweight(to_tsvector('english', COALESCE(NEW.body_text, '')), 'B') ||
        setweight(to_tsvector('english', COALESCE(classifications_text, '')), 'C');
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_oa_derived_object_search_tsv ON oa_derived_object;
CREATE TRIGGER trg_oa_derived_object_search_tsv
    BEFORE INSERT OR UPDATE OF title, body_text, object_json ON oa_derived_object
    FOR EACH ROW
    EXECUTE FUNCTION oa_derived_object_refresh_search_tsv();

UPDATE oa_derived_object SET title = title;

CREATE INDEX ix_oa_derived_object_search_tsv
    ON oa_derived_object USING GIN (search_tsv);

-- 5. Update oa_derived_object_embedding for nullable artifact_id and 3 object types
ALTER TABLE oa_derived_object_embedding
    ALTER COLUMN artifact_id DROP NOT NULL;

ALTER TABLE oa_derived_object_embedding
    ADD COLUMN IF NOT EXISTS scope_type TEXT NOT NULL DEFAULT 'artifact'
    CHECK (scope_type IN ('artifact', 'segment', 'global'));

ALTER TABLE oa_derived_object_embedding
    DROP CONSTRAINT IF EXISTS oa_derived_object_embedding_derived_object_type_check;
ALTER TABLE oa_derived_object_embedding
    ADD CONSTRAINT oa_derived_object_embedding_derived_object_type_check CHECK (
        derived_object_type IN ('summary', 'memory', 'entity')
    );

-- 6. Many-to-many object support / evidence table
CREATE TABLE IF NOT EXISTS oa_object_support (
    support_id         TEXT PRIMARY KEY,
    derived_object_id  TEXT NOT NULL REFERENCES oa_derived_object (derived_object_id) ON DELETE CASCADE,
    artifact_id        TEXT NOT NULL REFERENCES oa_artifact (artifact_id) ON DELETE CASCADE,
    derivation_run_id  TEXT NOT NULL REFERENCES oa_derivation_run (derivation_run_id),
    segment_id         TEXT REFERENCES oa_segment (segment_id) ON DELETE SET NULL,
    origin_kind        TEXT NOT NULL CHECK (
        origin_kind IN ('explicit', 'deterministic', 'inferred', 'user_confirmed', 'agent_contributed')
    ),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_oa_object_support_object_artifact_origin
        UNIQUE (derived_object_id, artifact_id, origin_kind)
);

CREATE INDEX IF NOT EXISTS ix_oa_object_support_object_id ON oa_object_support (derived_object_id);
CREATE INDEX IF NOT EXISTS ix_oa_object_support_artifact_id ON oa_object_support (artifact_id);
CREATE INDEX IF NOT EXISTS ix_oa_object_support_run_id ON oa_object_support (derivation_run_id);

-- 7. Upgrade oa_archive_link (cascade on physical object delete + typed edges + active unique indexes)
DO $$
DECLARE
    fk_rec RECORD;
BEGIN
    FOR fk_rec IN
        SELECT tc.constraint_name
        FROM information_schema.table_constraints tc
        WHERE tc.table_name = 'oa_archive_link'
          AND tc.constraint_type = 'FOREIGN KEY'
    LOOP
        EXECUTE format('ALTER TABLE oa_archive_link DROP CONSTRAINT %I', fk_rec.constraint_name);
    END LOOP;
END $$;

ALTER TABLE oa_archive_link
    ADD CONSTRAINT fk_oa_archive_link_source
    FOREIGN KEY (source_object_id) REFERENCES oa_derived_object (derived_object_id) ON DELETE CASCADE,
    ADD CONSTRAINT fk_oa_archive_link_target
    FOREIGN KEY (target_object_id) REFERENCES oa_derived_object (derived_object_id) ON DELETE CASCADE;

ALTER TABLE oa_archive_link
    DROP CONSTRAINT IF EXISTS ck_oa_archive_link_type;
ALTER TABLE oa_archive_link
    ADD CONSTRAINT ck_oa_archive_link_type CHECK (
        link_type IN (
            'supersedes',
            'contradicts',
            'supports',
            'refines',
            'about',
            'part_of',
            'depends_on',
            'related_to'
        )
    );

ALTER TABLE oa_archive_link
    ADD COLUMN IF NOT EXISTS predicate TEXT,
    ADD COLUMN IF NOT EXISTS valid_from TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS valid_to TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS invalidated_at TIMESTAMPTZ;

DROP INDEX IF EXISTS uq_oa_archive_link_edge;
CREATE UNIQUE INDEX IF NOT EXISTS ux_oa_archive_link_active
    ON oa_archive_link (source_object_id, target_object_id, link_type)
    WHERE invalidated_at IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS ux_oa_archive_link_supersedes_target
    ON oa_archive_link (target_object_id)
    WHERE link_type = 'supersedes' AND invalidated_at IS NULL;

-- 7b. Per-artifact link evidence table
CREATE TABLE IF NOT EXISTS oa_link_support (
    link_support_id    TEXT PRIMARY KEY,
    archive_link_id    TEXT NOT NULL REFERENCES oa_archive_link (archive_link_id) ON DELETE CASCADE,
    artifact_id        TEXT NOT NULL REFERENCES oa_artifact (artifact_id) ON DELETE CASCADE,
    derivation_run_id  TEXT NOT NULL REFERENCES oa_derivation_run (derivation_run_id),
    origin_kind        TEXT NOT NULL CHECK (
        origin_kind IN ('explicit', 'deterministic', 'inferred', 'user_confirmed', 'agent_contributed')
    ),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_oa_link_support_link_artifact_origin
        UNIQUE (archive_link_id, artifact_id, origin_kind)
);

CREATE INDEX IF NOT EXISTS ix_oa_link_support_link_id ON oa_link_support (archive_link_id);
CREATE INDEX IF NOT EXISTS ix_oa_link_support_artifact_id ON oa_link_support (artifact_id);
CREATE INDEX IF NOT EXISTS ix_oa_link_support_run_id ON oa_link_support (derivation_run_id);

-- 8. Drop unused legacy cache table
DROP TABLE IF EXISTS oa_context_pack_cache;
