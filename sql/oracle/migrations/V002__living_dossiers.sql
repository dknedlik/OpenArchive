DECLARE
    index_count INTEGER;

    PROCEDURE replace_check(
        target_table VARCHAR2,
        target_constraint VARCHAR2,
        old_condition_marker VARCHAR2,
        new_condition VARCHAR2
    ) IS
        existing_count INTEGER;
    BEGIN
        SELECT COUNT(*) INTO existing_count FROM user_constraints
        WHERE table_name = target_table AND constraint_name = target_constraint;
        IF existing_count = 0 THEN
            EXECUTE IMMEDIATE 'ALTER TABLE ' || target_table || ' ADD CONSTRAINT '
                || target_constraint || ' CHECK (' || new_condition || ')';
        END IF;
        FOR rec IN (
            SELECT constraint_name FROM user_constraints
            WHERE table_name = target_table AND constraint_type = 'C'
              AND LOWER(search_condition_vc) LIKE old_condition_marker
              AND constraint_name <> target_constraint
        ) LOOP
            EXECUTE IMMEDIATE 'ALTER TABLE ' || target_table || ' DROP CONSTRAINT "'
                || rec.constraint_name || '"';
        END LOOP;
    END;

BEGIN
    replace_check(
        'OA_ENRICHMENT_JOB', 'CK_OA_JOB_TYPE', '%artifact_preprocess%',
        'job_type IN (''artifact_preprocess'', ''artifact_extract'', ''artifact_reconcile'', ''object_reconcile'', ''derived_object_embed'', ''entity_consolidate'')'
    );
    replace_check(
        'OA_DERIVATION_RUN', 'CK_OA_DERIVATION_RUN_TYPE', '%artifact_extraction%',
        'run_type IN (''artifact_extraction'', ''archive_retrieval'', ''artifact_reconciliation'', ''context_pack_assembly'', ''agent_contributed'', ''entity_consolidation'')'
    );
    replace_check(
        'OA_DERIVATION_RUN', 'OA_DERIVATION_RUN_INPUT_SCOPE_TYPE_CHECK', '%segment_window%',
        'input_scope_type IN (''artifact'', ''segment_window'', ''artifact_reduce'', ''global'')'
    );

    SELECT COUNT(*) INTO index_count FROM user_indexes
    WHERE index_name = 'UX_OA_JOB_ACTIVE_CONSOLIDATION';
    IF index_count = 0 THEN
        EXECUTE IMMEDIATE 'CREATE UNIQUE INDEX ux_oa_job_active_consolidation ON oa_enrichment_job (
            CASE WHEN job_type = ''entity_consolidate'' AND job_status IN (''pending'', ''running'', ''retryable'')
                 THEN JSON_VALUE(payload_json, ''$.entity_id'' RETURNING VARCHAR2(128 CHAR)) END
        )';
    END IF;
END;
/
