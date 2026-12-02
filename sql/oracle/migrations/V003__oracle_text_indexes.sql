DECLARE
    index_count INTEGER;
BEGIN
    SELECT COUNT(*) INTO index_count FROM user_indexes
    WHERE index_name = 'IX_OA_SEGMENT_TEXT_CTX';
    IF index_count = 0 THEN
        EXECUTE IMMEDIATE 'CREATE INDEX ix_oa_segment_text_ctx ON oa_segment(text_content)
            INDEXTYPE IS CTXSYS.CONTEXT
            PARAMETERS (''STOPLIST CTXSYS.EMPTY_STOPLIST SYNC (ON COMMIT)'')';
    END IF;

    SELECT COUNT(*) INTO index_count FROM user_indexes
    WHERE index_name = 'IX_OA_DERIVED_OBJECT_BODY_CTX';
    IF index_count = 0 THEN
        EXECUTE IMMEDIATE 'CREATE INDEX ix_oa_derived_object_body_ctx ON oa_derived_object(body_text)
            INDEXTYPE IS CTXSYS.CONTEXT
            PARAMETERS (''STOPLIST CTXSYS.EMPTY_STOPLIST SYNC (ON COMMIT)'')';
    END IF;
END;
/
