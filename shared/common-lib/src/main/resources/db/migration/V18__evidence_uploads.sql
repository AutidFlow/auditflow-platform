-- Enrichment compares identities and references. It never reads historical payloads.
REVOKE SELECT ON audit_events FROM auditflow_enrichment;
GRANT SELECT (customer_id, event_id, source_sha256, evidence_key, evidence_sha256)
    ON audit_events TO auditflow_enrichment;
REVOKE UPDATE (ready_at) ON event_publications FROM auditflow_enrichment;

-- One receipt per successful, checksum-protected conditional PUT. Commit
-- before the event transaction. No historical key proves a successful PUT.
CREATE TABLE evidence_uploads (
    bucket text NOT NULL CHECK (bucket <> ''),
    evidence_key varchar(512) NOT NULL,
    object_sha256 text NOT NULL CHECK (object_sha256 ~ '^[0-9a-f]{64}$'),
    customer_id varchar(64) GENERATED ALWAYS AS (split_part(split_part(evidence_key, '/', 1), '=', 2)) STORED,
    confirmed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (bucket, evidence_key),
    CHECK (customer_id <> '' AND starts_with(evidence_key, 'customer_id=' || customer_id || '/day=')
           AND right(evidence_key, 71) = '/' || object_sha256 || '.jsonl')
);
REVOKE ALL ON evidence_uploads FROM PUBLIC;
ALTER TABLE evidence_uploads ENABLE ROW LEVEL SECURITY;
GRANT INSERT (bucket, evidence_key, object_sha256) ON evidence_uploads TO auditflow_enrichment;
CREATE POLICY capture ON evidence_uploads FOR INSERT TO auditflow_enrichment WITH CHECK (true);
GRANT SELECT ON evidence_uploads TO auditflow_reconciliation;
CREATE POLICY reconcile ON evidence_uploads FOR SELECT TO auditflow_reconciliation
    USING (customer_id = current_setting('auditflow.customer_id', true));

-- A writer can check a specific upload without listing any customer's keys.
CREATE FUNCTION evidence_upload_confirmed(text, text, text)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT EXISTS (SELECT FROM ${flyway:defaultSchema}.evidence_uploads
                   WHERE bucket = $1 AND evidence_key = $2 AND object_sha256 = $3)
$$;
REVOKE ALL ON FUNCTION evidence_upload_confirmed(text, text, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION evidence_upload_confirmed(text, text, text) TO auditflow_enrichment;

CREATE FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_18(active_schema name)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM ${flyway:defaultSchema}.auditflow_require_schema_17(active_schema);
    IF NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.flyway_schema_history
                   WHERE version = '18' AND success AND type = 'SQL') THEN
        RAISE EXCEPTION 'incomplete application migrations';
    END IF;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_18(name) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_18(name)
    TO auditflow_gateway, auditflow_guest, auditflow_ingestion, auditflow_enrichment, auditflow_alerting;
