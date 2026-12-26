-- The event may be retired before its Kafka message arrives. Return only
-- the key for a matching line, never the contents or another line's digest.
CREATE FUNCTION alert_evidence_key(customer text, event text, digest text, include_retired boolean DEFAULT true)
RETURNS text
LANGUAGE sql STABLE STRICT SECURITY DEFINER
SET search_path = pg_catalog, ${flyway:defaultSchema}, pg_temp AS $$
    SELECT evidence_key FROM audit_events
    WHERE customer_id = customer AND event_id = event AND evidence_sha256 = digest
      AND starts_with(evidence_key, 'customer_id=' || customer || '/')
    UNION ALL
    SELECT evidence_key FROM retired_events
    WHERE include_retired AND customer_id = customer AND event_id = event AND evidence_sha256 = digest
      AND starts_with(evidence_key, 'customer_id=' || customer || '/')
$$;
REVOKE ALL ON FUNCTION alert_evidence_key FROM PUBLIC;
GRANT EXECUTE ON FUNCTION alert_evidence_key TO auditflow_alerting;

-- A null pair records that the original match cannot be verified.
ALTER TABLE alert_history
    ADD COLUMN evidence_key varchar(512),
    ADD COLUMN evidence_sha256 text,
    ADD CONSTRAINT alert_evidence_pair CHECK (
        (evidence_key IS NULL AND evidence_sha256 IS NULL)
        OR (evidence_key IS NOT NULL AND evidence_sha256 IS NOT NULL
            AND starts_with(evidence_key, 'customer_id=' || customer_id || '/')
            AND evidence_sha256 ~ '^[0-9a-f]{64}$')
    );

-- Keep V14's delivery policy and restricted UPDATE columns intact. A sender
-- cannot create an unverified receipt or attach another object's key.
CREATE POLICY verified_alert_insert ON alert_history AS RESTRICTIVE
    FOR INSERT TO auditflow_alerting
    WITH CHECK (evidence_key = alert_evidence_key(customer_id, event_id, evidence_sha256));
CREATE POLICY verified_alert_update ON alert_history AS RESTRICTIVE
    FOR UPDATE TO auditflow_alerting USING (evidence_sha256 IS NOT NULL);

-- A historical pending attempt has no binding to a particular event line.
-- Close it under the migration's exclusive table lock. This is the sole
-- transition without a claim. Preserve all successful channel receipts.
ALTER TABLE alert_history DISABLE TRIGGER protect_alert_delivery;
UPDATE alert_history SET next_attempt_at = NULL, delivery = CASE
    WHEN coalesce(notified_channels, '') = '' THEN 'FAILED'
    WHEN nullif(channels, '') IS NOT NULL
         AND string_to_array(channels, ',') <@ string_to_array(notified_channels, ',') THEN 'SENT'
    ELSE 'PARTIAL' END
WHERE delivery = 'PENDING' AND evidence_sha256 IS NULL;
ALTER TABLE alert_history ENABLE TRIGGER protect_alert_delivery;

CREATE FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_17(active_schema name)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM ${flyway:defaultSchema}.auditflow_require_schema_16(active_schema);
    IF NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.flyway_schema_history
                   WHERE version = '17' AND success AND type = 'SQL') THEN
        RAISE EXCEPTION 'incomplete application migrations';
    END IF;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_17(name) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_17(name)
    TO auditflow_gateway, auditflow_guest, auditflow_ingestion, auditflow_enrichment, auditflow_alerting;
