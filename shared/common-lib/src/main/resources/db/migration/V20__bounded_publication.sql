-- When the stored evidence of a batch did not match its publication for the first time.
-- Somebody has to repair it, so its customer's backlog does not count against the others.
ALTER TABLE ${flyway:defaultSchema}.event_publications ADD COLUMN refused_at timestamptz;
CREATE INDEX event_publications_refused ON ${flyway:defaultSchema}.event_publications(customer_id)
    WHERE refused_at IS NOT NULL;
-- To count the events that wait, for each customer and many times a second. The arrays are stored apart and compressed.
-- Null in older rows, which are counted from the array. The table is not read again to check them.
ALTER TABLE ${flyway:defaultSchema}.event_publications ADD COLUMN event_count integer;
ALTER TABLE ${flyway:defaultSchema}.event_publications
    ADD CONSTRAINT event_publications_event_count CHECK (event_count = cardinality(event_ids)) NOT VALID;
GRANT INSERT (event_count) ON ${flyway:defaultSchema}.event_publications TO auditflow_enrichment;

GRANT UPDATE (refused_at) ON ${flyway:defaultSchema}.event_publications TO auditflow_enrichment;
GRANT SELECT (refused_at) ON ${flyway:defaultSchema}.event_publications TO auditflow_reconciliation;

-- A claim is short, so that another copy soon takes over from one that was killed. Its holder
-- can now extend it, and refuse the batch. Everything else is as it was.
CREATE OR REPLACE FUNCTION ${flyway:defaultSchema}.protect_publication() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.attempts <> OLD.attempts THEN
        IF NEW.attempts <> OLD.attempts + 1 OR OLD.ready_at > clock_timestamp()
           OR OLD.lease_until > clock_timestamp() OR NEW.lease_token IS NULL
           OR NEW.acknowledged_at IS NOT NULL OR NEW.refused_at IS DISTINCT FROM OLD.refused_at THEN
            RAISE EXCEPTION 'invalid publication claim' USING ERRCODE = '23514';
        END IF;
    ELSIF NEW.lease_token IS NOT NULL THEN
        IF OLD.lease_token IS DISTINCT FROM NEW.lease_token OR OLD.lease_until <= clock_timestamp()
           OR NEW.lease_until < OLD.lease_until OR NEW.lease_until > clock_timestamp() + interval '1 minute'
           OR NEW.acknowledged_at IS NOT NULL OR (OLD.refused_at IS NOT NULL AND NEW.refused_at IS DISTINCT FROM OLD.refused_at) THEN
            RAISE EXCEPTION 'invalid publication lease' USING ERRCODE = '23514';
        END IF;
    ELSIF OLD.lease_token IS NULL OR NEW.refused_at IS DISTINCT FROM OLD.refused_at THEN
        RAISE EXCEPTION 'invalid publication settlement' USING ERRCODE = '23514';
    END IF;
    IF NEW.acknowledged_at IS NOT NULL THEN
        NEW.payload := NULL;
    END IF;
    RETURN NEW;
END $$;

CREATE FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_20(active_schema name)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM ${flyway:defaultSchema}.auditflow_require_schema_19(active_schema);
    IF NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.flyway_schema_history
                   WHERE version = '20' AND success AND type = 'SQL') THEN
        RAISE EXCEPTION 'incomplete application migrations';
    END IF;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_20(name) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_20(name)
    TO auditflow_gateway, auditflow_guest, auditflow_ingestion, auditflow_enrichment, auditflow_alerting;
