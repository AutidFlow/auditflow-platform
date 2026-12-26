-- Historical evidence remains append-only. Create no obligations for those rows.
ALTER TABLE audit_events ADD COLUMN source_sha256 text CHECK (source_sha256 ~ '^[0-9a-f]{64}$');

-- Different batches can contain the same line. Null canonical references
-- identify collisions with historical records that predate evidence.
CREATE TABLE event_conflicts (
    customer_id varchar(64) NOT NULL,
    event_id varchar(64) NOT NULL,
    source_id varchar(64),
    evidence_key varchar(512) NOT NULL,
    evidence_sha256 text NOT NULL CHECK (evidence_sha256 ~ '^[0-9a-f]{64}$'),
    canonical_key varchar(512),
    canonical_sha256 text,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_id, event_id, evidence_key, evidence_sha256),
    CHECK (starts_with(evidence_key, 'customer_id=' || customer_id || '/'))
);
CREATE TABLE event_replays (LIKE event_conflicts INCLUDING ALL);
REVOKE ALL ON event_conflicts, event_replays FROM PUBLIC;
GRANT INSERT (customer_id, event_id, source_id, evidence_key, evidence_sha256, canonical_key, canonical_sha256)
    ON event_conflicts, event_replays TO auditflow_enrichment;

-- One ordered JSONL batch per customer. Parallel arrays retain the exact
-- reference for each LF-terminated line after settlement clears the payload.
CREATE TABLE event_publications (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id varchar(64) NOT NULL,
    event_ids text[] NOT NULL,
    evidence_keys text[] NOT NULL,
    evidence_sha256 text[] NOT NULL,
    payload bytea,
    created_at timestamptz NOT NULL DEFAULT now(),
    ready_at timestamptz NOT NULL DEFAULT now(),
    lease_token uuid,
    lease_until timestamptz,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    acknowledged_at timestamptz,
    CHECK (cardinality(event_ids) > 0 AND cardinality(event_ids) = cardinality(evidence_keys)
           AND cardinality(event_ids) = cardinality(evidence_sha256)),
    CHECK ((lease_token IS NULL) = (lease_until IS NULL)),
    CHECK ((payload IS NULL) = (acknowledged_at IS NOT NULL))
);
CREATE INDEX event_publications_pending ON event_publications(id) WHERE acknowledged_at IS NULL;
CREATE INDEX event_publications_customer ON event_publications(customer_id, id) WHERE acknowledged_at IS NULL;
REVOKE ALL ON event_publications FROM PUBLIC;
ALTER TABLE event_publications ENABLE ROW LEVEL SECURITY;
GRANT SELECT, INSERT (customer_id, event_ids, evidence_keys, evidence_sha256, payload),
    UPDATE (lease_token, lease_until, attempts, ready_at, acknowledged_at)
    ON event_publications TO auditflow_enrichment;
CREATE POLICY publication_read ON event_publications FOR SELECT TO auditflow_enrichment USING (true);
CREATE POLICY publication_enqueue ON event_publications FOR INSERT TO auditflow_enrichment
    WITH CHECK (acknowledged_at IS NULL AND attempts = 0 AND lease_token IS NULL);
CREATE POLICY publication_progress ON event_publications FOR UPDATE TO auditflow_enrichment
    USING (acknowledged_at IS NULL) WITH CHECK (attempts > 0);

CREATE FUNCTION protect_publication() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.attempts <> OLD.attempts THEN
        IF NEW.attempts <> OLD.attempts + 1 OR OLD.ready_at > clock_timestamp()
           OR OLD.lease_until > clock_timestamp() OR NEW.lease_token IS NULL
           OR NEW.acknowledged_at IS NOT NULL THEN
            RAISE EXCEPTION 'invalid publication claim' USING ERRCODE = '23514';
        END IF;
    ELSIF OLD.lease_token IS NULL OR NEW.lease_token IS NOT NULL THEN
        RAISE EXCEPTION 'invalid publication settlement' USING ERRCODE = '23514';
    END IF;
    IF NEW.acknowledged_at IS NOT NULL THEN
        NEW.payload := NULL;
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION protect_publication() FROM PUBLIC;
CREATE TRIGGER protect_publication BEFORE UPDATE ON event_publications
    FOR EACH ROW EXECUTE FUNCTION protect_publication();

-- Keep just identity and evidence references when removing event details.
CREATE TABLE retired_events (
    customer_id varchar(64) NOT NULL,
    event_id varchar(64) NOT NULL,
    source_sha256 text,
    evidence_key varchar(512),
    evidence_sha256 char(64),
    PRIMARY KEY (customer_id, event_id)
);
REVOKE ALL ON retired_events FROM PUBLIC;
GRANT SELECT ON retired_events TO auditflow_enrichment;

-- Provision separately for an authorized reconciliation session. None of
-- the application logins can enter this role or read quarantine records.
DO $$
BEGIN
    BEGIN
        CREATE ROLE auditflow_reconciliation NOLOGIN;
    EXCEPTION WHEN duplicate_object OR unique_violation THEN
        NULL;
    END;
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'auditflow_reconciliation' AND
               (rolcanlogin OR rolsuper OR rolcreaterole OR rolcreatedb OR rolbypassrls OR rolreplication))
       OR EXISTS (SELECT FROM pg_auth_members WHERE member = 'auditflow_reconciliation'::regrole) THEN
        RAISE EXCEPTION 'unsafe reconciliation capability';
    END IF;
END $$;
GRANT USAGE ON SCHEMA ${flyway:defaultSchema} TO auditflow_reconciliation;
GRANT SELECT ON event_conflicts, event_replays, retired_events TO auditflow_reconciliation;
GRANT SELECT (id, customer_id, event_ids, evidence_keys, evidence_sha256, created_at, attempts, acknowledged_at)
    ON event_publications TO auditflow_reconciliation;
ALTER TABLE event_conflicts ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_replays ENABLE ROW LEVEL SECURITY;
ALTER TABLE retired_events ENABLE ROW LEVEL SECURITY;
CREATE POLICY capture ON event_conflicts FOR INSERT TO auditflow_enrichment WITH CHECK (true);
CREATE POLICY capture ON event_replays FOR INSERT TO auditflow_enrichment WITH CHECK (true);
CREATE POLICY prior_events ON retired_events FOR SELECT TO auditflow_enrichment USING (true);
CREATE POLICY reconcile ON event_conflicts FOR SELECT TO auditflow_reconciliation
    USING (customer_id = current_setting('auditflow.customer_id', true));
CREATE POLICY reconcile ON event_replays FOR SELECT TO auditflow_reconciliation
    USING (customer_id = current_setting('auditflow.customer_id', true));
CREATE POLICY reconcile ON retired_events FOR SELECT TO auditflow_reconciliation
    USING (customer_id = current_setting('auditflow.customer_id', true));
CREATE POLICY reconcile ON event_publications FOR SELECT TO auditflow_reconciliation
    USING (customer_id = current_setting('auditflow.customer_id', true));

CREATE OR REPLACE FUNCTION purge_expired_events(cutoff timestamptz, batch_size integer)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, ${flyway:defaultSchema}, pg_temp AS $$
DECLARE
    removed integer;
BEGIN
    IF cutoff IS NULL OR cutoff > clock_timestamp() - interval '24 hours'
       OR batch_size IS NULL OR batch_size < 1 THEN
        RAISE EXCEPTION 'invalid retention request';
    END IF;
    -- Acquire before taking a snapshot, paired with writers' ROW EXCLUSIVE.
    -- Readers continue during this bounded move.
    LOCK TABLE audit_events IN SHARE ROW EXCLUSIVE MODE;
    WITH expired AS (
        DELETE FROM audit_events WHERE (customer_id, event_id) IN (
            SELECT e.customer_id, e.event_id FROM audit_events e
            WHERE occurred_at < cutoff AND NOT EXISTS (
                SELECT FROM event_publications p WHERE p.acknowledged_at IS NULL
                    AND p.customer_id = e.customer_id AND e.event_id = ANY(p.event_ids)
            ) ORDER BY occurred_at LIMIT batch_size
        ) RETURNING customer_id, event_id, source_sha256, evidence_key, evidence_sha256
    )
    INSERT INTO retired_events SELECT * FROM expired;
    GET DIAGNOSTICS removed = ROW_COUNT;
    RETURN removed;
END $$;

CREATE FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_16(active_schema name)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM ${flyway:defaultSchema}.auditflow_require_schema_15(active_schema);
    IF NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.flyway_schema_history
                   WHERE version = '16' AND success AND type = 'SQL') THEN
        RAISE EXCEPTION 'incomplete application migrations';
    END IF;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_16(name) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_16(name)
    TO auditflow_gateway, auditflow_guest, auditflow_ingestion, auditflow_enrichment, auditflow_alerting;
