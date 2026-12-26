-- What each database source has proven it delivered. A hole between two spans
-- is the gap, and the later span says why. Number spans per source. A shared
-- sequence would show one customer how often the others break.
CREATE TABLE ${flyway:defaultSchema}.source_coverage (
    customer_id varchar(64) NOT NULL,
    source_id varchar(64) NOT NULL REFERENCES ${flyway:defaultSchema}.ingestion_sources(source_id),
    span integer NOT NULL CHECK (span > 0),
    covered_from timestamptz NOT NULL,
    covered_to timestamptz NOT NULL,
    opened_because text NOT NULL CHECK (opened_because IN ('FIRST_ENROLLMENT', 'CHECKPOINT_LOST', 'LOG_REPLACED',
                                                           'RECORDING_OFF', 'EVENTS_REFUSED', 'LEDGER_BEHIND')),
    -- Our clock, after the broker acknowledged everything the span claims
    confirmed_at timestamptz NOT NULL,
    -- A live source moves confirmed_at ahead of processing every few seconds.
    -- Keep how far the span was processed, and one earlier claim to check next.
    processed_to timestamptz,
    checking_to timestamptz,
    checking_at timestamptz,
    PRIMARY KEY (customer_id, source_id, span),
    CHECK (covered_to >= covered_from),
    CHECK ((checking_to IS NULL) = (checking_at IS NULL))
);
REVOKE ALL ON ${flyway:defaultSchema}.source_coverage FROM PUBLIC;

-- Null means a proven source with no history. Anything else unproven fails,
-- so that a withdrawn credential cannot pass for a first enrollment.
CREATE FUNCTION ${flyway:defaultSchema}.source_coverage_state(presented bytea)
RETURNS timestamptz LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    tenant text;
    source text;
BEGIN
    SELECT r.customer_id, r.source_id INTO tenant, source
        FROM ${flyway:defaultSchema}.resolve_ingestion_source(presented) r WHERE r.mysql_instance IS NOT NULL;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'source cannot confirm coverage' USING ERRCODE = '42501';
    END IF;
    RETURN (SELECT max(c.covered_to) FROM ${flyway:defaultSchema}.source_coverage c
            WHERE c.customer_id = tenant AND c.source_id = source);
END $$;

CREATE FUNCTION ${flyway:defaultSchema}.record_source_coverage(
    presented bytea, proven_from timestamptz, proven_to timestamptz, reason text
) RETURNS timestamptz LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    tenant text;
    source text;
    latest ${flyway:defaultSchema}.source_coverage%ROWTYPE;
    earlier timestamptz;
    processed timestamptz;
BEGIN
    -- The source's clock may run a little ahead of ours
    IF proven_from IS NULL OR proven_to IS NULL OR NOT isfinite(proven_from) OR proven_to < proven_from
       OR proven_to > clock_timestamp() + interval '5 minutes'
       OR reason NOT IN ('FIRST_ENROLLMENT', 'CHECKPOINT_LOST', 'LOG_REPLACED', 'RECORDING_OFF',
                         'EVENTS_REFUSED', 'LEDGER_BEHIND') THEN
        RAISE EXCEPTION 'invalid coverage claim' USING ERRCODE = '22023';
    END IF;
    SELECT r.customer_id, r.source_id INTO tenant, source
        FROM ${flyway:defaultSchema}.resolve_ingestion_source(presented) r WHERE r.mysql_instance IS NOT NULL;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'source cannot confirm coverage' USING ERRCODE = '42501';
    END IF;
    -- One claim at a time per source. A retirement that got here first wins.
    PERFORM FROM ${flyway:defaultSchema}.ingestion_sources s
        WHERE s.source_id = source AND s.retired_at IS NULL FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'source cannot confirm coverage' USING ERRCODE = '42501';
    END IF;
    SELECT * INTO latest FROM ${flyway:defaultSchema}.source_coverage c
        WHERE c.customer_id = tenant AND c.source_id = source ORDER BY c.span DESC LIMIT 1;
    IF NOT FOUND THEN
        INSERT INTO ${flyway:defaultSchema}.source_coverage
            VALUES (tenant, source, 1, proven_from, proven_to, coalesce(reason, 'FIRST_ENROLLMENT'), clock_timestamp());
        RETURN proven_to;
    END IF;

    -- We decide whether this is a fresh start, whatever the collector believes
    IF reason = 'FIRST_ENROLLMENT' AND (latest.span > 1 OR proven_from <> latest.covered_from) THEN
        reason := 'CHECKPOINT_LOST';
    ELSIF reason IS NULL AND proven_from > latest.covered_to THEN
        reason := 'LEDGER_BEHIND';
    END IF;

    -- A claim repeated after a lost answer or an unsaved checkpoint has the
    -- same reason and start. Spans never overlap, so compare where it began.
    SELECT c.covered_to INTO earlier FROM ${flyway:defaultSchema}.source_coverage c
        WHERE c.customer_id = tenant AND c.source_id = source AND c.span = latest.span - 1;
    IF reason IS NULL OR (reason = latest.opened_because
                          AND greatest(proven_from, earlier) = latest.covered_from) THEN
        SELECT p.through INTO processed FROM ${flyway:defaultSchema}.processing_confirmed p;
        IF processed >= latest.confirmed_at THEN
            latest.processed_to := latest.covered_to;
            latest.checking_at := NULL;
        ELSIF processed >= latest.checking_at THEN
            latest.processed_to := latest.checking_to;
            latest.checking_at := NULL;
        END IF;
        IF latest.checking_at IS NULL THEN
            latest.checking_to := latest.covered_to;
            latest.checking_at := latest.confirmed_at;
        END IF;
        UPDATE ${flyway:defaultSchema}.source_coverage c
           SET covered_to = greatest(c.covered_to, proven_to), confirmed_at = clock_timestamp(),
               processed_to = latest.processed_to, checking_to = latest.checking_to, checking_at = latest.checking_at
         WHERE c.customer_id = tenant AND c.source_id = source AND c.span = latest.span;
    ELSE
        INSERT INTO ${flyway:defaultSchema}.source_coverage
            VALUES (tenant, source, latest.span + 1, greatest(proven_from, latest.covered_to),
                    greatest(proven_to, latest.covered_to), reason, clock_timestamp());
    END IF;
    RETURN greatest(latest.covered_to, proven_to);
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.source_coverage_state(bytea),
    ${flyway:defaultSchema}.record_source_coverage(bytea, timestamptz, timestamptz, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.source_coverage_state(bytea),
    ${flyway:defaultSchema}.record_source_coverage(bytea, timestamptz, timestamptz, text) TO auditflow_ingestion;

-- One receipt per record that a consumer gave up on, written before its offset
-- passes. No payload and no error text. Leave the customer empty unless the
-- record proves it. An empty string would match a session that has none.
CREATE TABLE ${flyway:defaultSchema}.set_aside_events (
    topic varchar(249) NOT NULL,
    partition integer NOT NULL CHECK (partition >= 0),
    record_offset bigint NOT NULL CHECK (record_offset >= 0),
    customer_id varchar(64) CHECK (customer_id ~ '^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,63}$'),
    event_id varchar(64),
    source_id varchar(64),
    occurred_at timestamptz,
    broker_at timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (topic, partition, record_offset)
);
CREATE INDEX set_aside_events_customer ON ${flyway:defaultSchema}.set_aside_events (customer_id)
    WHERE customer_id IS NOT NULL;
REVOKE ALL ON ${flyway:defaultSchema}.set_aside_events FROM PUBLIC;
GRANT INSERT (topic, partition, record_offset, customer_id, event_id, source_id, occurred_at, broker_at)
    ON ${flyway:defaultSchema}.set_aside_events TO auditflow_enrichment, auditflow_alerting;
CREATE POLICY capture ON ${flyway:defaultSchema}.set_aside_events FOR INSERT
    TO auditflow_enrichment, auditflow_alerting WITH CHECK (true);

-- How far this database holds the raw topic. After a restore it is behind the
-- broker's committed position, and the worker goes back to it.
CREATE TABLE ${flyway:defaultSchema}.processing_progress (
    topic varchar(249) NOT NULL,
    partition integer NOT NULL CHECK (partition >= 0),
    next_offset bigint NOT NULL CHECK (next_offset >= 0),
    PRIMARY KEY (topic, partition)
);

-- Everything accepted before this time is stored or set aside. One row for
-- the whole deployment, because customers share the topic.
CREATE TABLE ${flyway:defaultSchema}.processing_confirmed (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    through timestamptz NOT NULL
);

-- When accepted records were lost, for the whole deployment. No start means
-- that nobody knows how far back the loss reaches.
CREATE TABLE ${flyway:defaultSchema}.processing_interruptions (
    from_at timestamptz,
    to_at timestamptz NOT NULL,
    reason text NOT NULL CHECK (reason IN ('RECORDS_EXPIRED')),
    UNIQUE NULLS NOT DISTINCT (from_at, to_at, reason),
    CHECK (to_at >= from_at)
);
REVOKE ALL ON ${flyway:defaultSchema}.processing_progress, ${flyway:defaultSchema}.processing_confirmed,
    ${flyway:defaultSchema}.processing_interruptions FROM PUBLIC;

-- Call within the transaction that stores the events, or after it. A worker
-- that lost the partition may still report, but cannot move it back.
CREATE FUNCTION ${flyway:defaultSchema}.record_processing_progress(
    from_topic text, from_partition integer, completed bigint
) RETURNS bigint LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    INSERT INTO ${flyway:defaultSchema}.processing_progress AS p VALUES (from_topic, from_partition, completed)
    ON CONFLICT (topic, partition) DO UPDATE SET next_offset = greatest(p.next_offset, EXCLUDED.next_offset)
    RETURNING next_offset
$$;

CREATE FUNCTION ${flyway:defaultSchema}.confirm_processing(confirmed timestamptz)
RETURNS timestamptz LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    latest timestamptz;
BEGIN
    IF confirmed IS NULL OR NOT isfinite(confirmed) OR confirmed > clock_timestamp() THEN
        RAISE EXCEPTION 'invalid confirmation' USING ERRCODE = '22023';
    END IF;
    INSERT INTO ${flyway:defaultSchema}.processing_confirmed AS c (through) VALUES (confirmed)
    ON CONFLICT (singleton) DO UPDATE SET through = greatest(c.through, EXCLUDED.through)
    RETURNING c.through INTO latest;
    RETURN latest;
END $$;

-- The end can come from the broker's clock, which may run a little ahead
CREATE FUNCTION ${flyway:defaultSchema}.record_processing_interruption(
    lost_from timestamptz, lost_to timestamptz, lost_because text
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF lost_to IS NULL OR NOT isfinite(lost_to) OR NOT isfinite(coalesce(lost_from, lost_to))
       OR lost_to > clock_timestamp() + interval '5 minutes' THEN
        RAISE EXCEPTION 'invalid interruption' USING ERRCODE = '22023';
    END IF;
    INSERT INTO ${flyway:defaultSchema}.processing_interruptions
        VALUES (lost_from, lost_to, lost_because) ON CONFLICT DO NOTHING;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.record_processing_progress(text, integer, bigint),
    ${flyway:defaultSchema}.confirm_processing(timestamptz),
    ${flyway:defaultSchema}.record_processing_interruption(timestamptz, timestamptz, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.record_processing_progress(text, integer, bigint),
    ${flyway:defaultSchema}.confirm_processing(timestamptz),
    ${flyway:defaultSchema}.record_processing_interruption(timestamptz, timestamptz, text) TO auditflow_enrichment;
GRANT SELECT ON ${flyway:defaultSchema}.processing_progress TO auditflow_enrichment;

-- Events before this time may be gone. The purge writes it even when it finds
-- nothing. Otherwise a customer could tell when somebody else's events expired.
CREATE TABLE ${flyway:defaultSchema}.retention_horizon (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    purged_before timestamptz NOT NULL
);
REVOKE ALL ON ${flyway:defaultSchema}.retention_horizon FROM PUBLIC;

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
    INSERT INTO retention_horizon AS h (purged_before) VALUES (cutoff)
        ON CONFLICT (singleton) DO UPDATE SET purged_before = greatest(h.purged_before, EXCLUDED.purged_before);
    RETURN removed;
END $$;

-- What a report may say about its own customer. Say which columns: how a source
-- was approved, its server and its evidence references stay with their owners.
-- Policies do not apply to the owner, which the credential and coverage checks
-- run as. A provisioner that does not own the registry needs its own policy.
GRANT SELECT (source_id, customer_id, kind, enrolled_at, retired_at) ON ${flyway:defaultSchema}.ingestion_sources
    TO auditflow_tenant, auditflow_guest, auditflow_reconciliation;
GRANT SELECT ON ${flyway:defaultSchema}.source_coverage
    TO auditflow_tenant, auditflow_guest, auditflow_reconciliation;
-- Positions in a shared topic count everybody's traffic. Only a verifier sees them.
GRANT SELECT (customer_id, event_id, source_id, occurred_at, broker_at, recorded_at)
    ON ${flyway:defaultSchema}.set_aside_events TO auditflow_tenant, auditflow_guest;
GRANT SELECT ON ${flyway:defaultSchema}.set_aside_events TO auditflow_reconciliation;
-- An event that is set aside and later stored, then purged, counts as resolved
GRANT SELECT (customer_id, event_id) ON ${flyway:defaultSchema}.retired_events TO auditflow_tenant, auditflow_guest;
DO $$
DECLARE
    relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY['ingestion_sources', 'source_coverage', 'set_aside_events', 'retired_events']
    LOOP
        EXECUTE format('ALTER TABLE ${flyway:defaultSchema}.%I ENABLE ROW LEVEL SECURITY', relation);
        EXECUTE format(
            'CREATE POLICY own_rows ON ${flyway:defaultSchema}.%I FOR SELECT TO auditflow_tenant
             USING (customer_id = current_setting(''auditflow.customer_id'', true))', relation);
        EXECUTE format(
            'CREATE POLICY guest_boundary ON ${flyway:defaultSchema}.%I FOR SELECT TO auditflow_guest
             USING (customer_id = ''helios-payments''
                    AND customer_id = current_setting(''auditflow.customer_id'', true))', relation);
        -- V16 already lets a verifier read retired references
        IF relation <> 'retired_events' THEN
            EXECUTE format(
                'CREATE POLICY reconcile ON ${flyway:defaultSchema}.%I FOR SELECT TO auditflow_reconciliation
                 USING (customer_id = current_setting(''auditflow.customer_id'', true))', relation);
        END IF;
    END LOOP;
END $$;

-- Deployment-wide facts name no customer. A session without one still reads nothing.
GRANT SELECT ON ${flyway:defaultSchema}.processing_confirmed, ${flyway:defaultSchema}.processing_interruptions,
    ${flyway:defaultSchema}.retention_horizon TO auditflow_tenant, auditflow_guest, auditflow_reconciliation;
GRANT SELECT ON ${flyway:defaultSchema}.processing_confirmed TO auditflow_enrichment;
CREATE POLICY pipeline ON ${flyway:defaultSchema}.processing_confirmed FOR SELECT TO auditflow_enrichment USING (true);
DO $$
DECLARE
    relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY['processing_confirmed', 'processing_interruptions', 'retention_horizon']
    LOOP
        EXECUTE format('ALTER TABLE ${flyway:defaultSchema}.%I ENABLE ROW LEVEL SECURITY', relation);
        EXECUTE format(
            'CREATE POLICY any_customer ON ${flyway:defaultSchema}.%I FOR SELECT TO auditflow_tenant, auditflow_reconciliation
             USING (current_setting(''auditflow.customer_id'', true) <> '''')', relation);
        EXECUTE format(
            'CREATE POLICY guest_boundary ON ${flyway:defaultSchema}.%I FOR SELECT TO auditflow_guest
             USING (current_setting(''auditflow.customer_id'', true) = ''helios-payments'')', relation);
    END LOOP;
END $$;

CREATE FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_19(active_schema name)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM ${flyway:defaultSchema}.auditflow_require_schema_18(active_schema);
    IF NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.flyway_schema_history
                   WHERE version = '19' AND success AND type = 'SQL') THEN
        RAISE EXCEPTION 'incomplete application migrations';
    END IF;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_19(name) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_19(name)
    TO auditflow_gateway, auditflow_guest, auditflow_ingestion, auditflow_enrichment, auditflow_alerting;
