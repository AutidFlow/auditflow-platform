-- What each database source has proven it delivered. The gap before a span
-- runs from the end of the previous one, or from claimed_from if that is
-- earlier, to covered_from. The later span says why. Number spans per source.
-- A shared sequence would show one customer how often the others break.
CREATE TABLE ${flyway:defaultSchema}.source_coverage (
    customer_id varchar(64) NOT NULL,
    source_id varchar(64) NOT NULL REFERENCES ${flyway:defaultSchema}.ingestion_sources(source_id),
    span integer NOT NULL CHECK (span > 0),
    -- Where the source said this span begins. Spans never overlap, so a break
    -- dated inside the previous span shows only here.
    claimed_from timestamptz NOT NULL,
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
    CHECK (span = 1 OR opened_because <> 'FIRST_ENROLLMENT'),
    CHECK (claimed_from <= covered_from),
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
    processed timestamptz;
    confirmed timestamptz;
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
    -- One claim at a time per source. Prove it again after the wait. A
    -- retirement or rotation that got here first wins.
    PERFORM FROM ${flyway:defaultSchema}.ingestion_sources s WHERE s.source_id = source FOR NO KEY UPDATE;
    PERFORM FROM ${flyway:defaultSchema}.resolve_ingestion_source(presented) r WHERE r.source_id = source;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'source cannot confirm coverage' USING ERRCODE = '42501';
    END IF;
    SELECT * INTO latest FROM ${flyway:defaultSchema}.source_coverage c
        WHERE c.customer_id = tenant AND c.source_id = source ORDER BY c.span DESC LIMIT 1;
    -- Our clock can step back, after a failover for one. A new claim must still
    -- come after everything already confirmed, or it would count as processed.
    SELECT p.through INTO processed FROM ${flyway:defaultSchema}.processing_confirmed p;
    confirmed := greatest(clock_timestamp(), latest.confirmed_at, processed + interval '1 microsecond');
    IF latest.span IS NULL THEN
        -- Without a reason it continues something, which a restored backup lacks
        INSERT INTO ${flyway:defaultSchema}.source_coverage
            VALUES (tenant, source, 1, proven_from, proven_from, proven_to, coalesce(reason, 'LEDGER_BEHIND'), confirmed);
        RETURN proven_to;
    END IF;

    -- We decide whether this is a fresh start, whatever the collector believes
    IF reason = 'FIRST_ENROLLMENT' AND (latest.opened_because <> reason OR proven_from <> latest.claimed_from) THEN
        reason := 'CHECKPOINT_LOST';
    ELSIF reason IS NULL AND proven_from > latest.covered_to THEN
        reason := 'LEDGER_BEHIND';
    END IF;

    -- A claim repeated after a lost answer or an unsaved checkpoint has the same
    -- reason and start. A page can hold several breaks, so look at every span.
    IF reason IS NULL OR EXISTS (SELECT FROM ${flyway:defaultSchema}.source_coverage c
            WHERE c.customer_id = tenant AND c.source_id = source
              AND c.opened_because = reason AND c.claimed_from = proven_from) THEN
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
           SET covered_to = greatest(c.covered_to, proven_to), confirmed_at = confirmed,
               processed_to = latest.processed_to, checking_to = latest.checking_to, checking_at = latest.checking_at
         WHERE c.customer_id = tenant AND c.source_id = source AND c.span = latest.span;
    ELSE
        INSERT INTO ${flyway:defaultSchema}.source_coverage
            VALUES (tenant, source, latest.span + 1, proven_from, greatest(proven_from, latest.covered_to),
                    greatest(proven_to, latest.covered_to), reason, confirmed);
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
-- Each consumer has positions of its own. Otherwise one could occupy a position
-- and the other's receipt would vanish as a repetition.
CREATE TABLE ${flyway:defaultSchema}.set_aside_events (
    consumer text NOT NULL CHECK (consumer IN ('enrichment', 'alerting')),
    topic varchar(249) NOT NULL,
    partition integer NOT NULL CHECK (partition >= 0),
    record_offset bigint NOT NULL CHECK (record_offset >= 0),
    customer_id varchar(64) CHECK (customer_id ~ '^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,63}$'),
    event_id varchar(64),
    source_id varchar(64),
    occurred_at timestamptz,
    broker_at timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer, topic, partition, record_offset)
);
CREATE INDEX set_aside_events_customer ON ${flyway:defaultSchema}.set_aside_events (customer_id)
    WHERE customer_id IS NOT NULL;
REVOKE ALL ON ${flyway:defaultSchema}.set_aside_events FROM PUBLIC;
GRANT INSERT (consumer, topic, partition, record_offset, customer_id, event_id, source_id, occurred_at, broker_at)
    ON ${flyway:defaultSchema}.set_aside_events TO auditflow_enrichment, auditflow_alerting;
CREATE POLICY enrichment_capture ON ${flyway:defaultSchema}.set_aside_events FOR INSERT
    TO auditflow_enrichment WITH CHECK (consumer = 'enrichment');
CREATE POLICY alerting_capture ON ${flyway:defaultSchema}.set_aside_events FOR INSERT
    TO auditflow_alerting WITH CHECK (consumer = 'alerting');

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

-- Accepted events that may be missing from storage, for the whole deployment.
-- They can be dated any time up to to_at. There is no start, because a source
-- that was offline delivers old events and the broker's times cannot date them.
CREATE TABLE ${flyway:defaultSchema}.processing_interruptions (
    to_at timestamptz NOT NULL,
    reason text NOT NULL CHECK (reason IN ('RECORDS_EXPIRED', 'UNATTRIBUTED_RECORD')),
    PRIMARY KEY (to_at, reason)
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

-- The end can come from the broker's clock, which may run a little ahead. Intake
-- lets a source date an event up to five minutes ahead of its arrival.
CREATE FUNCTION ${flyway:defaultSchema}.record_processing_interruption(lost_to timestamptz, lost_because text)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF lost_to IS NULL OR NOT isfinite(lost_to) OR lost_to > clock_timestamp() + interval '5 minutes'
       OR lost_because IS DISTINCT FROM 'RECORDS_EXPIRED' THEN
        RAISE EXCEPTION 'invalid interruption' USING ERRCODE = '22023';
    END IF;
    INSERT INTO ${flyway:defaultSchema}.processing_interruptions
        VALUES (lost_to + interval '5 minutes', lost_because) ON CONFLICT DO NOTHING;
END $$;

-- An unattributable record may be anybody's event, so no customer's earlier
-- period is proven. Say so to all of them alike. One entry per UTC day keeps
-- the number of records and their times private. What alerting sets aside is
-- stored already.
CREATE FUNCTION ${flyway:defaultSchema}.note_unattributed_record()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    INSERT INTO ${flyway:defaultSchema}.processing_interruptions
        VALUES (date_trunc('day', clock_timestamp() + interval '5 minutes', 'UTC') + interval '24 hours',
                'UNATTRIBUTED_RECORD') ON CONFLICT DO NOTHING;
    RETURN NULL;
END $$;
CREATE TRIGGER unattributed AFTER INSERT ON ${flyway:defaultSchema}.set_aside_events
    FOR EACH ROW WHEN (NEW.customer_id IS NULL AND NEW.consumer = 'enrichment')
    EXECUTE FUNCTION ${flyway:defaultSchema}.note_unattributed_record();
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.record_processing_progress(text, integer, bigint),
    ${flyway:defaultSchema}.confirm_processing(timestamptz),
    ${flyway:defaultSchema}.record_processing_interruption(timestamptz, text), ${flyway:defaultSchema}.note_unattributed_record() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.record_processing_progress(text, integer, bigint),
    ${flyway:defaultSchema}.confirm_processing(timestamptz),
    ${flyway:defaultSchema}.record_processing_interruption(timestamptz, text) TO auditflow_enrichment;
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
