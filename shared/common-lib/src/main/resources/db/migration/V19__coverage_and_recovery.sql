-- A customer chooses the times of its events. If many share one instant, an index
-- that ends at the time leaves all of them to be sorted for every page. These end
-- where the order of the lists does and replace the old ones, which go last.
-- First, because this takes the longest and nothing below may keep intake waiting for it.
CREATE INDEX idx_audit_events_newest
    ON ${flyway:defaultSchema}.audit_events (customer_id, occurred_at DESC, event_id DESC);
CREATE INDEX idx_audit_events_user_newest
    ON ${flyway:defaultSchema}.audit_events (customer_id, user_id, occurred_at DESC, event_id DESC);
CREATE INDEX idx_alert_history_newest
    ON ${flyway:defaultSchema}.alert_history (customer_id, triggered_at DESC, alert_id DESC);
CREATE INDEX idx_alert_history_rule_newest
    ON ${flyway:defaultSchema}.alert_history (customer_id, rule_id, triggered_at DESC, alert_id DESC);

-- Why a source's coverage can have a gap. The collector gives all of them but
-- LEDGER_BEHIND, which only we can see.
CREATE FUNCTION ${flyway:defaultSchema}.gap_reasons()
RETURNS text[] LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT ARRAY['FIRST_ENROLLMENT', 'CHECKPOINT_LOST', 'LOG_REPLACED', 'RECORDING_OFF', 'EVENTS_REFUSED',
                 'LEDGER_BEHIND', 'TIMES_UNCERTAIN']
$$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.gap_reasons() FROM PUBLIC;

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
    opened_because text NOT NULL CHECK (opened_because = ANY (${flyway:defaultSchema}.gap_reasons())),
    -- Starts of the last two claims that made this gap. A page holds at most
    -- two with one reason, so this tells a repeated page from a new loss.
    last_starts timestamptz[] NOT NULL DEFAULT '{}',
    -- Our clock at the last claim, and at the one that added this span
    confirmed_at timestamptz NOT NULL,
    opened_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (customer_id, source_id, span),
    CHECK (span = 1 OR opened_because <> 'FIRST_ENROLLMENT'),
    CHECK (claimed_from <= covered_from),
    CHECK (covered_to >= covered_from)
);
-- A claim looks for its own repetition while it holds the source
CREATE INDEX source_coverage_claims
    ON ${flyway:defaultSchema}.source_coverage (customer_id, source_id, opened_because, claimed_from);
-- A report looks for the first span that reaches into its period, and for later ones that lost something from it
CREATE INDEX source_coverage_period
    ON ${flyway:defaultSchema}.source_coverage (customer_id, source_id, covered_to, span);
CREATE INDEX source_coverage_backdated
    ON ${flyway:defaultSchema}.source_coverage (customer_id, source_id, span, claimed_from) WHERE claimed_from < covered_from;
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
    same ${flyway:defaultSchema}.source_coverage%ROWTYPE;
BEGIN
    -- The source's clock may run a little ahead of ours
    IF proven_from IS NULL OR proven_to IS NULL OR NOT isfinite(proven_from) OR proven_to < proven_from
       OR proven_to > clock_timestamp() + interval '5 minutes'
       OR reason <> ALL (${flyway:defaultSchema}.gap_reasons()) THEN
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
    IF latest.span IS NULL THEN
        -- Without a reason it continues something, which a restored backup lacks
        INSERT INTO ${flyway:defaultSchema}.source_coverage
            VALUES (tenant, source, 1, proven_from, proven_from, proven_to, coalesce(reason, 'LEDGER_BEHIND'),
                    ARRAY[proven_from], clock_timestamp());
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
    IF reason IS NULL OR latest.opened_because = reason AND proven_from = ANY (latest.last_starts)
       OR EXISTS (SELECT FROM ${flyway:defaultSchema}.source_coverage c
            WHERE c.customer_id = tenant AND c.source_id = source
              AND c.opened_because = reason AND c.claimed_from = proven_from) THEN
        UPDATE ${flyway:defaultSchema}.source_coverage c
           SET covered_to = greatest(c.covered_to, proven_to), confirmed_at = clock_timestamp()
         WHERE c.customer_id = tenant AND c.source_id = source AND c.span = latest.span;
        RETURN greatest(latest.covered_to, proven_to);
    END IF;

    -- A report reads every span of its period, on connections that all customers
    -- share. With 240 new ones in an hour, a break for each page that an idle
    -- collector reads, the latest gap takes in what was proven after it, and
    -- the new one joins it below. That adds no more than one span per reason.
    IF EXISTS (SELECT FROM ${flyway:defaultSchema}.source_coverage c
               WHERE c.customer_id = tenant AND c.source_id = source AND c.span = latest.span - 239
                 AND c.opened_at > clock_timestamp() - interval '1 hour') THEN
        UPDATE ${flyway:defaultSchema}.source_coverage c SET covered_from = c.covered_to
         WHERE c.customer_id = tenant AND c.source_id = source AND c.span = latest.span;
        latest.covered_from := latest.covered_to;
    END IF;

    -- The new gap can touch one with the same reason. Both are one gap then, or a
    -- source that keeps failing would add a span with every claim. Breaks can
    -- also take turns, so look past every span that proves nothing.
    IF latest.opened_because = reason AND least(proven_from, latest.covered_to) <= latest.covered_from THEN
        same := latest;
    ELSE
        SELECT * INTO same FROM ${flyway:defaultSchema}.source_coverage c
            WHERE c.customer_id = tenant AND c.source_id = source AND c.opened_because = reason
              AND c.span > (SELECT coalesce(max(p.span), 0) FROM ${flyway:defaultSchema}.source_coverage p
                    WHERE p.customer_id = tenant AND p.source_id = source AND p.covered_to > p.covered_from)
            ORDER BY c.span DESC LIMIT 1;
    END IF;
    IF same.span IS NOT NULL THEN
        -- The spans after it move too, because spans never overlap. Their gaps keep their starts.
        UPDATE ${flyway:defaultSchema}.source_coverage c
           SET claimed_from = least(c.claimed_from, CASE c.span WHEN same.span THEN proven_from ELSE same.covered_from END),
               covered_from = greatest(latest.covered_to, proven_from),
               covered_to = greatest(latest.covered_to, proven_from, CASE c.span WHEN latest.span THEN proven_to END),
               last_starts = CASE c.span WHEN same.span
                   THEN ARRAY[c.last_starts[cardinality(c.last_starts)], proven_from] ELSE c.last_starts END,
               confirmed_at = clock_timestamp()
         WHERE c.customer_id = tenant AND c.source_id = source AND c.span >= same.span;
    ELSE
        INSERT INTO ${flyway:defaultSchema}.source_coverage
            VALUES (tenant, source, latest.span + 1, proven_from, greatest(proven_from, latest.covered_to),
                    greatest(proven_to, latest.covered_to), reason, ARRAY[proven_from], clock_timestamp());
    END IF;
    RETURN greatest(latest.covered_to, proven_to);
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.source_coverage_state(bytea),
    ${flyway:defaultSchema}.record_source_coverage(bytea, timestamptz, timestamptz, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.source_coverage_state(bytea),
    ${flyway:defaultSchema}.record_source_coverage(bytea, timestamptz, timestamptz, text) TO auditflow_ingestion;

-- One receipt per record that a consumer gave up on, written before its offset
-- passes. No payload and no error text. The customer is empty if nobody can
-- tell whose the record is. That is for operators and
-- in no report. An empty string would match a session that has none.
-- A topic that was replaced has the same positions again, so its ID counts too.
-- Each consumer has positions of its own. Otherwise one could occupy a position
-- and the other's receipt would vanish as a repetition. A partition that lost
-- its log gives its positions out again too, so log_lost_at counts as well.
CREATE TABLE ${flyway:defaultSchema}.set_aside_events (
    consumer text NOT NULL CHECK (consumer IN ('enrichment', 'alerting')),
    topic varchar(249) NOT NULL,
    topic_id varchar(22) NOT NULL CHECK (topic_id ~ '^[A-Za-z0-9_-]{22}$'),
    partition integer NOT NULL CHECK (partition >= 0),
    record_offset bigint NOT NULL CHECK (record_offset >= 0),
    customer_id varchar(64) CHECK (customer_id ~ '^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,63}$'),
    event_id varchar(64),
    source_id varchar(64),
    source_sha256 text CHECK (source_sha256 ~ '^[0-9a-f]{64}$'), -- as in audit_events, if the event was readable
    occurred_at timestamptz,
    broker_at timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    log_lost_at timestamptz NOT NULL DEFAULT 'infinity', -- when the owner accepted that the record's log is gone
    PRIMARY KEY (consumer, topic, topic_id, partition, record_offset, log_lost_at)
);
CREATE INDEX set_aside_events_customer ON ${flyway:defaultSchema}.set_aside_events (customer_id)
    WHERE customer_id IS NOT NULL;
REVOKE ALL ON ${flyway:defaultSchema}.set_aside_events FROM PUBLIC;
GRANT INSERT (consumer, topic, topic_id, partition, record_offset, customer_id, event_id, source_id, source_sha256,
              occurred_at, broker_at)
    ON ${flyway:defaultSchema}.set_aside_events TO auditflow_enrichment, auditflow_alerting;
CREATE POLICY enrichment_capture ON ${flyway:defaultSchema}.set_aside_events FOR INSERT
    TO auditflow_enrichment WITH CHECK (consumer = 'enrichment');
CREATE POLICY alerting_capture ON ${flyway:defaultSchema}.set_aside_events FOR INSERT
    TO auditflow_alerting WITH CHECK (consumer = 'alerting');

-- Whether the receipt that is already at a position is of the record at hand. A
-- readable event says so itself. A damaged record has only the broker's time:
-- its receipt can have been given to its customer since.
CREATE FUNCTION ${flyway:defaultSchema}.is_receipt_of(
    by_consumer text, from_topic text, from_topic_id text, from_partition integer, at_offset bigint,
    of_customer text, of_event text, sent_at timestamptz
) RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT EXISTS (SELECT FROM ${flyway:defaultSchema}.set_aside_events s
        WHERE s.consumer = by_consumer AND s.topic = from_topic AND s.topic_id = from_topic_id AND s.partition = from_partition
          AND s.record_offset = at_offset AND s.log_lost_at = 'infinity' AND s.event_id IS NOT DISTINCT FROM of_event
          AND CASE WHEN of_event IS NULL THEN s.broker_at = coalesce(sent_at, s.broker_at) ELSE s.customer_id = of_customer END)
$$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.is_receipt_of(text, text, text, integer, bigint, text, text, timestamptz) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.is_receipt_of(text, text, text, integer, bigint, text, text, timestamptz)
    TO auditflow_enrichment, auditflow_alerting;

-- How far this database holds the raw topic. After a restore it is behind the
-- broker's committed position, and the worker goes back to it. An offset means
-- something only in the topic with this ID. Null takes the next one it is told.
-- And only as long as the log is the one that was read: a broker can lose it and
-- keep the ID. Until a worker has compared the two, nobody knows.
CREATE TABLE ${flyway:defaultSchema}.processing_progress (
    topic varchar(249) NOT NULL,
    topic_id varchar(22) CHECK (topic_id ~ '^[A-Za-z0-9_-]{22}$'),
    partition integer NOT NULL CHECK (partition >= 0),
    next_offset bigint NOT NULL CHECK (next_offset >= 0),
    leader_epoch integer CHECK (leader_epoch >= 0), -- of the last record before next_offset
    last_timestamp bigint, -- of the same record, as the broker has it
    verified_at timestamptz, -- the log still held that record then, by our clock
    broken_at bigint CHECK (broken_at >= 0 AND broken_at <= next_offset), -- it does not any more, and began here
    PRIMARY KEY (topic, partition)
);

-- Everything accepted before this time is stored or set aside. For operators:
-- it moves with everybody's traffic, so no customer may see it.
CREATE TABLE ${flyway:defaultSchema}.processing_confirmed (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    through timestamptz NOT NULL
);

-- Accepted events that may be missing from storage, for the whole deployment.
-- They can be dated any time up to to_at. There is no start, because a source
-- that was offline delivers old events and the broker's times cannot date them.
-- Every customer reads them. The end of a UTC day keeps the number of losses
-- and the arrival times of other customers' events private.
CREATE TABLE ${flyway:defaultSchema}.processing_interruptions (
    to_at timestamptz NOT NULL,
    reason text NOT NULL CHECK (reason IN ('RECORDS_EXPIRED', 'TOPIC_REPLACED', 'OWNER_UNKNOWN')),
    PRIMARY KEY (to_at, reason)
);
REVOKE ALL ON ${flyway:defaultSchema}.processing_progress, ${flyway:defaultSchema}.processing_confirmed,
    ${flyway:defaultSchema}.processing_interruptions FROM PUBLIC;

-- Call within the transaction that stores the events, or after it. A worker
-- that lost the partition may still report, but cannot move it back. No position
-- of a topic is taken while another one of its name is not settled, and none of a
-- partition whose log was lost.
CREATE FUNCTION ${flyway:defaultSchema}.record_processing_progress(
    from_topic text, from_topic_id text, from_partition integer, completed bigint, last_epoch integer, sent_at bigint
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    latest bigint;
    broken bigint;
BEGIN
    IF (from_topic_id ~ '^[A-Za-z0-9_-]{22}$' AND from_topic_id <> repeat('A', 22)) IS NOT TRUE THEN
        RAISE EXCEPTION 'invalid topic ID' USING ERRCODE = '22023';
    END IF;
    INSERT INTO ${flyway:defaultSchema}.processing_progress AS p (topic, topic_id, partition, next_offset, leader_epoch, last_timestamp)
        VALUES (from_topic, from_topic_id, from_partition, completed, last_epoch, sent_at)
    ON CONFLICT (topic, partition) DO UPDATE
        SET topic_id = EXCLUDED.topic_id, next_offset = greatest(p.next_offset, EXCLUDED.next_offset),
            leader_epoch = CASE WHEN EXCLUDED.next_offset > p.next_offset THEN EXCLUDED.leader_epoch ELSE p.leader_epoch END,
            last_timestamp = CASE WHEN EXCLUDED.next_offset > p.next_offset THEN EXCLUDED.last_timestamp ELSE p.last_timestamp END
        WHERE coalesce(p.topic_id, EXCLUDED.topic_id) = EXCLUDED.topic_id
    RETURNING p.next_offset, p.broken_at INTO latest, broken;
    IF latest IS NULL OR EXISTS (SELECT FROM ${flyway:defaultSchema}.processing_progress p
                                 WHERE p.topic = from_topic AND p.topic_id <> from_topic_id) THEN
        RAISE EXCEPTION 'topic was replaced' USING ERRCODE = '55000';
    ELSIF broken IS NOT NULL THEN
        RAISE EXCEPTION 'log was lost' USING ERRCODE = '55000';
    END IF;
    RETURN latest;
END $$;

-- What a worker found when it compared a position with the broker. breaks_at is
-- null if the log still holds the record before it, or else says where the log
-- begins now. That stays until the owner accepts it. checked_at is our
-- clock from before the broker was asked, so whatever was accepted by then is in the
-- log that the worker saw.
CREATE FUNCTION ${flyway:defaultSchema}.record_position_check(
    from_topic text, from_topic_id text, from_partition integer, held bigint, checked_at timestamptz, breaks_at bigint
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF checked_at IS NULL OR NOT isfinite(checked_at) OR checked_at > clock_timestamp() THEN
        RAISE EXCEPTION 'invalid check' USING ERRCODE = '22023';
    END IF;
    -- A position that moved on was compared with the broker before that. One that
    -- went back is of another database.
    UPDATE ${flyway:defaultSchema}.processing_progress p
       SET verified_at = CASE WHEN breaks_at IS NULL THEN greatest(p.verified_at, checked_at) ELSE p.verified_at END,
           broken_at = breaks_at
     WHERE p.topic = from_topic AND p.topic_id = from_topic_id AND p.partition = from_partition AND p.broken_at IS NULL
       AND (p.next_offset = held OR p.next_offset > held AND breaks_at IS NULL);
    IF FOUND AND breaks_at IS NULL THEN
        UPDATE ${flyway:defaultSchema}.ledger_starts l SET passed = true
         WHERE l.topic = from_topic AND l.topic_id = from_topic_id AND l.partition = from_partition
           AND l.ledgered_from <= held AND NOT l.passed;
    END IF;
END $$;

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

-- What each customer was told is accepted, by position in the raw topic, until
-- storage has it. A report on a period waits for these events. Positions count
-- everybody's traffic, so nobody is granted this table.
CREATE TABLE ${flyway:defaultSchema}.accepted_batches (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic varchar(249) NOT NULL,
    topic_id varchar(22) NOT NULL CHECK (topic_id ~ '^[A-Za-z0-9_-]{22}$'),
    partition integer NOT NULL CHECK (partition >= 0),
    offsets bigint[] NOT NULL CHECK (cardinality(offsets) BETWEEN 1 AND 500), -- ascending
    last_offset bigint NOT NULL GENERATED ALWAYS AS (offsets[cardinality(offsets)]) STORED,
    customer_id varchar(64) NOT NULL,
    source_id varchar(64) NOT NULL,
    earliest timestamptz NOT NULL,
    latest timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lost boolean NOT NULL DEFAULT false,
    disputed boolean NOT NULL DEFAULT false, -- whose these positions are is in doubt
    CHECK (latest >= earliest)
);
CREATE INDEX accepted_batches_position
    ON ${flyway:defaultSchema}.accepted_batches (topic, topic_id, partition, last_offset) WHERE NOT lost;
-- To find other claims on a position. Few batches overlap, however many wait. For other_claims, which has the same
-- expression. Not WHERE NOT lost: with that PostgreSQL can read all of accepted_batches_position instead
CREATE INDEX accepted_batches_overlap
    ON ${flyway:defaultSchema}.accepted_batches USING gist ((CASE WHEN NOT lost THEN int8range(offsets[1], last_offset, '[]') END));
CREATE INDEX accepted_batches_period ON ${flyway:defaultSchema}.accepted_batches (customer_id, latest);
REVOKE ALL ON ${flyway:defaultSchema}.accepted_batches FROM PUBLIC;
ALTER TABLE ${flyway:defaultSchema}.accepted_batches ENABLE ROW LEVEL SECURITY;

-- The first position on record in each partition. From there on, what is not in
-- accepted_batches is stored, or was accepted from nobody so far. Before it, and in a partition
-- without a row, it can be anybody's. A restored backup does not know what it
-- has forgotten, so its owner calls forget_ledger before enrichment starts.
-- No later claim lowers the position: one customer's credential would then take
-- the notice of a loss away from all the others. Only a log that starts over does,
-- if the ledger was kept before that. Passed says that storage has reached it.
-- Requests can finish in another order than their records have, so an entry from
-- the minute in which the ledger began can be below it.
CREATE TABLE ${flyway:defaultSchema}.ledger_starts (
    topic varchar(249) NOT NULL,
    topic_id varchar(22) NOT NULL,
    partition integer NOT NULL,
    ledgered_from bigint NOT NULL,
    passed boolean NOT NULL DEFAULT false,
    begun_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (topic, topic_id, partition)
);
REVOKE ALL ON ${flyway:defaultSchema}.ledger_starts FROM PUBLIC;
ALTER TABLE ${flyway:defaultSchema}.ledger_starts ENABLE ROW LEVEL SECURITY;

-- The version of an event that lost its ID to another one is in no report. Say
-- when it happened. A row from before this version has no time: it can belong to
-- any period that began before it was recorded. The digest of its content says
-- that a record that was set aside before is this version.
ALTER TABLE ${flyway:defaultSchema}.event_conflicts ADD COLUMN occurred_at timestamptz, ADD COLUMN source_sha256 text;
-- Everything that a report's count needs, for a customer and a period
CREATE INDEX event_conflicts_period ON ${flyway:defaultSchema}.event_conflicts (customer_id, occurred_at, recorded_at)
    INCLUDE (event_id, evidence_sha256);
GRANT INSERT (occurred_at, source_sha256) ON ${flyway:defaultSchema}.event_conflicts TO auditflow_enrichment;
ALTER POLICY capture ON ${flyway:defaultSchema}.event_conflicts WITH CHECK (occurred_at IS NOT NULL);

-- A source can deliver what happened before it was enrolled. Empty: nothing did.
ALTER TABLE ${flyway:defaultSchema}.ingestion_sources ADD COLUMN earliest_event_at timestamptz;

CREATE OR REPLACE FUNCTION ${flyway:defaultSchema}.guard_enrollment() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF TG_TABLE_NAME = 'ingestion_sources' THEN
            IF OLD.retired_at IS NULL AND NEW.retired_at IS NOT NULL AND
                    to_jsonb(OLD) - 'retired_at' = to_jsonb(NEW) - 'retired_at' THEN
                RETURN NEW;
            ELSIF NEW.earliest_event_at < least(OLD.enrolled_at, OLD.earliest_event_at) AND
                    to_jsonb(OLD) - 'earliest_event_at' = to_jsonb(NEW) - 'earliest_event_at' THEN
                RETURN NEW;
            END IF;
        ELSIF OLD.revoked_at IS NULL AND NEW.expires_at <= OLD.expires_at AND
                to_jsonb(OLD) - 'revoked_at' - 'expires_at' = to_jsonb(NEW) - 'revoked_at' - 'expires_at' THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'Enrollment is immutable. Retire it and reconcile before replacing it.';
END;
$$;

-- For what intake accepted without this column, or what a restored backup has forgotten.
-- What was set aside counts too: a replay stores it later and does not pass intake again.
-- So do events that ended as a conflict or as lost.
CREATE FUNCTION ${flyway:defaultSchema}.refresh_earliest_events()
RETURNS void LANGUAGE sql SET search_path = pg_catalog, pg_temp AS $$
    UPDATE ${flyway:defaultSchema}.ingestion_sources s SET earliest_event_at = e.earliest
      FROM (SELECT customer_id, source_id, min(occurred_at) AS earliest
              FROM (SELECT customer_id, source_id, occurred_at FROM ${flyway:defaultSchema}.audit_events
                    UNION ALL
                    SELECT customer_id, source_id, occurred_at FROM ${flyway:defaultSchema}.set_aside_events
                    UNION ALL
                    SELECT customer_id, source_id, occurred_at FROM ${flyway:defaultSchema}.event_conflicts
                    UNION ALL
                    SELECT customer_id, source_id, earliest FROM ${flyway:defaultSchema}.accepted_batches) known
             GROUP BY customer_id, source_id) e
     WHERE e.customer_id = s.customer_id AND e.source_id = s.source_id
       AND e.earliest < least(s.enrolled_at, s.earliest_event_at)
$$;
SELECT ${flyway:defaultSchema}.refresh_earliest_events();

-- Call once per partition after Kafka acknowledged the events and before the
-- source hears that they are accepted. The credential says whose they are.
CREATE FUNCTION ${flyway:defaultSchema}.record_accepted_batch(
    presented bytea, to_topic text, to_topic_id text, to_partition integer, at_offsets bigint[],
    earliest_event timestamptz, latest_event timestamptz
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    tenant text;
    source text;
BEGIN
    -- Without an ID a broker says AAAAAAAAAAAAAAAAAAAAAA
    IF (cardinality(at_offsets) BETWEEN 1 AND 500 AND 0 <= ALL (at_offsets)
        AND to_topic <> '' AND to_partition >= 0
        AND to_topic_id ~ '^[A-Za-z0-9_-]{22}$' AND to_topic_id <> repeat('A', 22)
        AND isfinite(earliest_event) AND isfinite(latest_event) AND earliest_event <= latest_event) IS NOT TRUE THEN
        RAISE EXCEPTION 'invalid accepted batch' USING ERRCODE = '22023';
    END IF;
    SELECT r.customer_id, r.source_id INTO tenant, source FROM ${flyway:defaultSchema}.resolve_ingestion_source(presented) r;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'source cannot submit events' USING ERRCODE = '42501';
    END IF;
    INSERT INTO ${flyway:defaultSchema}.accepted_batches
        (topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest)
        VALUES (to_topic, to_topic_id, to_partition, ARRAY(SELECT DISTINCT o FROM unnest(at_offsets) o ORDER BY o),
                tenant, source, earliest_event, latest_event);
    INSERT INTO ${flyway:defaultSchema}.ledger_starts
        VALUES (to_topic, to_topic_id, to_partition, (SELECT min(o) FROM unnest(at_offsets) o)) ON CONFLICT DO NOTHING;
    UPDATE ${flyway:defaultSchema}.ingestion_sources s SET earliest_event_at = earliest_event
        WHERE s.source_id = source AND earliest_event < least(s.enrolled_at, s.earliest_event_at);
END $$;

-- An accepted event is stored if storage has passed its position, and if a worker
-- found the log intact after the entry was made. Otherwise the log can have been
-- lost, and the position can be that of an older record. Null, which is not true, if
-- the position or the check is missing. PostgreSQL puts the condition into the query
-- that calls this, so it can use an index, but not if this has a SET or SECURITY DEFINER.
CREATE FUNCTION ${flyway:defaultSchema}.is_stored(
    at_offset bigint, accepted_at timestamptz, next_offset bigint, verified_at timestamptz
) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT at_offset < next_offset AND accepted_at < verified_at
$$;

-- Which of these positions, in ascending order, other live entries of the partition claim too, once for each such
-- entry. Call it once per batch and not per position. OFFSET 0 leaves the index on the range as the only way in, whatever
-- the statistics say. PostgreSQL puts the query into the one that calls this, but not if this has a SET.
CREATE FUNCTION ${flyway:defaultSchema}.other_claims(
    of_id bigint, of_topic text, of_topic_id text, of_partition integer, of_offsets bigint[]
) RETURNS TABLE (at bigint, customer_id varchar, accepted_at timestamptz) LANGUAGE sql STABLE AS $$
    SELECT both_have.at, c.customer_id, c.accepted_at
      FROM (SELECT * FROM ${flyway:defaultSchema}.accepted_batches a
             WHERE CASE WHEN NOT a.lost THEN int8range(a.offsets[1], a.last_offset, '[]') END
                   && int8range(of_offsets[1], of_offsets[cardinality(of_offsets)], '[]') OFFSET 0) c
     CROSS JOIN LATERAL (SELECT unnest(c.offsets) INTERSECT SELECT unnest(of_offsets)) AS both_have(at)
     WHERE c.topic = of_topic AND c.topic_id = of_topic_id AND c.partition = of_partition AND c.id <> of_id
$$;

-- Whether the receipt of a damaged record is certainly of the event of this ledger entry.
-- A receipt that names no source yet covers whatever its customer claims. Null if
-- the receipt is nobody's so far and could be of it. Intake makes the entry within
-- seconds of the record.
CREATE FUNCTION ${flyway:defaultSchema}.receipt_covers(
    of_customer text, of_source text, occurred_at timestamptz, set_aside_at timestamptz,
    claimed_by text, claimed_from text, earliest timestamptz, latest timestamptz, accepted_at timestamptz
) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT of_customer = claimed_by AND accepted_at <= set_aside_at + interval '1 minute'
       AND (of_source IS NULL OR of_source = claimed_from
                                 AND occurred_at IS NOT DISTINCT FROM CASE WHEN earliest = latest THEN earliest END)
$$;

-- Remove what is stored. First give a receipt that is nobody's to the customer
-- the record was accepted from: the entry may be newer than the receipt. If another
-- customer has the receipt, or it is of another event, the claim is disputed. So it is
-- if the entry came long after the receipt, because intake makes the
-- entry within seconds of the record. And so is every claim on a position that another
-- entry claims too, whoever made it and whatever the record is: one log gives
-- a position to one record, so the broker lost the other one. Then nothing moves, and the
-- entry stays, pending for whoever made it, until an operator decides. Once the log is known
-- to be lost, an entry from after the last check can be of the new log. It then
-- claims another record at that position.
CREATE FUNCTION ${flyway:defaultSchema}.settle_accepted_batches(batch_size integer)
RETURNS TABLE (settled integer, contested integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
SET enable_seqscan = off AS $$ -- a plan from when the ledger was small is kept while it grows
BEGIN
    IF (batch_size > 0) IS NOT TRUE THEN
        RAISE EXCEPTION 'invalid batch size' USING ERRCODE = '22023';
    END IF;
    RETURN QUERY WITH done AS (
        SELECT b.*, CASE WHEN p.broken_at IS NULL THEN 'infinity' ELSE p.verified_at END AS claimed_by
        FROM ${flyway:defaultSchema}.processing_progress p JOIN ${flyway:defaultSchema}.accepted_batches b
            ON b.topic = p.topic AND b.topic_id = p.topic_id AND b.partition = p.partition
               AND ${flyway:defaultSchema}.is_stored(b.last_offset, b.accepted_at, p.next_offset, p.verified_at)
        WHERE NOT b.lost AND NOT b.disputed LIMIT batch_size FOR UPDATE OF b SKIP LOCKED
    ), claims AS (
        SELECT d.id, d.customer_id, d.source_id, CASE WHEN d.earliest = d.latest THEN d.earliest END AS occurred_at,
               s.topic, s.topic_id, s.partition, s.record_offset,
               ${flyway:defaultSchema}.receipt_covers(s.customer_id, s.source_id, s.occurred_at, s.recorded_at,
                                d.customer_id, d.source_id, d.earliest, d.latest, d.accepted_at) IS FALSE
                   OR EXISTS (SELECT FROM ${flyway:defaultSchema}.other_claims(d.id, d.topic, d.topic_id, d.partition, ARRAY[s.record_offset]) o
                              WHERE o.accepted_at <= s.recorded_at + interval '1 minute' AND o.accepted_at < d.claimed_by) AS disputed
          FROM done d JOIN ${flyway:defaultSchema}.set_aside_events s
            ON s.consumer = 'enrichment' AND s.topic = d.topic AND s.topic_id = d.topic_id AND s.partition = d.partition
           AND s.record_offset = ANY (d.offsets) AND s.log_lost_at = 'infinity' AND s.event_id IS NULL
    ), disputes AS (
        SELECT c.id, c.record_offset FROM claims c WHERE c.disputed
        UNION
        SELECT d.id, twice.at FROM done d
         CROSS JOIN LATERAL ${flyway:defaultSchema}.other_claims(d.id, d.topic, d.topic_id, d.partition, d.offsets) twice
         -- What was set aside damaged is among the claims
         WHERE twice.accepted_at < d.claimed_by AND NOT EXISTS (SELECT FROM claims c WHERE c.id = d.id AND c.record_offset = twice.at)
    ), attributed AS (
        UPDATE ${flyway:defaultSchema}.set_aside_events s
           SET customer_id = c.customer_id, source_id = c.source_id, occurred_at = c.occurred_at
          FROM claims c
         WHERE s.consumer = 'enrichment' AND s.topic = c.topic AND s.topic_id = c.topic_id AND s.partition = c.partition
           AND s.record_offset = c.record_offset AND s.log_lost_at = 'infinity' AND s.source_id IS NULL AND NOT c.disputed
    ), kept AS (
        UPDATE ${flyway:defaultSchema}.accepted_batches b SET disputed = true, offsets = c.offsets
          FROM (SELECT id, array_agg(record_offset ORDER BY record_offset) AS offsets FROM disputes GROUP BY id) c
         WHERE b.id = c.id RETURNING b.id
    ), removed AS (
        DELETE FROM ${flyway:defaultSchema}.accepted_batches b USING done d
         WHERE b.id = d.id AND NOT EXISTS (SELECT FROM disputes c WHERE c.id = d.id) RETURNING b.id
    )
    SELECT (SELECT count(*) FROM removed)::integer, (SELECT count(*) FROM kept)::integer;
END $$;

-- For the customer of the transaction only, whom the caller has to name as well,
-- like in every other query. The end of a period is not part of it.
CREATE FUNCTION ${flyway:defaultSchema}.outstanding_events(of_customer text, window_from timestamptz, window_to timestamptz)
RETURNS TABLE (pending bigint, lost bigint, earliest timestamptz)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
SET enable_seqscan = off AS $$ -- a plan from when the ledger was small is kept while it grows
DECLARE
    tenant text := current_setting('auditflow.customer_id', true);
BEGIN
    -- The login, because the setting is the caller's to choose
    IF coalesce(tenant, '') = '' OR (pg_has_role(session_user, 'auditflow_guest', 'MEMBER')
                                     AND tenant <> 'helios-payments') THEN
        RAISE EXCEPTION 'no customer' USING ERRCODE = '42501';
    ELSIF of_customer IS DISTINCT FROM tenant THEN
        RAISE EXCEPTION 'not the customer of this transaction' USING ERRCODE = '42501';
    ELSIF window_from IS NULL OR window_to IS NULL THEN
        RAISE EXCEPTION 'no period' USING ERRCODE = '22023';
    END IF;
    RETURN QUERY
        SELECT count(*) FILTER (WHERE NOT b.lost), count(*) FILTER (WHERE b.lost), min(b.earliest)
        FROM ${flyway:defaultSchema}.accepted_batches b
        LEFT JOIN ${flyway:defaultSchema}.processing_progress p
            ON p.topic = b.topic AND p.topic_id = b.topic_id AND p.partition = b.partition
        -- Positions that another entry claims too, as in settle_accepted_batches. Looked up only if storage got there
        CROSS JOIN LATERAL (
            SELECT array_agg(c.at) AS at, array_agg(c.at) FILTER (WHERE c.customer_id = tenant) AS by_the_same
              FROM ${flyway:defaultSchema}.other_claims(b.id, b.topic, b.topic_id, b.partition, b.offsets) c
             WHERE NOT b.lost AND ${flyway:defaultSchema}.is_stored(b.offsets[1], b.accepted_at, p.next_offset, p.verified_at)
               AND (p.broken_at IS NULL OR c.accepted_at < p.verified_at)) twice
        CROSS JOIN LATERAL unnest(b.offsets) AS o(at)
        WHERE b.customer_id = tenant AND b.latest >= window_from AND b.earliest < window_to
          AND (b.lost OR ${flyway:defaultSchema}.is_stored(o.at, b.accepted_at, p.next_offset, p.verified_at) IS NOT TRUE
               -- Stored or set aside, but not certainly this event. Ours is null if the record was not damaged, and else
               -- whether its receipt is of this event. A second claim of the same customer is about another one
               OR EXISTS (SELECT FROM (SELECT (
                              SELECT ${flyway:defaultSchema}.receipt_covers(s.customer_id, s.source_id, s.occurred_at, s.recorded_at,
                                                      b.customer_id, b.source_id, b.earliest, b.latest, b.accepted_at) IS TRUE
                                FROM ${flyway:defaultSchema}.set_aside_events s
                               WHERE s.consumer = 'enrichment' AND s.topic = b.topic AND s.topic_id = b.topic_id
                                 AND s.partition = b.partition AND s.record_offset = o.at AND s.log_lost_at = 'infinity'
                                 AND s.event_id IS NULL) AS ours) receipt
                          WHERE NOT ours OR o.at = ANY (twice.by_the_same)
                             OR ours IS NULL AND (b.disputed OR o.at = ANY (twice.at))));
END $$;

-- The end can come from the broker's clock, which may run a little ahead. Intake
-- lets a source date an event up to five minutes ahead of its arrival.
CREATE FUNCTION ${flyway:defaultSchema}.note_interruption(lost_to timestamptz, lost_because text)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF lost_to IS NULL OR NOT isfinite(lost_to) OR lost_to > clock_timestamp() + interval '5 minutes' THEN
        RAISE EXCEPTION 'invalid interruption' USING ERRCODE = '22023';
    END IF;
    INSERT INTO ${flyway:defaultSchema}.processing_interruptions
        VALUES (date_trunc('day', lost_to + interval '5 minutes', 'UTC') + interval '24 hours', lost_because)
        ON CONFLICT DO NOTHING;
END $$;

-- Whose a damaged record of the raw topic is, for its receipt. Call within the
-- transaction that writes it. One row, and nulls mean nobody can tell. Only the
-- ledger names a customer, and only if it has one claim on the position. The key of
-- the record can be damaged like the rest. If the ledger reaches back to the position and
-- has no entry, intake told nobody that the record was accepted, or is about to write
-- the entry, which then gets the receipt when it is settled. Where the ledger does not
-- reach, another customer can have claimed the record too, however many claims are left:
-- a restore forgets those that are newer than the backup. So everybody hears of it. sent_at
-- is the broker's time of the record, if it has one.
CREATE FUNCTION ${flyway:defaultSchema}.owner_of_damaged(
    from_topic text, from_topic_id text, from_partition integer, at_offset bigint, sent_at timestamptz
) RETURNS TABLE (customer_id varchar, source_id varchar, occurred_at timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
#variable_conflict use_column
DECLARE
    claimants bigint;
    reached boolean;
    beginning boolean;
BEGIN
    -- A record that is read again keeps the receipt it has. A log that was lost can
    -- have kept it, although the ledger has settled its entry since.
    RETURN QUERY UPDATE ${flyway:defaultSchema}.set_aside_events s SET log_lost_at = 'infinity'
        WHERE s.consumer = 'enrichment' AND s.topic = from_topic AND s.topic_id = from_topic_id
          AND s.partition = from_partition AND s.record_offset = at_offset AND s.event_id IS NULL
          AND s.log_lost_at = (SELECT max(o.log_lost_at) FROM ${flyway:defaultSchema}.set_aside_events o
                               WHERE o.consumer = s.consumer AND o.topic = s.topic AND o.topic_id = s.topic_id
                                 AND o.partition = s.partition AND o.record_offset = s.record_offset)
          AND s.broker_at = coalesce(sent_at, CASE WHEN s.log_lost_at = 'infinity' THEN s.broker_at END)
        RETURNING s.customer_id, s.source_id, s.occurred_at;
    IF FOUND THEN
        RETURN;
    END IF;
    -- One statement: intake can write the entry and the start of the ledger at any moment.
    -- The time is known only if the whole batch has one.
    SELECT count(*), min(b.customer_id), min(b.source_id),
           CASE WHEN min(b.earliest) = max(b.latest) THEN min(b.earliest) END,
           EXISTS (SELECT FROM ${flyway:defaultSchema}.ledger_starts l WHERE l.topic = from_topic AND l.topic_id = from_topic_id
                   AND l.partition = from_partition AND l.ledgered_from <= at_offset),
           EXISTS (SELECT FROM ${flyway:defaultSchema}.ledger_starts l WHERE l.topic = from_topic AND l.topic_id = from_topic_id
                   AND l.partition = from_partition AND l.begun_at - sent_at BETWEEN interval '-1 minute' AND interval '1 minute')
      INTO claimants, customer_id, source_id, occurred_at, reached, beginning
      FROM ${flyway:defaultSchema}.accepted_batches b
     WHERE b.topic = from_topic AND b.topic_id = from_topic_id AND b.partition = from_partition AND NOT b.lost
       AND b.last_offset >= at_offset AND at_offset = ANY (b.offsets);
    IF claimants > 1 THEN
        customer_id := NULL;
        source_id := NULL;
        occurred_at := NULL;
    END IF;
    IF NOT reached AND (claimants = 0 OR NOT beginning) THEN
        PERFORM ${flyway:defaultSchema}.note_interruption(least(sent_at, clock_timestamp()), 'OWNER_UNKNOWN');
    END IF;
    RETURN NEXT;
END $$;

-- For the owner of a restored database, before enrichment starts. The ledger must not
-- claim to know what was accepted after the backup. A damaged record that was set aside
-- shortly before it can have lost an entry too, and is not read again: enrichment is
-- sometimes faster than intake, and a second customer can have claimed the record after
-- the first one got the receipt. Then it can be anybody's. The backup is
-- no older than the confirmed time. Intake needs seconds for an entry, so an hour is ample.
CREATE FUNCTION ${flyway:defaultSchema}.forget_ledger()
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM ${flyway:defaultSchema}.note_interruption(least(s.broker_at, clock_timestamp()), 'OWNER_UNKNOWN')
       FROM ${flyway:defaultSchema}.set_aside_events s
      WHERE s.consumer = 'enrichment' AND (s.customer_id IS NULL OR s.event_id IS NULL)
        AND s.recorded_at > coalesce((SELECT c.through FROM ${flyway:defaultSchema}.processing_confirmed c), '-infinity') - interval '1 hour';
    DELETE FROM ${flyway:defaultSchema}.ledger_starts;
END $$;

-- For the owner, once the record at a disputed position is proven to be the one of
-- this claim. Every other claim on the position is about an event that is gone, so it goes on
-- record as lost, also if storage has not passed the rest of its batch yet. If the record was not set aside as damaged, its event is stored or has a receipt of its own, and only
-- the claim goes. Otherwise the receipt is theirs then, with the time of their event. The
-- event of whoever had the receipt is neither stored nor on the topic. If their own claim is
-- settled, only the receipt knows of it, so it goes on record as lost. A claim that is newer than
-- the receipt is not the one that got it. Without a time the event can be
-- from any time up to its arrival. Intake needs seconds for an entry, so an hour is ample.
-- Returns the ID of that entry, or null if there is none.
CREATE FUNCTION ${flyway:defaultSchema}.give_disputed_record(claim_id bigint, at_offset bigint)
RETURNS bigint LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    claim ${flyway:defaultSchema}.accepted_batches%ROWTYPE;
    receipt ${flyway:defaultSchema}.set_aside_events%ROWTYPE;
    lost_id bigint;
BEGIN
    LOCK TABLE ${flyway:defaultSchema}.accepted_batches, ${flyway:defaultSchema}.set_aside_events IN SHARE ROW EXCLUSIVE MODE;
    SELECT * INTO claim FROM ${flyway:defaultSchema}.accepted_batches b
        WHERE b.id = claim_id AND b.disputed AND at_offset = ANY (b.offsets);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'no such dispute' USING ERRCODE = '22023';
    END IF;
    SELECT * INTO receipt FROM ${flyway:defaultSchema}.set_aside_events s
        WHERE s.consumer = 'enrichment' AND s.topic = claim.topic AND s.topic_id = claim.topic_id AND s.partition = claim.partition
          AND s.record_offset = at_offset AND s.log_lost_at = 'infinity' AND s.event_id IS NULL;
    IF receipt.customer_id IS NOT NULL AND NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.accepted_batches b
            WHERE b.topic = receipt.topic AND b.topic_id = receipt.topic_id AND b.partition = receipt.partition
              AND at_offset = ANY (b.offsets) AND NOT b.lost
              -- The sweep that settles a claim gives its source to the receipt. Without one, none was settled
              AND (receipt.source_id IS NULL OR b.accepted_at <= receipt.recorded_at)
              AND ${flyway:defaultSchema}.receipt_covers(receipt.customer_id, receipt.source_id, receipt.occurred_at, receipt.recorded_at,
                                   b.customer_id, b.source_id, b.earliest, b.latest, b.accepted_at)) THEN
        INSERT INTO ${flyway:defaultSchema}.accepted_batches
            (topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, accepted_at, lost)
            VALUES (receipt.topic, receipt.topic_id, receipt.partition, ARRAY[at_offset], receipt.customer_id, coalesce(receipt.source_id, 'unknown'),
                    coalesce(receipt.occurred_at, 'epoch'), coalesce(receipt.occurred_at, receipt.recorded_at + interval '1 hour'),
                    receipt.recorded_at, true)
            RETURNING id INTO lost_id;
    END IF;
    WITH others AS (
        SELECT b.* FROM ${flyway:defaultSchema}.accepted_batches b
        LEFT JOIN ${flyway:defaultSchema}.processing_progress p
            ON p.topic = b.topic AND p.topic_id = b.topic_id AND p.partition = b.partition
        WHERE b.topic = claim.topic AND b.topic_id = claim.topic_id AND b.partition = claim.partition
          AND at_offset = ANY (b.offsets) AND b.id <> claim_id AND NOT b.lost
          -- Else it can be of the new log
          AND (p.broken_at IS NULL OR b.accepted_at < p.verified_at)
    ), gone AS (
        INSERT INTO ${flyway:defaultSchema}.accepted_batches
            (topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, accepted_at, lost)
        SELECT o.topic, o.topic_id, o.partition, ARRAY[at_offset], o.customer_id, o.source_id, o.earliest, o.latest,
               o.accepted_at, true FROM others o
    ), emptied AS (
        DELETE FROM ${flyway:defaultSchema}.accepted_batches b USING others o WHERE b.id = o.id AND cardinality(o.offsets) = 1
    )
    UPDATE ${flyway:defaultSchema}.accepted_batches b SET offsets = array_remove(b.offsets, at_offset)
      FROM others o WHERE b.id = o.id AND cardinality(o.offsets) > 1;
    UPDATE ${flyway:defaultSchema}.set_aside_events s
       SET customer_id = claim.customer_id, source_id = claim.source_id,
           occurred_at = CASE WHEN claim.earliest = claim.latest THEN claim.earliest END
     WHERE s.consumer = 'enrichment' AND s.topic = receipt.topic AND s.topic_id = receipt.topic_id
       AND s.partition = receipt.partition AND s.record_offset = at_offset AND s.log_lost_at = 'infinity';
    IF cardinality(claim.offsets) = 1 THEN
        DELETE FROM ${flyway:defaultSchema}.accepted_batches b WHERE b.id = claim_id;
    ELSE
        UPDATE ${flyway:defaultSchema}.accepted_batches b SET offsets = array_remove(b.offsets, at_offset) WHERE b.id = claim_id;
    END IF;
    RETURN lost_id;
END $$;

-- Mark accepted events in a range of positions as lost, unless they are stored.
-- Only a part of a batch may be. Split it. Returns how many events that is.
CREATE FUNCTION ${flyway:defaultSchema}.lose_accepted(
    from_topic text, from_topic_id text, from_partition integer, first_gone bigint, first_left bigint, accepted_by timestamptz
) RETURNS bigint LANGUAGE sql SET search_path = pg_catalog, pg_temp SET enable_seqscan = off AS $$
    WITH events AS (
        SELECT b.id, o.at, o.at >= first_gone AND o.at < first_left AND NOT stored.already AND NOT doubt.here AS gone,
               o.at >= first_gone AND o.at < first_left AND doubt.here AS disputed
        FROM ${flyway:defaultSchema}.accepted_batches b
        LEFT JOIN ${flyway:defaultSchema}.processing_progress p
            ON p.topic = b.topic AND p.topic_id = b.topic_id AND p.partition = b.partition
        -- If another entry claims the position and only one of them counts as stored, either event can be the
        -- one that is gone. Not in a log that is known to be lost: there the newer entry can be of the new one
        CROSS JOIN LATERAL (
            SELECT array_agg(c.at) AS at FROM ${flyway:defaultSchema}.other_claims(b.id, b.topic, b.topic_id, b.partition, b.offsets) c
             WHERE p.broken_at IS NULL AND (${flyway:defaultSchema}.is_stored(c.at, b.accepted_at, p.next_offset, p.verified_at) IS TRUE)
                                        <> (${flyway:defaultSchema}.is_stored(c.at, c.accepted_at, p.next_offset, p.verified_at) IS TRUE)) one_stored
        CROSS JOIN LATERAL unnest(b.offsets) AS o(at)
        CROSS JOIN LATERAL (SELECT ${flyway:defaultSchema}.is_stored(o.at, b.accepted_at, p.next_offset, p.verified_at) IS TRUE) AS stored(already)
        CROSS JOIN LATERAL (SELECT (o.at = ANY (one_stored.at)) IS TRUE) AS doubt(here)
        WHERE b.topic = from_topic AND b.topic_id = from_topic_id AND b.partition = from_partition
          AND NOT b.lost AND NOT b.disputed AND b.accepted_at <= accepted_by
    ), hit AS (
        DELETE FROM ${flyway:defaultSchema}.accepted_batches b WHERE b.id IN (SELECT e.id FROM events e WHERE e.gone OR e.disputed) RETURNING b.*
    ), split AS (
        INSERT INTO ${flyway:defaultSchema}.accepted_batches
            (topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, accepted_at, lost, disputed)
        SELECT h.topic, h.topic_id, h.partition, array_agg(e.at ORDER BY e.at), h.customer_id, h.source_id,
               h.earliest, h.latest, h.accepted_at, e.gone, e.disputed
        FROM hit h JOIN events e ON e.id = h.id
        GROUP BY h.id, h.topic, h.topic_id, h.partition, h.customer_id, h.source_id, h.earliest, h.latest, h.accepted_at, e.gone, e.disputed
        RETURNING cardinality(offsets) AS n, lost
    )
    SELECT coalesce(sum(n) FILTER (WHERE lost), 0)::bigint FROM split
$$;

-- The broker no longer has what lies between the stored position and first_left.
-- The ledger names whose events that were. Only what it does not reach back to
-- can be anybody's. lost_to is the latest time at which one of those records can
-- have reached the broker.
CREATE FUNCTION ${flyway:defaultSchema}.record_expired_records(
    from_topic text, from_topic_id text, from_partition integer, first_left bigint, lost_to timestamptz
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    held bigint;
BEGIN
    IF first_left IS NULL THEN
        RAISE EXCEPTION 'invalid position' USING ERRCODE = '22023';
    END IF;
    -- Zero moves nothing, but checks the topic and locks the position
    held := ${flyway:defaultSchema}.record_processing_progress(from_topic, from_topic_id, from_partition, 0, NULL, NULL);
    IF first_left <= held THEN
        RETURN held;
    END IF;
    IF NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.ledger_starts l WHERE l.topic = from_topic AND l.topic_id = from_topic_id
                   AND l.partition = from_partition AND l.ledgered_from <= held) THEN
        PERFORM ${flyway:defaultSchema}.note_interruption(lost_to, 'RECORDS_EXPIRED');
    END IF;
    -- From 0 on. If the log was lost while no worker looked, positions that storage
    -- has passed were given out again, and are gone unread. That includes what was
    -- stored just before and never verified: at most, and not at least, is the way to err.
    PERFORM ${flyway:defaultSchema}.lose_accepted(from_topic, from_topic_id, from_partition, 0, first_left, 'infinity');
    RETURN ${flyway:defaultSchema}.record_processing_progress(from_topic, from_topic_id, from_partition, first_left,
        (SELECT p.leader_epoch FROM ${flyway:defaultSchema}.processing_progress p
          WHERE p.topic = from_topic AND p.partition = from_partition), NULL);
END $$;

-- For the owner, once the topic of this name is known to be another one. What
-- is not known to be stored from the old one is lost. Returns how many accepted events that
-- is. Repeat it if intake noticed the new topic later: it starts nothing again.
-- Every customer is concerned only if the ledger does not reach back to what was
-- stored in each partition.
CREATE FUNCTION ${flyway:defaultSchema}.accept_replaced_topic(replaced text, new_topic_id text, replaced_at timestamptz)
RETURNS bigint LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET enable_seqscan = off AS $$
DECLARE
    gone bigint;
BEGIN
    IF (new_topic_id ~ '^[A-Za-z0-9_-]{22}$' AND new_topic_id <> repeat('A', 22)) IS NOT TRUE THEN
        RAISE EXCEPTION 'invalid topic ID' USING ERRCODE = '22023';
    END IF;
    -- No worker moves on and no entry appears until this is done
    LOCK TABLE ${flyway:defaultSchema}.processing_progress, ${flyway:defaultSchema}.accepted_batches IN SHARE ROW EXCLUSIVE MODE;
    IF NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.processing_progress p WHERE p.topic = replaced AND p.topic_id = new_topic_id)
       AND (SELECT coalesce(bool_or((l.ledgered_from <= coalesce(p.next_offset, 0)
                                     AND (l.passed OR p.broken_at IS NULL)) IS NOT TRUE), true)
              FROM (SELECT * FROM ${flyway:defaultSchema}.processing_progress WHERE topic = replaced) p
              FULL JOIN (SELECT * FROM ${flyway:defaultSchema}.ledger_starts
                          WHERE topic = replaced AND topic_id <> new_topic_id) l USING (topic_id, partition)) THEN
        PERFORM ${flyway:defaultSchema}.note_interruption(replaced_at, 'TOPIC_REPLACED');
    END IF;
    PERFORM ${flyway:defaultSchema}.settle_accepted_batches(2147483647);
    WITH missing AS (
        UPDATE ${flyway:defaultSchema}.accepted_batches b
           SET lost = true, disputed = false,
               -- Of two events at one position one is gone, and with the topic nobody can tell which
               offsets = ARRAY(SELECT o FROM unnest(b.offsets) o WHERE b.disputed
                   OR o = ANY (ARRAY(SELECT c.at FROM ${flyway:defaultSchema}.other_claims(b.id, b.topic, b.topic_id, b.partition, b.offsets) c))
                   OR NOT EXISTS (
                   SELECT FROM ${flyway:defaultSchema}.processing_progress p
                    WHERE p.topic = b.topic AND p.topic_id = b.topic_id AND p.partition = b.partition
                      AND ${flyway:defaultSchema}.is_stored(o, b.accepted_at, p.next_offset, p.verified_at)) ORDER BY o)
         WHERE b.topic = replaced AND b.topic_id <> new_topic_id AND NOT b.lost
        RETURNING cardinality(b.offsets) AS n
    )
    SELECT coalesce(sum(n), 0) INTO gone FROM missing;
    UPDATE ${flyway:defaultSchema}.processing_progress p
       SET topic_id = new_topic_id, next_offset = 0, leader_epoch = NULL, last_timestamp = NULL,
           verified_at = NULL, broken_at = NULL
     WHERE p.topic = replaced AND p.topic_id IS DISTINCT FROM new_topic_id;
    DELETE FROM ${flyway:defaultSchema}.ledger_starts l WHERE l.topic = replaced AND l.topic_id <> new_topic_id;
    RETURN gone;
END $$;

-- For the owner, once a worker has found that partitions of this topic lost their
-- log. Nobody can tell which of the records in it are older than that. So each goes
-- on where the log begins, and what is stored already counts as a replay. What was
-- accepted up to lost_by and is not known to be stored is lost, and so is what the
-- log no longer had when that was found. Intake writes the entry after Kafka has the
-- event, within half a minute, so entries of one more minute count as before the loss.
-- Returns how many events that is. If in doubt take a later time: too early, and a lost
-- event waits for a record that is not its own.
-- Every customer is concerned only if storage never got as far as the ledger.
-- If it did, the ledger was kept all along and knows all of the new log.
CREATE FUNCTION ${flyway:defaultSchema}.accept_lost_log(damaged text, lost_by timestamptz)
RETURNS bigint LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    gone bigint := 0;
    given_up bigint;
    part ${flyway:defaultSchema}.processing_progress%ROWTYPE;
BEGIN
    LOCK TABLE ${flyway:defaultSchema}.processing_progress, ${flyway:defaultSchema}.accepted_batches IN SHARE ROW EXCLUSIVE MODE;
    IF lost_by IS NULL OR NOT isfinite(lost_by) OR lost_by > clock_timestamp()
       OR EXISTS (SELECT FROM ${flyway:defaultSchema}.processing_progress p
                  WHERE p.topic = damaged AND p.broken_at IS NOT NULL AND p.verified_at > lost_by) THEN
        RAISE EXCEPTION 'the log was lost after its last check and before now' USING ERRCODE = '22023';
    END IF;
    FOR part IN SELECT * FROM ${flyway:defaultSchema}.processing_progress p
                 WHERE p.topic = damaged AND p.broken_at IS NOT NULL ORDER BY p.partition LOOP
        IF NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.ledger_starts l WHERE l.topic = part.topic AND l.topic_id = part.topic_id
                       AND l.partition = part.partition AND l.passed) THEN
            PERFORM ${flyway:defaultSchema}.note_interruption(lost_by, 'RECORDS_EXPIRED');
        END IF;
        gone := gone + ${flyway:defaultSchema}.lose_accepted(part.topic, part.topic_id, part.partition,
                                                             0, 9223372036854775807, lost_by + interval '1 minute')
                     + ${flyway:defaultSchema}.lose_accepted(part.topic, part.topic_id, part.partition,
                                                             0, part.broken_at, 'infinity');
    END LOOP;
    -- By the old positions, which are about to change
    PERFORM ${flyway:defaultSchema}.settle_accepted_batches(2147483647);
    -- A dispute is about a record of the old log. It must not claim one of the new log
    WITH ended AS (
        UPDATE ${flyway:defaultSchema}.accepted_batches b SET lost = true, disputed = false
          FROM ${flyway:defaultSchema}.processing_progress p
         WHERE p.topic = damaged AND p.broken_at IS NOT NULL AND b.topic = p.topic AND b.topic_id = p.topic_id
           AND b.partition = p.partition AND b.disputed
        RETURNING cardinality(b.offsets) AS n
    )
    SELECT coalesce(sum(n), 0) INTO given_up FROM ended;
    UPDATE ${flyway:defaultSchema}.ledger_starts l SET ledgered_from = least(l.ledgered_from, p.broken_at)
      FROM ${flyway:defaultSchema}.processing_progress p
     WHERE p.topic = damaged AND p.broken_at IS NOT NULL AND l.topic = p.topic AND l.topic_id = p.topic_id
       AND l.partition = p.partition AND l.passed;
    -- The new log has records of its own at the positions of these receipts
    UPDATE ${flyway:defaultSchema}.set_aside_events s SET log_lost_at = clock_timestamp()
      FROM ${flyway:defaultSchema}.processing_progress p
     WHERE p.topic = damaged AND p.broken_at IS NOT NULL AND s.consumer = 'enrichment' AND s.topic = p.topic
       AND s.topic_id = p.topic_id AND s.partition = p.partition AND s.record_offset >= p.broken_at AND s.log_lost_at = 'infinity';
    UPDATE ${flyway:defaultSchema}.processing_progress p
       SET next_offset = p.broken_at, leader_epoch = NULL, last_timestamp = NULL, broken_at = NULL
     WHERE p.topic = damaged AND p.broken_at IS NOT NULL;
    RETURN gone + given_up;
END $$;

REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.record_processing_progress(text, text, integer, bigint, integer, bigint),
    ${flyway:defaultSchema}.record_position_check(text, text, integer, bigint, timestamptz, bigint),
    ${flyway:defaultSchema}.lose_accepted(text, text, integer, bigint, bigint, timestamptz),
    ${flyway:defaultSchema}.accept_lost_log(text, timestamptz),
    ${flyway:defaultSchema}.confirm_processing(timestamptz), ${flyway:defaultSchema}.refresh_earliest_events(),
    ${flyway:defaultSchema}.record_accepted_batch(bytea, text, text, integer, bigint[], timestamptz, timestamptz),
    ${flyway:defaultSchema}.owner_of_damaged(text, text, integer, bigint, timestamptz),
    ${flyway:defaultSchema}.is_stored(bigint, timestamptz, bigint, timestamptz),
    ${flyway:defaultSchema}.other_claims(bigint, text, text, integer, bigint[]),
    ${flyway:defaultSchema}.receipt_covers(text, text, timestamptz, timestamptz, text, text, timestamptz, timestamptz, timestamptz),
    ${flyway:defaultSchema}.settle_accepted_batches(integer),
    ${flyway:defaultSchema}.outstanding_events(text, timestamptz, timestamptz),
    ${flyway:defaultSchema}.note_interruption(timestamptz, text), ${flyway:defaultSchema}.forget_ledger(),
    ${flyway:defaultSchema}.give_disputed_record(bigint, bigint),
    ${flyway:defaultSchema}.record_expired_records(text, text, integer, bigint, timestamptz),
    ${flyway:defaultSchema}.accept_replaced_topic(text, text, timestamptz) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.record_accepted_batch(
    bytea, text, text, integer, bigint[], timestamptz, timestamptz) TO auditflow_ingestion;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.record_processing_progress(text, text, integer, bigint, integer, bigint),
    ${flyway:defaultSchema}.record_position_check(text, text, integer, bigint, timestamptz, bigint),
    ${flyway:defaultSchema}.confirm_processing(timestamptz),
    ${flyway:defaultSchema}.owner_of_damaged(text, text, integer, bigint, timestamptz),
    ${flyway:defaultSchema}.settle_accepted_batches(integer),
    ${flyway:defaultSchema}.record_expired_records(text, text, integer, bigint, timestamptz) TO auditflow_enrichment;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.outstanding_events(text, timestamptz, timestamptz)
    TO auditflow_tenant, auditflow_guest, auditflow_reconciliation;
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
GRANT SELECT (source_id, customer_id, kind, enrolled_at, retired_at, earliest_event_at) ON ${flyway:defaultSchema}.ingestion_sources
    TO auditflow_tenant, auditflow_guest, auditflow_reconciliation;
GRANT SELECT ON ${flyway:defaultSchema}.source_coverage
    TO auditflow_tenant, auditflow_guest, auditflow_reconciliation;
-- Positions in a shared topic count everybody's traffic. Only a verifier sees them.
GRANT SELECT (consumer, customer_id, event_id, source_id, source_sha256, occurred_at, broker_at, recorded_at)
    ON ${flyway:defaultSchema}.set_aside_events TO auditflow_tenant, auditflow_guest;
GRANT SELECT ON ${flyway:defaultSchema}.set_aside_events TO auditflow_reconciliation;
-- An event that is set aside and later stored, then purged, counts as resolved
GRANT SELECT (customer_id, event_id, source_sha256) ON ${flyway:defaultSchema}.retired_events TO auditflow_tenant, auditflow_guest;
GRANT SELECT (customer_id, event_id, source_id, source_sha256, occurred_at, evidence_sha256, recorded_at)
    ON ${flyway:defaultSchema}.event_conflicts TO auditflow_tenant, auditflow_guest;
DO $$
DECLARE
    relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY['ingestion_sources', 'source_coverage', 'set_aside_events', 'retired_events',
                                    'event_conflicts']
    LOOP
        EXECUTE format('ALTER TABLE ${flyway:defaultSchema}.%I ENABLE ROW LEVEL SECURITY', relation);
        EXECUTE format(
            'CREATE POLICY own_rows ON ${flyway:defaultSchema}.%I FOR SELECT TO auditflow_tenant
             USING (customer_id = current_setting(''auditflow.customer_id'', true))', relation);
        EXECUTE format(
            'CREATE POLICY guest_boundary ON ${flyway:defaultSchema}.%I FOR SELECT TO auditflow_guest
             USING (customer_id = ''helios-payments''
                    AND customer_id = current_setting(''auditflow.customer_id'', true))', relation);
        -- V16 already lets a verifier read the last two
        IF relation NOT IN ('retired_events', 'event_conflicts') THEN
            EXECUTE format(
                'CREATE POLICY reconcile ON ${flyway:defaultSchema}.%I FOR SELECT TO auditflow_reconciliation
                 USING (customer_id = current_setting(''auditflow.customer_id'', true))', relation);
        END IF;
    END LOOP;
END $$;

-- Deployment-wide facts name no customer. A session without one still reads nothing.
GRANT SELECT ON ${flyway:defaultSchema}.processing_interruptions, ${flyway:defaultSchema}.retention_horizon
    TO auditflow_tenant, auditflow_guest, auditflow_reconciliation;
DO $$
DECLARE
    relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY['processing_interruptions', 'retention_horizon']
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
GRANT SELECT ON ${flyway:defaultSchema}.processing_confirmed TO auditflow_enrichment, auditflow_reconciliation;
ALTER TABLE ${flyway:defaultSchema}.processing_confirmed ENABLE ROW LEVEL SECURITY;
CREATE POLICY pipeline ON ${flyway:defaultSchema}.processing_confirmed FOR SELECT
    TO auditflow_enrichment, auditflow_reconciliation USING (true);

-- Last, because this stops readers too until the end of the migration.
-- A rule can have as many alerts as there are events. The foreign key took its ID off
-- each of them when it was deleted, while the rule was locked for alerting, which all
-- customers share. Now they keep the ID. That it is not another customer's is
-- checked when they are recorded. No reader takes a rule without its customer.
ALTER TABLE ${flyway:defaultSchema}.alert_history DROP CONSTRAINT alert_history_customer_rule_fkey;
CREATE FUNCTION ${flyway:defaultSchema}.check_alert_rules() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF EXISTS (SELECT FROM recorded a JOIN ${flyway:defaultSchema}.alert_rules r ON r.rule_id = a.rule_id
               WHERE r.customer_id <> a.customer_id) THEN
        RAISE EXCEPTION 'the rule is of another customer' USING ERRCODE = '23503';
    END IF;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.check_alert_rules() FROM PUBLIC;
CREATE TRIGGER own_rules AFTER INSERT ON ${flyway:defaultSchema}.alert_history
    REFERENCING NEW TABLE AS recorded FOR EACH STATEMENT EXECUTE FUNCTION ${flyway:defaultSchema}.check_alert_rules();
DROP INDEX ${flyway:defaultSchema}.idx_alert_history_rule_id,
    ${flyway:defaultSchema}.idx_audit_events_customer_occurred, ${flyway:defaultSchema}.idx_audit_events_customer_user,
    ${flyway:defaultSchema}.idx_alert_history_customer_triggered, ${flyway:defaultSchema}.idx_alert_history_customer_rule;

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
