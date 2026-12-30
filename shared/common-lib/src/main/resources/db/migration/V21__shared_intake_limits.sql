-- What all copies of intake count together: how fast a customer may send, and the
-- room for new events in each partition of the raw topic. Every request changes these
-- tables and nobody needs them after a crash, so they are unlogged. They cost
-- no wait for the disk. After a crash of the database they are empty: each customer
-- has its whole burst again, and what was on its way to Kafka is not counted.

-- What was left of a customer's allowance at that time.
CREATE UNLOGGED TABLE ${flyway:defaultSchema}.intake_rates (
    customer_id varchar(64) PRIMARY KEY,
    events_left double precision NOT NULL,
    measured_at timestamptz NOT NULL
);

-- Events that a copy may send to a partition. They take up room until somebody has read how many
-- records wait in Kafka, and began to do so after the copy had finished sending. From then on that number
-- contains them. A copy renews its claims. One that has not is gone, and its claims end.
CREATE UNLOGGED TABLE ${flyway:defaultSchema}.intake_claims (
    claim_id uuid PRIMARY KEY,
    partition integer NOT NULL,
    events integer NOT NULL,
    finished_at timestamptz NOT NULL DEFAULT 'infinity',
    alive_until timestamptz NOT NULL
);
CREATE INDEX idx_intake_claims_unread ON ${flyway:defaultSchema}.intake_claims (partition, finished_at);

-- Requests that wait for room, at most one for each customer. Whoever came later leaves them the room they need.
CREATE UNLOGGED TABLE ${flyway:defaultSchema}.intake_waiting (
    partition integer NOT NULL,
    customer_id varchar(64) NOT NULL,
    claim_id uuid NOT NULL,
    events integer NOT NULL,
    since timestamptz NOT NULL,
    alive_until timestamptz NOT NULL,
    PRIMARY KEY (partition, customer_id)
);
REVOKE ALL ON ${flyway:defaultSchema}.intake_rates, ${flyway:defaultSchema}.intake_claims,
    ${flyway:defaultSchema}.intake_waiting FROM PUBLIC;

-- Takes all of the events or none. Without a partition only the rate counts. free_room is the limit less
-- the records that waited in Kafka when the caller read them. It began to read at read_at, by this clock.
-- The outcome is 'admitted' or 'wait', which is to be asked again within a second, or why not:
-- 'customer-rate', 'partition-room' or 'no-measurement'. Of a refused request nothing is counted.
-- These tables are often nearly empty when a session makes its plans, and it keeps them. Hence no scans.
-- If the clock is set back, a time can lie further ahead than it was ever set. Then it counts as now.
CREATE FUNCTION ${flyway:defaultSchema}.claim_intake(
    claim uuid, tenant text, wanted integer, per_second double precision, burst double precision,
    to_partition integer, free_room bigint, read_at timestamptz, may_wait boolean,
    OUT outcome text, OUT events_missing double precision
) LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET enable_seqscan = off SET lock_timeout = '1s' AS $$
DECLARE
    checked_at timestamptz;
    allowance record;
    needed double precision := least(wanted, burst);
    remaining double precision;
    place record;
    taken bigint;
BEGIN
    IF (claim IS NOT NULL AND length(tenant) BETWEEN 1 AND 64 AND wanted BETWEEN 1 AND 500
        AND per_second > 0 AND burst >= 1 AND may_wait IS NOT NULL
        AND (to_partition IS NULL OR to_partition >= 0 AND free_room IS NOT NULL AND read_at IS NOT NULL)) IS NOT TRUE THEN
        RAISE EXCEPTION 'invalid claim' USING ERRCODE = '22023';
    END IF;
    -- Always the partition before the customer
    IF to_partition IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock('${flyway:defaultSchema}.intake_claims'::regclass::oid::integer, to_partition);
    END IF;
    INSERT INTO ${flyway:defaultSchema}.intake_rates VALUES (tenant, burst, clock_timestamp()) ON CONFLICT DO NOTHING;
    SELECT * INTO allowance FROM ${flyway:defaultSchema}.intake_rates r WHERE r.customer_id = tenant FOR UPDATE;
    checked_at := clock_timestamp();
    remaining := least(burst, allowance.events_left
        + greatest(0, extract(epoch FROM checked_at - allowance.measured_at)) * per_second);
    IF allowance.measured_at > checked_at THEN
        UPDATE ${flyway:defaultSchema}.intake_rates SET measured_at = checked_at WHERE customer_id = tenant;
    END IF;
    IF remaining < needed THEN
        DELETE FROM ${flyway:defaultSchema}.intake_waiting w WHERE w.partition = to_partition AND w.claim_id = claim;
        outcome := 'customer-rate';
        events_missing := needed - remaining;
        RETURN;
    END IF;

    IF to_partition IS NOT NULL THEN
        IF read_at NOT BETWEEN checked_at - interval '10 seconds' AND checked_at THEN
            outcome := 'no-measurement';
            RETURN;
        END IF;
        -- What a lost copy sent can arrive until now, so it counts as finished now. If the copy is there after all, it has the row
        UPDATE ${flyway:defaultSchema}.intake_claims SET finished_at = checked_at WHERE claim_id IN (
            SELECT c.claim_id FROM ${flyway:defaultSchema}.intake_claims c
            WHERE c.partition = to_partition
                AND (c.finished_at = 'infinity' AND c.alive_until NOT BETWEEN checked_at AND checked_at + interval '4 seconds'
                     OR c.finished_at > checked_at + interval '1 second' AND c.finished_at < 'infinity')
            FOR UPDATE SKIP LOCKED);
        -- No reading may be older than that
        DELETE FROM ${flyway:defaultSchema}.intake_claims c
            WHERE c.partition = to_partition AND c.finished_at < checked_at - interval '10 seconds';
        DELETE FROM ${flyway:defaultSchema}.intake_waiting w
            WHERE w.partition = to_partition AND w.alive_until NOT BETWEEN checked_at AND checked_at + interval '1 second';

        SELECT * INTO place FROM ${flyway:defaultSchema}.intake_waiting w
            WHERE w.partition = to_partition AND w.customer_id = tenant;
        IF place.claim_id <> claim THEN
            outcome := 'partition-room';
            RETURN;
        END IF;
        SELECT coalesce(sum(c.events), 0) INTO taken FROM ${flyway:defaultSchema}.intake_claims c
            WHERE c.partition = to_partition AND c.finished_at >= read_at;
        SELECT taken + coalesce(sum(w.events), 0) INTO taken FROM ${flyway:defaultSchema}.intake_waiting w
            WHERE w.partition = to_partition AND w.since < coalesce(place.since, 'infinity');
        IF taken + wanted > free_room THEN
            IF may_wait THEN
                INSERT INTO ${flyway:defaultSchema}.intake_waiting AS w
                    VALUES (to_partition, tenant, claim, wanted, checked_at, checked_at + interval '1 second')
                    ON CONFLICT (partition, customer_id) DO UPDATE SET alive_until = EXCLUDED.alive_until;
                outcome := 'wait';
            ELSE
                DELETE FROM ${flyway:defaultSchema}.intake_waiting w WHERE w.partition = to_partition AND w.customer_id = tenant;
                outcome := 'partition-room';
            END IF;
            RETURN;
        END IF;
        DELETE FROM ${flyway:defaultSchema}.intake_waiting w WHERE w.partition = to_partition AND w.customer_id = tenant;
        INSERT INTO ${flyway:defaultSchema}.intake_claims (claim_id, partition, events, alive_until)
            VALUES (claim, to_partition, wanted, checked_at + interval '3 seconds');
    END IF;
    UPDATE ${flyway:defaultSchema}.intake_rates SET events_left = remaining - needed, measured_at = checked_at
        WHERE customer_id = tenant;
    outcome := 'admitted';
END $$;

-- Each copy calls this right after it finished sending, and every half second for what is still on its way.
CREATE FUNCTION ${flyway:defaultSchema}.renew_intake_claims(finished uuid[], sending uuid[])
RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET enable_seqscan = off SET lock_timeout = '1s' AS $$
    UPDATE ${flyway:defaultSchema}.intake_claims SET finished_at = clock_timestamp()
        WHERE claim_id = ANY (finished) AND finished_at = 'infinity';
    UPDATE ${flyway:defaultSchema}.intake_claims SET alive_until = clock_timestamp() + interval '3 seconds'
        WHERE claim_id = ANY (sending) AND finished_at = 'infinity';
$$;

REVOKE ALL ON FUNCTION
    ${flyway:defaultSchema}.claim_intake(uuid, text, integer, double precision, double precision, integer, bigint, timestamptz, boolean),
    ${flyway:defaultSchema}.renew_intake_claims(uuid[], uuid[]) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION
    ${flyway:defaultSchema}.claim_intake(uuid, text, integer, double precision, double precision, integer, bigint, timestamptz, boolean),
    ${flyway:defaultSchema}.renew_intake_claims(uuid[], uuid[]) TO auditflow_ingestion;

-- Only intake needs this migration. The other services go on with the check of an earlier one.
CREATE FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_21(active_schema name)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM ${flyway:defaultSchema}.auditflow_require_schema_19(active_schema);
    IF NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.flyway_schema_history
                   WHERE version = '21' AND success AND type = 'SQL') THEN
        RAISE EXCEPTION 'incomplete application migrations';
    END IF;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_21(name) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_21(name) TO auditflow_ingestion;
