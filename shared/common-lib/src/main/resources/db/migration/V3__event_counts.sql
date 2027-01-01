-- The dashboard's numbers, kept up to date as events are written.
--
-- Every dashboard load used to aggregate the tenant's raw events eleven
-- times over, so its cost grew with the tenant's history. With these
-- counts it grows with the length of the window instead.
--
-- One narrow table for every breakdown rather than one table each: a new
-- breakdown is one more line in audit_event_dimensions() below.
CREATE TABLE audit_event_counts (
    customer_id  VARCHAR(64)  NOT NULL,
    dimension    VARCHAR(16)  NOT NULL,
    -- start of the UTC hour or day the events occurred in; which of the
    -- two is the dimension's grain
    bucket       TIMESTAMPTZ  NOT NULL,
    value        VARCHAR(512) NOT NULL,
    n            BIGINT       NOT NULL,
    PRIMARY KEY (customer_id, dimension, bucket, value)
)
-- The current buckets are updated by every batch. Room on the page lets
-- Postgres do that in place instead of touching the index each time.
WITH (fillfactor = 80);

-- The operators' view counts every tenant at once, which the key above
-- cannot help with: it leads with the customer.
CREATE INDEX idx_audit_event_counts_totals
    ON audit_event_counts (bucket, customer_id) WHERE dimension = 'total';

-- The one definition of what an event counts towards, for the triggers and
-- the backfill below. The gateway counts the partial buckets at a window's
-- edges itself. It calls this for the controls, but not where the answer is
-- a plain column, which takes a seventieth of the time; EventCountsTest
-- compares every dimension with a count of the events.
--
-- Users and resources are counted by day, everything else by hour. A busy
-- tenant has thousands of each, and by the hour that would be nearly as
-- many counters as there are events.
CREATE FUNCTION audit_event_dimensions(
    event_type VARCHAR, risk_level VARCHAR, anomalous BOOLEAN,
    controls TEXT, user_id VARCHAR, resource VARCHAR)
RETURNS TABLE (dimension VARCHAR, grain TEXT, value VARCHAR)
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT d.dimension, d.grain, d.value
    FROM (VALUES
        ('total'::varchar, 'hour', ''::varchar),
        ('type',      'hour', event_type),
        ('risk',      'hour', coalesce(risk_level, 'UNKNOWN')),
        ('anomalous', 'hour', CASE WHEN anomalous THEN 'true' END),
        ('user',      'day',  user_id),
        ('resource',  'day',  resource)
    ) AS d(dimension, grain, value)
    WHERE d.value IS NOT NULL
    UNION ALL
    -- controls are stored as "FRAMEWORK:CONTROL,FRAMEWORK:CONTROL"
    SELECT 'control', 'hour', trim(c) FROM unnest(string_to_array(controls, ',')) AS c
    UNION ALL
    -- what a framework's report would contain, by risk and by type: an
    -- event with two controls of one framework is still one event
    SELECT f.dimension, 'hour', f.value
    FROM (SELECT DISTINCT split_part(trim(c), ':', 1) AS framework
          FROM unnest(string_to_array(controls, ',')) AS c) AS x
    CROSS JOIN LATERAL (VALUES
        ('framework_risk'::varchar, (x.framework || ':' || coalesce(risk_level, 'UNKNOWN'))::varchar),
        ('framework_type', x.framework || ':' || coalesce(event_type, 'UNKNOWN'))
    ) AS f(dimension, value)
$$;

-- Counted by triggers, not by the writer. The counts are right only if
-- every insert and every purge adjusts them in the same transaction, and
-- the one place no writer can forget to is the table itself. Statement
-- level, over the set of rows the statement changed: a batch of 500 events
-- is one upsert, and a redelivered event that ON CONFLICT DO NOTHING
-- skipped is not in the set, so it is not counted twice.
CREATE FUNCTION audit_event_counts_add() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO audit_event_counts AS c (customer_id, dimension, bucket, value, n)
    SELECT e.customer_id, d.dimension, date_trunc(d.grain, e.occurred_at, 'UTC') AS bucket, d.value, count(*)
    FROM changed e
    CROSS JOIN LATERAL audit_event_dimensions(
        e.event_type, e.risk_level, e.anomalous, e.controls, e.user_id, e.resource) d
    GROUP BY e.customer_id, d.dimension, bucket, d.value
    -- the same lock order for every writer, so two batches cannot deadlock
    ORDER BY e.customer_id, d.dimension, bucket, d.value
    ON CONFLICT (customer_id, dimension, bucket, value) DO UPDATE SET n = c.n + excluded.n;
    RETURN NULL;
END
$$;

CREATE FUNCTION audit_event_counts_subtract() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    MERGE INTO audit_event_counts AS c
    USING (
        SELECT e.customer_id, d.dimension, date_trunc(d.grain, e.occurred_at, 'UTC') AS bucket, d.value, count(*) AS n
        FROM changed e
        CROSS JOIN LATERAL audit_event_dimensions(
            e.event_type, e.risk_level, e.anomalous, e.controls, e.user_id, e.resource) d
        GROUP BY e.customer_id, d.dimension, bucket, d.value
        ORDER BY e.customer_id, d.dimension, bucket, d.value
    ) AS gone
    ON c.customer_id = gone.customer_id AND c.dimension = gone.dimension
       AND c.bucket = gone.bucket AND c.value = gone.value
    WHEN MATCHED AND c.n <= gone.n THEN DELETE
    WHEN MATCHED THEN UPDATE SET n = c.n - gone.n;
    RETURN NULL;
END
$$;

-- Creating a trigger blocks writers until this migration commits, so no
-- event can slip in between the backfill and the first counted insert.
CREATE TRIGGER audit_events_count_inserts
    AFTER INSERT ON audit_events REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION audit_event_counts_add();

CREATE TRIGGER audit_events_count_deletes
    AFTER DELETE ON audit_events REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION audit_event_counts_subtract();

INSERT INTO audit_event_counts (customer_id, dimension, bucket, value, n)
SELECT e.customer_id, d.dimension, date_trunc(d.grain, e.occurred_at, 'UTC') AS bucket, d.value, count(*)
FROM audit_events e
CROSS JOIN LATERAL audit_event_dimensions(
    e.event_type, e.risk_level, e.anomalous, e.controls, e.user_id, e.resource) d
GROUP BY e.customer_id, d.dimension, bucket, d.value;
