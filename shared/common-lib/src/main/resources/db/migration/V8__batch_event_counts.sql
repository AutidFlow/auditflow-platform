-- A batch often contains hundreds of events with the same controls. Expand
-- those controls once per distinct hourly input. The user and resource are
-- counted separately because they have a daily grain and many more values.
-- Keep V3's statement trigger, transition table and lock order. Existing
-- counts need no rewrite, and purges continue to use the same dimensions.
CREATE OR REPLACE FUNCTION audit_event_counts_add() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    WITH hourly AS (
        SELECT customer_id, date_trunc('hour', occurred_at, 'UTC') AS bucket,
               event_type, risk_level, anomalous, controls, count(*) AS weight
        FROM changed
        GROUP BY 1, 2, 3, 4, 5, 6
    ), increments AS (
        SELECT h.customer_id, d.dimension, h.bucket, d.value, sum(h.weight)::bigint AS n
        FROM hourly h
        CROSS JOIN LATERAL audit_event_dimensions(
            h.event_type, h.risk_level, h.anomalous, h.controls, NULL, NULL) d
        GROUP BY 1, 2, 3, 4
        UNION ALL
        SELECT e.customer_id, d.dimension, date_trunc('day', e.occurred_at, 'UTC'), d.value, count(*)
        FROM changed e
        CROSS JOIN LATERAL (VALUES ('user'::varchar, e.user_id), ('resource', e.resource)) d(dimension, value)
        WHERE d.value IS NOT NULL
        GROUP BY 1, 2, 3, 4
    )
    INSERT INTO audit_event_counts AS c (customer_id, dimension, bucket, value, n)
    SELECT customer_id, dimension, bucket, value, n
    FROM increments
    ORDER BY customer_id, dimension, bucket, value
    ON CONFLICT (customer_id, dimension, bucket, value) DO UPDATE SET n = c.n + excluded.n;
    RETURN NULL;
END
$$;
