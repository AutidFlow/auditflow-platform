-- What each batch of the loader has reached, as the owner of the disposable database.
-- Take the commit time from the event. Settlement updates the publication row,
-- so the transaction of that row is a later one.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ;
CREATE FUNCTION pg_temp.first_of(customer text, id text, size int) RETURNS int LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN id = 'private-' || customer THEN -1 ELSE substr(id, 5)::int / size * size END
$$;
SELECT json_build_array('stored', e.customer_id, pg_temp.first_of(e.customer_id, e.event_id, :batch),
                        extract(epoch FROM pg_xact_commit_timestamp(e.xmin)) * 1000,
                        extract(epoch FROM p.acknowledged_at) * 1000, count(*))
FROM audit_events e
LEFT JOIN (SELECT customer_id, event_id, acknowledged_at FROM event_publications, unnest(event_ids) event_id) p
    USING (customer_id, event_id)
GROUP BY e.customer_id, pg_temp.first_of(e.customer_id, e.event_id, :batch), pg_xact_commit_timestamp(e.xmin), p.acknowledged_at;
-- A repeat that was set aside does not matter if its event is stored.
SELECT json_build_array('aside', customer_id, first, count(*)) FROM (
    SELECT DISTINCT customer_id, event_id, pg_temp.first_of(customer_id, event_id, :batch) AS first
    FROM set_aside_events a WHERE consumer = 'enrichment'
      AND NOT EXISTS (SELECT FROM audit_events e WHERE e.customer_id = a.customer_id AND e.event_id = a.event_id)) a
GROUP BY customer_id, first;
COMMIT;
