-- Every event of the enrolled source, as the owner of the disposable database.
-- Take the commit time from the event. Settlement updates the publication row,
-- so the transaction of that row is a later one.
\set ON_ERROR_STOP on
SELECT json_build_array(e.event_id, substring(e.query FROM '^UPDATE orders AS ([rx]_[0-9]+) '),
                        (extract(epoch FROM e.occurred_at) * 1000000)::bigint,
                        extract(epoch FROM pg_xact_commit_timestamp(e.xmin)) * 1000,
                        extract(epoch FROM p.acknowledged_at) * 1000)
FROM audit_events e
LEFT JOIN (SELECT customer_id, event_id, acknowledged_at FROM event_publications, unnest(event_ids) event_id) p
    USING (customer_id, event_id)
WHERE e.customer_id = 'load-01' AND e.source_id = 'mysql-load-01';
