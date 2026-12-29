-- As the owner of the disposable database only. No service may count across customers.
-- Per customer: events stored, events waiting for publication, age of the
-- oldest of those in ms since its storage began, events set aside, alerts not
-- yet delivered, age of the oldest of those in ms since it was recorded.
SELECT json_build_object('at', extract(epoch FROM clock_timestamp()) * 1000, 'customers', json_object_agg(customer_id,
    json_build_array(coalesce(stored, 0), coalesce(unpublished, 0),
                     coalesce(extract(epoch FROM clock_timestamp() - oldest) * 1000, 0), coalesce(aside, 0),
                     coalesce(undelivered, 0), coalesce(extract(epoch FROM clock_timestamp() - first_alert) * 1000, 0))))
FROM customers
LEFT JOIN (SELECT customer_id, sum(n) AS stored FROM audit_event_counts WHERE dimension = 'total' GROUP BY 1) s USING (customer_id)
LEFT JOIN (SELECT customer_id, sum(cardinality(event_ids)) AS unpublished, min(created_at) AS oldest
           FROM event_publications WHERE acknowledged_at IS NULL GROUP BY 1) p USING (customer_id)
LEFT JOIN (SELECT customer_id, count(*) AS aside FROM set_aside_events WHERE consumer = 'enrichment' GROUP BY 1) a USING (customer_id)
LEFT JOIN (SELECT customer_id, count(*) AS undelivered, min(triggered_at) AS first_alert
           FROM alert_history WHERE delivery = 'PENDING' GROUP BY 1) h USING (customer_id)
\watch 2
