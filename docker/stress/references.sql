-- Compare signed API results with the committed references after the drain.
-- Every 200 fixture events share an instant. Hash the ordered references
-- in these small groups so a large CSV never needs to be held in memory.
-- Keep individual references for the export rule and event detail checks.
WITH groups AS (
    SELECT customer_id, occurred_at,
           encode(sha256(convert_to(string_agg(
               event_id || E'\t' || evidence_key || E'\t' || evidence_sha256 || E'\n',
               '' ORDER BY event_id), 'UTF8')), 'hex') AS digest,
           json_object_agg(event_id, evidence_key || '#' || evidence_sha256)
               FILTER (WHERE event_type = 'DATA_EXPORT' OR event_id = 'evt-' ||
                   (CASE WHEN customer_id = 'load-01' THEN 4 * :per_tenant + :extra_events
                         ELSE :per_tenant END - 1)) AS samples
    FROM audit_events
    GROUP BY customer_id, occurred_at
)
SELECT json_build_object('tenant', customer_id,
                         'digests', json_agg(digest ORDER BY occurred_at),
                         'samples', json_agg(samples) FILTER (WHERE samples IS NOT NULL))
FROM groups GROUP BY customer_id;
