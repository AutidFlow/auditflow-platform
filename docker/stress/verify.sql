-- After the isolated stack drains, as the database owner:
--   psql -X -v per_tenant=125000 -f verify.sql
-- For 10,000,000 events use -v tenants=32 -v per_tenant=285713 -v extra_events=13.
-- The 100-customer run uses -v tenants=100 -v per_tenant=97086 -v extra_events=42.
-- For a byte-level check of every evidence reference, pipe the output of
-- node evidence.mjs --copy into that command and add -v evidence=1.
-- Add -v delivery=1 after a run that delivered alerts to its own receiver,
-- and -v cooldown=60 if its rules stayed quiet for 60 seconds after an alert.
\set ON_ERROR_STOP on
\if :{?tenants}
\else
  \set tenants 16
\endif
\if :{?per_tenant}
\else
  \set per_tenant 125000
\endif
\if :{?extra_events}
\else
  \set extra_events 0
\endif
-- A measured run can lose a copy on purpose. These name what may have happened twice because of that:
-- batches as [customer, first event, events, times], and when a copy of enrichment was lost.
\if :{?repeated}
\else
  \set repeated '[]'
\endif
\if :{?lost_enrichment}
\else
  \set lost_enrichment '[]'
\endif
\if :{?largest}
\else
  SELECT 4 * :'per_tenant'::int + :'extra_events'::int AS largest \gset
\endif
BEGIN ISOLATION LEVEL REPEATABLE READ;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL work_mem = '8MB';
SET LOCAL max_parallel_workers_per_gather = 0;

-- A failing constraint prints the invariant and number of violations, never event contents.
CREATE TEMP TABLE checks (invariant text, violations bigint NOT NULL CHECK (violations = 0));
INSERT INTO checks SELECT 'fixture sizes', 1 WHERE :'tenants'::int NOT BETWEEN 2 AND 100
    OR :'per_tenant'::int <= 0 OR :'largest'::int < :'per_tenant'::int OR :'extra_events'::int < 0;
CREATE TEMP TABLE fixture (customer_id text PRIMARY KEY, n integer CHECK (n > 0));
INSERT INTO fixture
SELECT CASE WHEN i < 10 THEN 'load-0' ELSE 'load-' END || i,
       CASE i WHEN 1 THEN :'largest'::int ELSE :'per_tenant'::int END
FROM generate_series(1, :'tenants'::int) i;
ANALYZE fixture;
CREATE TEMP TABLE losses AS SELECT value::timestamptz AS killed_at FROM jsonb_array_elements_text(:'lost_enrichment');
-- How often each event may have been read again. The workload itself repeats the first 500 events of each customer.
-- A copy of enrichment that is lost between the commit of a batch and that of its position makes another copy read the batch again.
CREATE TEMP TABLE repeatable AS
WITH sent AS (
    SELECT customer_id, 'evt-' || i AS event_id, 1 AS times FROM fixture, generate_series(0, 499) i
    UNION ALL
    SELECT b ->> 0, CASE WHEN i < 0 THEN 'private-' || (b ->> 0) ELSE 'evt-' || i END, (b ->> 3)::int
    FROM jsonb_array_elements(:'repeated') b, generate_series((b ->> 1)::int, (b ->> 1)::int + (b ->> 2)::int - 1) i
    UNION ALL
    SELECT customer_id, event_id, 1 FROM audit_events JOIN losses ON recorded_at BETWEEN killed_at - interval '15 seconds' AND killed_at
)
SELECT customer_id, event_id, sum(times)::int AS times FROM sent GROUP BY 1, 2;
CREATE UNIQUE INDEX ON repeatable (customer_id, event_id);
ANALYZE repeatable;

-- Verify the live database rejects inconsistent tenant and rule ownership.
-- This transaction rolls back, including on an unexpected successful insert.
DO $$
BEGIN
    INSERT INTO alert_history(alert_id, customer_id, rule_id, event_id)
    VALUES ('ownership-check', 'load-01', 'rule-load-02', 'evt-0');
    RAISE EXCEPTION 'alert_history accepted a foreign rule';
EXCEPTION WHEN foreign_key_violation THEN
    NULL;
END $$;

\if :{?evidence}
-- Text COPY streams from the client's stdin while psql reads this script with -f.
-- A final marker also catches a producer failing after the last expected event.
-- Partition the COPY so a comparison only spills one tenant's rows at a
-- time. A line from any unknown customer fails partition routing.
CREATE TEMP TABLE lines (customer_id text, event_id text, evidence_key text, digest text)
    PARTITION BY LIST (customer_id);
SELECT format('CREATE TEMP TABLE %I PARTITION OF lines FOR VALUES IN (%L)',
              'lines_' || customer_id, customer_id) FROM fixture \gexec
CREATE TEMP TABLE footer PARTITION OF lines FOR VALUES IN ('DONE');
\copy lines FROM pstdin
INSERT INTO checks SELECT 'completed evidence scan', abs(count(*) - 1) FROM footer;
ANALYZE lines;
\endif

INSERT INTO checks
SELECT 'customer roster', count(*)
FROM fixture f FULL JOIN customers c USING (customer_id)
WHERE f.customer_id IS NULL OR c.customer_id IS NULL;

INSERT INTO checks SELECT 'authenticated source', count(*)
FROM audit_events WHERE source_id IS DISTINCT FROM 'source-' || customer_id OR source_sha256 IS NULL;

-- Every claim must have completed once, releasing its lease and temporary payload.
-- Only a batch that a lost copy of enrichment had claimed may have been claimed twice. Receipts count events,
-- not batches. Missing one customer's batch cannot be offset by another's.
CREATE TEMP TABLE publication_counts AS
SELECT customer_id, count(*) AS batches,
       sum(cardinality(event_ids)) FILTER (WHERE acknowledged_at IS NOT NULL) AS acknowledged,
       sum(attempts) AS claims,
       count(*) FILTER (WHERE acknowledged_at IS NULL) AS pending,
       count(*) FILTER (WHERE acknowledged_at < created_at) AS early_acks,
       count(*) FILTER (WHERE attempts = 0) AS unclaimed,
       count(*) FILTER (WHERE attempts > 1) AS reclaimed,
       count(*) FILTER (WHERE lease_token IS NOT NULL OR lease_until IS NOT NULL) AS leased,
       count(*) FILTER (WHERE payload IS NOT NULL) AS retained_payloads,
       count(*) FILTER (WHERE acknowledged_at IS NULL OR acknowledged_at < created_at
           OR attempts <> 1 AND NOT (attempts = 2 AND EXISTS (SELECT FROM losses WHERE created_at < killed_at AND acknowledged_at > killed_at))
           OR lease_token IS NOT NULL OR lease_until IS NOT NULL
           OR payload IS NOT NULL) AS invalid
FROM event_publications GROUP BY customer_id;
-- Each copy of enrichment has two threads that publish, with one batch each.
INSERT INTO checks SELECT 'no more takeovers than a lost copy had batches', greatest(0, coalesce(sum(reclaimed), 0) - 2 * (SELECT count(*) FROM losses))
FROM publication_counts;
-- Print only aggregate diagnostics before ON_ERROR_STOP aborts a failed run.
SELECT sum(batches) AS batches, sum(acknowledged) AS acknowledged_events, sum(claims) AS claims,
       count(*) FILTER (WHERE acknowledged IS DISTINCT FROM n + 1) AS customer_count_mismatches,
       sum(pending) AS pending, sum(early_acks) AS early_acks, sum(unclaimed) AS unclaimed,
       sum(reclaimed) AS reclaimed, sum(leased) AS leased, sum(retained_payloads) AS retained_payloads
FROM fixture FULL JOIN publication_counts USING (customer_id);
INSERT INTO checks
SELECT 'settled publications by customer', count(*)
FROM fixture f FULL JOIN publication_counts p USING (customer_id)
WHERE acknowledged IS DISTINCT FROM n + 1 OR invalid <> 0;

-- Source order is the private sentinel then evt-0, evt-1, ... . Count
-- preceding entries before expanding batches to keep the sort bounded.
-- With the count above, this also excludes missing and repeated IDs.
WITH batches AS (
    SELECT customer_id, event_ids, evidence_keys, evidence_sha256,
           sum(cardinality(event_ids)) OVER (PARTITION BY customer_id ORDER BY id)
               - cardinality(event_ids) AS preceding_events
    FROM event_publications
)
INSERT INTO checks
SELECT 'publication order, evidence key and line digest', count(*)
FROM batches p
CROSS JOIN LATERAL unnest(p.event_ids, p.evidence_keys, p.evidence_sha256)
    WITH ORDINALITY AS r(event_id, evidence_key, digest, ordinal)
LEFT JOIN audit_events e ON e.customer_id = p.customer_id AND e.event_id = r.event_id
WHERE r.event_id IS DISTINCT FROM CASE WHEN preceding_events + ordinal = 1
          THEN 'private-' || p.customer_id ELSE 'evt-' || (preceding_events + ordinal - 2) END
   OR e.event_id IS NULL OR r.evidence_key IS DISTINCT FROM e.evidence_key
   OR r.digest IS DISTINCT FROM e.evidence_sha256::text;

INSERT INTO checks SELECT 'no conflicts in identical retries', count(*) FROM event_conflicts;
INSERT INTO checks SELECT 'nothing accepted is still waited for', count(*) FROM accepted_batches;
INSERT INTO checks SELECT 'no retired identities', count(*) FROM retired_events;

-- Every distinct object requires a receipt, including rebatched retries.
-- The optional raw scan also verifies the digest in the key against the bytes.
-- A copy of enrichment can be lost after an upload and before the events are stored.
CREATE TEMP TABLE referenced AS
    SELECT customer_id, evidence_key FROM audit_events
    UNION
    SELECT customer_id, evidence_key FROM event_replays;
ANALYZE referenced;
INSERT INTO checks
SELECT 'exact upload receipts for every referenced object', count(*)
FROM referenced r FULL JOIN evidence_uploads u USING (customer_id, evidence_key)
WHERE r.evidence_key IS NULL AND NOT EXISTS (SELECT FROM losses WHERE u.confirmed_at BETWEEN killed_at - interval '15 seconds' AND killed_at)
   OR u.bucket IS DISTINCT FROM 'auditflow-events'
   OR u.object_sha256 IS DISTINCT FROM left(right(evidence_key, 70), 64);

SELECT count(*) > 0 AS enrichment_was_lost FROM losses \gset
\if :enrichment_was_lost
\if :{?evidence}
-- Such an upload may only repeat the lines of events that were stored later. Each of the
-- eight consumers of a copy has at most 1,000 events under way.
CREATE TEMP TABLE orphans AS
SELECT * FROM lines l WHERE customer_id <> 'DONE'
  AND NOT EXISTS (SELECT FROM referenced r WHERE r.customer_id = l.customer_id AND r.evidence_key = l.evidence_key);
SELECT count(DISTINCT evidence_key) AS objects_of_a_lost_copy, count(*) AS lines_of_a_lost_copy FROM orphans;
INSERT INTO checks SELECT 'uploads of a lost copy repeat stored events', count(*)
FROM orphans o LEFT JOIN audit_events e USING (customer_id, event_id)
WHERE e.event_id IS NULL OR o.digest IS DISTINCT FROM e.evidence_sha256::text;
INSERT INTO checks SELECT 'no more uploads than a lost copy had under way', greatest(0, count(*) - 8000 * (SELECT count(*) FROM losses)) FROM orphans;
DELETE FROM lines l USING (SELECT DISTINCT customer_id, evidence_key FROM orphans) o
WHERE l.customer_id = o.customer_id AND l.evidence_key = o.evidence_key;
ANALYZE lines;
\endif
\endif

-- Only the events in repeatable may come again, with the same explicit source
-- time. Their line digests must agree even when object keys differ.
INSERT INTO checks
SELECT 'rebatches point back to their canonical event', count(*)
FROM event_replays r LEFT JOIN audit_events e USING (customer_id, event_id)
WHERE e.event_id IS NULL
   OR NOT EXISTS (SELECT FROM repeatable p WHERE p.customer_id = r.customer_id AND p.event_id = r.event_id)
   OR r.source_id IS DISTINCT FROM e.source_id
   OR r.evidence_key = e.evidence_key OR r.canonical_key IS DISTINCT FROM e.evidence_key
   OR r.evidence_sha256 IS DISTINCT FROM e.evidence_sha256::text
   OR r.canonical_sha256 IS DISTINCT FROM e.evidence_sha256::text;

-- The primary key is (customer_id, event_id). Proving all IDs are canonical
-- and in range plus checking the count proves coverage without a large join.
CREATE TEMP TABLE totals AS
WITH numbered AS (
    SELECT e.customer_id, e.user_id, e.session_id, e.resource, e.user_agent, e.event_type,
           e.action, e.query, e.occurred_at, e.evidence_key, e.evidence_sha256, f.n,
           CASE WHEN event_id = 'private-' || e.customer_id THEN -1
                WHEN event_id ~ '^evt-(0|[1-9][0-9]{0,8})$' THEN substr(event_id, 5)::integer END AS i
    FROM audit_events e LEFT JOIN fixture f USING (customer_id)
    -- Stop the planner inlining the ID parser into each use of i below.
    OFFSET 0
), source AS (
    SELECT *, greatest(i, 0) AS k, 'customer_id=' || customer_id || '/day=' || occurred_at::date || '/' AS folder
    FROM numbered
)
SELECT customer_id, count(*) AS events, count(*) FILTER (WHERE event_type = 'DATA_EXPORT') AS exports,
       count(*) FILTER (WHERE (
           i < n
           AND user_id = customer_id || '-user-' || k % 1000
           AND session_id = customer_id || '-s-' || i
           AND resource = customer_id || '-resource-' || k % 31
           AND user_agent = customer_id || '-client'
           AND event_type = CASE WHEN k % 100 = 0 THEN 'DATA_EXPORT'
                                 WHEN k % 3 = 0 THEN 'AUTH_EVENT'
                                 WHEN k % 3 = 1 THEN 'DATABASE_QUERY' ELSE 'API_CALL' END
           AND action = CASE event_type WHEN 'DATA_EXPORT' THEN 'EXPORT_CSV'
                                        WHEN 'AUTH_EVENT' THEN 'LOGIN_SUCCESS'
                                        WHEN 'DATABASE_QUERY' THEN 'SELECT' ELSE 'GET' END
           AND query IS NOT DISTINCT FROM
               CASE WHEN event_type = 'DATABASE_QUERY' THEN 'SELECT id FROM events WHERE marker=?' END
           AND starts_with(evidence_key, folder)
           AND length(evidence_key) = length(folder) + 70 AND right(evidence_key, 6) = '.jsonl'
           AND translate(left(right(evidence_key, 70), 64), '0123456789abcdef', '') = ''
           AND length(evidence_sha256) = 64 AND translate(evidence_sha256, '0123456789abcdef', '') = ''
       ) IS NOT TRUE) AS invalid
FROM source
GROUP BY customer_id;

INSERT INTO checks
SELECT 'complete, correctly partitioned events', count(*)
FROM fixture FULL JOIN totals USING (customer_id)
WHERE events IS DISTINCT FROM n + 1 OR exports IS DISTINCT FROM (n + 99) / 100 + 1 OR invalid <> 0;

INSERT INTO checks
SELECT 'one export rule per customer', count(*)
FROM fixture f FULL JOIN alert_rules r USING (customer_id)
WHERE f.customer_id IS NULL OR r.rule_id IS DISTINCT FROM 'rule-' || f.customer_id
   OR r.name IS DISTINCT FROM f.customer_id || '-exports'
   OR r.event_type IS DISTINCT FROM 'DATA_EXPORT' OR NOT r.enabled;

-- A replay must not add a second alert, even for a suppressed match.
WITH expected AS (
    SELECT customer_id, 'evt-' || i AS event_id FROM fixture, generate_series(0, n - 1, 100) i
    UNION ALL SELECT customer_id, 'private-' || customer_id FROM fixture
), actual AS (
    SELECT customer_id, event_id, count(*) AS matches,
           bool_and(rule_id IS NOT DISTINCT FROM 'rule-' || customer_id
                AND rule_name IS NOT DISTINCT FROM customer_id || '-exports') AS own_rule
    FROM alert_history GROUP BY customer_id, event_id
)
INSERT INTO checks
SELECT 'exactly one same-customer alert per export', count(*)
FROM expected e FULL JOIN actual a USING (customer_id, event_id)
WHERE e.customer_id IS NULL OR matches IS DISTINCT FROM 1 OR NOT own_rule;

INSERT INTO checks
SELECT 'alert snapshots match the canonical export', count(*)
FROM alert_history h LEFT JOIN audit_events e USING (customer_id, event_id)
WHERE e.event_type IS DISTINCT FROM 'DATA_EXPORT'
   OR h.evidence_key IS DISTINCT FROM e.evidence_key
   OR h.evidence_sha256 IS DISTINCT FROM e.evidence_sha256::text;

\if :{?delivery}
-- A further attempt needs a reason, also if a copy of the alerting service was lost during the one before.
INSERT INTO checks SELECT 'every further attempt to deliver has a reason', count(*) FROM alert_history
WHERE attempts > 1 AND coalesce(cardinality(array_remove(failures, NULL)), 0) < attempts - 1;
\if :{?cooldown}
\else
  \set cooldown 0
\endif
-- A cooldown starts with an alert that is not suppressed. The window includes
-- alerts recorded at the same time, because one batch records all of its own at once.
WITH history AS (
    SELECT delivery, triggered_at,
           max(triggered_at) FILTER (WHERE delivery <> 'SUPPRESSED')
               OVER (PARTITION BY customer_id, rule_id ORDER BY triggered_at) AS quiet_since
    FROM alert_history
)
INSERT INTO checks
SELECT 'every suppressed alert is within a cooldown', count(*) FROM history
WHERE delivery = 'SUPPRESSED'
  AND (triggered_at < quiet_since + :'cooldown'::int * interval '1 second') IS NOT TRUE;
-- Exactly one customer has no approval for the address it has configured.
CREATE TEMP TABLE approved AS
SELECT customer_id FROM fixture JOIN alert_destination_approvals USING (customer_id)
WHERE channel = 'slack' AND destination_sha256 = encode(sha256(convert_to('https://receivers:8443/' || customer_id, 'UTF8')), 'hex');
INSERT INTO checks SELECT 'one customer without approval', abs(:'tenants'::int - 1 - count(*)) FROM approved;
INSERT INTO checks
SELECT 'no delivery without an approved destination', count(*) FROM alert_history
WHERE NOT EXISTS (SELECT FROM approved a WHERE a.customer_id = alert_history.customer_id)
  AND (delivery NOT IN ('FAILED', 'SUPPRESSED') OR delivery IS NULL
       OR delivered_at IS NOT NULL OR coalesce(notified_channels, '') <> '');
-- An unreliable receiver can leave its alerts pending. The score judges who was told in time.
WITH outcomes AS (
    SELECT *, string_to_array(coalesce(notified_channels, ''), ',') AS told, string_to_array(channels, ',') AS required
    FROM alert_history
)
INSERT INTO checks
SELECT 'delivery states agree with the channels that were told', count(*) FROM outcomes
WHERE (delivery IN ('SENT', 'PARTIAL', 'FAILED', 'SUPPRESSED', 'PENDING')
       AND told <@ ARRAY['slack'] AND told <@ required
       AND (told <> '{}') = (delivered_at IS NOT NULL)
       AND (delivery = 'SENT') = (required <@ told)
       AND (delivery <> 'PARTIAL' OR told <> '{}')
       AND (delivery NOT IN ('FAILED', 'SUPPRESSED') OR told = '{}')) IS NOT TRUE;
\else
INSERT INTO checks
SELECT 'no delivery without an approved destination', count(*) FROM alert_history
WHERE delivery NOT IN ('FAILED', 'SUPPRESSED') OR delivery IS NULL
   OR delivered_at IS NOT NULL OR coalesce(notified_channels, '') <> '';
\endif

-- Group identical hourly inputs before expanding controls. Otherwise a
-- multi-million-event run expands to tens of millions of intermediate rows.
WITH hourly AS (
    SELECT customer_id, date_trunc('hour', occurred_at) AS bucket,
           event_type, risk_level, anomalous, controls, count(*) AS n
    FROM audit_events GROUP BY 1, 2, 3, 4, 5, 6
), expected AS (
    SELECT customer_id, d.dimension, bucket, d.value, sum(n)::bigint AS n
    FROM hourly h CROSS JOIN LATERAL audit_event_dimensions(
        h.event_type, h.risk_level, h.anomalous, h.controls, NULL, NULL) d
    GROUP BY 1, 2, 3, 4
    UNION ALL
    SELECT customer_id, d.dimension, date_trunc('day', occurred_at), d.value, count(*)
    FROM audit_events CROSS JOIN LATERAL (VALUES ('user', user_id), ('resource', resource)) d(dimension, value)
    GROUP BY 1, 2, 3, 4
)
INSERT INTO checks
SELECT 'all dashboard counters by tenant, dimension, bucket and value', count(*)
FROM expected e FULL JOIN audit_event_counts c USING (customer_id, dimension, bucket, value)
WHERE e.n IS DISTINCT FROM c.n;

\if :{?evidence}
-- Every physical line needs a canonical or replay reference, and every
-- recorded pointer needs a physical line. A replay can share a line,
-- repeat it within one object, or appear in a different object.
DO $$
DECLARE
    tenant text;
BEGIN
    FOR tenant IN SELECT customer_id FROM fixture ORDER BY n DESC LOOP
        INSERT INTO checks
        SELECT 'evidence pointers, digests and replays for ' || tenant, count(*)
        FROM (
            SELECT event_id, count(*) AS occurrences,
                   count(l.event_id) <> count(*) OR count(e.event_id) <> count(*) AS mismatch
            FROM (SELECT event_id, digest, evidence_key FROM lines WHERE customer_id = tenant) l
            FULL JOIN (
                SELECT event_id, evidence_sha256::text AS digest, evidence_key
                FROM audit_events WHERE customer_id = tenant
                UNION ALL
                SELECT event_id, evidence_sha256, evidence_key FROM event_replays WHERE customer_id = tenant
            ) e USING (event_id, evidence_key, digest)
            GROUP BY event_id
            HAVING count(l.event_id) <> count(*) OR count(e.event_id) <> count(*) OR count(*) > 1
        ) unusual
        -- The first two conditions are always mismatches. More than one line is one unless the event may have come again.
        LEFT JOIN repeatable p ON p.customer_id = tenant AND p.event_id = unusual.event_id
        WHERE mismatch OR occurrences > 1 + coalesce(p.times, 0);
    END LOOP;
END $$;
SELECT evidence_lines, (SELECT count(*) FROM event_replays) AS rebatched,
       (SELECT sum(events + 500) FROM totals) - evidence_lines AS reused
FROM (SELECT count(*) - 1 AS evidence_lines FROM lines) scan;
\endif

SELECT customer_id, events, exports, invalid FROM totals ORDER BY customer_id;
SELECT * FROM checks;
ROLLBACK;
