-- As the owner of the disposable database only, for DIAGNOSE=1. Every second:
-- how much waits for publication and for delivery, what the statements of
-- enrichment and alerting have cost since the start, what the statistics say
-- about the tables, and what the sessions of the services do. The sample holds
-- no values from a statement.
SELECT json_build_object('at', extract(epoch FROM clock_timestamp()) * 1000,
    'batches', p.batches, 'events', p.events, 'customers', p.customers,
    'statements', (SELECT coalesce(json_object_agg(name, json_build_array(calls, ms, n, blocks)), '{}') FROM (
        SELECT CASE WHEN query LIKE 'WITH next AS (%' THEN 'claim'
                    WHEN query LIKE 'WITH locked AS MATERIALIZED%' THEN 'check'
                    WHEN query ~ '^UPDATE event_publications\s+SET lease_until' THEN 'extend'
                    WHEN query ~ '^UPDATE event_publications\s+SET acknowledged_at' THEN 'settle'
                    WHEN query LIKE 'INSERT INTO event_publications%' THEN 'enqueue' END AS name,
               sum(calls) AS calls, sum(total_plan_time + total_exec_time) AS ms, sum(rows) AS n,
               sum(shared_blks_hit + shared_blks_read) AS blocks
        FROM diagnosis.pg_stat_statements WHERE userid = 'demo_enrichment'::regrole GROUP BY 1) s WHERE name IS NOT NULL),
    -- Due are the alerts that the next claim may take. The others are being sent or wait for another attempt.
    'alerts', (SELECT json_build_object('pending', count(*), 'due', count(*) FILTER (WHERE due),
                   'customers', count(DISTINCT customer_id) FILTER (WHERE due),
                   'oldestMs', coalesce(extract(epoch FROM clock_timestamp() - min(next_attempt_at) FILTER (WHERE due)) * 1000, 0))
               FROM (SELECT customer_id, next_attempt_at, evidence_sha256 IS NOT NULL AND next_attempt_at <= now() AS due
                     FROM alert_history WHERE delivery = 'PENDING') a),
    'alertStatements', (SELECT coalesce(json_object_agg(name, json_build_array(calls, ms, n, blocks)), '{}') FROM (
        SELECT CASE WHEN query LIKE 'WITH RECURSIVE waiting AS (%' THEN 'claim alerts'
                    WHEN query LIKE 'WITH turn AS MATERIALIZED (%' THEN 'hold alert'
                    WHEN query ~ '^UPDATE alert_(history|turns)\s+SET' THEN 'settle alert'
                    WHEN query LIKE 'WITH candidates AS MATERIALIZED%' THEN 'record alerts' END AS name,
               sum(calls) AS calls, sum(total_plan_time + total_exec_time) AS ms, sum(rows) AS n,
               sum(shared_blks_hit + shared_blks_read) AS blocks
        FROM diagnosis.pg_stat_statements WHERE userid = 'demo_alerting'::regrole GROUP BY 1) s WHERE name IS NOT NULL),
    'tables', (SELECT json_object_agg(t.relname, json_build_object('live', n_live_tup, 'dead', n_dead_tup, 'modified', n_mod_since_analyze,
                   'estimate', reltuples, 'pages', pg_relation_size(c.oid) / 8192, 'indexPages', pg_indexes_size(c.oid) / 8192,
                   'vacuums', vacuum_count + autovacuum_count, 'analyzes', analyze_count + autoanalyze_count))
               FROM pg_stat_user_tables t JOIN pg_class c ON c.oid = t.relid AND t.relname IN ('event_publications', 'audit_events', 'alert_history')),
    'sessions', (SELECT coalesce(json_agg(json_build_array(usename, state, wait_event_type, wait_event, statement, n)), '[]') FROM (
        SELECT usename, state, wait_event_type, wait_event,
               CASE WHEN ltrim(query, E' \n') LIKE 'WITH next AS (%' THEN 'claim'
                    WHEN ltrim(query, E' \n') LIKE 'WITH locked AS MATERIALIZED%' THEN 'check'
                    WHEN ltrim(query, E' \n') ~ '^UPDATE event_publications\s+SET lease_until' THEN 'extend'
                    WHEN ltrim(query, E' \n') ~ '^UPDATE event_publications\s+SET acknowledged_at' THEN 'settle'
                    WHEN ltrim(query, E' \n') LIKE 'WITH RECURSIVE waiting AS (%' THEN 'claim alerts'
                    WHEN ltrim(query, E' \n') LIKE 'WITH turn AS MATERIALIZED (%' THEN 'hold alert'
                    WHEN ltrim(query, E' \n') ~ '^UPDATE alert_(history|turns)\s+SET' THEN 'settle alert'
                    WHEN ltrim(query, E' \n') LIKE 'WITH candidates AS MATERIALIZED%' THEN 'record alerts'
                    WHEN query ILIKE 'COMMIT' THEN 'commit' ELSE 'other' END AS statement, count(*) AS n
        FROM pg_stat_activity WHERE usename LIKE 'demo\_%' AND state <> 'idle' GROUP BY 1, 2, 3, 4, 5) a),
    'connections', (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'))
FROM (SELECT count(*) AS batches, coalesce(sum(cardinality(event_ids)), 0) AS events, count(DISTINCT customer_id) AS customers
      FROM event_publications WHERE acknowledged_at IS NULL) p
\watch 1
