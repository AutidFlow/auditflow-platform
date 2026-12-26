-- Install capability groups, never passwords. Provision one ordinary LOGIN per workload.
-- These names are cluster-wide. A role with unexpected attributes is not safe to reuse.
DO $$
DECLARE
    capability text;
BEGIN
    FOREACH capability IN ARRAY ARRAY['auditflow_gateway', 'auditflow_guest', 'auditflow_enrichment',
                                       'auditflow_alerting', 'auditflow_ingestion', 'auditflow_tenant']
    LOOP
        BEGIN
            EXECUTE format('CREATE ROLE %I NOLOGIN', capability);
        EXCEPTION WHEN duplicate_object OR unique_violation THEN
            NULL;
        END;
        IF EXISTS (SELECT FROM pg_roles WHERE rolname = capability AND
                   (rolcanlogin OR rolsuper OR rolcreaterole OR rolcreatedb OR rolbypassrls OR rolreplication)) THEN
            RAISE EXCEPTION 'unsafe runtime capability %', capability;
        END IF;
    END LOOP;
END $$;

REVOKE CREATE ON SCHEMA ${flyway:defaultSchema} FROM PUBLIC;
GRANT USAGE ON SCHEMA ${flyway:defaultSchema} TO auditflow_gateway, auditflow_guest,
    auditflow_ingestion, auditflow_enrichment, auditflow_alerting;

-- The ordinary gateway login cannot read customer tables. TenantJdbc enters the
-- narrower role for one transaction. RESET ROLE returns to a login with no table grants.
GRANT auditflow_tenant TO auditflow_gateway WITH INHERIT FALSE;
ALTER POLICY own_rows ON access_log WITH CHECK (
    customer_id = current_setting('auditflow.customer_id', true)
    AND NOT operator AND action IN ('RULE_CREATED','RULE_CHANGED','RULE_DELETED','REPORT_DOWNLOADED')
);

-- Give the guest its own role and policies. There is no membership in
-- auditflow_tenant and no way to switch into a customer or operator role.
-- Normal customer queries keep their existing index-friendly policies.
GRANT SELECT ON customers, audit_events, audit_event_counts, alert_rules,
    alert_history, access_log TO auditflow_guest;
GRANT INSERT ON access_log TO auditflow_guest;
DO $$
DECLARE
    relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY['customers','audit_events','audit_event_counts','alert_rules',
                                    'alert_history','access_log']
    LOOP
        EXECUTE format(
            'CREATE POLICY guest_boundary ON %I FOR SELECT TO auditflow_guest
             USING (customer_id = ''helios-payments''
                    AND customer_id = current_setting(''auditflow.customer_id'', true))', relation);
    END LOOP;
END $$;
CREATE POLICY guest_download ON access_log FOR INSERT TO auditflow_guest
    WITH CHECK (customer_id = 'helios-payments' AND customer_id = current_setting('auditflow.customer_id', true)
                AND NOT operator AND action = 'REPORT_DOWNLOADED');

-- A worker appends and purges, but never rewrites, evidence. Only the two
-- existing triggers need access to derived counts.
GRANT SELECT, INSERT ON audit_events TO auditflow_enrichment;
CREATE POLICY pipeline_events ON audit_events TO auditflow_enrichment USING (true);
ALTER FUNCTION audit_event_counts_add() SECURITY DEFINER
    SET search_path = pg_catalog, ${flyway:defaultSchema}, pg_temp;
ALTER FUNCTION audit_event_counts_subtract() SECURITY DEFINER
    SET search_path = pg_catalog, ${flyway:defaultSchema}, pg_temp;
REVOKE ALL ON FUNCTION audit_event_counts_add(), audit_event_counts_subtract() FROM PUBLIC;

GRANT SELECT (customer_id, event_id, occurred_at, event_type, risk_level, action)
    ON audit_events TO auditflow_alerting;
CREATE POLICY notification_fields ON audit_events FOR SELECT TO auditflow_alerting USING (true);
GRANT SELECT ON alert_rules TO auditflow_alerting;
CREATE POLICY match_rules ON alert_rules FOR SELECT TO auditflow_alerting USING (true);
-- SELECT FOR NO KEY UPDATE takes an UPDATE privilege. No new row may pass the policy.
GRANT UPDATE (enabled) ON alert_rules TO auditflow_alerting;
CREATE POLICY lock_rules ON alert_rules FOR UPDATE TO auditflow_alerting USING (true) WITH CHECK (false);
GRANT SELECT, INSERT, UPDATE (delivery, notified_channels, delivered_at, attempts, next_attempt_at)
    ON alert_history TO auditflow_alerting;
CREATE POLICY deliver_alerts ON alert_history TO auditflow_alerting USING (true);

-- Retention is a bounded operation. The worker may not delete arbitrary
-- records, rewrite a prior event or edit the rollups directly.
CREATE FUNCTION purge_expired_events(cutoff timestamptz, batch_size integer)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, ${flyway:defaultSchema}, pg_temp AS $$
DECLARE
    removed integer;
BEGIN
    IF cutoff IS NULL OR cutoff > clock_timestamp() - interval '24 hours'
       OR batch_size IS NULL OR batch_size < 1 THEN
        RAISE EXCEPTION 'invalid retention request';
    END IF;
    DELETE FROM audit_events WHERE (customer_id, event_id) IN (
        SELECT customer_id, event_id FROM audit_events
        WHERE occurred_at < cutoff ORDER BY occurred_at LIMIT batch_size
    );
    GET DIAGNOSTICS removed = ROW_COUNT;
    RETURN removed;
END $$;
REVOKE ALL ON FUNCTION purge_expired_events FROM PUBLIC;
GRANT EXECUTE ON FUNCTION purge_expired_events TO auditflow_enrichment;

-- Called on connection creation. Reject a migration login, a login with extra
-- role memberships (even NOINHERIT), or one with schema administration rights.
CREATE FUNCTION auditflow_require_runtime(expected text) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, ${flyway:defaultSchema}, pg_temp AS $$
BEGIN
    IF current_user <> session_user
       OR NOT pg_has_role(session_user, expected, 'USAGE')
       OR has_schema_privilege(session_user, '${flyway:defaultSchema}', 'CREATE')
       OR has_database_privilege(session_user, current_database(), 'CREATE')
       OR EXISTS (
           SELECT FROM pg_roles r WHERE pg_has_role(session_user, r.oid, 'MEMBER') AND
             (r.rolsuper OR r.rolbypassrls OR r.rolcreaterole OR r.rolcreatedb OR r.rolreplication
              OR (r.rolname NOT IN (session_user, expected)
                  AND NOT (r.rolname = 'auditflow_tenant' AND expected = 'auditflow_gateway')))
       )
       OR EXISTS (
           SELECT FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace
           WHERE s.nspname = '${flyway:defaultSchema}' AND pg_has_role(session_user, c.relowner, 'MEMBER')
       ) THEN
        RAISE EXCEPTION 'invalid database runtime privileges' USING ERRCODE = '42501';
    END IF;
END $$;
REVOKE ALL ON FUNCTION auditflow_require_runtime(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION auditflow_require_runtime(text) TO auditflow_gateway, auditflow_guest,
    auditflow_ingestion, auditflow_enrichment, auditflow_alerting;

-- Only this operation can mutate an existing access receipt. A conflicting
-- identifier for a different view must fail before any support data is read.
CREATE FUNCTION record_support_view(receipt uuid, customer text, viewed_at timestamptz,
                                    subject text, display_name text, page text, justification text)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, ${flyway:defaultSchema}, pg_temp AS $$
BEGIN
    IF nullif(btrim(justification), '') IS NULL THEN
        RAISE EXCEPTION 'support access requires a reason';
    END IF;
    INSERT INTO access_log AS l (entry_id, customer_id, at, last_at, actor, actor_name, operator, action, target, reason)
    VALUES (receipt, customer, viewed_at, viewed_at, subject, display_name, true, 'VIEWED', page, justification)
    ON CONFLICT (entry_id) DO UPDATE SET times = l.times + 1, last_at = greatest(l.last_at, EXCLUDED.last_at)
    WHERE l.operator AND l.action = 'VIEWED' AND l.customer_id = customer AND l.actor = subject
      AND l.target = page AND l.reason = justification
      AND date_trunc('hour', l.at, 'UTC') = date_trunc('hour', viewed_at, 'UTC');
    IF NOT FOUND THEN
        RAISE EXCEPTION 'support access was not recorded';
    END IF;
END $$;

-- Narrow platform projections. No dynamic SQL and no event payloads.
CREATE FUNCTION operator_names() RETURNS TABLE(customer_id varchar, name varchar)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, ${flyway:defaultSchema}, pg_temp AS $$
    SELECT c.customer_id, c.name FROM customers c
$$;

CREATE FUNCTION operator_directory(since timestamptz)
RETURNS TABLE(customer_id varchar, name varchar, alerts_7d bigint, rules bigint, last_event_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, ${flyway:defaultSchema}, pg_temp AS $$
    WITH RECURSIVE seen AS (
        (SELECT e.customer_id FROM audit_events e ORDER BY e.customer_id LIMIT 1)
        UNION ALL
        SELECT (SELECT e.customer_id FROM audit_events e
                WHERE e.customer_id > seen.customer_id ORDER BY e.customer_id LIMIT 1)
        FROM seen WHERE seen.customer_id IS NOT NULL
    ), ids AS (
        SELECT c.customer_id FROM customers c
        UNION SELECT r.customer_id FROM alert_rules r
        UNION SELECT s.customer_id FROM seen s WHERE s.customer_id IS NOT NULL
    )
    SELECT i.customer_id, c.name,
           (SELECT count(*) FROM alert_history h WHERE h.customer_id = i.customer_id AND h.triggered_at >= since),
           (SELECT count(*) FROM alert_rules r WHERE r.customer_id = i.customer_id),
           (SELECT max(e.occurred_at) FROM audit_events e WHERE e.customer_id = i.customer_id)
    FROM ids i LEFT JOIN customers c ON c.customer_id = i.customer_id
$$;

CREATE FUNCTION operator_alert_totals(start_at timestamptz, stop_at timestamptz)
RETURNS TABLE(day timestamptz, customer_id varchar, n bigint)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, ${flyway:defaultSchema}, pg_temp AS $$
    SELECT date_trunc('day', h.triggered_at, 'UTC'), h.customer_id, count(*)
    FROM alert_history h WHERE h.triggered_at >= start_at AND h.triggered_at < stop_at
    GROUP BY 1, 2
$$;

-- Rollups cover complete hours. Read at most two partial hours from the event index.
CREATE FUNCTION operator_event_totals(start_at timestamptz, stop_at timestamptz)
RETURNS TABLE(bucket timestamptz, value varchar, n bigint)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, ${flyway:defaultSchema}, pg_temp AS $$
    WITH bounds AS (
        SELECT date_trunc('hour', start_at, 'UTC')
               + CASE WHEN date_trunc('hour', start_at, 'UTC') = start_at THEN interval '0'
                      ELSE interval '1 hour' END AS first_whole,
               date_trunc('hour', stop_at, 'UTC') AS last_whole
    )
    SELECT c.bucket, c.customer_id, c.n FROM audit_event_counts c CROSS JOIN bounds b
    WHERE c.dimension = 'total' AND c.bucket >= b.first_whole AND c.bucket < b.last_whole
    UNION ALL
    SELECT date_trunc('hour', e.occurred_at, 'UTC'), e.customer_id, count(*)
    FROM audit_events e CROSS JOIN bounds b
    WHERE e.occurred_at >= start_at AND e.occurred_at < least(b.first_whole, stop_at)
    GROUP BY 1, 2
    UNION ALL
    SELECT b.last_whole, e.customer_id, count(*)
    FROM audit_events e CROSS JOIN bounds b
    WHERE b.last_whole >= b.first_whole AND e.occurred_at >= b.last_whole AND e.occurred_at < stop_at
    GROUP BY 1, 2
$$;

REVOKE ALL ON FUNCTION record_support_view, operator_names, operator_directory,
    operator_alert_totals, operator_event_totals FROM PUBLIC;
GRANT EXECUTE ON FUNCTION record_support_view, operator_names, operator_directory,
    operator_alert_totals, operator_event_totals TO auditflow_gateway;
