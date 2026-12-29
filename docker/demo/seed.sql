-- Demo data for the console: four fictional customers, thirty days.
--
-- Deterministic apart from "now": the same shape every time, so two people
-- looking at the demo see the same story. Everything here is made up; the
-- addresses are documentation ranges (RFC 5737) and the domains are
-- reserved (RFC 2606).
--
-- Safe to run twice. Keep existing rules, history and edits intact.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL TIME ZONE 'UTC';
SELECT pg_advisory_xact_lock(hashtext('auditflow-demo-seed'));
SELECT EXISTS (SELECT FROM audit_events
               WHERE customer_id = 'helios-payments' AND event_id = 'demo-incident-1') AS loaded \gset
\if :loaded
  \echo The demo data is already loaded.
\else
SELECT setseed(0.42);

CREATE TEMP TABLE demo_customer (customer_id text, name text, per_day int, start_hour int) ON COMMIT DROP;
INSERT INTO demo_customer VALUES
    ('northwind-health', 'Northwind Health', 620, 7),
    ('helios-payments',  'Helios Payments',  980, 8),
    ('juniper-legal',    'Juniper Legal',    170, 9),
    ('orbit-logistics',  'Orbit Logistics',  340, 5);

-- A demo must never overwrite another customer's data or add synthetic
-- activity under an id that was already in use.
DO $$
BEGIN
    IF EXISTS (SELECT FROM demo_customer d WHERE
        EXISTS (SELECT FROM customers c WHERE c.customer_id = d.customer_id)
        OR EXISTS (SELECT FROM audit_events e WHERE e.customer_id = d.customer_id)
        OR EXISTS (SELECT FROM alert_rules r WHERE r.customer_id = d.customer_id)
        OR EXISTS (SELECT FROM alert_history h WHERE h.customer_id = d.customer_id)
        OR EXISTS (SELECT FROM access_log l WHERE l.customer_id = d.customer_id)) THEN
        RAISE EXCEPTION 'A demo customer id is already in use. Run the demo in a fresh Compose project.';
    END IF;
END
$$;

INSERT INTO customers (customer_id, name)
SELECT customer_id, name FROM demo_customer
UNION ALL SELECT 'platform', 'AuditFlow'
ON CONFLICT (customer_id) DO NOTHING;

CREATE TEMP TABLE demo_person (n int, handle text, weight numeric) ON COMMIT DROP;
INSERT INTO demo_person VALUES
    (1, 'amara.osei', 0.19), (2, 'priya.raman', 0.16), (3, 'tomas.lindqvist', 0.13),
    (4, 'svc-billing', 0.12), (5, 'svc-reporting', 0.10), (6, 'mei.tanaka', 0.09),
    (7, 'jonah.whitfield', 0.07), (8, 'lucia.ferreira', 0.06), (9, 'dba-oncall', 0.05),
    (10, 'contractor-04', 0.03);

-- What a kind of activity looks like, and how often it happens. "share" is
-- cumulative, so one random number per event picks a row.
CREATE TEMP TABLE demo_activity (
    upto numeric, event_type text, action text, resource text, risk text, anomalous boolean
) ON COMMIT DROP;
INSERT INTO demo_activity VALUES
    (0.300, 'DATABASE_QUERY',    'SELECT',             'customers_table',       'LOW',      false),
    (0.420, 'DATABASE_QUERY',    'SELECT',             'payments_ledger',       'MEDIUM',   false),
    (0.500, 'DATABASE_QUERY',    'UPDATE',             'orders',                'LOW',      false),
    (0.530, 'DATABASE_QUERY',    'DELETE',             'session_tokens',        'MEDIUM',   false),
    (0.660, 'API_CALL',          'GET /v2/invoices',   'billing-api',           'LOW',      false),
    (0.735, 'API_CALL',          'POST /v2/refunds',   'billing-api',           'MEDIUM',   false),
    (0.870, 'AUTH_EVENT',        'LOGIN_SUCCESS',      'sso',                   'LOW',      false),
    (0.910, 'AUTH_EVENT',        'LOGIN_FAILURE',      'sso',                   'MEDIUM',   false),
    (0.965, 'FILE_ACCESS',       'READ',               's3://statements/2026',  'LOW',      false),
    (0.980, 'FILE_ACCESS',       'READ',               's3://hr/payroll.xlsx',  'HIGH',     false),
    (0.990, 'PERMISSION_CHANGE', 'GRANT_ROLE',         'iam/finance-admin',     'HIGH',     false),
    (0.992, 'PERMISSION_CHANGE', 'DISABLE_MFA',        'iam/root',              'CRITICAL', false),
    (1.001, 'DATA_EXPORT',       'EXPORT_CSV',         'customers_table',       'HIGH',     true);

-- One row per event: a day, a working-hours-shaped time of day, a quieter
-- weekend, a person and an activity.
CREATE TEMP TABLE demo_event ON COMMIT DROP AS
SELECT c.customer_id,
       'demo-' || md5(c.customer_id || d.day::text || n::text)                         AS event_id,
       d.day,
       random() AS r_time, random() AS r_jitter, random() AS r_person, random() AS r_kind,
       c.start_hour
FROM demo_customer c
CROSS JOIN LATERAL (
    SELECT day,
           (c.per_day
              * CASE WHEN extract(isodow FROM day) >= 6 THEN 0.32 ELSE 1 END
              * (0.86 + 0.28 * random()))::int AS events
    FROM generate_series(date_trunc('day', now() AT TIME ZONE 'UTC') - interval '30 days',
                         date_trunc('day', now() AT TIME ZONE 'UTC'), interval '1 day') AS day
) d
CROSS JOIN LATERAL generate_series(1, d.events) AS n;

CREATE TEMP TABLE demo_row ON COMMIT DROP AS
SELECT e.customer_id, e.event_id,
       -- two humps, mid-morning and mid-afternoon, around the customer's own start of day
       ((e.day + make_interval(secs => (
            (e.start_hour + CASE WHEN e.r_time < 0.45 THEN 2.4 WHEN e.r_time < 0.88 THEN 6.6 ELSE 12.5 END) * 3600
            + (e.r_jitter - 0.5) * CASE WHEN e.r_time < 0.88 THEN 3.6 ELSE 14 END * 3600)))
         AT TIME ZONE 'UTC')                                                           AS occurred_at,
       (SELECT handle FROM (SELECT handle, sum(weight) OVER (ORDER BY n) AS upto FROM demo_person) p
         WHERE e.r_person <= p.upto ORDER BY p.upto LIMIT 1)                           AS user_id,
       a.*
FROM demo_event e
JOIN LATERAL (SELECT * FROM demo_activity a WHERE e.r_kind <= a.upto ORDER BY a.upto LIMIT 1) a ON true;

-- The story worth finding: one contractor, one night, one customer.
INSERT INTO demo_row (event_id, customer_id, user_id, occurred_at, event_type, resource, action, risk, anomalous)
SELECT 'demo-incident-' || n, 'helios-payments', 'contractor-04',
       date_trunc('day', now()) - interval '2 days' + interval '2 hours 11 minutes' + n * interval '47 seconds',
       k.event_type, k.resource, k.action, k.risk, k.anomalous
FROM generate_series(1, 38) AS n
CROSS JOIN LATERAL (
    SELECT * FROM (VALUES
        ('AUTH_EVENT',        'sso',                'LOGIN_FAILURE', 'MEDIUM',   false),
        ('PERMISSION_CHANGE', 'iam/finance-admin',  'GRANT_ROLE',    'CRITICAL', true),
        ('DATA_EXPORT',       'payments_ledger',    'EXPORT_CSV',    'HIGH',     true)
    ) AS v(event_type, resource, action, risk, anomalous)
    OFFSET CASE WHEN n <= 11 THEN 0 WHEN n <= 13 THEN 1 ELSE 2 END LIMIT 1
) k;

-- Match compliance/controls.json. Seeded rows never went through S3, so
-- only live events have an evidence key and a digest.
INSERT INTO audit_events (event_id, customer_id, user_id, session_id, occurred_at, event_type,
                          resource, action, risk_level, anomalous, controls, recorded_at,
                          ip_address, user_agent, location, query, tags)
SELECT event_id, customer_id,
       user_id || '@' || customer_id || '.example',
       CASE WHEN event_id LIKE 'demo-incident-%' THEN 'b7e41f0c9ad25e38'
            ELSE substr(md5(customer_id || user_id || date_trunc('hour', occurred_at)::text), 1, 16) END,
       occurred_at, event_type, resource, action, risk, anomalous,
       CASE event_type
          WHEN 'AUTH_EVENT' THEN 'SOC2:CC6.1,HIPAA:164.312(d),HIPAA:164.308(a)(5)(ii)(C),GDPR:Art-32,NIST-800-53:IA-2'
          WHEN 'PERMISSION_CHANGE' THEN 'SOC2:CC6.3,HIPAA:164.308(a)(4),GDPR:Art-32,NIST-800-53:AC-2,NIST-800-53:AC-6'
          WHEN 'DATA_EXPORT' THEN 'SOC2:CC6.7,HIPAA:164.312(b),GDPR:Art-30,GDPR:Art-32,NIST-800-53:AU-12'
          ELSE 'SOC2:CC6.1,HIPAA:164.312(b),GDPR:Art-32,NIST-800-53:AU-12'
       END || CASE WHEN anomalous THEN ',SOC2:CC7.2,HIPAA:164.308(a)(1)(ii)(D),NIST-800-53:SI-4' ELSE '' END,
       occurred_at + interval '700 milliseconds',
       CASE WHEN user_id = 'contractor-04' THEN '203.0.113.77'
            ELSE '198.51.100.' || (1 + abs(hashtext(user_id)::bigint) % 253) END,
       CASE event_type WHEN 'DATABASE_QUERY' THEN 'psql/16' WHEN 'API_CALL' THEN 'billing-worker/2.1' ELSE 'web-console/3.0' END,
       CASE WHEN user_id = 'contractor-04' THEN 'Lisbon, PT' ELSE 'London, GB' END,
       CASE WHEN event_type = 'DATABASE_QUERY' THEN
           CASE action WHEN 'UPDATE' THEN 'UPDATE orders SET status = ? WHERE id = ?'
                       WHEN 'DELETE' THEN 'DELETE FROM session_tokens WHERE user_id = ?'
                       ELSE 'SELECT * FROM ' || resource || ' WHERE id = ?' END
       END,
       jsonb_strip_nulls(jsonb_build_object('environment', 'demo', 'risk.reason',
           CASE WHEN event_type = 'DATA_EXPORT' THEN 'Data was exported'
                WHEN event_type = 'PERMISSION_CHANGE' THEN 'Privileges were changed'
                WHEN action = 'LOGIN_FAILURE' THEN 'Sign-in failed' END))
FROM demo_row
WHERE occurred_at < now() - interval '2 minutes';

INSERT INTO alert_rules (rule_id, customer_id, name, event_type, risk_threshold, condition_expression,
                         enabled, description, notification_channels)
SELECT c.customer_id || '-' || r.slug, c.customer_id, r.name, r.event_type, r.risk, r.condition, r.enabled, r.description, r.channels
FROM demo_customer c
CROSS JOIN (VALUES
    ('bulk-export',  'Bulk data export',             'DATA_EXPORT',       'HIGH', NULL::text, true,
        'Any export of customer data. Expected from svc-reporting, worth a look from anyone else.', 'slack,email'),
    ('mfa-off',      'MFA switched off',             'PERMISSION_CHANGE', NULL,   'action == ''DISABLE_MFA''', true,
        'Someone turned off multi-factor authentication.', 'slack,email'),
    ('payroll-read', 'Payroll file opened',          'FILE_ACCESS',       'HIGH', 'resource != null && resource.contains(''payroll'')', true,
        'Reads of the payroll workbook outside HR.', 'slack'),
    ('night-login',  'Repeated failed sign-ins',     'AUTH_EVENT',        'MEDIUM', 'action == ''LOGIN_FAILURE''', false,
        'Paused: too noisy until the SSO migration finishes.', 'slack')
) AS r(slug, name, event_type, risk, condition, enabled, description, channels);

-- Every historical alert has a final outcome. V6 defaults to PENDING,
-- which would enqueue a month of simulated notifications for delivery.
WITH matched AS (
    SELECT r.rule_id, r.name, r.notification_channels, e.event_id, e.customer_id,
           e.occurred_at + interval '1.4 seconds' AS triggered_at,
           row_number() OVER (PARTITION BY r.rule_id ORDER BY e.occurred_at DESC, e.event_id) AS n,
           row_number() OVER (PARTITION BY r.rule_id, date_bin('5 minutes', e.occurred_at, timestamptz 'epoch')
                              ORDER BY e.occurred_at, e.event_id) AS in_group
    FROM demo_customer c
    JOIN audit_events e USING (customer_id)
    JOIN alert_rules r ON r.customer_id = e.customer_id AND r.enabled
    WHERE e.event_id LIKE 'demo-%'
      AND ( (r.rule_id LIKE '%-bulk-export'  AND e.event_type = 'DATA_EXPORT')
         OR (r.rule_id LIKE '%-mfa-off'      AND e.action = 'DISABLE_MFA')
         OR (r.rule_id LIKE '%-payroll-read' AND e.resource LIKE '%payroll%') )
), settled AS (
    SELECT *, CASE WHEN in_group > 1 THEN 'SUPPRESSED'
                   WHEN n % 37 = 5 THEN 'FAILED'
                   WHEN n % 23 = 2 AND notification_channels = 'slack,email' THEN 'PARTIAL'
                   ELSE 'SENT' END AS delivery
    FROM matched
)
INSERT INTO alert_history (alert_id, rule_id, rule_name, event_id, customer_id, triggered_at, channels,
                           delivery, notified_channels, delivered_at, attempts, next_attempt_at)
SELECT 'demo-' || md5(rule_id || event_id), rule_id, name, event_id, customer_id, triggered_at, notification_channels,
       delivery, CASE delivery WHEN 'SENT' THEN notification_channels WHEN 'PARTIAL' THEN 'slack' ELSE '' END,
       CASE WHEN delivery IN ('SENT', 'PARTIAL') THEN triggered_at + interval '2 seconds' END,
       CASE delivery WHEN 'SUPPRESSED' THEN 0 WHEN 'SENT' THEN 1 ELSE 6 END, NULL
FROM settled;

-- Example rule changes, support access and report downloads. Only names
-- from these fictional tenants and reserved domains enter the demo.
INSERT INTO access_log (entry_id, customer_id, at, last_at, times, actor, actor_name, operator, action, target, reason, detail)
SELECT gen_random_uuid(), c.customer_id, now() - a.ago,
       now() - a.ago + (a.times - 1) * interval '22 seconds', a.times, a.actor,
       a.actor || '@' || (CASE WHEN a.operator THEN 'platform' ELSE c.customer_id END) || '.example',
       a.operator, a.action, a.target, a.reason, a.detail
FROM demo_customer c
CROSS JOIN (VALUES
    (interval '38 minutes', 1, 'priya.raman', false, 'REPORT_DOWNLOADED', 'SOC2', NULL,
       jsonb_build_object('format', 'CSV', 'from', now() - interval '8 days', 'to', now() - interval '1 day')),
    (interval '4 hours', 3, 'support', true, 'VIEWED', 'alerts', 'Ticket AF-2048 - Check email delivery', NULL),
    (interval '2 days', 1, 'amara.osei', false, 'RULE_CHANGED', 'Repeated failed sign-ins', NULL,
       '{"enabled":[true,false]}'::jsonb),
    (interval '9 days', 1, 'mei.tanaka', false, 'REPORT_DOWNLOADED', 'GDPR', NULL,
       jsonb_build_object('format', 'TEXT', 'from', now() - interval '17 days', 'to', now() - interval '10 days')),
    (interval '30 days', 1, 'amara.osei', false, 'RULE_CREATED', 'Bulk data export', NULL,
       '{"name":[null,"Bulk data export"],"eventType":[null,"DATA_EXPORT"],"enabled":[null,true]}'::jsonb)
) AS a(ago, times, actor, operator, action, target, reason, detail);

ANALYZE audit_events;
ANALYZE alert_history;
ANALYZE audit_event_counts;
SELECT customer_id, count(*) AS events, count(*) FILTER (WHERE anomalous) AS anomalous,
       min(occurred_at)::date AS since FROM audit_events JOIN demo_customer USING (customer_id)
       GROUP BY 1 ORDER BY 2 DESC;
\endif
COMMIT;
