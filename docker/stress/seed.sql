-- Never run this in an existing database. No events bypass the HTTP pipeline.
\set ON_ERROR_STOP on
\if :{?tenants}
\else
  \set tenants 16
\endif
BEGIN;
DO $$
BEGIN
    IF EXISTS (SELECT FROM customers) OR EXISTS (SELECT FROM audit_events)
      OR EXISTS (SELECT FROM alert_rules) OR EXISTS (SELECT FROM alert_history)
      OR EXISTS (SELECT FROM event_publications) OR EXISTS (SELECT FROM event_conflicts)
      OR EXISTS (SELECT FROM event_replays) OR EXISTS (SELECT FROM retired_events) THEN
        RAISE EXCEPTION 'stress test requires a fresh project';
    END IF;
END $$;

CREATE TEMP TABLE settings (tenants int CHECK (tenants BETWEEN 2 AND 100)) ON COMMIT DROP;
INSERT INTO settings VALUES (:'tenants'::int);
INSERT INTO customers(customer_id,name)
SELECT CASE WHEN i < 10 THEN 'load-0' ELSE 'load-' END || i, 'Synthetic company ' || i
FROM settings, generate_series(1,tenants) i;

-- One subject per permission set. Changing a signed group must never
-- silently change the authority of an existing subject.
INSERT INTO identity_grants(issuer, subject, revision, customer_id, customer_role,
                            platform_access, enabled, changed_at, activated_at)
SELECT 'https://issuer.invalid/local', 'subject-' || customer_id || '-' || groups,
       1, customer_id, role_name, platform, true, now() - interval '1 minute', now() - interval '1 minute'
FROM customers CROSS JOIN (VALUES
    ('customer-auditors', 'AUDITOR', false),
    ('customer-analysts', 'ANALYST', false),
    ('customer-admins', 'ADMIN', false),
    ('operators', NULL, true),
    ('customer-admins-operators', 'ADMIN', true)
) AS assignments(groups, role_name, platform);

INSERT INTO ingestion_sources(source_id, customer_id, kind, approval_ref)
SELECT 'source-' || customer_id, customer_id, 'api', 'synthetic-load-test' FROM customers;

-- Disposable identities for withdrawal checks before the main run.
INSERT INTO identity_grants(issuer, subject, revision, customer_id, customer_role,
                            platform_access, enabled, changed_at, activated_at)
VALUES ('https://issuer.invalid/local', 'withdrawal-probe', 1, 'load-01', 'AUDITOR',
        false, true, now() - interval '1 minute', now() - interval '1 minute');
INSERT INTO ingestion_sources(source_id, customer_id, kind, approval_ref)
VALUES ('source-probe', 'load-01', 'api', 'synthetic-withdrawal-test');

INSERT INTO alert_rules(rule_id, customer_id, name, event_type, notification_channels)
SELECT 'rule-' || customer_id, customer_id, customer_id || '-exports', 'DATA_EXPORT', 'slack' FROM customers;
COMMIT;
