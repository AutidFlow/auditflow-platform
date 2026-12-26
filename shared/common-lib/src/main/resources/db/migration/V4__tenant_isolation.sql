-- Postgres itself keeps one customer out of another's rows.
--
-- Until now isolation was a WHERE customer_id = ? that every query had to
-- remember. This makes forgetting it harmless: the gateway runs each
-- tenant's statements as the role below, with the customer in a setting,
-- and the policies let that role see and write that customer's rows only.
-- No setting means no rows, not all rows. See TenantJdbc.
--
-- What this is not: a defence against someone who can run arbitrary SQL on
-- the gateway's connection. They could RESET ROLE. It is a defence against
-- a query of ours that is wrong.
--
-- The pipeline (ingesting, enriching, alerting, purging) and the
-- operators' cross-tenant view work on every tenant's rows by design. They
-- keep using the owner of the tables, which policies do not apply to.

-- Roles belong to the whole server, not to this database, so another
-- AuditFlow database next to this one may have created it already.
DO $$
BEGIN
    CREATE ROLE auditflow_tenant NOLOGIN;
EXCEPTION WHEN duplicate_object OR unique_violation THEN
    NULL;
END
$$;

-- Lets the service's own login switch to the role. Aurora's master user is
-- not a superuser, so it needs to be a member to be allowed to.
GRANT auditflow_tenant TO CURRENT_USER;
GRANT USAGE ON SCHEMA ${flyway:defaultSchema} TO auditflow_tenant;

-- Reading is granted table by table, writing only where the API writes.
-- Anything not listed, including whatever a later migration adds, is
-- closed to a tenant's requests until someone decides otherwise.
GRANT SELECT ON customers, audit_events, audit_event_counts, alert_history TO auditflow_tenant;
GRANT SELECT, INSERT, UPDATE, DELETE ON alert_rules TO auditflow_tenant;

ALTER TABLE customers          ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_events       ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_event_counts ENABLE ROW LEVEL SECURITY;
ALTER TABLE alert_rules        ENABLE ROW LEVEL SECURITY;
ALTER TABLE alert_history      ENABLE ROW LEVEL SECURITY;

CREATE POLICY own_rows ON customers TO auditflow_tenant
    USING (customer_id = current_setting('auditflow.customer_id', true));
CREATE POLICY own_rows ON audit_events TO auditflow_tenant
    USING (customer_id = current_setting('auditflow.customer_id', true));
CREATE POLICY own_rows ON audit_event_counts TO auditflow_tenant
    USING (customer_id = current_setting('auditflow.customer_id', true));
CREATE POLICY own_rows ON alert_history TO auditflow_tenant
    USING (customer_id = current_setting('auditflow.customer_id', true));
-- USING also governs what may be written: a policy without WITH CHECK
-- applies the same condition to new rows
CREATE POLICY own_rows ON alert_rules TO auditflow_tenant
    USING (customer_id = current_setting('auditflow.customer_id', true));
