-- Only synthetic Compose projects run this file. Never load it in an external database.
\set ON_ERROR_STOP on
BEGIN;
DO $$
DECLARE
    workload text;
    relation text;
BEGIN
    IF current_database() = 'guest_snapshot' AND session_user = 'guest_owner' THEN
        REVOKE INSERT, UPDATE, DELETE ON alert_rules FROM auditflow_tenant;
        FOREACH relation IN ARRAY ARRAY['customers','audit_events','audit_event_counts','alert_rules',
                                        'alert_history','access_log']
        LOOP
            EXECUTE format('DROP POLICY IF EXISTS guest_only ON public.%I', relation);
            EXECUTE format('CREATE POLICY guest_only ON public.%I AS RESTRICTIVE TO auditflow_tenant USING (customer_id = %L)',
                           relation, 'helios-payments');
        END LOOP;
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'demo_guest') THEN
            CREATE ROLE demo_guest LOGIN PASSWORD 'synthetic-guest' IN ROLE auditflow_guest;
        END IF;
    ELSIF current_database() = 'auditflow' AND session_user = 'auditflow' THEN
        FOREACH workload IN ARRAY ARRAY['gateway', 'ingestion', 'alerting', 'enrichment']
        LOOP
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'demo_' || workload) THEN
                EXECUTE format('CREATE ROLE %I LOGIN PASSWORD %L IN ROLE %I',
                               'demo_' || workload, 'synthetic-' || workload, 'auditflow_' || workload);
            END IF;
        END LOOP;
    ELSE
        RAISE EXCEPTION 'expected an isolated synthetic database';
    END IF;
END $$;
-- The signed stress fixture deliberately uses an ordinary unmarked database.
\getenv signed_fixture AUDITFLOW_SIGNED_FIXTURE
\if :{?signed_fixture}
\else
INSERT INTO synthetic_gateway(profile)
SELECT CASE current_database() WHEN 'guest_snapshot' THEN 'guest' ELSE 'local' END
ON CONFLICT DO NOTHING;
\endif
COMMIT;
