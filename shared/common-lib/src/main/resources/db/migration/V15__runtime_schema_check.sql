-- Every workload needs the committed grant and delivery protections. Expose
-- one bounded check, never migration rows or SQL text, to the runtime roles.
CREATE FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_15(active_schema name)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF active_schema IS DISTINCT FROM '${flyway:defaultSchema}' THEN
        RAISE EXCEPTION 'incompatible application schema';
    END IF;
    IF EXISTS (
        SELECT n::text FROM generate_series(1, 15) AS required(n)
        EXCEPT
        SELECT version FROM ${flyway:defaultSchema}.flyway_schema_history WHERE success AND type = 'SQL'
    ) THEN
        RAISE EXCEPTION 'incomplete application migrations';
    END IF;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_15(name) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_15(name)
    TO auditflow_gateway, auditflow_guest, auditflow_ingestion, auditflow_enrichment, auditflow_alerting;
