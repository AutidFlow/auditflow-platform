-- Empty on every installation. Only the trusted fixture loader marks an
-- isolated synthetic database. A regular gateway login cannot opt in.
CREATE TABLE ${flyway:defaultSchema}.synthetic_gateway (
    profile text PRIMARY KEY CHECK (profile IN ('local','guest'))
);
REVOKE ALL ON ${flyway:defaultSchema}.synthetic_gateway FROM PUBLIC;

CREATE FUNCTION ${flyway:defaultSchema}.require_synthetic_gateway(expected text)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.synthetic_gateway WHERE profile = expected) THEN
        RAISE EXCEPTION 'synthetic gateway requires a matching fixture' USING ERRCODE = '42501';
    END IF;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.require_synthetic_gateway(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.require_synthetic_gateway(text)
    TO auditflow_gateway, auditflow_guest;

-- V10 changed_at is sampled before COMMIT. A delayed transaction cannot
-- establish a safe authentication boundary. Leave every new revision and
-- every upgraded grant inactive until the trusted sync observes it committed.
ALTER TABLE ${flyway:defaultSchema}.identity_grants
    ADD COLUMN changed_in xid8 NOT NULL DEFAULT pg_current_xact_id(),
    ADD COLUMN activated_at timestamptz;

CREATE FUNCTION ${flyway:defaultSchema}.deactivate_revised_grant() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    NEW.changed_in := pg_current_xact_id();
    NEW.activated_at := NULL;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.deactivate_revised_grant() FROM PUBLIC;

-- Exact replays do not update the row and preserve an existing activation.
CREATE TRIGGER deactivate_revised_grant BEFORE UPDATE OF revision
    ON ${flyway:defaultSchema}.identity_grants FOR EACH ROW
    EXECUTE FUNCTION ${flyway:defaultSchema}.deactivate_revised_grant();

CREATE FUNCTION ${flyway:defaultSchema}.activate_identity_grant(
    p_issuer text, p_subject text, p_revision bigint
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    -- pg_current_xact_id identifies the top-level transaction, including
    -- across savepoints. The exact enabled revision must already be visible.
    UPDATE ${flyway:defaultSchema}.identity_grants
       SET activated_at = coalesce(activated_at, clock_timestamp())
     WHERE issuer = p_issuer AND subject = p_subject AND revision = p_revision
       AND enabled AND changed_in <> pg_current_xact_id();
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Activation requires a committed current grant';
    END IF;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.activate_identity_grant(text,text,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION ${flyway:defaultSchema}.identity_grant_matches(
    p_issuer text, p_subject text, p_revision text, p_customer text,
    p_role text, p_operator boolean, p_authenticated_at bigint
) RETURNS boolean LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF pg_is_in_recovery() OR current_setting('transaction_read_only') <> 'off' THEN
        RAISE EXCEPTION 'Membership checks require a primary';
    END IF;
    RETURN EXISTS (
        SELECT 1 FROM ${flyway:defaultSchema}.identity_grants
        WHERE issuer = p_issuer AND subject = p_subject AND enabled
          AND revision::text = p_revision AND customer_id = p_customer
          AND (p_role IS NOT NULL OR p_operator)
          AND (p_role IS NULL OR customer_role = p_role)
          AND (NOT p_operator OR platform_access)
          AND p_authenticated_at > extract(epoch FROM activated_at)
    );
END $$;
