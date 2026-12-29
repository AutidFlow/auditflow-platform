-- Trusted provisioning runs on the primary. The gateway can check a signed
-- identity but cannot list, insert, edit or grant itself any memberships.
CREATE TABLE ${flyway:defaultSchema}.identity_grants (
    issuer           text NOT NULL CHECK (length(issuer) BETWEEN 1 AND 512),
    subject          text NOT NULL CHECK (length(subject) BETWEEN 1 AND 255),
    revision         bigint NOT NULL CHECK (revision > 0),
    customer_id      text NOT NULL CHECK (customer_id ~ '^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,63}$'),
    customer_role    text CHECK (customer_role IN ('ADMIN', 'ANALYST', 'AUDITOR')),
    platform_access  boolean NOT NULL,
    enabled          boolean NOT NULL,
    changed_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (issuer, subject),
    CHECK (NOT enabled OR customer_role IS NOT NULL OR platform_access)
);
REVOKE ALL ON ${flyway:defaultSchema}.identity_grants FROM PUBLIC;

-- Apply a monotonically numbered snapshot from the trusted identity sync.
-- Duplicate delivery is harmless. A stale or conflicting snapshot must not
-- acknowledge success. Preserve disabled rows to remember their high water mark.
CREATE FUNCTION ${flyway:defaultSchema}.apply_identity_grant(
    p_issuer text, p_subject text, p_revision bigint, p_customer text,
    p_role text, p_operator boolean, p_enabled boolean
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    INSERT INTO ${flyway:defaultSchema}.identity_grants AS stored
        (issuer, subject, revision, customer_id, customer_role, platform_access, enabled)
        VALUES (p_issuer, p_subject, p_revision, p_customer, p_role, p_operator, p_enabled)
    ON CONFLICT (issuer, subject) DO UPDATE
        SET revision = excluded.revision, customer_id = excluded.customer_id,
            customer_role = excluded.customer_role, platform_access = excluded.platform_access,
            enabled = excluded.enabled, changed_at = clock_timestamp()
        WHERE excluded.revision > stored.revision;
    IF NOT FOUND AND NOT EXISTS (
        SELECT 1 FROM ${flyway:defaultSchema}.identity_grants
        WHERE issuer = p_issuer AND subject = p_subject AND revision = p_revision
          AND customer_id = p_customer AND customer_role IS NOT DISTINCT FROM p_role
          AND platform_access = p_operator AND enabled = p_enabled
    ) THEN
        RAISE EXCEPTION 'Stale or conflicting identity revision';
    END IF;
END;
$$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.apply_identity_grant(text,text,bigint,text,text,boolean,boolean) FROM PUBLIC;

-- Check current state for each request. An operator-only token can still
-- open the directory, but cannot use that grant for customer actions.
CREATE FUNCTION ${flyway:defaultSchema}.identity_grant_matches(
    p_issuer text, p_subject text, p_revision text, p_customer text,
    p_role text, p_operator boolean, p_authenticated_at bigint
) RETURNS boolean LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF pg_is_in_recovery() THEN
        RAISE EXCEPTION 'Membership checks require a primary';
    END IF;
    RETURN EXISTS (
        SELECT 1 FROM ${flyway:defaultSchema}.identity_grants
        WHERE issuer = p_issuer AND subject = p_subject AND enabled
          AND revision::text = p_revision AND customer_id = p_customer
          AND (p_role IS NOT NULL OR p_operator)
          AND (p_role IS NULL OR customer_role = p_role)
          AND (NOT p_operator OR platform_access)
          AND p_authenticated_at > extract(epoch FROM changed_at)
    );
END;
$$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.identity_grant_matches(text,text,text,text,text,boolean,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.identity_grant_matches(text,text,text,text,text,boolean,bigint) TO auditflow_gateway;
