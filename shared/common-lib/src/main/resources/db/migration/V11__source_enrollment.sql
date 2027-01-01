-- Trusted provisioning only. One permanent identity per source. A retired
-- server cannot silently become another customer's enrollment.
CREATE TABLE ${flyway:defaultSchema}.ingestion_sources (
    source_id varchar(64) PRIMARY KEY CHECK (source_id ~ '^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,63}$'),
    customer_id varchar(64) NOT NULL CHECK (customer_id ~ '^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,63}$'),
    kind text NOT NULL CHECK (kind IN ('api', 'mysql')),
    mysql_instance uuid UNIQUE,
    dedicated boolean NOT NULL DEFAULT false,
    approval_ref varchar(128) NOT NULL CHECK (btrim(approval_ref) <> ''),
    enrolled_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    retired_at timestamptz,
    CHECK ((kind = 'mysql' AND mysql_instance IS NOT NULL AND dedicated)
        OR (kind = 'api' AND mysql_instance IS NULL AND NOT dedicated))
);

CREATE TABLE ${flyway:defaultSchema}.ingestion_credentials (
    credential_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id varchar(64) NOT NULL REFERENCES ${flyway:defaultSchema}.ingestion_sources(source_id),
    verifier bytea NOT NULL UNIQUE CHECK (octet_length(verifier) = 32),
    issued_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    CHECK (expires_at <= issued_at + interval '90 days')
);
CREATE INDEX ingestion_credentials_by_source ON ${flyway:defaultSchema}.ingestion_credentials (source_id);
REVOKE ALL ON ${flyway:defaultSchema}.ingestion_sources, ${flyway:defaultSchema}.ingestion_credentials FROM PUBLIC;

-- Preserve old bindings and verifiers so neither can be recycled. A retired
-- source and a withdrawn credential are terminal, even during rotation.
CREATE FUNCTION ${flyway:defaultSchema}.guard_enrollment() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF TG_TABLE_NAME = 'ingestion_sources' THEN
            IF OLD.retired_at IS NULL AND NEW.retired_at IS NOT NULL AND
                    to_jsonb(OLD) - 'retired_at' = to_jsonb(NEW) - 'retired_at' THEN
                RETURN NEW;
            END IF;
        ELSIF OLD.revoked_at IS NULL AND NEW.expires_at <= OLD.expires_at AND
                to_jsonb(OLD) - 'revoked_at' - 'expires_at' = to_jsonb(NEW) - 'revoked_at' - 'expires_at' THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'Enrollment is immutable. Retire it and reconcile before replacing it.';
END;
$$;
CREATE TRIGGER immutable_source BEFORE UPDATE OR DELETE ON ${flyway:defaultSchema}.ingestion_sources
    FOR EACH ROW EXECUTE FUNCTION ${flyway:defaultSchema}.guard_enrollment();
CREATE TRIGGER immutable_credential BEFORE UPDATE OR DELETE ON ${flyway:defaultSchema}.ingestion_credentials
    FOR EACH ROW EXECUTE FUNCTION ${flyway:defaultSchema}.guard_enrollment();

-- Generate in the trusted provisioning transaction. Never accept a chosen
-- secret or retain a plaintext copy. Only the most recent predecessor may
-- overlap, for at most one day, under the very same source and quota.
CREATE FUNCTION ${flyway:defaultSchema}.issue_ingestion_credential(wanted text, overlap_seconds integer DEFAULT 0)
RETURNS TABLE (credential_id uuid, token text)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    issued timestamptz;
    previous uuid;
BEGIN
    IF overlap_seconds IS NULL OR overlap_seconds NOT BETWEEN 0 AND 86400 THEN
        RAISE EXCEPTION 'Invalid rotation interval';
    END IF;
    PERFORM 1 FROM ${flyway:defaultSchema}.ingestion_sources
        WHERE source_id = wanted AND retired_at IS NULL FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Active enrollment required';
    END IF;
    issued := clock_timestamp();
    SELECT c.credential_id INTO previous FROM ${flyway:defaultSchema}.ingestion_credentials c
        WHERE c.source_id = wanted AND c.revoked_at IS NULL AND c.expires_at > issued
        ORDER BY c.issued_at DESC LIMIT 1;
    UPDATE ${flyway:defaultSchema}.ingestion_credentials c
       SET expires_at = least(c.expires_at, issued + CASE WHEN c.credential_id = previous
              THEN make_interval(secs => overlap_seconds) ELSE interval '0' END)
     WHERE c.source_id = wanted AND c.revoked_at IS NULL AND c.expires_at > issued;
    credential_id := gen_random_uuid();
    token := 'af1_' || replace(gen_random_uuid()::text || gen_random_uuid()::text, '-', '');
    INSERT INTO ${flyway:defaultSchema}.ingestion_credentials(credential_id, source_id, verifier, issued_at, expires_at)
        VALUES (credential_id, wanted, sha256(convert_to(token, 'UTF8')), issued, issued + interval '90 days');
    RETURN NEXT;
END;
$$;

-- Read from the primary on every request. The runtime login receives only
-- the proof result. It cannot enumerate sources or inspect verifier rows.
CREATE FUNCTION ${flyway:defaultSchema}.resolve_ingestion_source(presented bytea)
RETURNS TABLE(customer_id varchar, source_id varchar, mysql_instance uuid)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT s.customer_id, s.source_id, s.mysql_instance
    FROM ${flyway:defaultSchema}.ingestion_credentials c JOIN ${flyway:defaultSchema}.ingestion_sources s USING (source_id)
    WHERE c.verifier = presented AND s.retired_at IS NULL AND c.revoked_at IS NULL
        AND c.expires_at > clock_timestamp()
        AND NOT pg_is_in_recovery();
$$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.guard_enrollment(), ${flyway:defaultSchema}.issue_ingestion_credential(text, integer),
    ${flyway:defaultSchema}.resolve_ingestion_source(bytea) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.resolve_ingestion_source(bytea) TO auditflow_ingestion;
