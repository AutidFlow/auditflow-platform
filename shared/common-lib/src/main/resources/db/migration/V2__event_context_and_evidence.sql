-- What an auditor asks about an event and the row could not answer: where
-- it came from, what was run, when we received it, and which locked object
-- proves it. All nullable and without a rewrite of the table: rows written
-- before this version simply do not know.
ALTER TABLE audit_events
    ADD COLUMN ip_address      VARCHAR(45),
    ADD COLUMN user_agent      VARCHAR(512),
    ADD COLUMN location        VARCHAR(255),
    -- the statement with its literals replaced; see SqlRedactor
    ADD COLUMN query           TEXT,
    ADD COLUMN tags            JSONB,
    -- when this row was written, next to occurred_at, which is when the
    -- source says it happened
    ADD COLUMN recorded_at     TIMESTAMPTZ,
    -- the S3 object holding this event, and the SHA-256 of the event's own
    -- line in it; see EvidenceBatch
    ADD COLUMN evidence_key    VARCHAR(512),
    ADD COLUMN evidence_sha256 CHAR(64);

-- Set after the column exists, so existing rows stay NULL ("unknown")
-- instead of claiming they were all recorded at the moment of this deploy.
ALTER TABLE audit_events ALTER COLUMN recorded_at SET DEFAULT now();

-- "Everything this person did" and "everything serious" are the two
-- questions an investigation starts with. Without these Postgres walks the
-- tenant's whole window newest-first and discards what does not match.
CREATE INDEX idx_audit_events_customer_user
    ON audit_events (customer_id, user_id, occurred_at DESC);
CREATE INDEX idx_audit_events_customer_serious
    ON audit_events (customer_id, occurred_at DESC)
    WHERE risk_level IN ('HIGH', 'CRITICAL');

-- An audit event is never edited. No code here does, and now none can by
-- accident: a correction is a new event, and a later migration that has to
-- rewrite rows must disable this trigger, which shows up in review.
CREATE FUNCTION audit_events_are_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit_events is append-only: % is not allowed', TG_OP
        USING ERRCODE = 'integrity_constraint_violation';
END
$$;

CREATE TRIGGER audit_events_append_only
    BEFORE UPDATE ON audit_events
    FOR EACH STATEMENT EXECUTE FUNCTION audit_events_are_append_only();
