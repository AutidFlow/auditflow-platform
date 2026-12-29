-- Who looked at a customer's data, and who changed what watches it.
--
-- An operator can view any tenant, and any member can switch off the rule
-- that would have reported them. Both used to leave a line in a container
-- log that the customer never sees. Now both are rows the customer can
-- read, and neither happens without one: the gateway writes the entry
-- before it serves an operator's read, and in the same transaction as a
-- change.
CREATE TABLE access_log (
    entry_id     UUID         PRIMARY KEY,
    -- the customer whose data or settings these were
    customer_id  VARCHAR(64)  NOT NULL,
    at           TIMESTAMPTZ  NOT NULL,
    -- An operator browsing a tenant makes hundreds of requests an hour.
    -- They are one entry per person, page and hour, with the last time and
    -- how often, so the log stays something a person can read.
    last_at      TIMESTAMPTZ  NOT NULL,
    times        INTEGER      NOT NULL DEFAULT 1,
    -- the token's subject, and a name for people
    actor        VARCHAR(255) NOT NULL,
    actor_name   VARCHAR(255),
    -- a platform operator, as opposed to one of the customer's own people
    operator     BOOLEAN      NOT NULL,
    action       VARCHAR(32)  NOT NULL,
    target       VARCHAR(255) NOT NULL,
    -- what an operator said they were looking for
    reason       VARCHAR(200),
    -- for a change: {"field": [before, after]}
    detail       JSONB
);

CREATE INDEX idx_access_log_customer_at ON access_log (customer_id, at DESC, entry_id DESC);

-- A tenant's requests may add to its log and read it. Nothing they can do
-- edits or removes an entry.
GRANT SELECT, INSERT ON access_log TO auditflow_tenant;
ALTER TABLE access_log ENABLE ROW LEVEL SECURITY;
CREATE POLICY own_rows ON access_log TO auditflow_tenant
    USING (customer_id = current_setting('auditflow.customer_id', true));
