-- Existing evidence stays immutable. NULL is reserved for records from before enrollment.
ALTER TABLE audit_events ADD COLUMN source_id varchar(64)
    CHECK (source_id ~ '^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,63}$');

-- A trusted provisioner pins one exact destination per customer and channel.
-- The webhook / recipient list stays in secret configuration. The sender cannot approve
-- its own configuration. Updating the digest or deleting the row revokes the old route.
CREATE TABLE alert_destination_approvals (
    customer_id varchar(64) NOT NULL CHECK (customer_id ~ '^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,63}$'),
    channel text NOT NULL CHECK (channel IN ('slack', 'email')),
    destination_sha256 text NOT NULL CHECK (destination_sha256 ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (customer_id, channel)
);
REVOKE ALL ON alert_destination_approvals FROM PUBLIC;
GRANT SELECT ON alert_destination_approvals TO auditflow_alerting;
