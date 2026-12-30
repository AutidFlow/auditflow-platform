-- The sender looks for the next alert of each customer, over and over. This index
-- answers that with one look per customer, however many of its alerts wait. The old
-- one began with the time, so the search read every waiting alert, and with statistics
-- from a quieter time it did so once more for each of them.
-- No customer ID is empty. That condition keeps other statements away from this index:
-- one that looks for a single alert by its ID would otherwise read all that wait, again
-- because of old statistics. A statement that wants the index has to repeat it.
-- First, because this takes the longest. Nobody can record or settle an alert from then on.
CREATE INDEX idx_alert_history_waiting
    ON ${flyway:defaultSchema}.alert_history (customer_id, next_attempt_at)
    WHERE delivery = 'PENDING' AND evidence_sha256 IS NOT NULL AND customer_id <> '';

-- Whose alerts may be sent now, for all copies of the sender together. One row for each
-- customer that has had an alert to send. Whoever sends locks it until the receiver has
-- answered, so that no other alert of the customer is on its way.
-- No customer can read this, and it says nothing about what an alert contains.
CREATE TABLE ${flyway:defaultSchema}.alert_turns (
    customer_id varchar(64) PRIMARY KEY,
    -- The alert on its way. It stays if its sender dies, and the next claim replaces it.
    alert_id varchar(64),
    -- No alert is claimed before this time. It is the end of the lease while one is on its
    -- way, and afterwards the time until which the receiver has asked us to wait.
    free_at timestamptz NOT NULL DEFAULT now(),
    -- The last attempt kept a sender waiting. Such customers share a part of the senders.
    slow boolean NOT NULL DEFAULT false,
    -- It did so and no answer came at all. Those that answered late take turns with these.
    hanging boolean NOT NULL DEFAULT false
) WITH (fillfactor = 50);
REVOKE ALL ON ${flyway:defaultSchema}.alert_turns FROM PUBLIC;
GRANT SELECT, UPDATE (alert_id, free_at, slow, hanging) ON ${flyway:defaultSchema}.alert_turns TO auditflow_alerting;

-- Without its row a customer would never get an alert, so no writer can forget it.
-- In order, so that two batches with the same new customers cannot wait for each other.
CREATE FUNCTION ${flyway:defaultSchema}.add_alert_turns() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    INSERT INTO ${flyway:defaultSchema}.alert_turns (customer_id)
    SELECT DISTINCT a.customer_id FROM recorded a
    WHERE a.delivery = 'PENDING'
      AND NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.alert_turns t WHERE t.customer_id = a.customer_id)
    ORDER BY a.customer_id
    ON CONFLICT (customer_id) DO NOTHING;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.add_alert_turns() FROM PUBLIC;
CREATE TRIGGER take_turns AFTER INSERT ON ${flyway:defaultSchema}.alert_history
    REFERENCING NEW TABLE AS recorded FOR EACH STATEMENT EXECUTE FUNCTION ${flyway:defaultSchema}.add_alert_turns();

-- Why an attempt did not end the matter: failures[n] belongs to attempt n. So every
-- further request for an alert has a reason on record, also after the logs are gone.
ALTER TABLE ${flyway:defaultSchema}.alert_history ADD COLUMN failures text[];
GRANT UPDATE (failures) ON ${flyway:defaultSchema}.alert_history TO auditflow_alerting;

-- What waits already gets its turn. Nobody wrote down why its earlier attempts failed.
INSERT INTO ${flyway:defaultSchema}.alert_turns (customer_id)
SELECT DISTINCT customer_id FROM ${flyway:defaultSchema}.alert_history WHERE delivery = 'PENDING'
ON CONFLICT (customer_id) DO NOTHING;
UPDATE ${flyway:defaultSchema}.alert_history SET failures = array_fill('not recorded'::text, ARRAY[attempts::integer])
WHERE delivery = 'PENDING' AND attempts > 0;

DROP INDEX ${flyway:defaultSchema}.idx_alert_history_pending;

CREATE FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_22(active_schema name)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM ${flyway:defaultSchema}.auditflow_require_schema_19(active_schema);
    IF NOT EXISTS (SELECT FROM ${flyway:defaultSchema}.flyway_schema_history
                   WHERE version = '22' AND success AND type = 'SQL') THEN
        RAISE EXCEPTION 'incomplete application migrations';
    END IF;
END $$;
REVOKE ALL ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_22(name) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ${flyway:defaultSchema}.auditflow_require_schema_22(name)
    TO auditflow_gateway, auditflow_guest, auditflow_ingestion, auditflow_enrichment, auditflow_alerting;
