-- What became of an alert.
--
-- alert_history doubles as the queue of notifications still to send. The
-- consumer that matched the rule only writes a row here, as PENDING; a
-- separate loop sends it and settles the row. So a slow or broken Slack
-- delays notifications and nothing else, a crash loses none of them, and
-- an event that Kafka delivers twice still notifies once, because the id
-- of the alert is derived from the rule and the event.
ALTER TABLE alert_history
    -- The rule's name when it fired. It was looked up through rule_id,
    -- which a deleted rule sets to NULL, so deleting a rule also erased
    -- what its alerts had been about.
    ADD COLUMN rule_name       VARCHAR(255),
    -- The channels the rule named when it fired. notified_channels is the
    -- ones that took the message; the difference is still owed.
    ADD COLUMN channels        VARCHAR(255),
    ADD COLUMN delivery        VARCHAR(16),
    ADD COLUMN delivered_at    TIMESTAMPTZ,
    ADD COLUMN attempts        SMALLINT NOT NULL DEFAULT 0,
    ADD COLUMN next_attempt_at TIMESTAMPTZ;

UPDATE alert_history h SET rule_name = r.name FROM alert_rules r WHERE r.rule_id = h.rule_id;
UPDATE alert_history SET delivery = CASE WHEN coalesce(notified_channels, '') = '' THEN 'FAILED' ELSE 'SENT' END;

ALTER TABLE alert_history
    ALTER COLUMN next_attempt_at SET DEFAULT now(),
    ALTER COLUMN delivery SET DEFAULT 'PENDING',
    ALTER COLUMN delivery SET NOT NULL,
    -- PARTIAL: some channels took it and the others were given up on.
    -- SUPPRESSED: the rule had notified moments before.
    ADD CONSTRAINT alert_history_delivery_check
        CHECK (delivery IN ('PENDING', 'SENT', 'PARTIAL', 'FAILED', 'SUPPRESSED'));

-- What there is to send. Almost every alert is settled, so this stays tiny.
CREATE INDEX idx_alert_history_pending
    ON alert_history (next_attempt_at) WHERE delivery = 'PENDING';

-- "Has this rule notified anyone in the last few minutes?", asked for
-- every alert, and the console's list narrowed to one rule.
CREATE INDEX idx_alert_history_customer_rule
    ON alert_history (customer_id, rule_id, triggered_at DESC);

-- "Which alerts did this event raise?", on every event's page
CREATE INDEX idx_alert_history_customer_event
    ON alert_history (customer_id, event_id);
