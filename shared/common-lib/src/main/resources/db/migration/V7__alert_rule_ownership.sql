-- Keep historical snapshots after a rule is deleted, but never let a live
-- reference cross customers. Fail the upgrade for inconsistent legacy rows
-- so the operator can investigate without silently changing evidence.
ALTER TABLE alert_rules
    ADD CONSTRAINT alert_rules_customer_rule_unique UNIQUE (customer_id, rule_id);

ALTER TABLE alert_history
    DROP CONSTRAINT alert_history_rule_id_fkey,
    ADD CONSTRAINT alert_history_customer_rule_fkey
        FOREIGN KEY (customer_id, rule_id) REFERENCES alert_rules (customer_id, rule_id)
        ON DELETE SET NULL (rule_id);
