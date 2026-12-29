-- The sender still needs to read settled rows for cooldowns and duplicate
-- detection. Only a pending row can be claimed, retried or settled. The FK
-- action that detaches a deleted rule leaves every delivery field untouched.
DROP POLICY deliver_alerts ON alert_history;
CREATE POLICY read_alerts ON alert_history FOR SELECT TO auditflow_alerting USING (true);
CREATE POLICY record_alerts ON alert_history FOR INSERT TO auditflow_alerting
    WITH CHECK (delivery IN ('PENDING', 'SUPPRESSED') AND attempts = 0
                AND notified_channels IS NULL AND delivered_at IS NULL AND next_attempt_at IS NOT NULL);
CREATE POLICY deliver_alerts ON alert_history FOR UPDATE TO auditflow_alerting
    USING (delivery = 'PENDING')
    WITH CHECK (attempts > 0 AND delivery <> 'SUPPRESSED'
                AND (delivery = 'PENDING') = (next_attempt_at IS NOT NULL));

-- Row policies cannot compare the old and new values. A claim may advance
-- the attempt counter by one. A checkpoint or settlement on that claim may
-- add receipts, but never erase a success or move its timestamp on a retry.
CREATE FUNCTION check_alert_delivery() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    previous text[] := string_to_array(coalesce(OLD.notified_channels, ''), ',');
    completed text[] := string_to_array(coalesce(NEW.notified_channels, ''), ',');
    required text[] := string_to_array(coalesce(OLD.channels, ''), ',');
BEGIN
    IF NEW.attempts <> OLD.attempts THEN
        IF NEW.attempts <> OLD.attempts + 1 OR OLD.next_attempt_at > statement_timestamp()
           OR NEW.delivery <> 'PENDING' OR NEW.delivered_at IS DISTINCT FROM OLD.delivered_at
           OR NEW.notified_channels IS DISTINCT FROM OLD.notified_channels THEN
            RAISE EXCEPTION 'invalid alert claim' USING ERRCODE = '23514';
        END IF;
    ELSIF OLD.attempts = 0 OR NOT previous <@ completed OR NOT completed <@ (required || previous)
          OR (completed <@ previous AND NEW.delivered_at IS DISTINCT FROM OLD.delivered_at)
          OR (NOT completed <@ previous AND (NEW.delivered_at IS NULL OR NEW.delivered_at < OLD.delivered_at))
          OR (NEW.delivery = 'SENT' AND (completed = '{}' OR NOT required <@ completed))
          OR (NEW.delivery = 'PARTIAL' AND (completed = '{}' OR required <@ completed))
          OR (NEW.delivery = 'FAILED' AND completed <> '{}') THEN
        RAISE EXCEPTION 'invalid alert delivery' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION check_alert_delivery() FROM PUBLIC;
CREATE TRIGGER protect_alert_delivery
    BEFORE UPDATE OF attempts, delivery, notified_channels, delivered_at ON alert_history
    FOR EACH ROW EXECUTE FUNCTION check_alert_delivery();
