-- What became of every alert, as the owner of the disposable database.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ;
-- The first statement takes the snapshot, so anything that committed before this time is in it.
SELECT json_build_array('taken', extract(epoch FROM statement_timestamp()) * 1000);
SELECT json_build_array('alert', customer_id, event_id, alert_id, delivery, attempts,
                        extract(epoch FROM triggered_at) * 1000, extract(epoch FROM delivered_at) * 1000)
FROM alert_history;
COMMIT;
