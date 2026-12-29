-- For runs with DELIVERY=1, after seed.sql and before alerting starts. Every
-- customer has a configured webhook. The approval decides who receives alerts.
\set ON_ERROR_STOP on
BEGIN;
INSERT INTO alert_destination_approvals(customer_id, channel, destination_sha256)
SELECT customer_id, 'slack', encode(sha256(convert_to('https://receivers:8443/' || customer_id
           -- This approval is for another address, so nothing may be sent.
           || CASE customer_id WHEN 'load-02' THEN '-former' ELSE '' END, 'UTF8')), 'hex')
FROM customers;
-- E-mail is configured for these as well and approved for nobody.
UPDATE alert_rules SET notification_channels = 'slack,email' WHERE customer_id = ANY (string_to_array(:'partial', ','));
COMMIT;
