\set ON_ERROR_STOP on
BEGIN;
SELECT apply_identity_grant('https://issuer.invalid/local', 'withdrawal-probe', 2, 'load-01', NULL, false, false);
UPDATE ingestion_credentials SET revoked_at = clock_timestamp() WHERE source_id = 'source-probe';
COMMIT;
