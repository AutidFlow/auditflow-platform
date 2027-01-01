-- Disposable, fresh V22 gate only. Pipe the result directly to the verifier.
-- The fixture owner compares all tenants to catch stray writes and reads
-- only the checksum of a pending payload. Never export payloads or queries.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
WITH uploads AS (
    SELECT customer_id customer, bucket, evidence_key key, object_sha256 "objectDigest"
      FROM evidence_uploads
), canonical AS (
    SELECT customer_id customer, event_id id, evidence_key key, evidence_sha256 digest,
           source_id source, event_type type, resource, action, user_id "user",
           to_char(occurred_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') at
      FROM audit_events
), discrepancies AS (
    SELECT customer_id customer, event_id id, evidence_key key, evidence_sha256 digest, source_id source,
           canonical_key "canonicalKey", canonical_sha256 "canonicalDigest", true conflict
      FROM event_conflicts
    UNION ALL
    SELECT customer_id customer, event_id id, evidence_key key, evidence_sha256 digest, source_id source,
           canonical_key "canonicalKey", canonical_sha256 "canonicalDigest", false conflict
      FROM event_replays
), publications AS (
    SELECT p.customer_id customer, r.id, r.key, r.digest, p.id batch, p.attempts,
           p.acknowledged_at IS NULL pending, p.lease_token IS NOT NULL leased,
           encode(sha256(p.payload), 'hex') "payloadDigest", r.position
      FROM event_publications p
      CROSS JOIN LATERAL unnest(p.event_ids, p.evidence_keys, p.evidence_sha256)
          WITH ORDINALITY r(id, key, digest, position)
), alerts AS (
    SELECT customer_id customer, event_id id, evidence_key key, evidence_sha256 digest,
           alert_id alert, rule_id rule, delivery
      FROM alert_history
), set_aside AS (
    SELECT consumer, customer_id customer, event_id id FROM set_aside_events
)
SELECT json_build_object(
    'uploads', ARRAY(SELECT u FROM uploads u),
    'canonical', ARRAY(SELECT c FROM canonical c),
    'conflicts', ARRAY(SELECT d FROM discrepancies d WHERE conflict),
    'replays', ARRAY(SELECT d FROM discrepancies d WHERE NOT conflict),
    'publications', ARRAY(SELECT p FROM publications p ORDER BY batch, position),
    'alerts', ARRAY(SELECT a FROM alerts a),
    'setAside', ARRAY(SELECT s FROM set_aside s)
);
COMMIT;
