# Sourced by the isolated Docker harness. Use the shop's ordinary account to
# generate queries. The agent has a distinct general-log reader account.
collector_sql() {
  compose exec -T "${1:-demo-mysql}" sh -ec '
    export MYSQL_PWD="$MYSQL_PASSWORD"
    exec mysql -h127.0.0.1 -u"$MYSQL_USER" -N -B shop'
}

collector_checkpoint() {
  compose exec -T collector-agent sh -ec '
    file="$AGENT_CHECKPOINT_FILE"
    test -s "$file"
    test ! -e "$file.quarantine.jsonl"
    grep -Fq "$AGENT_CUSTOMER_ID" "$file"
    grep -Fq "$AGENT_SOURCE_ID" "$file"
    grep -Fq "$1" "$file"
    if grep -Eq "excluded-49-secret|af1_" "$file"; then exit 1; fi
    sha256sum "$file"' sh "$1"
}

# Every start gets a credential of its own, which replaces the previous one.
collector_start() {
  local agent=$1 source=$2 i
  compose up -d --no-build --no-deps --pull never "$agent"
  db -qtA -c "SELECT s.mysql_instance, c.token FROM ingestion_sources s
    CROSS JOIN LATERAL issue_ingestion_credential(s.source_id) c
    WHERE s.source_id='$source'" |
    compose exec -T "$agent" sh -ec '
      for i in $(seq 1 30); do
        if test -p /tmp/registration; then exec cat > /tmp/registration; fi
        sleep 1
      done
      exit 1'
  # The first successful poll establishes the cursor.
  for i in {1..60}; do
    if compose exec -T "$agent" test -s /data/enrolled.checkpoint; then return; fi
    sleep 1
  done
  echo "No checkpoint from $agent" >&2
  return 1
}

collector_enroll() {
  local instance i
  instance=$(collector_sql <<< 'SELECT @@global.server_uuid;')
  [[ "$instance" =~ ^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$ ]]
  db -q -v instance="$instance" <<'SQL'
INSERT INTO ingestion_sources(source_id, customer_id, kind, mysql_instance, dedicated, approval_ref)
VALUES ('mysql-load-01','load-01','mysql',:'instance',true,'isolated-shop');
DO $$
DECLARE
    enrolled uuid := (SELECT mysql_instance FROM ingestion_sources WHERE source_id='mysql-load-01');
BEGIN
    BEGIN
        INSERT INTO ingestion_sources(source_id, customer_id, kind, mysql_instance, dedicated, approval_ref)
        VALUES ('other-owner','load-02','mysql',enrolled,true,'conflicting');
        RAISE EXCEPTION 'duplicate MySQL ownership accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO ingestion_sources(source_id, customer_id, kind, mysql_instance, dedicated, approval_ref)
        VALUES ('shared-server','load-02','mysql',gen_random_uuid(),false,'shared');
        RAISE EXCEPTION 'shared MySQL server accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE ingestion_sources SET customer_id='load-02' WHERE source_id='mysql-load-01';
        RAISE EXCEPTION 'source reassignment accepted';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM NOT LIKE 'Enrollment is immutable.%' THEN RAISE; END IF;
    END;
END $$;
SQL
  compose up -d --no-deps --wait --wait-timeout 60 collector-tls
  collector_start collector-agent mysql-load-01
  # Only now can we test that the fresh statement crosses intake with its
  # alias but no literals.
  collector_checkpoint "$instance" >/dev/null
  collector_sql <<'SQL'
UPDATE orders AS approved_mysql_49 SET status='excluded-49-secret' WHERE id=0;
SQL
  for i in {1..60}; do
    if [[ $(db -qtA -c "SELECT count(*) FROM audit_events
      WHERE customer_id='load-01' AND source_id='mysql-load-01' AND resource='enrolled-orders'
        AND user_id='shop' AND action='UPDATE' AND event_type='DATABASE_QUERY'
        AND strpos(query,'approved_mysql_49')>0 AND strpos(query,'?')>0
        AND strpos(query,'excluded-49-secret')=0 AND evidence_sha256 IS NOT NULL") == 1 ]]; then
      echo 'MySQL enrollment verified. One redacted update received with attributed evidence.'
      return 0
    fi
    sleep 1
  done
  echo 'Missing enrolled MySQL update or invalid provenance.' >&2
  return 1
}

collector_withdraw() {
  local instance held i
  instance=$(db -qtA -c "UPDATE ingestion_sources SET retired_at=clock_timestamp()
    WHERE source_id='mysql-load-01' AND retired_at IS NULL RETURNING mysql_instance")
  [[ -n "$instance" ]]
  collector_sql <<'SQL'
SELECT count(*) AS withheld_mysql_49 FROM orders WHERE status='excluded-49-secret';
SQL
  # Allow an already-authorized poll to settle. Require a refusal from the
  # running agent, then compare the durable cursor while more work arrives.
  for i in {1..45}; do
    if compose logs --no-color collector-agent | grep -F 'Ingestion returned HTTP 401.' >/dev/null; then
      held=$(collector_checkpoint "$instance")
      break
    fi
    sleep 1
  done
  [[ -n "${held:-}" ]]
  collector_sql <<'SQL'
SELECT count(*) AS withheld_mysql_49 FROM orders;
SQL
  sleep 4
  [[ $(collector_checkpoint "$instance") == "$held" ]]
  compose exec -T collector-tls node receivers.mjs proxy-check
  [[ $(db -qtA -c "SELECT count(*) FROM audit_events
    WHERE (event_id LIKE 'mysql-%' OR resource='enrolled-orders' OR source_id='mysql-load-01'
           OR strpos(query,'approved_mysql_49')>0)
          AND (customer_id,source_id,resource) IS DISTINCT FROM ('load-01','mysql-load-01','enrolled-orders')
       OR strpos(query,'withheld_mysql_49')>0 OR strpos(query,'excluded-49-secret')>0") == 0 ]]
  echo 'Retired MySQL binding refused. Checkpoint unchanged and no unapproved rows.'
}
