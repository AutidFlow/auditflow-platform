# Sourced only by the isolated gate, before any other event enters Kafka.
snapshot() { db -qtA < docker/security/snapshot.sql; }

wait_for_state() {
  local stage=$1 predicate=$2 deadline=$((SECONDS+150)) observed
  while ((SECONDS < deadline)); do
    observed=$(db -qtA -c "SELECT $predicate")
    if [[ "$observed" == t ]]; then return; fi
    sleep 1
  done
  echo "Missing database observation at $stage" >&2
  return 1
}

interrupt_enrichment() {
  local stage=$1 id=$2
  wait_for_state "$stage" "count(*)=1 FROM pg_stat_activity
    WHERE datname=current_database() AND usename='demo_enrichment' AND wait_event='PgSleep'"
  [[ $(compose ps --quiet enrichment-service) == "$id" ]]
  docker stop --signal KILL --time 0 "$id" >/dev/null
  [[ $(docker inspect --format '{{.State.ExitCode}} {{.State.OOMKilled}} {{.RestartCount}}' "$id") == '137 false 0' ]]
  # The disconnected session can finish sleeping before releasing its lock.
  # The trigger always aborts and never supplies a synthetic commit or ACK.
  db -q -c "SET lock_timeout='40s'; DROP TRIGGER gate_pause ON event_publications"
}

resume_enrichment() {
  compose up -d --no-build --no-recreate --no-deps --pull never --wait --wait-timeout 150 enrichment-service
  [[ $(compose ps --quiet enrichment-service) == "$1" ]]
  assert_isolated
}

exercise_recovery() {
  local worker started=$SECONDS
  worker=$(compose ps --quiet enrichment-service)
  [[ -n "$worker" ]]
  db -q <<'SQL'
CREATE FUNCTION gate_pause() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_sleep(20);
    RAISE EXCEPTION 'Test barrier timed out';
END $$;
CREATE TRIGGER gate_pause BEFORE INSERT ON event_publications
    FOR EACH ROW EXECUTE FUNCTION gate_pause();
SQL
  loader check.mjs probe
  interrupt_enrichment upload "$worker"
  snapshot | loader check.mjs evidence orphan
  db -q <<'SQL'
CREATE TRIGGER gate_pause BEFORE UPDATE OF acknowledged_at ON event_publications
    FOR EACH ROW WHEN (NEW.acknowledged_at IS NOT NULL) EXECUTE FUNCTION gate_pause();
SQL
  resume_enrichment "$worker"
  interrupt_enrichment settlement "$worker"
  db -q -c 'DROP FUNCTION gate_pause()'
  wait_for_state 'first alert' "count(*)=1 FROM alert_history WHERE delivery='PENDING'
    AND rule_id='rule-load-02' AND notified_channels='slack' AND attempts=1"
  snapshot | loader check.mjs evidence pending
  # The raw group has already advanced. Only the committed obligation can
  # recover this delivery. No second HTTP submission occurs during recovery.
  # While stopped, partitions without commits can disappear from this report.
  # Require the one occupied partition here and all six after the restart.
  kafka kafka-consumer-groups --describe --group enrichment-service |
    awk '$1=="enrichment-service" && $2=="audit-events" {
           if ($4=="1" && $5=="1" && $6=="0") drained++
           offsets+=$4; total+=$5
         } END {exit !(drained==1 && offsets==1 && total==1)}'
  resume_enrichment "$worker"
  wait_for_state 'settlement' "count(*)=1 FROM event_publications
    WHERE acknowledged_at IS NOT NULL AND payload IS NULL AND lease_token IS NULL AND attempts=2"
  echo "Recovery passed. Two controlled stops, one resumed obligation in $((SECONDS-started))s."
}
