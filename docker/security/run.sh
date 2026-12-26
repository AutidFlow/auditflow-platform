#!/usr/bin/env bash
# Synthetic end-to-end authorization checks. Do not enable shell tracing.
set +x
set -euo pipefail
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1 COMPOSE_DISABLE_ENV_FILE=1 COMPOSE_PARALLEL_LIMIT=2 COMPOSE_BAKE=false COMPOSE_PROGRESS=plain
unset COMPOSE_PROFILES COMPOSE_PROJECT_NAME TENANTS EXTRA_EVENTS PER_TENANT
project="auditflow-gate-$$-$RANDOM-$RANDOM"
compose() { docker compose --profile demo -p "$project" -f docker-compose.yml -f docker/stress/compose.yml -f docker/security/compose.yml -f docker/security/collector.yml "$@"; }
db() { compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U auditflow "$@"; }
loader() { compose exec -T loader node "$@"; }
kafka() {
  compose exec -T -e KAFKA_HEAP_OPTS=-Xmx96m kafka "/opt/kafka/bin/$1.sh" --bootstrap-server kafka:19092 "${@:2}"
}
source docker/security/collector.sh
source docker/security/startup.sh
source docker/security/recovery.sh

# Reserve a fresh project. No service here needs a host port or a route out.
source docker/local-project.sh
require_fresh_project "$project"
finish() {
  local code=$?
  if ((code != 0)); then
    echo "Security gate failed in $project" >&2
    compose ps -a --format '{{.Service}} {{.Status}}' || true
  fi
  compose down --timeout 12 -v --rmi local
  if docker image inspect "$project-runner" >/dev/null 2>&1; then
    docker image rm "$project-runner" >/dev/null
  fi
  exit "$code"
}
trap finish EXIT
echo "Starting isolated Docker project $project"
compose build --pull=false loader collector-agent migrate local-logins api-gateway-service ingestion-service enrichment-service alerting-service
compose up -d --no-build --pull never --wait --wait-timeout 150 loader kafka demo-mysql api-gateway-service s3
compose run --rm --no-deps -T tls-setup < docker/security/tls.sh
compose up -d --no-build --pull never --wait --wait-timeout 90 receivers

assert_isolated() {
  local network ports
  for network in default sources; do
    [[ $(docker network inspect --format '{{.Internal}}' "${project}_$network") == true ]]
  done
  ports=$(compose ps --format '{{.Ports}}')
  [[ "$ports" != *'->'* ]]
}
assert_isolated
compose exec -T loader chromium-headless-shell --version
loader --test reconcile.test.mjs
startup_refusals
db -q -v tenants=3 < docker/stress/seed.sql
db -q <<'SQL'
BEGIN;
UPDATE alert_rules SET notification_channels='slack,email';
INSERT INTO alert_rules(rule_id,customer_id,name,event_type,condition_expression,notification_channels)
VALUES ('rule-mysql','load-01','load-01 database','DATABASE_QUERY',
        $$sourceId == 'mysql-load-01' && resource == 'enrolled-orders' && action == 'UPDATE'$$,'slack,email');
INSERT INTO alert_destination_approvals(customer_id, channel, destination_sha256)
SELECT customer_id, channel, encode(sha256(convert_to(
    CASE channel WHEN 'slack' THEN 'https://receivers:8443/' || customer_id
                 ELSE customer_id || '@example.invalid' END,'UTF8')), 'hex')
FROM customers CROSS JOIN (VALUES ('slack'),('email')) AS routes(channel)
WHERE customer_id IN ('load-01','load-02');
COMMIT;
SQL
db -qtA -c "SELECT json_object_agg(s.source_id, c.token) FROM ingestion_sources s
  CROSS JOIN LATERAL issue_ingestion_credential(s.source_id) c" | loader check.mjs enroll
compose up -d --no-build --no-deps --pull never --wait --wait-timeout 150 alerting-service ingestion-service enrichment-service
assert_isolated
startup_controls
exercise_recovery
collector_enroll
assert_isolated
loader check.mjs send

delivery_state() {
  db -qtA -c "SELECT string_agg(rule_id||':'||delivery||':'||attempts||':'||coalesce(notified_channels,''),' ' ORDER BY rule_id) FROM alert_history"
}
check_receivers() {
  db -qtA -c "SELECT customer_id, CASE WHEN rule_id='rule-mysql' THEN 'DATABASE_QUERY' ELSE 'DATA_EXPORT' END, alert_id
               FROM alert_history WHERE delivery <> 'FAILED'" |
    compose exec -T receivers node receivers.mjs check "$1"
}
wait_delivery() {
  local current
  for i in {1..30}; do
    current=$(delivery_state)
    if [[ "$current" == "$1" ]]; then return; fi
    sleep 1
  done
  echo "Unexpected delivery states: $current" >&2
  return 1
}
initial='rule-load-01:PENDING:1:email rule-load-02:PENDING:1:slack rule-load-03:FAILED:1: rule-mysql:SENT:1:slack,email'
final='rule-load-01:PARTIAL:2:email rule-load-02:SENT:2:slack,email rule-load-03:FAILED:1: rule-mysql:SENT:1:slack,email'
wait_delivery "$initial"
check_receivers initial
# Freeze source traffic before comparing the full inventory to signed exports.
collector_withdraw
wait_for_state 'publication drain' "(SELECT count(*) FROM event_conflicts)=7 AND
  NOT EXISTS (SELECT FROM event_publications WHERE acknowledged_at IS NULL)"
snapshot | loader check.mjs evidence settled
loader check.mjs api

loader browser.mjs &
browser_pid=$!
# Advance only the retry clock. The server must re-check approval and
# remember completed channels. Never rewrite actual delivery outcomes.
db -q <<'SQL'
BEGIN;
DELETE FROM alert_destination_approvals WHERE customer_id='load-01' AND channel='slack';
UPDATE alert_history SET next_attempt_at=now() WHERE delivery='PENDING';
COMMIT;
SQL
wait_delivery "$final"
check_receivers final

withdraw_grant() {
  local name=$1 subject=$2 tenant=$3 role=$4 access=$5
  local i
  for i in {1..90}; do
    if ! kill -0 "$browser_pid" 2>/dev/null; then wait "$browser_pid"; exit 1; fi
    if compose exec -T loader test -f "/tmp/$name-ready"; then break; fi
    sleep 1
  done
  compose exec -T loader test -f "/tmp/$name-ready"
  db -qtA -c "SELECT apply_identity_grant('https://issuer.invalid/local','$subject',2,
    '$tenant',$role,false,$access)" >/dev/null
  if [[ "$access" == true ]]; then
    db -qtA -c "SELECT activate_identity_grant('https://issuer.invalid/local','$subject',2)" >/dev/null
  fi
  compose exec -T loader touch "/tmp/$name-revoked"
}
withdraw_grant browser subject-load-01-customer-admins load-01 NULL false
withdraw_grant export subject-load-02-customer-analysts load-02 "'AUDITOR'" true
wait "$browser_pid"

snapshot | loader reconcile.mjs
records() {
  kafka kafka-console-consumer --topic "$1" --from-beginning --timeout-ms 20000 --max-messages "$2" \
    --property print.headers=true --property print.key=true
}
# Terminate the observation window only after withdrawal and a second refusal.
check_receivers final
[[ $(delivery_state) == "$final" ]]
db -q <<'SQL'
DO $$
BEGIN
    IF (SELECT count(*) FROM alert_rules) <> 4 OR
       EXISTS (SELECT FROM alert_rules WHERE NOT enabled OR
         name IS DISTINCT FROM CASE WHEN rule_id='rule-mysql' THEN 'load-01 database' ELSE customer_id || '-exports' END) OR
       EXISTS (SELECT FROM access_log WHERE action NOT IN ('REPORT_DOWNLOADED','VIEWED')) THEN
        RAISE EXCEPTION 'Unapproved change or access receipt';
    END IF;
    -- One CSV and one text download per customer, plus two browser CSV downloads.
    IF (SELECT count(*) FROM access_log WHERE action='REPORT_DOWNLOADED') <> 8 OR
       EXISTS (SELECT FROM customers c WHERE (SELECT count(*) FROM access_log a
                 WHERE a.customer_id=c.customer_id AND a.action='REPORT_DOWNLOADED' AND NOT a.operator)
               <> CASE WHEN c.customer_id='load-03' THEN 2 ELSE 3 END) OR
       NOT EXISTS (SELECT FROM access_log WHERE action='VIEWED') OR
       EXISTS (SELECT FROM access_log WHERE action='VIEWED' AND
         (NOT operator OR reason IS DISTINCT FROM 'case-49' OR customer_id<>'load-02')) THEN
        RAISE EXCEPTION 'Missing, unexpected or foreign support or download receipt';
    END IF;
    IF (SELECT count(*) FROM audit_events WHERE event_id='shared-49') <> 3 OR
       (SELECT count(*) FROM audit_events WHERE query LIKE '%approved_mysql_49%') <> 1 OR
       EXISTS (SELECT FROM audit_events e WHERE to_jsonb(e)::text ~ 'refused-49|excluded-49-secret|withheld_mysql_49|af1_[0-9a-f]{64}') OR
       EXISTS (SELECT FROM alert_history h WHERE to_jsonb(h)::text ~ 'refused-49|excluded-49-secret|withheld_mysql_49|af1_[0-9a-f]{64}') THEN
        RAISE EXCEPTION 'Missing evidence or prohibited field in storage';
    END IF;
END $$;
SQL

canonical=$(db -qtA -c 'SELECT count(*) FROM audit_events')
raw=$((canonical+13)) # six retries and seven changed submissions
enriched=$((canonical+1)) # one lost settlement after broker acknowledgement
# The six-partition local profile must drain both stages, including replay.
kafka kafka-consumer-groups --describe --all-groups |
  awk '/^(enrichment|alerting)-service / {
         if ($1=="enrichment-service" && $2=="audit-events") raw++
         if ($1=="alerting-service" && $2=="audit-events-enriched") enriched++
         if ($7=="-" || !(($6=="0" && $4==$5) || ($4=="-" && $5=="0" && $6=="-"))) bad++
       } END {exit !(raw==6 && enriched==6 && !bad)}'
kafka kafka-get-offsets --topic 'audit-events.*' | awk -F: -v raw="$raw" -v enriched="$enriched" '
  {partitions[$1]++; records[$1]+=$3}
  END {
    for (topic in partitions) {
      expected = (topic=="audit-events" ? raw : (topic=="audit-events-enriched" ? enriched : 0))
      if (partitions[topic]!=6 || records[topic] != expected) exit 1
      print topic, records[topic], "records"
    }
    exit !(partitions["audit-events"] && partitions["audit-events-enriched"] &&
           partitions["audit-events.DLT"] && partitions["audit-events-enriched.DLT"])
  }'
records audit-events "$raw" | loader check.mjs queue "$raw" audit-events
records audit-events-enriched "$enriched" | loader check.mjs queue "$enriched" audit-events-enriched
check_receivers final
[[ $(delivery_state) == "$final" ]]
compose logs --no-color | awk '
  /excluded-49-secret|refused-49|af1_[0-9a-f]{64}|withheld_mysql_49|approved_mysql_49|unsaved-gate-49|changed-54/ {bad++}
  END {if (bad || !NR) {print "Missing logs or prohibited marker"; exit 1}}'
# SQL credential issuance and browser operations never echo bearer values.
containers=$(compose ps --quiet)
docker inspect --format '{{.State.OOMKilled}} {{.RestartCount}} {{.State.Running}}' $containers |
  awk '$1!="false" || $2!=0 || $3!="true" {bad++} END {exit !(NR==12 && !bad)}'
echo "Passed. $canonical canonical, $raw raw, $enriched enriched, zero final lag, no unexpected grants or deliveries detected. Run time ${SECONDS}s."
