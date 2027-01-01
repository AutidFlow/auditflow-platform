#!/usr/bin/env bash
# Measures the enrolled MySQL collector in one isolated synthetic stack. The
# README next to this file explains it. Do not enable shell tracing.
set +x
set -euo pipefail
cd "$(dirname "$0")/../.."
(( $# == 0 )) || { echo "Usage: [RATE=300 ...] bash docker/stress/collector.sh" >&2; exit 2; }
project="auditflow-collector-$$-$RANDOM-$RANDOM"
source docker/security/stack.sh
source docker/recovery/drills.sh
# The settings of measured runs do not apply here.
unset BATCH LARGEST LARGEST_PERCENT BURST_RATE BURST_SECONDS PAUSE_STAGE PAUSE_AT PAUSE_SECONDS \
  INTAKE_COPIES ENRICHMENT_COPIES ALERTING_COPIES GATEWAY_COPIES LIVE_READER DIAGNOSE ANALYZE_AT ANALYZE_TABLES \
  LOSE LOST_SECONDS LOSS_RULE DATABASE_MEMORY_MB CUSTOMER_RATE_LIMIT CUSTOMER_BURST AUDITORS HOLD_REPORT \
  AFTER_BURST_SECONDS ACCEPT_LIMIT_MS SCHEDULE_LIMIT_MS EMPTY_LIMIT_SECONDS OWN_DELAY_LIMIT_MS
overlays+=(-f docker/stress/measured.yml -f docker/stress/collector.yml)
export PROJECT=$project
export REVISION
REVISION=$(git rev-parse HEAD)$([[ -z "$(git status --porcelain)" ]] || echo ' with local changes')
results=${RESULTS:-target/stress/$project}
jobs_started=()

into_loader() { loader -e 'require("fs").writeFileSync("/tmp/" + process.argv[1], require("fs").readFileSync(0), {mode:0o600})' "$1"; }
until_time() { loader collector-load.mjs until "$1"; }
clock() { loader -p 'Date.now()'; }
client() { compose exec -T source-client mysql -hdemo-mysql -ushop --batch --skip-column-names shop; }
stop_jobs() {
  local job
  for job in "${jobs_started[@]}"; do kill "$job" 2>/dev/null || true; done
  jobs_started=()
}
# Whether the settings were accepted, and whether the exit code is a verdict. Any other code comes from a tool that failed.
accepted_settings=0 concluded=0
finish_run() {
  local code=$?
  stop_jobs
  # psql and others use the same codes as the verdicts and as invalid settings
  if (( accepted_settings && ! concluded && code > 1 )); then echo "A check failed with code $code"; code=1; fi
  # Removes everything of this project and exits with the code that it finds
  if (( code == 0 )); then finish; else (exit "$code") || finish; fi
}

# Nothing is enrolled that pushes, so a period can be proven complete.
enroll_source() {
  local instance
  db -q -v tenants=3 < docker/stress/seed.sql
  close_sources
  mysql_owner demo-mysql <<< 'TRUNCATE general_log;'
  if (( history )); then
    # The server refuses to write to its log directly, but takes another table for it.
    mysql_owner demo-mysql <<SQL
SET SESSION cte_max_recursion_depth = 1000001;
CREATE TABLE next_general_log LIKE general_log;
INSERT INTO next_general_log (event_time, user_host, thread_id, server_id, command_type, argument)
  WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < $history)
  SELECT NOW(6) - INTERVAL 1 HOUR, 'shop[shop] @ localhost []', 1, 1, 'Query', CONCAT('UPDATE orders AS old_', i, ' SET id=0 WHERE id=0') FROM n;
RENAME TABLE general_log TO old_general_log, next_general_log TO general_log;
SQL
  fi
  instance=$(collector_sql <<< 'SELECT @@global.server_uuid;')
  [[ "$instance" =~ ^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$ ]]
  db -q -v instance="$instance" <<'SQL'
INSERT INTO ingestion_sources(source_id, customer_id, kind, mysql_instance, dedicated, approval_ref)
VALUES ('mysql-load-01', 'load-01', 'mysql', :'instance', true, 'collector-measurement');
SQL
}

# The times of four containers are compared, so they have to come from one clock.
require_one_clock() {
  local service kernels
  kernels=$(for service in demo-mysql collector-tls collector-sample loader postgres; do
    compose exec -T "$service" cat /proc/sys/kernel/random/boot_id
  done | sort -u | wc -l)
  (( kernels == 1 )) || { echo 'The containers run on different kernels' >&2; exit 1; }
}

require_fresh_project "$project"
trap finish_run EXIT
echo "Starting isolated Docker project $project"
compose build --pull=false loader
# All but those of the whole qualification, as in run.sh
compose run --rm --no-deps -T loader sh -c 'node --test --test-reporter=dot $(ls *.test.mjs | grep -v ^qualified)'
settings=$(compose run --rm --no-deps -T loader node collector-plan.mjs) || exit 2
accepted_settings=1
read -r generated stop_from stop_to load_end drain refused_rows history COLLECTOR_POLL_MS COLLECTOR_BATCH_SIZE <<<"$settings"
export COLLECTOR_POLL_MS COLLECTOR_BATCH_SIZE
echo "Generating $generated rows"
compose build --pull=false collector-agent migrate local-logins api-gateway-service ingestion-service enrichment-service
compose up -d --no-build --pull never --wait --wait-timeout 150 loader kafka demo-mysql source-client api-gateway-service s3
compose run --rm --no-deps -T tls-setup < docker/security/tls.sh
enroll_source
compose up -d --no-build --no-deps --pull never --wait --wait-timeout 150 ingestion-service enrichment-service
compose up -d --no-build --no-deps --pull never --wait --wait-timeout 60 collector-tls
collector_start collector-agent mysql-load-01
# After the collector, because the first container that uses the volume decides who owns it
compose up -d --no-build --no-deps --pull never collector-sample
assert_isolated
require_one_clock
mkdir -p "$results"

begin=$(moment)
(while :; do
  now=$(date +%s)
  docker stats --no-stream --format "$now{{\"\\t\"}}{{.Name}}{{\"\\t\"}}{{.CPUPerc}}{{\"\\t\"}}{{.MemUsage}}" || true
  sleep 3
done > "$results/stats.txt" 2>/dev/null) &
jobs_started+=("$!")
loader collector-watch.mjs watch "$begin" &
watcher=$!
compose exec -T loader node collector-load.mjs | client &
load=$!
for i in {1..50}; do if compose exec -T loader test -s /tmp/load.json; then break; fi; sleep 0.1; done

if (( stop_to > stop_from )); then
  until_time "$stop_from"
  asked_at=$(clock)
  compose stop collector-agent 2>/dev/null
  stopped_at=$(clock)
  echo "Stopped the collector for $(( (stop_to - stop_from) / 1000 )) s. The load goes on."
  until_time "$stop_to"
  resumed_at=$(clock)
  collector_start collector-agent mysql-load-01
  echo "{\"askedAt\":$asked_at,\"stoppedAt\":$stopped_at,\"resumedAt\":$resumed_at}" | into_loader stop.json
  echo 'Started the collector again.'
fi
wait "$load"
until_time "$load_end"
finished=$(moment)
echo "The load has ended. Waiting up to $drain s for the rows that are left."

# Fails for good once the endpoint has seen something unexpected. The caller has
# to end the run itself, because Bash ignores a failure inside a condition.
endpoint_state() { compose exec -T collector-tls node collector-proxy.mjs state; }

# Every generated row has a receipt or is in quarantine, and every accepted one is stored
drained=0 issued=0
wait_accounted() {
  local wanted=$1 deadline=$((SECONDS+$2)) state accounted open stored
  while :; do
    state=$(endpoint_state) || exit 1
    read -r accounted open <<<"$state"
    stored=$(scalar "count(*) FROM audit_events WHERE customer_id='load-01' AND query ~ '^UPDATE orders AS r_'") || exit 1
    if (( accounted == wanted && stored == generated )); then return 0; fi
    if (( SECONDS >= deadline )); then return 1; fi
    echo "Accounted for $accounted of $wanted rows, $stored stored"
    sleep 5
  done
}
if wait_accounted "$generated" "$drain"; then drained=1; fi
complete=null refused=null
if (( drained )); then
  complete=$(loader collector-watch.mjs COMPLETE "$begin" "$finished")
  if (( refused_rows )); then
    # After the measurement, because these rows leave a gap in what is proven
    compose exec -T loader node collector-load.mjs refused | client
    issued=$refused_rows
    wait_accounted $((generated+issued)) $((3*COLLECTOR_POLL_MS/1000+30)) || true
    refused=$(loader collector-watch.mjs INCOMPLETE "$begin" "$(moment)")
  fi
fi
echo "$complete" | into_loader complete.json
echo "$refused" | into_loader refused.json
compose exec -T loader touch /tmp/stop-watch
wait "$watcher"
stop_jobs

# At rest before anything is compared
compose stop collector-agent 2>/dev/null
for i in {1..20}; do
  state=$(endpoint_state) || exit 1
  read -r accounted open <<<"$state"
  if (( open == 0 )); then break; fi
  if (( i == 20 )); then echo 'A request of the collector did not end' >&2; exit 1; fi
  sleep 1
done
wait_for_state 'storage at rest' "NOT EXISTS (SELECT FROM accepted_batches) AND NOT EXISTS (SELECT FROM event_publications WHERE acknowledged_at IS NULL)"
compose exec -T collector-tls node collector-proxy.mjs journal > "$results/journal.json"
compose exec -T collector-sample cat /tmp/samples.jsonl > "$results/samples.jsonl"
compose exec -T collector-sample node collector-sample.mjs final > "$results/final.json"
# Without the history, which was in the log before the collector was enrolled
mysql_owner demo-mysql < docker/stress/collector-rows.sql | tail -n +$((history+1)) > "$results/rows.txt"
db -qtA < docker/stress/collector-stages.sql > "$results/stages.txt"
for file in journal.json samples.jsonl final.json rows.txt stages.txt stats.txt; do into_loader "$file" < "$results/$file"; done
verdict=0
loader collector-report.mjs "$issued" "$drained" || verdict=$?
[[ "$verdict" =~ ^[0134]$ ]] || { echo 'The run could not be scored' >&2; exit 1; }
loader -e 'process.stdout.write(require("fs").readFileSync("/tmp/result.json"))' > "$results/result.json"
echo "Full result in $results/result.json"

assert_isolated
[[ $(scalar "count(*) FROM audit_events WHERE strpos(query, 'must-never-leave') > 0 OR customer_id <> 'load-01'") == 0 ]]
[[ $(scalar 'count(*) FROM alert_history') == 0 ]]
compose logs --no-color | awk '
  /must-never-leave|af1_[0-9a-f]{64}/ {bad++}
  END {if (bad || !NR) {print "Missing logs or prohibited marker"; exit 1}}'
containers=$(compose ps --quiet)
docker inspect --format '{{.State.OOMKilled}} {{.RestartCount}} {{.State.Running}}' $containers |
  awk '$1!="false" || $2!=0 || $3!="true" {bad++} END {exit !(NR==11 && !bad)}'
[[ $(docker inspect --format '{{.State.OOMKilled}} {{.RestartCount}}' "$(compose ps --all --quiet collector-agent)") == 'false 0' ]]
concluded=1
exit "$verdict"
