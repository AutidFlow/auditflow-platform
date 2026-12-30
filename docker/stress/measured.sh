# Sourced by run.sh for --measured. Runs the fixed schedule instead of the
# default load, samples what waits, and scores the result per customer.
export PROJECT=$project
export REVISION
REVISION=$(git rev-parse HEAD)$([[ -z "$(git status --porcelain)" ]] || echo ' with local changes')
files+=(-f docker/stress/measured.yml)
results=${RESULTS:-target/stress/$project}
stats_job=
verdict=0
concluded=0
# Compose reads these before the loader can check all settings.
[[ "${INTAKE_COPIES:-1}" =~ ^[123]$ ]] || { echo "INTAKE_COPIES must be 1, 2 or 3" >&2; exit 2; }
for setting in ENRICHMENT_COPIES ALERTING_COPIES GATEWAY_COPIES; do
  [[ "${!setting:-1}" =~ ^[12]$ ]] || { echo "$setting must be 1 or 2" >&2; exit 2; }
done
diagnose=${DIAGNOSE:-0}
[[ "$diagnose" =~ ^[01]$ ]] || { echo "DIAGNOSE must be 0 or 1" >&2; exit 2; }
enrichment_copies=${ENRICHMENT_COPIES:-1} alerting_copies=${ALERTING_COPIES:-1} gateway_copies=${GATEWAY_COPIES:-1}
containers_expected=$((containers_expected + ${INTAKE_COPIES:-1} + enrichment_copies + alerting_copies + gateway_copies - 4))
auditors=${AUDITORS:-0}
[[ "$auditors" =~ ^[01]$ ]] || { echo "AUDITORS must be 0 or 1" >&2; exit 2; }
if (( diagnose )); then files+=(-f docker/stress/diagnosis.yml); fi
if (( delivery )); then source docker/stress/delivery.sh; fi

plan_measurement() {
  local volumes
  volumes=$(compose run --rm --no-deps -T loader node schedule.mjs) || exit 2
  read -r PER_TENANT largest <<<"$volumes"
  export PER_TENANT LARGEST=$largest
  if (( delivery )); then plan_delivery; fi
  mkdir -p "$results"
}

# psql runs in the database container and answers a service through this pipe.
check_clock() {
  local answers questions pid
  coproc CLOCK { db -qtA; }
  answers=${CLOCK[0]} questions=${CLOCK[1]} pid=$CLOCK_PID
  compose exec -T "$1" node clock.mjs "$2" <&"$answers" >&"$questions"
  exec {questions}>&- {answers}<&-
  wait "$pid" || true
}
# Compares the clocks of a service and of the database until its session ends.
watch_clock() {
  local answers questions pid
  coproc CLOCK { db -qtA -c "SET application_name = 'stress-clock'" -f -; }
  answers=${CLOCK[0]} questions=${CLOCK[1]} pid=$CLOCK_PID
  compose exec -T "$1" node clock.mjs watch <&"$answers" >&"$questions" || true
  exec {questions}>&- {answers}<&-
  wait "$pid" || true
}
into_loader() { loader -e 'require("fs").writeFileSync("/tmp/" + process.argv[1], require("fs").readFileSync(0), {mode:0o600})' "$1"; }
end_sessions() {
  db -qtA -c "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = '$1'" >/dev/null
}
stop_samplers() {
  if [[ -n "$stats_job" ]]; then kill "$stats_job" 2>/dev/null || true; stats_job=; fi
}

# Waits until the load has begun and this many seconds of it have passed.
until_load() {
  loader --input-type=module -e '
    import {readFileSync} from "node:fs";
    import {setTimeout as sleep} from "node:timers/promises";
    let begin;
    while (!begin) { try { begin = JSON.parse(readFileSync("/tmp/started.json")).startedAtMs } catch { await sleep(100) } }
    await sleep(Math.max(0, begin + 1000 * process.argv[1] - Date.now()));' "$1"
}
planned() { loader --input-type=module -e "const s = (await import('/stress/schedule.mjs')).settings(process.env); console.log($1)"; }

# Runs in the time that the schedule gives it. No file means that it did not finish.
live_reader() {
  if [[ "$(planned 's.reader ? 1 : 0')" = 1 ]]; then loader read.mjs live scheduled; else echo "No live reader in this run."; fi
}

# Slow exports, previews and searches from shortly after the start of the load until shortly before its end.
work_of_auditors() {
  local seconds
  # Inside the pipe it would read the tokens
  seconds=$(planned 's.warmupSeconds + s.steadySeconds - 15')
  until_load 5
  loader auditors.mjs tokens | separate_reader "${project}_default" auditors.mjs run "$seconds"
}

# The product never does this itself. It shows what fresh statistics would change.
refresh_statistics() {
  local at tables time="SELECT extract(epoch FROM clock_timestamp()) * 1000"
  read -r at tables < <(planned 's.analyze.atSeconds, s.analyze.tables.join()')
  until_load "$at"
  # The columns are the time before and after.
  db -qtA -c "$time" -c "ANALYZE $tables" -c "$time" | paste -sd ' ' |
    sed -E 's/^([0-9.]+) ([0-9.]+)$/{"from":\1,"to":\2}/' > "$results/analyzed.txt"
  echo "Refreshed the statistics of $tables on purpose."
}

# Before enrichment and alerting connect, so that every one of their sessions is explained.
prepare_diagnosis() {
  db -q -c "CREATE SCHEMA diagnosis" -c "CREATE EXTENSION pg_stat_statements SCHEMA diagnosis" \
    -c "ALTER ROLE demo_enrichment SET auto_explain.log_min_duration = 0" -c "ALTER ROLE demo_alerting SET auto_explain.log_min_duration = 0"
}

# Both pauses let the stage before it go on, cause no error and leave no
# claimed work behind. Only the owner of this disposable database can do this.
pause_stage() {
  local at length
  read -r at length < <(planned 's.pause.atSeconds, s.pause.seconds')
  # Without a length the pause lasts until the result is taken.
  if (( length == 0 )); then length=86400; fi
  until_load "$at"
  echo "Pausing $PAUSE_STAGE on purpose."
  if [[ "$PAUSE_STAGE" = storage ]]; then
    # Writers wait for the lock. Reading and publishing stored events goes on.
    db -q -c "SET application_name = 'stress-pause'" -c "BEGIN" -c "LOCK TABLE audit_events IN SHARE MODE" \
      -c "SELECT pg_sleep($length)" -c "COMMIT" >/dev/null 2>&1 || true
  else
    # Unclaimed work becomes invisible to the workers. Claimed work is finished.
    db -q -c "CREATE POLICY stress_pause ON event_publications AS RESTRICTIVE FOR UPDATE
              TO auditflow_enrichment USING (lease_token IS NOT NULL) WITH CHECK (true)"
    db -q -c "SET application_name = 'stress-pause'" -c "SELECT pg_sleep($length)" >/dev/null 2>&1 || true
    db -q -c "DROP POLICY stress_pause ON event_publications"
  fi
  echo "$PAUSE_STAGE continues."
}

start_measurement() {
  check_clock loader before
  if (( delivery )); then
    watch_clock receivers 2> "$results/receiver-clock.err" &
    clock_job=$!
  fi
  db -qtA -c "SET application_name = 'stress-queues'" -f - < docker/stress/queues.sql > "$results/queues.txt" 2> "$results/queues.err" &
  queues_job=$!
  if (( diagnose )); then
    db -qtA -c "SET application_name = 'stress-diagnosis'" -f - < docker/stress/diagnosis.sql > "$results/diagnosis.txt" 2> "$results/diagnosis.err" &
    diagnosis_job=$!
  fi
  (while :; do
    now=$(date +%s)
    docker stats --no-stream --format "$now{{\"\\t\"}}{{.Name}}{{\"\\t\"}}{{.CPUPerc}}{{\"\\t\"}}{{.MemUsage}}" || true
    sleep 3
  done > "$results/stats.txt" 2>/dev/null) &
  stats_job=$!
  loader write.mjs pairs &
  pairs_job=$!
  : > "$results/analyzed.txt"
  analyze_job=
  if [[ -n "${ANALYZE_AT:-}" ]]; then
    refresh_statistics &
    analyze_job=$!
  fi
  auditors_job=
  if (( auditors )); then
    work_of_auditors > "$results/auditors.json" &
    auditors_job=$!
  fi
  pause_job=
  if [[ -n "${PAUSE_STAGE:-}" ]]; then
    pause_stage &
    pause_job=$!
  fi
}

# Wait until nothing is waiting any more, but not beyond the drain deadline.
finish_measurement() {
  local left until receipts stored waiting told
  # First of all, so that a check that fails later cannot lose them.
  loader -e 'const {startedAtMs, lookups} = require("/tmp/run.json"); process.stdout.write(JSON.stringify({startedAtMs, lookups}))' > "$results/lookups.json"
  wait "$pairs_job"
  left=$(loader -e 'console.log(Math.max(0, Math.ceil((require("/tmp/started.json").deadlineMs - Date.now()) / 1000)))')
  until=$((SECONDS+left))
  receipts=$(loader -e 'console.log(require("/tmp/intake.json").accepted)')
  while :; do
    read -r stored waiting told < <(db -tA -F ' ' -c "
      SELECT (SELECT coalesce(sum(n),0) FROM audit_event_counts WHERE dimension='total'),
             count(*),
             (SELECT count(*) = $alerts AND count(*) FILTER (
                WHERE delivery='PENDING' AND customer_id <> ALL (string_to_array('$unreliable', ','))) = 0 FROM alert_history)
      FROM event_publications WHERE acknowledged_at IS NULL")
    if (( ! delivery )); then told=t; fi
    if [[ "$receipts" = "$expected" && "$stored" = "$expected" && "$waiting" = 0 && "$told" = t ]] || (( SECONDS >= until )); then break; fi
    sleep 2
  done
  db -qtA -v batch="${BATCH:-100}" -f - < docker/stress/stages.sql > "$results/stages.txt"
  if (( delivery )); then collect_deliveries; fi
  check_clock loader after
  stop_samplers
  kill -0 "$queues_job" 2>/dev/null || echo "The sampling of waiting events ended early. See $results/queues.err" >&2
  end_sessions stress-queues
  wait "$queues_job" || true
  if [[ -n "$pause_job" ]]; then
    end_sessions stress-pause
    wait "$pause_job"
  fi
  if [[ -n "$analyze_job" ]]; then wait "$analyze_job" || true; fi
  if [[ -n "$auditors_job" ]]; then
    wait "$auditors_job" || { echo "A check of the auditors failed. See $results/auditors.json" >&2; exit 1; }
    echo "Auditors at work: $(cat "$results/auditors.json")"
  fi
  if (( diagnose )); then
    end_sessions stress-diagnosis
    wait "$diagnosis_job" || true
    compose exec -T postgres sh -c 'cat "$PGDATA"/log/*.json' | loader publication.mjs > "$results/plans.txt"
    for file in diagnosis plans; do into_loader "$file.txt" < "$results/$file.txt"; done
  fi
  for file in stages queues stats analyzed; do into_loader "$file.txt" < "$results/$file.txt"; done
  loader report.mjs || verdict=$?
  loader -e 'process.stdout.write(require("fs").readFileSync("/tmp/result.json"))' > "$results/result.json"
  loader -e 'process.stdout.write(JSON.stringify(require("/tmp/run.json").batches))' > "$results/batches.json"
  echo "Full result in $results/result.json"
  [[ "$verdict" =~ ^[034]$ ]] || { echo "The run could not be scored, or an alert reached the wrong place" >&2; exit 1; }
}

# Tells the exit code of a verdict from the same code of a tool that failed.
conclude() { concluded=1; exit "$verdict"; }

# The remaining checks reconcile every single event, so they need all of them.
require_all_finished() {
  local unfinished
  unfinished=$(loader -e 'const r = require("/tmp/result.json"); console.log(r.unfinished.total, r.delivery?.waiting ?? 0)')
  if [[ "$unfinished" != '0 0' ]]; then
    echo "Skipped reconciliation, because ${unfinished% *} events and ${unfinished#* } required alerts did not finish."
    [[ "$verdict" != 0 ]] || verdict=1
    conclude
  fi
}
