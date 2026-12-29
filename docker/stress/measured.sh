# Sourced by run.sh for --measured. Runs the fixed schedule instead of the
# default load, samples what waits, and scores the result per customer.
export PROJECT=$project
export REVISION
REVISION=$(git rev-parse HEAD)$([[ -z "$(git status --porcelain)" ]] || echo ' with local changes')
files+=(-f docker/stress/measured.yml)
results=${RESULTS:-target/stress/$project}
stats_job=
verdict=0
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
into_loader() { loader -e 'require("fs").writeFileSync("/tmp/" + process.argv[1], require("fs").readFileSync(0), {mode:0o600})' "$1"; }
end_sessions() {
  db -qtA -c "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = '$1'" >/dev/null
}
stop_samplers() {
  if [[ -n "$stats_job" ]]; then kill "$stats_job" 2>/dev/null || true; stats_job=; fi
}

# Both pauses let the stage before it go on, cause no error and leave no
# claimed work behind. Only the owner of this disposable database can do this.
pause_stage() {
  local begin at length
  begin=$(loader -e 'const wait = () => { try { console.log(require("/tmp/started.json").startedAtMs) } catch { setTimeout(wait, 100) } }; wait()')
  at=$(loader -e 'const p = (await import("/stress/schedule.mjs")).settings(process.env).pause; console.log(p.atSeconds, p.seconds)' --input-type=module)
  read -r at length <<<"$at"
  # Without a length the pause lasts until the result is taken.
  if (( length == 0 )); then length=86400; fi
  loader -e "setTimeout(() => {}, Math.max(0, $begin + 1000 * $at - Date.now()))"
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
  if (( delivery )); then check_clock receivers before; fi
  db -qtA -c "SET application_name = 'stress-queues'" -f - < docker/stress/queues.sql > "$results/queues.txt" 2> "$results/queues.err" &
  queues_job=$!
  (while :; do
    now=$(date +%s)
    docker stats --no-stream --format "$now{{\"\\t\"}}{{.Name}}{{\"\\t\"}}{{.CPUPerc}}{{\"\\t\"}}{{.MemUsage}}" || true
    sleep 3
  done > "$results/stats.txt" 2>/dev/null) &
  stats_job=$!
  loader write.mjs pairs &
  pairs_job=$!
  pause_job=
  if [[ -n "${PAUSE_STAGE:-}" ]]; then
    pause_stage &
    pause_job=$!
  fi
}

# Wait until nothing is waiting any more, but not beyond the drain deadline.
finish_measurement() {
  local left until receipts stored waiting told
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
  for file in stages queues stats; do into_loader "$file.txt" < "$results/$file.txt"; done
  loader report.mjs || verdict=$?
  loader -e 'process.stdout.write(require("fs").readFileSync("/tmp/result.json"))' > "$results/result.json"
  loader -e 'process.stdout.write(JSON.stringify(require("/tmp/run.json").batches))' > "$results/batches.json"
  echo "Full result in $results/result.json"
  [[ "$verdict" =~ ^[034]$ ]] || { echo "The run could not be scored, or an alert reached the wrong place" >&2; exit 1; }
}

# The remaining checks reconcile every single event, so they need all of them.
require_all_finished() {
  local unfinished
  unfinished=$(loader -e 'const r = require("/tmp/result.json"); console.log(r.unfinished.total, r.delivery?.waiting ?? 0)')
  if [[ "$unfinished" != '0 0' ]]; then
    echo "Skipped reconciliation, because ${unfinished% *} events and ${unfinished#* } required alerts did not finish."
    [[ "$verdict" != 0 ]] || verdict=1
    exit "$verdict"
  fi
}
