#!/usr/bin/env bash
# Disposable synthetic workload. No local ports, external identity, credentials or notifications.
set -euo pipefail
cd "$(dirname "$0")/../.."
export COMPOSE_DISABLE_ENV_FILE=1 COMPOSE_PROFILES=app MSYS_NO_PATHCONV=1
measured=0
if [[ "${1:-}" = "--measured" ]]; then
  measured=1
  # The schedule sets the volumes, from RATE and the other settings in the README.
  unset PER_TENANT EXTRA_EVENTS LARGEST
elif [[ "${1:-}" = "--10m-100" ]]; then
  export TENANTS=100 PER_TENANT=97086 EXTRA_EVENTS=42
elif [[ "${1:-}" = "--10m" ]]; then
  export TENANTS=32 PER_TENANT=285713 EXTRA_EVENTS=13
elif (( $# )); then
  echo "Usage: bash docker/stress/run.sh [--10m|--10m-100|--measured]" >&2; exit 2
fi
(( $# <= 1 )) || exit 2
delivery=${DELIVERY:-0}
[[ "$delivery" = 0 || "$delivery" = 1 && "$measured" = 1 ]] || { echo "DELIVERY must be 0 or 1, and 1 needs --measured" >&2; exit 2; }
export TENANTS=${TENANTS:-16} EXTRA_EVENTS=${EXTRA_EVENTS:-0}
export PER_TENANT=${PER_TENANT:-125000}
[[ "$TENANTS" =~ ^([1-9][0-9]|100)$ && "$EXTRA_EVENTS" =~ ^(0|[1-9][0-9]?)$ ]] &&
  (( TENANTS >= 16 && EXTRA_EVENTS <= 42 )) || {
  echo "TENANTS must be 16..100 and EXTRA_EVENTS must be 0..42" >&2; exit 2
}
[[ "$PER_TENANT" =~ ^[1-9][0-9]{2,5}$ ]] && (( PER_TENANT >= 500 && PER_TENANT <= 500000 )) || {
  echo "PER_TENANT must be 500..500000" >&2; exit 2
}
largest=$((4*PER_TENANT+EXTRA_EVENTS))
replays=$((TENANTS*500))
containers_expected=8
# Only a measured run can have more copies.
enrichment_copies=1 alerting_copies=1 gateway_copies=1
verify_options=()
# Copies that a measured run loses on purpose, and what may be in a topic twice because of that.
lose=
uncertain=0 taken_over=0 taken_over_events=0
# Whether the settings were accepted, and whether the exit code is a verdict. Any other code comes from a tool that failed.
accepted_settings=0 concluded=0
# Customers whose receiver is faulty on purpose. Their alerts can stay undelivered.
unreliable=
project="auditflow-stress-$$-$RANDOM-$RANDOM"
files=(-f docker-compose.yml -f docker/throughput.yml -f docker/stress/compose.yml)
compose() { docker compose -p "$project" "${files[@]}" "$@"; }
db() { compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -v tenants="$TENANTS" -v extra_events="$EXTRA_EVENTS" -v per_tenant="$PER_TENANT" -v largest="$largest" -U auditflow "$@"; }
loader() { compose exec -T loader node "$@"; }
kafka() { compose exec -T -e KAFKA_HEAP_OPTS=-Xmx96m kafka "/opt/kafka/bin/$1.sh" --bootstrap-server kafka:19092 "${@:2}"; }
# A client of its own, without access to the evidence volume. It can write only to a small
# temporary folder in memory, where the clock of the runner keeps its beginning.
separate_reader() {
  docker run --rm -i --pull=never --network "$1" --user node --read-only --tmpfs /tmp:rw,noexec,nosuid,nodev,size=1m \
    -e PROJECT="$project" -e GATEWAY_COPIES="$gateway_copies" -e LOSE="$lose" \
    --security-opt no-new-privileges --cap-drop ALL --memory 128m \
    "$reader_image" node "${@:2}"
}
loader_tests() {
  # Those of the whole qualification take minutes and are for changes to the scoring, see the README.
  compose run --rm --no-deps -T loader sh -c 'node --test --test-reporter=dot $(ls *.test.mjs | grep -v ^qualified)'
  reader_image="$project-loader"
  # The readers start only after the load. Find out now whether their clock could.
  local output
  output=$(separate_reader none clock.test.mjs </dev/null) || { echo "$output"; return 1; }
}
# Every partition has a consumer, and every copy has partitions.
assigned() {
  awk -v enrichment="$enrichment_copies" -v alerting="$alerting_copies" '
    $1=="enrichment-service" && $2=="audit-events" && $7!="-" {raw++; if (!seen[$1 $8]++) rawCopies++}
    $1=="alerting-service" && $2=="audit-events-enriched" && $7!="-" {enriched++; if (!seen[$1 $8]++) enrichedCopies++}
    END {exit !(raw==24 && enriched==6 && rawCopies==enrichment && enrichedCopies==alerting)}' <<<"$1"
}
pair_readers() (
  jobs_to_check=()
  readers=10
  reader_image=$(docker inspect --format '{{.Image}}' "$(compose ps -q loader)")
  network="${project}_default"
  [[ "$(docker network inspect --format '{{.Internal}}' "$network")" = true ]]
  for ((i=0; i<readers; i++)); do
    (loader read.mjs manifest "$i" "$readers" | separate_reader "$network" read.mjs pairs) &
    jobs_to_check+=("$!")
    # Avoid ten signing processes competing with the export in the loader.
    sleep 1
  done
  failed=0
  for job in "${jobs_to_check[@]}"; do wait "$job" || failed=1; done
  (( failed == 0 )) || exit 1
  echo "Checked $((TENANTS * (TENANTS-1))) directed customer pairs${1:-}."
)
finish() {
  local code=$?
  if (( measured )); then stop_samplers; fi
  # psql and others use the same codes as the verdicts and as invalid settings. psql ends with 2 if its connection breaks.
  if (( accepted_settings && ! concluded && code > 1 )); then echo "A check failed with code $code"; code=1; fi
  if (( code != 0 )); then compose ps -a || true; fi
  if (( code != 0 )) && [[ "${KEEP_ON_FAILURE:-0}" = 1 ]]; then
    echo "Retained isolated Docker project $project for diagnosis."
    exit "$code"
  fi
  compose down -v --remove-orphans --rmi local --timeout 10
  exit "$code"
}
# Refuse to touch a pre-existing project, even on an unlikely name collision.
source docker/local-project.sh
require_fresh_project "$project"
if (( measured )); then source docker/stress/measured.sh; fi
trap finish EXIT
compose build loader
loader_tests
if (( measured )); then plan_measurement; fi
accepted_settings=1
expected=$(((TENANTS-1)*PER_TENANT+largest+TENANTS))
alerts=$(((TENANTS-1)*((PER_TENANT+99)/100)+(largest+99)/100+TENANTS))
echo "Starting $project for $TENANTS customers, $expected unique events plus $replays replays and $alerts alerts."
compose build
compose up -d --wait --wait-timeout 180 loader kafka api-gateway-service
if (( delivery )); then start_receivers; fi
# RuleBook loads synchronously on startup. Ensure it sees all rules on its first read.
db < docker/stress/seed.sql
if (( delivery )); then approve_destinations; fi
if (( measured && diagnose )); then prepare_diagnosis; fi
# Provision direct to the writer's private tmpfs. Keep secrets off argv, disk and logs.
db -qtA -c "SELECT json_object_agg(s.source_id, c.token)
            FROM ingestion_sources s CROSS JOIN LATERAL issue_ingestion_credential(s.source_id) c" |
  loader -e 'require("fs").writeFileSync("/tmp/credentials.json", require("fs").readFileSync(0), {mode:0o600,flag:"wx"})'
# Start the subscriber first to exercise a cold boot before the enriched topic exists.
compose up -d --wait --wait-timeout 180 alerting-service
compose up -d --wait --wait-timeout 180 ingestion-service enrichment-service
published=$(compose ps --format '{{.Ports}}')
if grep -q -- '->' <<<"$published"; then echo "Unexpected host port"; exit 1; fi
for i in $(seq 1 10); do
  groups=$(kafka kafka-consumer-groups --describe --all-groups)
  if assigned "$groups"; then break; fi
  if (( i == 10 )); then echo "Missing consumer assignments"; exit 1; fi
  sleep 3
done
echo "Assigned all 24 intake and six enriched partitions before intake."
loader security.mjs before
db -q < docker/stress/revoke.sql
loader security.mjs after
started=$SECONDS
if (( measured )); then
  start_measurement
  loader measure.mjs &
  writer=$!
  live_reader &
else
  loader write.mjs &
  writer=$!
  loader read.mjs live &
fi
reader=$!
sweep=
peak=0
while kill -0 "$writer" 2>/dev/null; do
  sleep 5
  sample=$(compose exec -T loader cat /tmp/intake.json)
  accepted=$(sed -n 's/.*"accepted":\([0-9]*\).*/\1/p' <<<"$sample")
  read -r stored outstanding < <(db -tA -F ' ' -c "
    SELECT (SELECT coalesce(sum(n),0) FROM audit_event_counts WHERE dimension='total'),
           coalesce(sum(cardinality(event_ids)), 0) FROM event_publications WHERE acknowledged_at IS NULL")
  gap=$((accepted-stored))
  if (( gap < 0 )); then gap=0; fi
  if (( gap > peak )); then peak=$gap; fi
  echo "Progress $((SECONDS-started))s accepted=$accepted stored=$stored gap=$gap peak=$peak"
  echo "Waiting for publication acknowledgement: $outstanding events"
  # On the large run, repeat the full signed sweep while writes are arriving.
  # Check every target as its owner first, so a missing target cannot pass.
  if (( TENANTS > 40 && expected >= 10000000 && stored >= expected/4 && stored < expected )) && [[ -z "$sweep" ]]; then
    owners=$(db -tA -c "SELECT count(DISTINCT customer_id) FROM alert_history WHERE event_id='private-' || customer_id")
    if (( owners == TENANTS )); then
      (
        loader read.mjs sentinels
        pair_readers " during intake"
      ) &
      sweep=$!
    fi
  fi
done
if (( measured )); then
  # A failed check of the loader still leaves records to score. A crash does not.
  failed=0
  wait "$writer" || failed=1
  loader -e 'require("fs").accessSync("/tmp/run.json")'
  # Its time is part of the result.
  wait "$reader" || failed=1
  finish_measurement
  (( failed == 0 )) || { echo "A check of the loader or of the live reader failed, see above" >&2; exit 1; }
else
  wait "$writer"
  wait "$reader"
fi
if (( measured )); then require_all_finished; fi
read -r accepted replayed < <(loader -e 'const result = require("/tmp/intake.json"); console.log(result.accepted,result.replayed)')
[[ "$accepted" = "$expected" && "$replayed" = "$replays" ]]
if (( TENANTS > 40 && expected >= 10000000 )); then
  [[ -n "$sweep" ]] || { echo "Missed live customer checks"; exit 1; }
  wait "$sweep"
fi

# Raw offsets can advance while committed work still waits for publication.
# Reconcile the writer's receipts and wait for both outboxes before sampling final lag.
for i in $(seq 1 240); do
  read -r stored published waiting recorded pending < <(db -tA -F ' ' -c "
    SELECT (SELECT coalesce(sum(n),0) FROM audit_event_counts WHERE dimension='total'),
           coalesce(sum(cardinality(event_ids)) FILTER (WHERE acknowledged_at IS NOT NULL), 0),
           count(*) FILTER (WHERE acknowledged_at IS NULL),
           (SELECT count(*) FROM alert_history),
           (SELECT count(*) FROM alert_history WHERE delivery='PENDING' AND customer_id <> ALL (string_to_array('$unreliable', ',')))
    FROM event_publications")
  if [[ "$stored" = "$accepted" && "$published" = "$accepted" && "$waiting" = 0 &&
        "$recorded" = "$alerts" && "$pending" = 0 ]]; then
    echo "Acknowledged $published canonical events, $waiting pending publication batches."
    echo "Stored $stored events, recorded $recorded alerts after $((SECONDS-started))s"
    break
  fi
  echo "Draining. Events $stored, published $published, pending batches $waiting, alerts $recorded, pending alerts $pending"
  if (( i == 240 )); then echo "Unresolved storage, publication or alert count"; exit 1; fi
  sleep 5
done
db -tA -c "SELECT 'Storage span ' || round(extract(epoch FROM max(recorded_at)-min(recorded_at)),3) || 's' FROM audit_events"
for i in $(seq 1 10); do
  lag=$(kafka kafka-consumer-groups --describe --all-groups)
  # An idle partition with no records may have no commit. It must still be assigned.
  if awk '/^(enrichment|alerting)-service / {
            if ($1=="enrichment-service" && $2=="audit-events") raw++
            if ($1=="alerting-service" && $2=="audit-events-enriched") enriched++
            if ($7=="-" || !(($6=="0" && $4==$5) || ($4=="-" && $5=="0" && $6=="-"))) bad++
          } END {exit !(raw==24 && enriched==6 && !bad)}' <<<"$lag" && assigned "$lag"; then break; fi
  if (( i == 10 )); then echo "Consumers still behind"; exit 1; fi
  sleep 3
done
# A drain alone can hide a large transient backlog. Fail if this fresh
# single-producer profile exceeds its original 48,000-record budget.
compose logs --no-color ingestion-service | awk -v events="$expected" '
  /Enrichment backlog total=/ {
    previous=last; last=$0
    for (i=1; i<=NF; i++) if ($i ~ /^peakTotal=[0-9]+$/) {
      value=substr($i,11)+0
      if (value>peak) peak=value
    }
  }
  END {
    if (previous) print previous
    if (last) print last
    if (peak>48000 || (events>=950016 && !peak)) {
      print "Missing or excessive Kafka lag measurement"; exit 1
    }
  }'
if [[ -n "$lose" ]]; then allow_for_losses; fi
offsets=$(kafka kafka-get-offsets --topic 'audit-events.*')
awk -F: -v raw="$((accepted+replayed))" -v canonical="$published" -v uncertain="$uncertain" -v again="$taken_over_events" '
  /^audit-events:/ {print "Intake partition", $2, "offset", $3; received+=$3; rawParts++}
  /^audit-events-enriched:/ {enriched+=$3; enrichedParts++}
  /^audit-events[.]DLT:/ {rawDlt++}
  /^audit-events-enriched[.]DLT:/ {enrichedDlt++}
  /[.]DLT:/ {n++; failures+=$3}
  END {print received, "received,", enriched, "enriched,", n, "dead-letter partitions,", failures, "failed records"
       exit !(received>=raw && received<=raw+uncertain && enriched>=canonical && enriched<=canonical+again && rawParts==24 && enrichedParts==6 &&
              rawDlt==24 && enrichedDlt==6 && n==30 && failures==0)}' <<<"$offsets"
if (( taken_over )); then check_order "$(awk -F: '/^audit-events-enriched:/ {n+=$3} END {print n}' <<<"$offsets")"; fi
compose exec -T postgres sh -c 'cat > /tmp/verify.sql' < docker/stress/verify.sql
# Give only the isolated loader the expected references, never the pair readers.
db -qtA < docker/stress/references.sql | loader read.mjs references
# Independent checks. A failed request or a failed COPY fails the run.
(loader evidence.mjs --copy | db -v evidence=1 "${verify_options[@]}" -f /tmp/verify.sql) &
verification=$!
if (( TENANTS <= 40 )); then
  loader read.mjs final
else
  # Independent synthetic clients share the gateway, each under its IP quota.
  # Only the signing process can read the private key. No tokens on disk or argv.
  loader read.mjs owners
  loader read.mjs reports &
  reports=$!
  pair_readers
  wait "$reports"
fi
loader pressure.mjs
wait "$verification"
for job in migrate local-logins; do
  job_id=$(compose ps --all --quiet "$job")
  [[ $(docker inspect --format '{{.State.Status}} {{.State.ExitCode}}' "$job_id") = 'exited 0' ]]
done
containers=$(compose ps --quiet)
docker inspect --format '{{.Name}} {{.State.OOMKilled}} {{.RestartCount}} {{.State.Running}}' $containers |
  awk -v expected="$containers_expected" '$2!="false" || $3!=0 || $4!="true" {print; bad++} END {exit !(NR==expected && !bad)}'
if (( delivery )); then check_receivers; fi
echo "Verified $expected events and $alerts alerts. No cross-customer markers detected."
if (( measured )); then conclude; fi
