#!/usr/bin/env bash
# Checks which lists series.sh refuses. No Docker needed: with this much free
# space required, an accepted list stops with exit 1 before its first run.
set -euo pipefail
cd "$(dirname "$0")/../.."
# The settings that series.sh knows for one kind of run
settings_of() { sed -n "/^$1=(/,/)\$/p" docker/stress/series.sh | sed "s/^$1=(//; s/)\$//"; }
measured=$(settings_of measured) collector=$(settings_of collector)
[[ "$measured" = *RATE*QUALIFICATION* && "$collector" = *RATE*QUALIFICATION* ]] || { echo 'FAIL: the settings of series.sh were not found' >&2; exit 1; }
unset $measured $collector
folder=$(mktemp -d)
trap 'rm -rf "$folder"' EXIT
fail() { echo "FAIL: $1" >&2; exit 1; }

# The expected exit code, a text of the message, then the lines of the list.
expect() {
  local code=0 output
  printf '%s\n' "${@:3}" > "$folder/list"
  output=$(MIN_FREE_GB=9999 REPEATS=2 bash docker/stress/series.sh "$folder/list" "$folder/results" 2>&1) || code=$?
  [[ "$code" = "$1" && "$output" = *"$2"* ]] || fail "expected exit $1 and '$2', got exit $code and '$output' for: ${*:3}"
}

expect 1 'Only ' 'base: RATE=1000' 'skewed: RATE=1000 LARGEST_PERCENT=40 RECEIVERS="hang=3 refuse=4" DELIVERY=1'
mapfile -t qualification < docker/stress/qualification.list
expect 1 'Only ' "${qualification[@]}"
expect 2 'Unknown setting RATTE=1' 'base: RATTE=1'
# Each kind of run has settings of its own.
expect 1 'Only ' 'rows: COLLECTOR=1 RATE=250 COLLECTOR_POLL_MS=15000 QUALIFICATION=1'
expect 2 'Unknown setting BATCH=500' 'rows: COLLECTOR=1 BATCH=500'
expect 2 'Unknown setting STOP_SECONDS=30' 'base: STOP_SECONDS=30'
expect 2 'Unknown setting COLLECTOR=0' 'base: COLLECTOR=0'
# A measured run discards these, so two configurations would be the same.
for setting in LARGEST=40 PER_TENANT=500 EXTRA_EVENTS=3 PROJECT=p REVISION=r SLACK_WEBHOOKS=x EMAIL_RECIPIENTS=x; do
  expect 2 "Unknown setting $setting" 'even: RATE=1000' "skewed: RATE=1000 $setting"
done

# In a qualification a setting that is still in the shell could change what is run or judged. Only the two
# rules that its user chooses may come from there.
for kind in measured collector; do
  line='build: QUALIFICATION=1'
  if [[ "$kind" = collector ]]; then line+=' COLLECTOR=1'; fi
  for setting in ${!kind}; do
    case $setting in
      COLLECTOR) ;;
      LOSS_RULE | DATABASE_MEMORY_MB) (export "$setting=7"; expect 1 'Only ' "$line") ;;
      # The line itself is no qualification then, but the run would be one.
      QUALIFICATION) (export QUALIFICATION=1; expect 2 'QUALIFICATION' "${line/QUALIFICATION=1/RATE=1000}") ;;
      *) (export "$setting=7"; expect 2 "build is a qualification, so these settings must be in its line and not in the environment: $setting" "$line") ;;
    esac
  done
done
RECEIVERS=hang=3-15 STOP_SECONDS=0 expect 2 'agreed is a qualification, so these settings must be in its line and not in the environment: RECEIVERS' "${qualification[@]}"
STOP_SECONDS=0 expect 2 'collector is a qualification' "${qualification[@]}"
LOSS_RULE=relaxed DATABASE_MEMORY_MB=1536 expect 1 'Only ' "${qualification[@]}"
# What the line sets does not come from the shell, and an empty value is none.
RATE=8000 RECEIVERS= expect 1 'Only ' 'build: QUALIFICATION=1 RATE=5000'
# The plan takes this for 1 too.
STOP_SECONDS=0 expect 2 'build is a qualification' 'build: COLLECTOR=1 QUALIFICATION=01'
# Any other line still takes its settings from both.
RECEIVERS=hang=3-15 expect 1 'Only ' 'build: RATE=1000 QUALIFICATION=0'

# A finished run stays only while its configuration stays the same.
finished() { mkdir -p "$folder/results/base/1"; echo 0 > "$folder/results/base/1/exit"; printf '%s\n' "$@" > "$folder/results/base/1/settings"; }
finished RATE=1000 BATCH=100
expect 1 'base, run 1 is there already' 'base: BATCH=100 RATE=1000'
expect 2 'base, run 1 used other settings' 'base: RATE=8000 BATCH=100'
expect 2 'base, run 1 used other settings' 'base: BATCH=100'
RATE=1000 expect 1 'base, run 1 is there already' 'base: BATCH=100'
RATE=8000 expect 2 'base, run 1 used other settings' 'base: BATCH=100'
# So do the rules that the result depends on, wherever they were set.
finished RATE=1000 LOSS_RULE=strict
LOSS_RULE=strict expect 1 'base, run 1 is there already' 'base: RATE=1000'
LOSS_RULE=relaxed expect 2 'base, run 1 used other settings' 'base: RATE=1000'
rm "$folder/results/base/1/settings"
expect 2 'base, run 1 used other settings' 'base: RATE=1000 BATCH=100'
rm -r "$folder/results"
# A run of the collector knows nothing of these rules, so they do not make it another configuration.
finished COLLECTOR=1 RATE=250
LOSS_RULE=relaxed DATABASE_MEMORY_MB=1536 expect 1 'base, run 1 is there already' 'base: COLLECTOR=1 RATE=250'
rm -r "$folder/results"

# From here on there is a Docker that can start nothing, so that a run begins and ends at once.
mkdir "$folder/bin"
printf '%s\n' '#!/usr/bin/env bash' 'case "$1" in context) echo unix:///nothing ;; compose|build|run) exit 1 ;; esac' > "$folder/bin/docker"
chmod +x "$folder/bin/docker"
begin() {
  code=0
  printf '%s\n' "$1" > "$folder/list"
  PATH="$folder/bin:$PATH" MIN_FREE_GB=0 REPEATS=1 bash docker/stress/series.sh "$folder/list" "$folder/results" > "$folder/output" 2>&1 || code=$?
}
# Refused settings measured nothing, so such a run is no finished one.
begin 'base: TENANTS=5'
[[ "$code" = 2 && "$(cat "$folder/output")" = *'TENANTS must be 16..100'* ]] || fail "refused settings ended with $code"
[[ ! -e "$folder/results/base/1/exit" ]] || fail 'a run with refused settings is kept as a finished one'
begin 'base: TENANTS=16'
[[ -e "$folder/results/base/1/exit" ]] || fail 'a run that failed is not kept'
# The list decides which runner starts. Both leave a trace of their project.
begin 'rows: COLLECTOR=1 RATE=250'
grep -q 'auditflow-collector-' "$folder/results/rows/1/run.log" || fail 'a line with COLLECTOR=1 did not start a run of the collector'
if grep -q 'auditflow-collector-' "$folder/results/base/1/run.log"; then fail 'a measured run started the collector'; fi
echo "series.sh refuses what would not compare."
