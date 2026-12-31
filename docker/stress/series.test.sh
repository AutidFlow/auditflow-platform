#!/usr/bin/env bash
# Checks which lists series.sh refuses. No Docker needed: with this much free
# space required, an accepted list stops with exit 1 before its first run.
set -euo pipefail
cd "$(dirname "$0")/../.."
unset RATE BATCH LARGEST_PERCENT DELIVERY RECEIVERS LOSS_RULE DATABASE_MEMORY_MB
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
# A measured run discards these, so two configurations would be the same.
for setting in LARGEST=40 PER_TENANT=500 EXTRA_EVENTS=3 PROJECT=p REVISION=r SLACK_WEBHOOKS=x EMAIL_RECIPIENTS=x; do
  expect 2 "Unknown setting $setting" 'even: RATE=1000' "skewed: RATE=1000 $setting"
done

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
echo "series.sh refuses what would not compare."
