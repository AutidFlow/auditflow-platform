#!/usr/bin/env bash
# Checks that a measured run leaves everything that its score needs, also if a check fails before the scoring.
# Takes the functions from the runner and puts a loader without Docker in their place. No Docker needed.
set -euo pipefail
cd "$(dirname "$0")"
fail() { echo "FAIL: $1" >&2; exit 1; }
folder=$(mktemp -d)
trap 'rm -rf "$folder"' EXIT

# What report.mjs reads from its folder, without what it writes there.
needed=$(grep -oE "[a-z-]+\.(json|txt)'" report.mjs | tr -d "'" | sort -u | grep -vx result.json)
[[ "$needed" = *run.json* && "$needed" = *stages.txt* ]] || fail 'the files of report.mjs were not found'
for name in $needed; do
  grep -qE "(results/|keep_records .*)$name" measured.sh delivery.sh || fail "the runner does not keep $name"
done

# The auditors fail, which ends the run before the scoring.
code=0
(
  results=$folder delivery=0 diagnose=0 expected=0 alerts=0 unreliable= verdict=0 pause_job= analyze_job= losses_job= held_job=
  loader() { if (( $# == 3 )); then echo "record $3"; elif [[ "$2" = *process.env* ]]; then echo RATE=1; else echo 0; fi; }
  db() { cat >/dev/null; echo '0 0 t'; }
  into_loader() { cat >/dev/null; }
  check_clock() { :; }
  stop_samplers() { :; }
  end_sessions() { :; }
  eval "$(sed -n '/^keep_records() {$/,/^}$/p; /^finish_measurement() {$/,/^}$/p' measured.sh)"
  true & pairs_job=$!
  true & queues_job=$!
  false & auditors_job=$!
  finish_measurement
) </dev/null >/dev/null 2>&1 || code=$?
(( code == 1 )) || fail "a failed check of the auditors ended with $code"
for name in run.json clock-before.json clock-after.json reader.json; do
  [[ "$(cat "$folder/$name" 2>/dev/null)" = "record $name" ]] || fail "a failed check loses $name"
done
[[ -s "$folder/scoring.env" ]] || fail 'a failed check loses the settings'
echo 'A measured run keeps what its score needs.'
