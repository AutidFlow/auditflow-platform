#!/usr/bin/env bash
# Checks that only a verdict and refused settings keep their exit codes. psql ends with 2 if its connection
# breaks and with 3 after an error in a script. Takes the handlers from both runners. No Docker needed.
set -euo pipefail
cd "$(dirname "$0")"
handler() { sed -n "/^$2() {$/,/^}$/p" "$1"; }

# The runner, its handler, whether the settings were accepted, whether there is a verdict, the code, the expected code.
expect() {
  local code=0 body
  body=$(handler "$1" "$2")
  [[ -n "$body" ]] || { echo "FAIL: $1 has no $2" >&2; exit 1; }
  (
    measured=1 project=test accepted_settings=$3 concluded=$4
    stop_samplers() { :; }
    stop_jobs() { :; }
    compose() { :; }
    # Of the recovery drills, which end a run of the collector.
    if [[ "$2" != finish ]]; then finish() { exit "$?"; }; fi
    eval "$body"
    trap "$2" EXIT
    exit "$5"
  ) >/dev/null 2>&1 || code=$?
  (( code == $6 )) || { echo "FAIL: $1 ended with $code instead of $6 for code $5, settings accepted $3, verdict $4" >&2; exit 1; }
}
for runner in 'run.sh finish' 'collector.sh finish_run'; do
  read -r file name <<<"$runner"
  expect "$file" "$name" 0 0 2 2
  for code in 2 3 4 125 137; do expect "$file" "$name" 1 0 "$code" 1; done
  for code in 0 1; do expect "$file" "$name" 1 0 "$code" "$code"; done
  for code in 0 3 4; do expect "$file" "$name" 1 1 "$code" "$code"; done
done

# Each runner has to set both, in this order and once after their first value.
for file in run.sh collector.sh; do
  grep -qx 'accepted_settings=0 concluded=0' "$file" && grep -qx 'accepted_settings=1' "$file" || { echo "FAIL: $file does not say when its settings were accepted" >&2; exit 1; }
done
grep -qx 'concluded=1' collector.sh && grep -q '^conclude() { concluded=1; exit "$verdict"; }$' measured.sh || { echo 'FAIL: a verdict is not marked as one' >&2; exit 1; }
echo 'Only a verdict and refused settings keep their exit codes.'
