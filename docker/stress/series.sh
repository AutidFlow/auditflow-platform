#!/usr/bin/env bash
# Runs a list of measured configurations one after another and compares the
# saved results. The README next to this file explains the list.
set -euo pipefail
usage() { echo "Usage: [REPEATS=3] bash docker/stress/series.sh <list> <folder>, or series.sh --table <folder>" >&2; exit 2; }
(( $# == 2 )) || usage
export MSYS_NO_PATHCONV=1
list=
if [[ "$1" != --table ]]; then
  [[ -f "$1" ]] || usage
  list=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
  mkdir -p "$2"
fi
[[ -d "$2" ]] || usage
folder=$(cd "$2" && pwd)
cd "$(dirname "$0")/../.."
repeats=${REPEATS:-3} min_free_gb=${MIN_FREE_GB:-25}
[[ "$repeats" =~ ^[1-9][0-9]?$ && "$min_free_gb" =~ ^[0-9]{1,4}$ ]] || { echo "REPEATS must be 1..99 and MIN_FREE_GB a number" >&2; exit 2; }

# What a measured run takes. It discards or sets all others itself, such as LARGEST.
measured=(TENANTS RATE BATCH LARGEST_PERCENT WARMUP_SECONDS MEASURE_SECONDS BURST_RATE BURST_SECONDS AFTER_BURST_SECONDS
  DRAIN_SECONDS INTAKE_COPIES ENRICHMENT_COPIES ALERTING_COPIES GATEWAY_COPIES LIVE_READER DIAGNOSE ANALYZE_AT ANALYZE_TABLES
  PAUSE_STAGE PAUSE_AT PAUSE_SECONDS ACCEPT_LIMIT_MS SCHEDULE_LIMIT_MS SEARCH_LIMIT_MS EMPTY_LIMIT_SECONDS
  CLOCK_LIMIT_MS OWN_DELAY_LIMIT_MS OTHER_CPU_LIMIT_PERCENT DELIVERY DELIVERY_LIMIT_MS COOLDOWN_SECONDS
  RECEIVERS RECEIVER_SLOW_MS RECEIVER_RETRY_AFTER_SECONDS AUDITORS LOSE LOST_SECONDS LOSS_RULE DATABASE_MEMORY_MB
  CUSTOMER_RATE_LIMIT CUSTOMER_BURST QUALIFICATION HOLD_REPORT)
# What a run of the collector takes. A line with COLLECTOR=1 is one.
collector=(COLLECTOR RATE WARMUP_SECONDS MEASURE_SECONDS STOP_SECONDS CATCH_UP_SECONDS DRAIN_SECONDS REFUSED_ROWS HISTORY_ROWS
  COLLECTOR_POLL_MS COLLECTOR_BATCH_SIZE SEARCH_LIMIT_MS CLOCK_LIMIT_MS LATE_LIMIT_MS OTHER_CPU_LIMIT_PERCENT QUALIFICATION)

# Fills settings with the words of a line, and known and runner with what its kind of run takes.
# Quotes keep a value with spaces together.
read_settings() {
  local words setting
  words=$(xargs -n1 printf '%s\n' <<<"$1") || return 1
  settings=() known=("${measured[@]}") runner=(docker/stress/run.sh --measured)
  if grep -qx COLLECTOR=1 <<<"$words"; then known=("${collector[@]}") runner=(docker/stress/collector.sh); fi
  while IFS= read -r setting; do
    [[ -n "$setting" ]] || continue
    # A misspelt setting would silently compare a configuration with itself.
    [[ "$setting" =~ ^([A-Z_]+)=(.*)$ && " ${known[*]} " = *" ${BASH_REMATCH[1]} "* ]] ||
      { echo "Unknown setting $setting" >&2; return 1; }
    settings+=("$setting")
  done <<<"$words"
}

# These two decide what a pass means, so the user of a qualification chooses them in the environment.
open_rules=(LOSS_RULE DATABASE_MEMORY_MB)

# A setting that was left in the shell must not change what a qualification runs or judges. So its line has
# to set everything that is not the default. Takes the name and the settings of a line.
refuse_leftovers() {
  local setting qualification left=()
  read_settings "$2"
  qualification=$(effective "$2" | sed -n 's/^QUALIFICATION=//p')
  # The plan also accepts other ways to write 1.
  [[ "${qualification:-0}" != 0 ]] || return 0
  for setting in "${known[@]}"; do
    [[ -n "${!setting-}" && " ${open_rules[*]} " != *" $setting "* ]] || continue
    grep -q "^$setting=" <<<"$(printf '%s\n' ${settings[@]+"${settings[@]}"})" || left+=("$setting")
  done
  (( ! ${#left[@]} )) || { echo "$1 is a qualification, so these settings must be in its line and not in the environment: ${left[*]}" >&2; return 1; }
}

# The settings of a line together with those of the environment, sorted.
effective() {
  read_settings "$1"
  env ${settings[@]+"${settings[@]}"} bash -c 'for name; do if [[ -n "${!name-}" ]]; then echo "$name=${!name}"; fi; done' _ "${known[@]}" | sort
}

names=() lines=()
if [[ -n "$list" ]]; then
  while IFS= read -r line || [[ -n "$line" ]]; do
    line=${line%$'\r'}
    [[ "$line" =~ ^[[:space:]]*(#|$) ]] && continue
    [[ "$line" =~ ^([a-z0-9][a-z0-9-]*):(.*)$ ]] || { echo "Each line is a name, a colon and settings: $line" >&2; exit 2; }
    name=${BASH_REMATCH[1]} rest=${BASH_REMATCH[2]}
    [[ " ${names[*]-} " != *" $name "* ]] || { echo "$name is in the list twice" >&2; exit 2; }
    read_settings "$rest" || exit 2
    refuse_leftovers "$name" "$rest" || exit 2
    names+=("$name") lines+=("$rest")
  done < "$list"
  (( ${#names[@]} )) || { echo "The list is empty" >&2; exit 2; }
fi

# A finished run is kept only if it belongs to the same configuration.
for i in "${!names[@]}"; do
  for ((n=1; n<=repeats; n++)); do
    results="$folder/${names[i]}/$n"
    [[ -f "$results/exit" ]] || continue
    [[ -f "$results/settings" && "$(sort "$results/settings")" = "$(effective "${lines[i]}")" ]] ||
      { echo "${names[i]}, run $n used other settings. Take another name or folder." >&2; exit 2; }
  done
done

# Every configuration once, then every one again. A slow change of the machine
# then affects all of them and not only the last.
for ((n=1; n<=repeats; n++)); do
  for i in "${!names[@]}"; do
    results="$folder/${names[i]}/$n"
    if [[ -f "$results/exit" ]]; then echo "${names[i]}, run $n is there already"; continue; fi
    free=$(df -Pk "$folder" | awk 'NR==2 {print int($4/1048576)}')
    if (( free < min_free_gb )); then echo "Only $free GB are free, so the series stops here" >&2; exit 1; fi
    mkdir -p "$results"
    rm -f "$results/result.json"
    effective "${lines[i]}" > "$results/settings"
    read_settings "${lines[i]}"
    echo "${names[i]}, run $n of $repeats: ${settings[*]-}"
    code=0
    env ${settings[@]+"${settings[@]}"} RESULTS="$results" bash "${runner[@]}" > "$results/run.log" 2>&1 </dev/null || code=$?
    echo "  exit $code"
    # The settings were refused, so nothing was measured. The other runs would end the same way. Without
    # an exit file the run is not taken for a finished one when the series goes on.
    if (( code == 2 )); then tail -n 3 "$results/run.log" >&2; exit 2; fi
    echo "$code" > "$results/exit"
  done
done

image="auditflow-compare-$$-$RANDOM"
docker build --quiet --tag "$image" docker/stress >/dev/null
trap 'docker rmi "$image" >/dev/null' EXIT
# One line for each run. JSON has no line breaks inside its values.
for file in "$folder"/*/*/exit; do
  [[ -f "$file" ]] || continue
  results=$(dirname "$file")
  printf '%s\t%s\t%s\t' "$(basename "$(dirname "$results")")" "$(basename "$results")" "$(cat "$file")"
  if [[ -s "$results/result.json" ]]; then tr -d '\r\n' < "$results/result.json"; fi
  echo
done | docker run --rm -i --network none "$image" node compare.mjs | tee "$folder/table.txt"
