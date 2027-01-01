#!/usr/bin/env bash
# Settings of a measured run that are still in the shell must not change a collector run. Starts nothing.
set -euo pipefail
cd "$(dirname "$0")/../.."
export COMPOSE_DISABLE_ENV_FILE=1 COMPOSE_PROJECT_NAME=collector-settings
run=docker/stress/collector.sh
configuration() {
  docker compose --profile demo -f docker-compose.yml -f docker/stress/compose.yml -f docker/security/compose.yml \
    -f docker/security/collector.yml -f docker/stress/measured.yml -f docker/stress/collector.yml config
}
unset_settings=$(sed -n '/^unset /,/[^\\]$/p' "$run")
[[ -n "$unset_settings" ]] || { echo "No settings are unset in $run" >&2; exit 1; }
settings=$(grep -ohE '\$\{[A-Z_]+' docker/stress/measured.yml | tr -d '${' | sort -u)
# These are the ones that a collector run has too, and what the script sets itself.
own=$(grep -ohE '\$\{[A-Z_]+' docker/stress/collector.yml | tr -d '${' | sort -u)
own+=$'\nPROJECT\nREVISION\nSEARCH_LIMIT_MS'
for setting in $settings; do unset "$setting"; done
expected=$(configuration)

while read -r setting; do
  (
    export "$setting=7"
    eval "$unset_settings"
    [[ "$(configuration)" = "$expected" ]] || { echo "FAIL: $setting of a measured run changes a collector run" >&2; exit 1; }
  )
done < <(grep -vxF "$own" <<<"$settings")

# The collector is measured with the limits that intake ships with.
shipped() { sed -n '/^    tenant-rate-limit:/,/^    [a-z]/p' services/ingestion-service/src/main/resources/application.yml | sed -n "s/^ *$1: //p"; }
for limit in "EVENTS_PER_SECOND $(shipped events-per-second)" "BURST $(shipped burst)"; do
  read -r name value <<<"$limit"
  grep -qE "AUDIT_INGESTION_TENANT_RATE_LIMIT_$name: \"?$value\"?\$" <<<"$expected" ||
    { echo "FAIL: a collector run does not have the shipped limit $name of $value" >&2; exit 1; }
done
echo "A collector run ignores the settings of measured runs and has the shipped limits."
