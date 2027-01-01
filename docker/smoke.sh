#!/usr/bin/env bash
# Starts the demo from nothing and checks what the images and docker-compose.yml
# promise: confined containers, seeded data, live events, an alert. It has a
# project of its own and removes all of it, so a demo you already have keeps its
# data. The ports are the same ones, though: stop yours first.
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME="auditflow-smoke-$$-$RANDOM" COMPOSE_PROFILES=demo COMPOSE_DISABLE_ENV_FILE=1
unset AUDIT_AUTH_ENABLED COGNITO_ISSUER_URI COGNITO_CLIENT_ID COGNITO_HOSTED_UI_DOMAIN

inside() { docker compose exec -T "$1" sh -c "$2"; }
exists() { [ "$(docker compose exec -T postgres psql -U auditflow -tAc "SELECT EXISTS ($1)")" = t ]; }
answers() { # answers <status> <service> <curl arguments>
  [ "$(inside "$2" "curl -s -o /dev/null -w '%{http_code}' $3")" = "$1" ]
}

# shellcheck disable=SC2016 # expanded in the container
confined() {
  inside "$1" '[ "$(id -u)" -ne 0 ] &&
    grep -Eq "^CapBnd:\s+0+$" /proc/self/status &&
    grep -Eq "^NoNewPrivs:\s+1$" /proc/self/status &&
    grep -Eq "^[^ ]+ / [^ ]+ ro," /proc/mounts'
}
localhost_only() {
  local published
  published=$(docker compose ps --format '{{.Ports}}' | tr ',' '\n' | grep -e '->')
  ! grep -v ' *127\.0\.0\.1:' <<<"$published"
}
loads_once() { docker compose up --detach && docker compose logs demo-seed | grep 'already loaded'; }
survived() {
  local casualties
  casualties=$(docker compose ps --all --quiet |
    xargs docker inspect --format '{{if or .State.OOMKilled .RestartCount}}{{.Name}}{{end}}') &&
    [ -z "$casualties" ]
}

failures=0
check() { # check <what must be true> <command...>
  if "${@:2}" >/dev/null 2>&1; then echo "ok      $1"; else echo "FAILED  $1"; failures=$((failures + 1)); fi
}
eventually() { # the same, for what takes the pipeline a while
  for _ in $(seq 60); do if "${@:2}" >/dev/null 2>&1; then break; fi; sleep 3; done
  check "$@"
}

finish() {
  local status=$?
  if [ "$status" -ne 0 ]; then docker compose logs --tail 40; fi
  docker compose down --volumes --remove-orphans --rmi local --timeout 5 >/dev/null 2>&1
  exit "$status"
}
source docker/local-project.sh
require_fresh_project "$COMPOSE_PROJECT_NAME"
trap finish EXIT

docker compose up --build --detach --quiet-pull

for service in ingestion-service enrichment-service alerting-service api-gateway-service demo-stream; do
  check "$service is not root, cannot become root and cannot change its image" confined "$service"
done
check "every port is published on this machine only" localhost_only
check "ingestion refuses an event without a token" \
  answers 401 ingestion-service "-H 'Content-Type: application/json' -d '{}' http://localhost:8081/api/v1/events"
check "the gateway serves the console" inside api-gateway-service "curl -fsS http://localhost:8080/ | grep 'id=\"root\"'"
# The date that every file in the image has, so a browser may hold the page of an older release with it
check "a browser with the page of an older release gets the new one" \
  answers 200 api-gateway-service "-H 'If-Modified-Since: Thu, 01 Jan 2026 00:00:00 GMT' http://localhost:8080/"
api=http://localhost:8080/api/v1
customer="-H 'X-Customer-Id: helios-payments'"
validate="-H 'Content-Type: application/json' -d '{}' $api/alert-rules/validate"
create="-H 'Content-Type: application/json' -d '{\"name\":\"Smoke check\",\"enabled\":false}' $api/alert-rules"
acting="-H 'X-Customer-Id: platform' -H 'X-Acting-Customer-Id: helios-payments'"
check "the gateway answers for a seeded customer" \
  answers 200 api-gateway-service "$customer $api/stats"
check "customer sessions cannot list other customers" \
  answers 403 api-gateway-service "$customer $api/operator/customers"
check "the default auditor can read a report summary" \
  answers 200 api-gateway-service "$customer $api/reports/SOC2/summary"
check "the default auditor cannot download a report" \
  answers 403 api-gateway-service "$customer $api/reports/SOC2?format=csv"
check "an operator alone cannot validate rules" \
  answers 403 api-gateway-service "$customer -H 'X-Roles: operator' $validate"
check "an analyst can validate rules" \
  answers 200 api-gateway-service "$customer -H 'X-Roles: analyst' $validate"
check "an analyst cannot save a rule" \
  answers 403 api-gateway-service "$customer -H 'X-Roles: analyst' $create"
check "conflicting roles fall back to auditor" \
  answers 403 api-gateway-service "$customer -H 'X-Roles: analyst,admin' $validate"
check "an admin can save a disabled rule" \
  answers 201 api-gateway-service "$customer -H 'X-Roles: admin' $create"
check "operator reads need a reason" \
  answers 400 api-gateway-service "$acting -H 'X-Roles: operator' $api/stats"
check "an operator can read with a reason" \
  answers 200 api-gateway-service "$acting -H 'X-Roles: operator' -H 'X-Acting-Reason: smoke-check' $api/stats"
check "the customer sees the reason" inside api-gateway-service \
  "curl -fsS $customer $api/access-log | grep -F 'smoke-check'"
check "an admin acting as another customer cannot export" \
  answers 403 api-gateway-service "$acting -H 'X-Roles: admin,operator' -H 'X-Acting-Reason: smoke-check' $api/reports/SOC2?format=csv"
check "there is a month of events" \
  exists "SELECT FROM audit_events WHERE occurred_at < now() - interval '25 days'"
eventually "live events reach the database" exists "SELECT FROM audit_events WHERE event_id LIKE 'live-%'"
eventually "their evidence reaches the bucket" inside s3 "find /data/auditflow-events -type f | grep ."
eventually "one of them raises an alert" exists "SELECT FROM alert_history WHERE event_id LIKE 'live-%'"
eventually "the MySQL agent collected a statement" exists "SELECT FROM audit_events WHERE customer_id = 'orbit-logistics' AND resource = 'orders-mysql' AND event_id LIKE 'mysql-%'"
check "starting it again does not load the data again" loads_once
check "nothing has crashed or run out of memory" survived

[ "$failures" -eq 0 ]
