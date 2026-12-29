# Sourced from the repository root by run.sh and docker/recovery/run.sh, with a
# new name in $project. Both use one isolated synthetic stack.
export MSYS_NO_PATHCONV=1 COMPOSE_DISABLE_ENV_FILE=1 COMPOSE_PARALLEL_LIMIT=2 COMPOSE_BAKE=false COMPOSE_PROGRESS=plain
unset COMPOSE_PROFILES COMPOSE_PROJECT_NAME TENANTS EXTRA_EVENTS PER_TENANT
overlays=(-f docker-compose.yml -f docker/stress/compose.yml -f docker/security/compose.yml -f docker/security/collector.yml)
compose() { docker compose --profile demo -p "$project" "${overlays[@]}" "$@"; }
db() { compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U auditflow "$@"; }
loader() { compose exec -T loader node "$@"; }
kafka() {
  compose exec -T -e KAFKA_HEAP_OPTS=-Xmx96m kafka "/opt/kafka/bin/$1.sh" --bootstrap-server kafka:19092 "${@:2}"
}
source docker/security/collector.sh
source docker/security/recovery.sh
source docker/local-project.sh

finish() {
  local code=$?
  if ((code != 0)); then
    echo "Failed in $project" >&2
    compose ps -a --format '{{.Service}} {{.Status}}' || true
  fi
  compose down --timeout 12 -v --rmi local
  if docker image inspect "$project-runner" >/dev/null 2>&1; then
    docker image rm "$project-runner" >/dev/null
  fi
  exit "$code"
}

assert_isolated() {
  local network ports
  for network in default sources; do
    [[ $(docker network inspect --format '{{.Internal}}' "${project}_$network") == true ]]
  done
  ports=$(compose ps --format '{{.Ports}}')
  [[ "$ports" != *'->'* ]]
}

# Reserve a fresh project. No service here needs a host port or a route out.
start_stack() {
  require_fresh_project "$project"
  trap finish EXIT
  echo "Starting isolated Docker project $project"
  compose build --pull=false loader collector-agent migrate local-logins api-gateway-service ingestion-service enrichment-service alerting-service
  compose up -d --no-build --pull never --wait --wait-timeout 150 loader kafka demo-mysql api-gateway-service s3
  compose run --rm --no-deps -T tls-setup < docker/security/tls.sh
  compose up -d --no-build --pull never --wait --wait-timeout 90 receivers
  assert_isolated
}

# Three customers with a rule each. Two approve both notification channels.
seed_customers() {
  db -q -v tenants=3 < docker/stress/seed.sql
  db -q <<'SQL'
BEGIN;
UPDATE alert_rules SET notification_channels='slack,email';
INSERT INTO alert_rules(rule_id,customer_id,name,event_type,condition_expression,notification_channels)
VALUES ('rule-mysql','load-01','load-01 database','DATABASE_QUERY',
        $$sourceId == 'mysql-load-01' && resource == 'enrolled-orders' && action == 'UPDATE'$$,'slack,email');
INSERT INTO alert_destination_approvals(customer_id, channel, destination_sha256)
SELECT customer_id, channel, encode(sha256(convert_to(
    CASE channel WHEN 'slack' THEN 'https://receivers:8443/' || customer_id
                 ELSE customer_id || '@example.invalid' END,'UTF8')), 'hex')
FROM customers CROSS JOIN (VALUES ('slack'),('email')) AS routes(channel)
WHERE customer_id IN ('load-01','load-02');
COMMIT;
SQL
}
