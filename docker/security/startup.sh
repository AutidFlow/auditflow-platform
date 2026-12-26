# Sourced by run.sh after building this project's images. Keep startup logs
# private, including when a refusal is absent or for the wrong reason.
expect_refusal() {
  local mode=$1 service=$2 scenario=$3 reason=$4 output code=0
  shift 4
  local -a runner
  if [[ "$mode" == bare ]]; then
    # No inherited issuer, profile, enrollment or database settings.
    runner=(docker run --rm --pull never --network none --read-only --tmpfs /tmp
            --cap-drop ALL --security-opt no-new-privileges --memory 512m
            --entrypoint timeout "$project-$service")
  else
    # Use the same restricted service configuration and isolated dependencies
    # as the successful run. Change only the setting under test.
    runner=(compose run --rm --no-deps -T --pull never --entrypoint timeout "$service")
  fi
  output=$("${runner[@]}" -k 5s 90s java -XX:MaxRAMPercentage=50 -XX:+ExitOnOutOfMemoryError \
           -jar /app/app.jar "$@" 2>&1) || code=$?
  if [[ "$code" != 1 || "$output" != *"$reason"* || "$output" == *'Started '*Application* ]]; then
    echo "Unexpected startup result for $service ($scenario, exit $code)" >&2
    return 1
  fi
  ((refusals+=1))
}

startup_refusals() {
  local refusals=0 started=$SECONDS service
  local profile='Disabling gateway authentication requires only the local or guest profile'
  local privilege='invalid database runtime privileges'
  local health='Public health must hide details and components'
  local pool='Unsafe database pool configuration'

  expect_refusal bare api-gateway-service missing-identity 'COGNITO_ISSUER_URI) is not set'
  expect_refusal bare api-gateway-service misspelled-profile "$profile" \
    --spring.profiles.active=locla --audit.auth.enabled=false
  expect_refusal bare api-gateway-service mixed-profiles "$profile" \
    --spring.profiles.active=guest,local --audit.auth.enabled=false
  expect_refusal bare ingestion-service missing-registry 'PostgreSQL source enrollment requires'
  expect_refusal bare ingestion-service misspelled-profile 'Static tokens and audit.ingestion.allow-open' \
    --spring.profiles.active=locla --audit.ingestion.allow-open=true
  expect_refusal bare ingestion-service mixed-profiles 'Incompatible profiles for ingestion' \
    --spring.profiles.active=local,test --audit.ingestion.allow-open=true
  expect_refusal bare ingestion-service open-with-iam 'Invalid synthetic Kafka destination' \
    --spring.profiles.active=local --audit.ingestion.allow-open=true --audit.kafka.msk-iam=true

  # Remove the registry so the signed fixture broker is the only mismatch.
  expect_refusal stack ingestion-service signed-broker 'Local intake requires the synthetic Kafka cluster' \
    --spring.profiles.active=local --audit.ingestion.tokens=acme=synthetic \
    --spring.datasource.url= --spring.datasource.username= --spring.datasource.password=

  for service in api-gateway-service ingestion-service enrichment-service alerting-service; do
    expect_refusal stack "$service" migration-owner "$privilege" \
      --spring.datasource.username=auditflow --spring.datasource.password=auditflow
  done
  expect_refusal stack api-gateway-service wrong-role "$privilege" \
    --spring.datasource.username=demo_alerting --spring.datasource.password=synthetic-alerting
  expect_refusal stack api-gateway-service unmarked-database 'synthetic gateway requires a matching fixture' \
    --spring.profiles.active=local --audit.auth.enabled=false

  expect_refusal stack api-gateway-service auto-commit "$pool" --spring.datasource.hikari.auto-commit=false
  expect_refusal stack enrichment-service init-sql "$pool" '--spring.datasource.hikari.connection-init-sql=SELECT 1'
  expect_refusal stack alerting-service validation-sql "$pool" '--spring.datasource.hikari.connection-test-query=SELECT 1'
  expect_refusal stack ingestion-service init-sql "$pool" '--spring.datasource.hikari.connection-init-sql=SELECT 1'

  expect_refusal stack api-gateway-service health-details "$health" --management.endpoint.health.show-details=always
  expect_refusal stack ingestion-service health-components "$health" --management.endpoint.health.show-components=always
  expect_refusal stack enrichment-service readiness-details "$health" --management.endpoint.health.group.readiness.show-details=always
  expect_refusal stack alerting-service liveness-components "$health" --management.endpoint.health.group.liveness.show-components=always
  [[ $refusals == 22 ]]
  echo "Packaged startup passed $refusals expected refusals in $((SECONDS-started))s."
}

startup_controls() {
  loader startup.mjs
  # All one-off containers exited before the stack started. Require actual
  # runtime connections under each of the four distinct restricted logins.
  [[ $(db -qtA -c "SELECT count(DISTINCT usename) FROM pg_stat_activity
        WHERE datname = current_database()
          AND usename IN ('demo_gateway','demo_ingestion','demo_enrichment','demo_alerting')") == 4 ]]
  echo 'Verified four restricted database logins.'
}
