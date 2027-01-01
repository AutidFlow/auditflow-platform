#!/usr/bin/env bash
# Recovery drills in one isolated synthetic stack. docs/RECOVERY.md has the
# runbooks. Do not enable shell tracing.
set +x
set -euo pipefail
cd "$(dirname "$0")/../.."
project="auditflow-recovery-$$-$RANDOM-$RANDOM"
source docker/security/stack.sh
overlays+=(-f docker/recovery/compose.yml)
source docker/recovery/drills.sh
start_stack
compose up -d --no-build --pull never --wait --wait-timeout 150 mysql-load-02
loader --test reconcile.test.mjs >/dev/null
seed_customers
enroll_databases
compose up -d --no-build --no-deps --pull never --wait --wait-timeout 150 alerting-service ingestion-service enrichment-service
compose up -d --no-build --no-deps --pull never --wait --wait-timeout 60 collector-tls
collector_start collector-agent mysql-load-01
collector_start collector-load-02 mysql-load-02
assert_isolated

drill_stop
drill_checkpoint
drill_log
drill_set_aside
drill_restore
damaged_records
drill_expiry
drill_zone

observe
loader drill.mjs inject
compose exec -T collector-tls node receivers.mjs proxy-limited
assert_isolated
compose logs --no-color | awk '
  /marker-0[0-9]|actor-0[0-9]|af1_[0-9a-f]{64}|orders AS|not-an-event/ {bad++}
  END {if (bad || !NR) {print "Missing logs or prohibited marker"; exit 1}}'
containers=$(compose ps --quiet)
docker inspect --format '{{.State.OOMKilled}} {{.RestartCount}} {{.State.Running}}' $containers |
  awk '$1!="false" || $2!=0 || $3!="true" {bad++} END {exit !(NR==14 && !bad)}'
echo "Passed. Seven recovery drills and two damaged records. Run time ${SECONDS}s."
