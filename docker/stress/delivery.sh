# Sourced by measured.sh for DELIVERY=1. Starts the receiver, approves its
# addresses, and collects what it confirmed.
files+=(-f docker/stress/delivery.yml)
verify_options+=(-v delivery=1 -v cooldown="${COOLDOWN_SECONDS:-0}")
containers_expected=$((containers_expected + 1))
export SLACK_WEBHOOKS= EMAIL_RECIPIENTS=

plan_delivery() {
  local lines
  lines=$(compose run --rm --no-deps -T loader node delivery.mjs) || exit 2
  { read -r SLACK_WEBHOOKS; read -r EMAIL_RECIPIENTS || true; read -r unreliable || true; } <<<"$lines"
}

start_receivers() {
  compose run --rm --no-deps -T tls-setup < docker/security/tls.sh >/dev/null
  compose up -d --wait --wait-timeout 90 receivers
}

approve_destinations() {
  db -q -v partial="$(sed 's/=[^,]*//g' <<<"$EMAIL_RECIPIENTS")" < docker/stress/approvals.sql
}

collect_deliveries() {
  db -qtA < docker/stress/alerts.sql > "$results/alerts.txt"
  # After the database, so that every delivery in there has its receipt here.
  compose exec -T receivers node receiver.mjs receipts > "$results/receipts.txt"
  # One more comparison of the clocks has to follow the reading of the database.
  sleep 2
  end_sessions stress-clock
  wait "$clock_job" || true
  # Without samples the run is unfit, and the report says so.
  compose exec -T receivers cat /tmp/clock-samples.txt > "$results/receiver-clock.txt" || true
  for file in alerts receipts receiver-clock; do into_loader "$file.txt" < "$results/$file.txt"; done
}

# Attempts go on during the last checks, so ask once more at the end.
check_receivers() {
  compose exec -T receivers node receiver.mjs check
  echo "No alert reached the wrong receiver or an address without approval."
}
