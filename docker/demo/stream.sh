#!/bin/sh
# A trickle of believable activity, sent through the front door like any other
# source: every few seconds one event for one of the customers that have a
# token, and every fifteenth is something their rules are waiting for.
set -eu
: "${INGESTION_URL:?}" "${AUDIT_INGESTION_TOKENS:?has no customers to send events for}"

# Compose can also be configured for real sources. Never post a demo event
# for an arbitrary tenant from an inherited token list.
demo_tokens=$(printf '%s\n' "$AUDIT_INGESTION_TOKENS" | tr ',' '\n' |
  grep -E '^(helios-payments|northwind-health|orbit-logistics|juniper-legal)=[[:graph:]]+$' || true)
unset AUDIT_INGESTION_TOKENS
if [ -z "$demo_tokens" ]; then
  echo "Demo stream disabled. No demo customers have an ingestion token." >&2
  exit 0
fi

# What people do all day, listed as often as they do it: type|action|resource|query
routine="AUTH_EVENT|LOGIN_SUCCESS|sso|
AUTH_EVENT|LOGIN_SUCCESS|sso|
AUTH_EVENT|LOGIN_FAILURE|sso|
API_CALL|GET /v2/invoices|billing-api|
API_CALL|GET /v2/invoices|billing-api|
API_CALL|POST /v2/refunds|billing-api|
FILE_ACCESS|READ|s3://statements/2026|
DATABASE_QUERY|SELECT|customers_table|SELECT name, plan FROM customers_table WHERE email = 'someone@mail.example'
DATABASE_QUERY|SELECT|customers_table|SELECT count(*) FROM customers_table WHERE country = 'SE'
DATABASE_QUERY|SELECT|payments_ledger|SELECT * FROM payments_ledger WHERE amount > 5000
DATABASE_QUERY|UPDATE|orders|UPDATE orders SET status = 'shipped' WHERE id = 81723
DATABASE_QUERY|DELETE|session_tokens|DELETE FROM session_tokens WHERE user_id = 4711"

# What the seeded rules alert on.
notable="DATA_EXPORT|EXPORT_CSV|customers_table|
PERMISSION_CHANGE|DISABLE_MFA|iam/root|"

# Documentation addresses (RFC 5737): nobody's real one.
people="amara.osei|198.51.100.11
priya.raman|198.51.100.24
tomas.lindqvist|198.51.100.37
mei.tanaka|198.51.100.52
svc-billing|192.0.2.10
svc-reporting|192.0.2.11
contractor-04|203.0.113.77"

sent=0
while :; do
  sent=$((sent + 1))
  if [ $((sent % 15)) -eq 0 ]; then activities=$notable; else activities=$routine; fi
  # One random customer=token, person|address and activity, on a line each.
  {
    IFS='=' read -r customer token
    IFS='|' read -r person address
    IFS='|' read -r type action resource query
  } <<EOT
$(printf '%s\n' "$demo_tokens" | shuf -n 1)
$(echo "$people" | shuf -n 1)
$(echo "$activities" | shuf -n 1)
EOT
  event="{\"eventId\":\"live-$(cat /proc/sys/kernel/random/uuid)\",\"customerId\":\"$customer\",
    \"userId\":\"$person@$customer.example\",\"ipAddress\":\"$address\",
    \"type\":\"$type\",\"action\":\"$action\",\"resource\":\"$resource\"${query:+,\"query\":\"$query\"}}"
  # A refusal is printed and the next event is sent all the same: the platform
  # may be restarting.
  wget -q -T 10 -O /dev/null --header 'Content-Type: application/json' --header "X-Audit-Token: $token" \
    --post-data "$event" "$INGESTION_URL/api/v1/events" || true
  sleep "$(shuf -n 1 -i 2-5)"
done
