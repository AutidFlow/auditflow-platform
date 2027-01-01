#!/usr/bin/env bash
# Checks order.awk with small topics. No Docker needed.
set -euo pipefail
cd "$(dirname "$0")"
# The expected exit code and numbers, then customer and event of each record.
expect() {
  local code=0 output
  output=$(printf '%s\n' "${@:3}" | sed -E 's/^(\S+) (\S+)$/{"eventId":"\2","customerId":"\1","action":"GET"}/' | awk -f order.awk) || code=$?
  [[ "$code" = "$1" && "$output" = "$2" ]] || { echo "FAIL: expected exit $1 and '$2', got exit $code and '$output' for: ${*:3}" >&2; exit 1; }
}
# Records, unique events, repeated ones, steps back, gaps and unknown events
expect 0 '5 5 0 0 0 0' 'a private-a' 'b private-b' 'a evt-0' 'b evt-0' 'a evt-1'
expect 0 '6 4 2 1 0 0' 'a private-a' 'a evt-0' 'a evt-1' 'a evt-0' 'a evt-1' 'a evt-2'
# Sent only in part before the copy was lost
expect 0 '5 4 1 1 0 0' 'a private-a' 'a evt-0' 'a evt-0' 'a evt-1' 'a evt-2'
expect 1 '3 4 0 0 1 0' 'a private-a' 'a evt-0' 'a evt-2'
expect 1 '4 4 1 1 1 0' 'a private-a' 'a evt-0' 'a evt-2' 'a evt-1'
expect 1 '2 1 0 0 0 1' 'a private-a' 'a private-b'
echo "order.awk finds missing and disordered events."
