#!/usr/bin/env bash
# Exercise the actual password gate without publishing a host port.
set +x
set -euo pipefail
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1 COMPOSE_DISABLE_ENV_FILE=1 COMPOSE_PARALLEL_LIMIT=2 COMPOSE_BAKE=false COMPOSE_PROGRESS=plain
unset COMPOSE_PROFILES COMPOSE_PROJECT_NAME GUEST_VERIFIER
project="auditflow-guest-test-$$-$RANDOM-$RANDOM"
compose() { docker compose -p "$project" -f docker/share/demo.yml -f docker/share/compose.yml -f docker/security/guest.yml "$@"; }
source docker/local-project.sh
require_fresh_project "$project"
echo "Starting isolated guest project $project"
# No host password file or values in command arguments.
temporary() { docker run -i --rm --pull never --network none --read-only --cap-drop ALL --entrypoint sh "$@"; }
secret=$(temporary node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e \
  -c "node -p 'require(\"crypto\").randomBytes(24).toString(\"base64url\")'")
[[ ${#secret} == 32 ]]
GUEST_VERIFIER=$(printf '%s\n' "$secret" | temporary nginx:stable-alpine@sha256:83cc137be6094da4a311e2882a048eb15d463ff06250f4c05dd611d27468bdce -c 'mkpasswd -P 0 -m sha512')
export GUEST_VERIFIER
trap 'compose down --timeout 12 -v --rmi local' EXIT
compose build --pull=false
compose up --wait --wait-timeout 180 --no-build --pull never -d gate
[[ $(docker network inspect --format '{{.Internal}}' "${project}_web") == true ]]
ports=$(compose ps --format '{{.Ports}}')
[[ "$ports" != *'->'* ]]
printf '%s' "$secret" | compose run -T --rm --no-deps browser
