#!/usr/bin/env bash
# Exercise each release script against a disposable Docker CLI stub.
set -euo pipefail
cd "$(dirname "$0")/.."
unset DOCKER_CONTEXT DOCKER_HOST TENANTS PER_TENANT EXTRA_EVENTS KEEP_ON_FAILURE
fixture=$(mktemp -d)
trap 'rm -f "$fixture/docker" "$fixture/actions"; rmdir "$fixture"' EXIT
export PATH="$fixture:$PATH" ACTIONS="$fixture/actions"
cat > "$fixture/docker" <<'STUB'
#!/usr/bin/env bash
case "$1 $2" in
  'context inspect')
    if [[ -n ${DOCKER_HOST:-} ]]; then echo "$DOCKER_HOST"; exit 0; fi
    case "${DOCKER_CONTEXT:-}" in
      remote) echo tcp://example.invalid:2376 ;;
      missing) exit 1 ;;
      partial) echo unix:///var/run/docker.sock; exit 1 ;;
      desktop) echo npipe:////./pipe/dockerDesktopLinuxEngine ;;
      *) echo unix:///var/run/docker.sock ;;
    esac ;;
  'volume ls'|'ps -aq'|'network ls'|'image ls')
    case "$SCENARIO" in
      "$1-error") exit 1 ;;
      "$1-occupied") echo existing ;;
    esac ;;
  *) echo "$*" >> "$ACTIONS"; exit 77 ;;
esac
STUB
chmod +x "$fixture/docker"
[[ $(command -v docker) == "$fixture/docker" ]]

refuses() {
  local status=0
  : > "$ACTIONS"
  SCENARIO=$1 bash "$script" >/dev/null 2>&1 || status=$?
  if [[ $status != 2 || -s "$ACTIONS" ]]; then
    echo "$script failed to refuse $1 (exit $status)" >&2
    cat "$ACTIONS" >&2
    exit 1
  fi
}

permits() {
  local status=0
  : > "$ACTIONS"
  SCENARIO=empty bash "$script" >/dev/null 2>&1 || status=$?
  # The stub stops a healthy project at its first run or Compose command.
  if [[ $status != 77 ]] || ! grep -Eq '^(run|compose) ' "$ACTIONS"; then
    echo "$script blocked a fresh local project (exit $status)" >&2
    exit 1
  fi
}

for script in docker/security/run.sh docker/security/guest.sh docker/recovery/run.sh docker/stress/run.sh docker/smoke.sh; do
  for inventory in volume ps network image; do
    refuses "$inventory-error"
    refuses "$inventory-occupied"
  done
  DOCKER_CONTEXT=remote DOCKER_HOST=unix:///var/run/docker.sock refuses remote-context
  DOCKER_CONTEXT=missing refuses unknown-context
  DOCKER_CONTEXT=partial refuses failed-context
  DOCKER_HOST=ssh://example.invalid refuses remote-host
  DOCKER_HOST=npipe:////example.invalid/pipe/docker_engine refuses remote-pipe
  permits
  DOCKER_CONTEXT=desktop DOCKER_HOST=ssh://example.invalid permits
  echo "Passed Docker project checks for $script"
done
