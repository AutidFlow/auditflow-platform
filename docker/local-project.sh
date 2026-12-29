# Sourced before a disposable project's cleanup trap is installed.
require_empty_inventory() {
  local entries
  entries=$(docker "$@") || { echo "Docker $1 inventory failed." >&2; return 2; }
  [[ -z "$entries" ]] || { echo 'Docker project already in use.' >&2; return 2; }
}

require_fresh_project() {
  local label="label=com.docker.compose.project=$1" host
  # Keep context inspection and every later Docker command on the same setting.
  if [[ -n ${DOCKER_CONTEXT:-} ]]; then unset DOCKER_HOST; fi
  host=${DOCKER_HOST:-}
  if [[ -z $host ]]; then
    host=$(docker context inspect --format '{{.Endpoints.docker.Host}}') ||
      { echo 'Cannot verify the Docker context.' >&2; return 2; }
  fi
  case "$host" in
    unix:///?*|npipe:////./pipe/?*) ;;
    *) echo 'Use a local Docker engine.' >&2; return 2 ;;
  esac
  require_empty_inventory volume ls -q --filter "$label" &&
    require_empty_inventory ps -aq --filter "$label" &&
    require_empty_inventory network ls -q --filter "$label" &&
    require_empty_inventory image ls -q --filter "reference=$1-*"
}
