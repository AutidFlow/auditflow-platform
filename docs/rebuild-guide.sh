#!/usr/bin/env bash
# Run from any directory. Only the guide inputs enter a network-isolated container.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
worker=$(docker run --rm -d --user node --cap-drop ALL --security-opt no-new-privileges \
  --memory 1g -w /home/node node:22-bookworm-slim sleep 900)
trap 'docker stop -t 1 "$worker" >/dev/null' EXIT
docker exec "$worker" npm install --ignore-scripts --no-audit --no-fund \
  visual-explainer@0.16.0 jsdom@31.3.0 \
  @fontsource-variable/atkinson-hyperlegible-next@5.3.1 \
  @fontsource-variable/atkinson-hyperlegible-mono@5.3.1
docker network disconnect bridge "$worker"
docker exec "$worker" mkdir -p docs .ua
for file in docs/auditflow.src.html docs/build-guide.mjs docs/check-guide.mjs docs/stress-samples.json .ua/knowledge-graph.json; do
  docker cp "$file" "$worker:/home/node/$file"
done
docker exec "$worker" node docs/build-guide.mjs --no-check
docker exec "$worker" node docs/check-guide.mjs
docker cp "$worker:/home/node/docs/auditflow.html" docs/auditflow.html
echo "Built docs/auditflow.html"
