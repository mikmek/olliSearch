#!/usr/bin/env bash
set -euo pipefail
# Run on olli-server from an uploaded release directory, using sudo if Docker requires it.
# Existing infrastructure and service configurations are not overwritten.
release_dir=$(cd -- "$(dirname -- "$0")/.." && pwd)
cd "$release_dir"
sha256sum --check SHA256SUMS
release=$(cat release.txt)
[[ "$release" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]+$ ]] || { echo 'Invalid release'; exit 1; }
config=${OLLI_SEARCH_CONFIG:-/srv/olli/config/search/search.conf}
[[ -f "$config" ]] || { echo "Create the external configuration at $config first (see search.conf.example)."; exit 1; }
docker load --input olli-search.tar
docker load --input solr.tar
export OLLI_SEARCH_RELEASE="$release" OLLI_SEARCH_CONFIG="$config"
export OLLI_BIND_ADDRESS=${OLLI_BIND_ADDRESS:-127.0.0.1}
docker compose -f deploy/compose.yaml config --quiet
docker compose -f deploy/compose.yaml up -d --pull never --wait --wait-timeout 180
for attempt in $(seq 1 30); do
  if curl --fail --silent "http://$OLLI_BIND_ADDRESS:8111/health/ready"; then
    printf '\nRelease %s ready. Keep this directory for rollback.\n' "$release"
    exit 0
  fi
  sleep 2
done
echo 'Readiness failed. Inspect logs; no automatic data rollback has been attempted.' >&2
exit 1
