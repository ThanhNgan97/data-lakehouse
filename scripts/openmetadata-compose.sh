#!/usr/bin/env bash
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
workdir="${OPENMETADATA_COMPOSE_DIR:-$HOME/.local/share/lakehouse-openmetadata}"
release=2.1.1-release
base="$workdir/docker-compose-postgres-$release.yml"
compose=(docker compose --project-name lakehouse-openmetadata
  --project-directory "$workdir" --env-file /dev/null
  -f "$base" -f "$repo/docker-compose.openmetadata.yml")

case "${1:-}" in
  up)
    mkdir -p "$workdir"
    docker compose version
    if ! test -f "$base"; then
      curl -fsSL --max-time 60 \
        "https://github.com/open-metadata/OpenMetadata/releases/download/$release/docker-compose-postgres.yml" \
        -o "$base.tmp"
      mv "$base.tmp" "$base"
    fi
    nproc
    free -h
    df -h "$workdir"
    if [[ -n "$(ss -H -ltn 'sport = :8585')" ]] &&
       [[ -z "$("${compose[@]}" ps -q --status running openmetadata-server)" ]]; then
      echo "Port 8585 is already in use by another process" >&2
      exit 1
    fi
    "${compose[@]}" config --format json | python3 -c '
import json, sys
config = json.load(sys.stdin)
bindings = [
    (name, port.get("host_ip"), str(port.get("published")), port.get("target"))
    for name, service in config["services"].items()
    for port in service.get("ports") or []
]
if bindings != [("openmetadata-server", "127.0.0.1", "8585", 8585)]:
    sys.exit(f"Unexpected published ports: {bindings}")
'
    "${compose[@]}" up -d
    ;;
  ps|stop)
    "${compose[@]}" "$1"
    ;;
  *)
    echo "Usage: bash scripts/openmetadata-compose.sh {up|ps|stop}" >&2
    exit 2
    ;;
esac
