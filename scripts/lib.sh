#!/usr/bin/env bash
# Shared helpers for scenario scripts.
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE="docker compose --env-file $REPO_ROOT/.env -p tbsync \
  -f $REPO_ROOT/compose/docker-compose.cloud.yml \
  -f $REPO_ROOT/compose/docker-compose.edge.yml \
  -f $REPO_ROOT/compose/docker-compose.proxy.yml \
  -f $REPO_ROOT/compose/docker-compose.sim.yml \
  -f $REPO_ROOT/compose/docker-compose.monitoring.yml"

CLOUD_TB_SERVICES="tb-core1 tb-core2 tb-rule-engine1 tb-rule-engine2 tb-mqtt-transport1 tb-mqtt-transport2 tb-http-transport1 tb-http-transport2"
CLOUD_INFRA_SERVICES="kafka valkey zookeeper postgres"

TIMELINE="$REPO_ROOT/state/timeline.ndjson"

mark() {
    mkdir -p "$REPO_ROOT/state"
    echo "{\"wall_ts\": $(date +%s), \"event\": \"$1\", \"detail\": \"${2:-}\"}" >> "$TIMELINE"
    echo ">>> $(date '+%H:%M:%S') $1 ${2:-}"
}

toxiproxy() {
    # toxiproxy <method> <path> [json-body]
    local method=$1 path=$2 body=${3:-}
    if [ -n "$body" ]; then
        curl -sf -X "$method" "http://localhost:8474$path" -d "$body"
    else
        curl -sf -X "$method" "http://localhost:8474$path"
    fi
}
