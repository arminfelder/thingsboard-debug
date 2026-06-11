#!/usr/bin/env bash
# Snapshot all sync-relevant state: edge cursor attrs, edge_event table,
# per-edge kafka topic + consumer groups. Appends to state/timeline.ndjson
# marker and prints to stdout.
set -uo pipefail
source "$(dirname "$0")/lib.sh"

LABEL="${1:-manual}"
mark "inspect" "$LABEL"

TOKEN=$(curl -sf -X POST http://localhost:8080/api/auth/login \
    -H 'Content-Type: application/json' \
    -d "{\"username\":\"${TB_TENANT_USER:-tenant@thingsboard.org}\",\"password\":\"${TB_TENANT_PASSWORD:-tenant}\"}" \
    | python3 -c 'import sys,json;print(json.load(sys.stdin)["token"])' 2>/dev/null)

EDGE_ID=$(python3 -c 'import json;print(json.load(open("'"$REPO_ROOT"'/state/devices.json"))["edge_id"])' 2>/dev/null)

echo "=== edge sync cursor (SERVER_SCOPE attrs on edge $EDGE_ID) ==="
if [ -n "${TOKEN:-}" ] && [ -n "${EDGE_ID:-}" ]; then
    curl -sf "http://localhost:8080/api/plugins/telemetry/EDGE/$EDGE_ID/values/attributes/SERVER_SCOPE" \
        -H "X-Authorization: Bearer $TOKEN" \
        | python3 -m json.tool || echo "(cloud REST unreachable)"
else
    echo "(cloud down or no seed state)"
fi

echo "=== edge_event table (cloud postgres; only used in postgres queue mode / migration) ==="
$COMPOSE exec -T postgres psql -U postgres -d thingsboard -c \
    "SELECT count(*) AS total, max(seq_id) AS max_seq_id, to_timestamp(max(created_time)/1000) AS latest FROM edge_event;" \
    2>/dev/null || echo "(postgres unreachable)"

echo "=== per-edge kafka topic end offsets (kafka queue mode: the real downlink backlog) ==="
$COMPOSE exec -T kafka /opt/bitnami/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 2>/dev/null | grep edge_event || echo "(kafka unreachable / no edge_event topic)"

echo "=== kafka edge topics ==="
$COMPOSE exec -T kafka /opt/bitnami/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --list 2>/dev/null | grep edge || echo "(no edge topics / kafka unreachable)"

echo "=== kafka consumer groups (edge) ==="
for g in $($COMPOSE exec -T kafka /opt/bitnami/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server localhost:9092 --list 2>/dev/null | grep -i edge); do
    echo "--- group: $g"
    $COMPOSE exec -T kafka /opt/bitnami/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server localhost:9092 --describe --group "$g" 2>/dev/null
done
