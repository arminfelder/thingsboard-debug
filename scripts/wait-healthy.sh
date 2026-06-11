#!/usr/bin/env bash
# Wait until cloud REST, edge REST, and the edge GRPC session are all up.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

wait_http() {
    local name=$1 url=$2 timeout=${3:-600}
    local start=$SECONDS
    until curl -sf -o /dev/null "$url"; do
        if (( SECONDS - start > timeout )); then
            echo "TIMEOUT waiting for $name ($url)" >&2
            return 1
        fi
        sleep 5
    done
    echo "$name up ($((SECONDS - start))s)"
}

wait_http "cloud REST" "http://localhost:8080/login" 600
wait_http "edge REST" "http://localhost:18080/login" 600

# Edge session: poll cloud REST for edge 'active' attribute.
# Login may 503 while cores are still booting behind haproxy — retry.
TOKEN=""
start=$SECONDS
until [ -n "$TOKEN" ]; do
    TOKEN=$(curl -sf -X POST http://localhost:8080/api/auth/login \
        -H 'Content-Type: application/json' \
        -d "{\"username\":\"${TB_TENANT_USER:-tenant@thingsboard.org}\",\"password\":\"${TB_TENANT_PASSWORD:-tenant}\"}" \
        | python3 -c 'import sys,json;print(json.load(sys.stdin)["token"])' 2>/dev/null || true)
    if [ -z "$TOKEN" ]; then
        if (( SECONDS - start > 600 )); then
            echo "TIMEOUT waiting for cloud login API" >&2
            exit 1
        fi
        sleep 5
    fi
done
echo "cloud login API up ($((SECONDS - start))s)"
EDGE_ID=$(python3 -c 'import json;print(json.load(open("'"$REPO_ROOT"'/state/devices.json"))["edge_id"])' 2>/dev/null || true)
if [ -z "$EDGE_ID" ]; then
    echo "no state/devices.json yet — skipping edge session check"
    exit 0
fi
start=$SECONDS
until curl -sf "http://localhost:8080/api/plugins/telemetry/EDGE/$EDGE_ID/values/attributes/SERVER_SCOPE?keys=active" \
        -H "X-Authorization: Bearer $TOKEN" | grep -q '"value":true'; do
    if (( SECONDS - start > 600 )); then
        echo "TIMEOUT waiting for edge GRPC session (edge 'active' attr)" >&2
        exit 1
    fi
    sleep 5
done
echo "edge GRPC session active ($((SECONDS - start))s)"
