#!/usr/bin/env bash
# Scenario B — WAN cut, cloud stays alive: disable toxiproxy edge-grpc proxy
# for OUTAGE_DURATION seconds. Cloud keeps accumulating edge events the whole
# time (the critical accumulation window for the downlink path).
set -euo pipefail
source "$(dirname "$0")/lib.sh"

DURATION="${OUTAGE_DURATION:-600}"

"$REPO_ROOT/scripts/inspect-state.sh" "outage-b:before" || true
mark "outage-b:cut" "duration=$DURATION"
toxiproxy POST /proxies/edge-grpc '{"enabled":false}' >/dev/null
echo "WAN link cut for ${DURATION}s ..."

sleep "$DURATION"
"$REPO_ROOT/scripts/inspect-state.sh" "outage-b:during" || true

mark "outage-b:restore"
toxiproxy POST /proxies/edge-grpc '{"enabled":true}' >/dev/null
echo "WAN link restored"

"$REPO_ROOT/scripts/wait-healthy.sh"
mark "outage-b:healthy"

echo "settling ${SETTLE_SECONDS:-300}s before verify ..."
sleep "${SETTLE_SECONDS:-300}"
mark "outage-b:settled"
"$REPO_ROOT/scripts/inspect-state.sh" "outage-b:settled" || true
echo "scenario B done — run: make verify"
