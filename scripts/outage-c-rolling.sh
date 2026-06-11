#!/usr/bin/env bash
# Scenario C — rolling core restart (session migration between core nodes).
# Restarts tb-core1, waits for edge session to re-establish, then tb-core2.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

"$REPO_ROOT/scripts/inspect-state.sh" "outage-c:before" || true

for core in tb-core1 tb-core2; do
    mark "outage-c:restart" "$core"
    $COMPOSE restart "$core"
    "$REPO_ROOT/scripts/wait-healthy.sh"
    mark "outage-c:healthy" "$core"
    sleep 30
done

"$REPO_ROOT/scripts/inspect-state.sh" "outage-c:after" || true
echo "settling ${SETTLE_SECONDS:-300}s before verify ..."
sleep "${SETTLE_SECONDS:-300}"
mark "outage-c:settled"
echo "scenario C done — run: make verify"
