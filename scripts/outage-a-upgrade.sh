#!/usr/bin/env bash
# Scenario A — cloud upgrade simulation: stop ALL cloud TB services for
# OUTAGE_DURATION seconds, then restart. With --with-infra also bounces
# kafka/valkey/zookeeper (full cluster upgrade).
set -euo pipefail
source "$(dirname "$0")/lib.sh"

DURATION="${OUTAGE_DURATION:-600}"
WITH_INFRA=false
[ "${1:-}" = "--with-infra" ] && WITH_INFRA=true

"$REPO_ROOT/scripts/inspect-state.sh" "outage-a:before" || true
mark "outage-a:stop" "with_infra=$WITH_INFRA duration=$DURATION"

$COMPOSE stop $CLOUD_TB_SERVICES
if $WITH_INFRA; then
    $COMPOSE stop $CLOUD_INFRA_SERVICES
fi

echo "cloud down for ${DURATION}s ..."
sleep "$DURATION"

mark "outage-a:start"
if $WITH_INFRA; then
    $COMPOSE start $CLOUD_INFRA_SERVICES
    sleep 15
fi
$COMPOSE start $CLOUD_TB_SERVICES

"$REPO_ROOT/scripts/wait-healthy.sh"
mark "outage-a:healthy"
"$REPO_ROOT/scripts/inspect-state.sh" "outage-a:after" || true

echo "settling ${SETTLE_SECONDS:-300}s before verify ..."
sleep "${SETTLE_SECONDS:-300}"
mark "outage-a:settled"
"$REPO_ROOT/scripts/inspect-state.sh" "outage-a:settled" || true
echo "scenario A done — run: make verify"
