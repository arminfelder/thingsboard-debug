#!/usr/bin/env bash
# Create the edge-grpc proxy (edge -> cloud haproxy:7070) with baseline
# ExpressRoute-like latency. Idempotent.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

for i in $(seq 1 30); do
    curl -sf http://localhost:8474/version >/dev/null && break
    sleep 2
done

if ! curl -sf http://localhost:8474/proxies/edge-grpc >/dev/null 2>&1; then
    toxiproxy POST /proxies '{"name":"edge-grpc","listen":"0.0.0.0:7070","upstream":"haproxy:7070","enabled":true}'
    echo "proxy edge-grpc created"
else
    toxiproxy POST /proxies/edge-grpc '{"enabled":true}'
    echo "proxy edge-grpc already exists (enabled)"
fi

# baseline WAN latency, both directions
toxiproxy POST /proxies/edge-grpc/toxics '{"name":"wan-latency-down","type":"latency","stream":"downstream","attributes":{"latency":5,"jitter":2}}' 2>/dev/null || true
toxiproxy POST /proxies/edge-grpc/toxics '{"name":"wan-latency-up","type":"latency","stream":"upstream","attributes":{"latency":5,"jitter":2}}' 2>/dev/null || true
echo "baseline latency toxics in place"
