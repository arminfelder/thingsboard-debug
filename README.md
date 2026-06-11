# tb-edge-sync-test

Reproduction environment for the ThingsBoard cloud ↔ edge sync bug: after a
long cloud downtime (e.g. platform upgrade), the edge reconnects via GRPC but
does not receive the messages that accumulated on the cloud.

Production shape mirrored locally with docker-compose:

```
cloud_net (AKS stand-in)                      edge_net (on-prem stand-in)
┌──────────────────────────────┐   GRPC    ┌────────────────────────────┐
│ 2x tb-core  2x tb-rule-engine│◄──7070────│ toxiproxy (= ExpressRoute) │
│ 2x mqtt/http transport       │           │  tb-edge (monolith)        │
│ kafka 4.0 / valkey / postgres│           │  edge-kafka / edge-postgres│
│ haproxy / web-ui             │           │                            │
└──────────────────────────────┘           └────────────────────────────┘
        prometheus + grafana + kafka-exporter span both networks
```

- Cloud + edge images are built **from source**
  (`CLOUD_SRC_DIR`/`EDGE_SRC_DIR` in `.env`), version 4.3.0 / 4.3.0EDGE.
- The only path between the two networks is **toxiproxy** — WAN cuts are an
  API call, while compose stop/start simulates upgrades.

## Quickstart

```bash
make build      # mvn builds of both source trees -> docker images (slow, once)
make install    # one-time DB schema install (cloud demo data + edge)
make up         # full stack + toxiproxy init + health wait
make seed       # create edge entity + 50 edge devices + 50 cloud devices
make load       # start load generators (journaled writes both directions)
```

UIs: cloud http://localhost:8080 (tenant@thingsboard.org / tenant),
edge http://localhost:18080, grafana http://localhost:3000 (admin/admin),
prometheus http://localhost:9090, toxiproxy API http://localhost:8474.

## Documentation

Full bug analysis and fix documentation:

- [docs/edge-sync-bugs-and-fixes-4.3.md](docs/edge-sync-bugs-and-fixes-4.3.md) — 4.3 (production): analysis, validation, deployment, runbook
- [docs/edge-sync-bugs-and-fixes-master.md](docs/edge-sync-bugs-and-fixes-master.md) — master: rebased fixes, upstream PR guidance

## Scenarios

| Target | What happens | Tests |
|---|---|---|
| `make outage-b` | WAN cut only (toxiproxy disabled), cloud keeps accumulating edge events | cursor race, misordering window, event-check trigger |
| `make outage-a` | full cloud TB stop/start = upgrade simulation (`outage-a-infra` also bounces kafka/valkey/zk) | restart mid-delivery, consumer-group survival |
| `make outage-c` | rolling restart core1 → core2 | session migration between cores |
| `make repro` | B then A: accumulate backlog under cut, restart during backlog delivery | closest to the field report |

`OUTAGE_DURATION` (default 600 s) and `SETTLE_SECONDS` (default 300 s) come
from `.env` or the environment: `OUTAGE_DURATION=1800 make outage-b`.

## Verification

```bash
make verify     # exit 0 = no loss, 1 = loss; report in reports/
make inspect    # snapshot: cursor attrs, edge_event table, kafka groups
```

The load generators journal every write (`state/*.ndjson`). `verify` diffs
journal vs what actually arrived:

1. **Downlink timeseries** — `seqTs` written cloud-side on edge-assigned
   devices vs values readable from the edge REST API (exact, per message).
2. **Shared attributes** — final `seqAttr` cloud vs edge.
3. **Entity downlinks** — every journaled `marker-*` device must exist on edge.
4. **Uplink timeseries** — `seqEdgeTs` published on edge vs cloud values.
5. **Diagnostics** — edge sync cursor (`queueStartTs`/`queueStartSeqId`),
   `edge_event` max seq_id, kafka consumer-group offsets, edge downlink stats.

Root-cause signatures in the report:

| Observation | Suspected cause |
|---|---|
| cursor `queueStartSeqId` jumped past the missing range | offset update race during restart |
| kafka consumer group for `tb_edge_event.notifications.*` gone / reset | group state lost on session migration |
| missing events' created_time just outside cursor − 60 s | misordering compensation window too small |
| `downlinkMsgsLag` > 0 but `downlinkMsgsPushed` flat after reconnect | event check not scheduled after reconnect |

## Java debugger

```bash
make down && make up-debug
```

IntelliJ → Run → Edit Configurations → Remote JVM Debug:

| Service | Port | Sources |
|---|---|---|
| tb-core1 | localhost:5005 | thingsboard_src2 |
| tb-core2 | localhost:5006 | thingsboard_src2 |
| tb-edge  | localhost:5105 | thingsboard-edge |

Interesting breakpoints:

- cloud `EdgeGrpcSession.processEdgeEvents` + the cursor update (~line 608)
- cloud `KafkaEdgeGrpcSession` consumer lifecycle / `cleanUp()`
- cloud `EdgeGrpcService` connect path (`onEdgeConnect`, session maps)
- edge `BaseGrpcClientManager.scheduleReconnect` (~line 176)

## Notes

- ~14 JVMs — budget ≥ 24 GB RAM. Heap via `JAVA_OPTS_CLOUD`/`JAVA_OPTS_EDGE`
  in `.env`.
- The per-edge kafka topic keeps the cloud default
  `retention.bytes=1073741824` — itself a candidate loss path under sustained
  load; watch the kafka-exporter panels in the `Edge Sync Test` dashboard.
- Edge identity is fixed (`CLOUD_ROUTING_KEY`/`SECRET` in `.env`); `seed.py`
  creates the edge entity with exactly these credentials, so the edge
  container can start with static env.
- A baseline `make verify` **without** any outage must report NO LOSS —
  that gates verifier correctness before trusting any scenario result.
