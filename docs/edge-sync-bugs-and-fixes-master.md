# ThingsBoard Cloud ↔ Edge Sync Fixes — `master` Edition (Upstream Contribution)

**Targets:** `thingsboard/thingsboard` `master` (4.4.0-SNAPSHOT) and
`thingsboard/thingsboard-edge` `master` (4.4.0EDGE-SNAPSHOT)
**Audience:** preparing upstream pull requests / issues
**Status:** fixes rebased onto both master branches; compile + unit tests pass
**Companion document:** [edge-sync-bugs-and-fixes-4.3.md](edge-sync-bugs-and-fixes-4.3.md) —
full bug analysis, end-to-end reproduction and validation on 4.3 (the version
where the bugs were diagnosed and the fixes proven)

---

## 1. Summary of the defect (Bug A)

> Full mechanism, reproduction setup and measurements: companion document §1–§3 and §5.

When an edge GRPC session is replaced (edge reconnect, or session migration
between core nodes during a rolling update), the per-edge Kafka consumer is
stopped via `QueueConsumerManager.stop()`. The consumer loop is typically
blocked **inside** `processMsgs` at that moment — waiting on the
send-downlink future of a batch the disconnected edge will never acknowledge
(up to minutes of delivery-retry sleeps). `stop()` waits 10 seconds, logs
`Failed to await consumer loop stop`, and **abandons the thread**.

The abandoned consumer keeps heartbeating its Kafka group and retains the
**single partition** of `tb_edge_event.notifications.<tenantId>.<edgeId>`,
starving the consumer of the next session: the edge shows *online*, uplink
works, downlink is dead until the edge process is restarted.

A second, compounding defect on the edge side: the fixed-rate reconnect task
(period `CLOUD_RECONNECT_TIMEOUT`, default 3 s) force-disconnects before each
attempt and is only cancelled once `EdgeConfiguration` arrives. A cloud that
needs more than one period to finish session setup (exactly the situation
above, or simply a large backlog) gets its fresh channel torn down again —
an endless kill–connect–kill loop.

Reproduction evidence (4.3, this repository): `Failed to await consumer loop
stop` at every session migration; after a cloud restart with a ~55 k event
backlog the consumer group showed no member with frozen lag while the edge
logged ~20 reconnect attempts per 3 minutes; recovery only via edge restart.
With the fixes: zero stalls, zero reconnect loop, backlog drained unattended.

## 2. State of `master` (as of June 2026)

The cloud session code was refactored since 4.3 — relevant for reviewers:

- `KafkaEdgeGrpcSession` no longer exists. The per-edge consumer lives in
  `application/.../service/edge/rpc/session/manager/KafkaBasedEdgeGrpcSessionManager`,
  session state in `EdgeSessionState`, the session itself in
  `application/.../service/edge/rpc/session/EdgeGrpcSession`.
- Upstream has added a `ZombieSessionCleanupService` and a `shutdownNow()`
  fallback after consumer-executor termination — evidence that the zombie
  session problem is known. These mitigations help but do not close the gap:
- PRs #15765/#15766 (`fix/edge-kafka-event-loss-during-sync`, merged June
  2026) added an opt-in `readinessCheck` poll gate to `QueueConsumerManager`
  so the per-edge consumer no longer polls (and silently skips) batches while
  the session is syncing. Complementary to this fix — `stop()` was not
  touched. Our branch is rebased on top of it; the two new
  `QueueConsumerManagerTest` files were merged into one suite (readiness-gate
  tests + stop-behaviour tests, 8/8 green) and `stop()` was additionally made
  idempotent.
- **Still present on master:**
  - `QueueConsumerManager.stop()` is unchanged — a loop blocked in processing
    is abandoned after 10 s, and the zombie's Kafka group membership keeps the
    partition until the JVM-level fallbacks eventually fire (or don't, if the
    blocking wait outlives them).
  - `KafkaBasedEdgeGrpcSessionManager.destroy()` does not complete the pending
    send-downlink future before stopping the consumer, so the stop path
    *always* runs into the timeout when delivery is in flight.
- The edge-side reconnect loop in `BaseGrpcClientManager.scheduleReconnect()`
  is unchanged on upstream edge master.

## 3. The changes

### 3.1 Cloud — branch `fix/edge-consumer-lifecycle` (commit on top of `origin/master`)

`common/queue/.../consumer/QueueConsumerManager.java`
- Stop timeout configurable via builder (`stopTimeoutMs`, default unchanged 10 s).
- On stop timeout: `consumerTask.cancel(true)` — interrupt instead of abandon.
  The interrupt propagates into the blocking delivery wait; the loop observes
  the stop flag and exits; the KafkaConsumer releases its group membership.

`application/.../session/manager/KafkaBasedEdgeGrpcSessionManager.java`
- `destroy()` completes the pending send-downlink future as *interrupted* and
  cancels the scheduled retry task **before** `consumer.stop()` — in the
  common case the loop now stops gracefully within the timeout and the
  interrupt is only a safety net.

`common/queue/src/test/.../consumer/QueueConsumerManagerTest.java` (new)

| Test | What it proves |
|---|---|
| `stopShouldCompleteGracefullyWhenConsumerLoopIsIdle` | normal shutdown path unchanged |
| `stopShouldInterruptConsumerLoopThatIsBlockedInProcessing` | the defect: a loop parked in the processor is interrupted, not abandoned; worker thread verifiably released |
| `stopShouldReturnImmediatelyWhenConsumerWasNeverLaunched` | no hang when stop precedes launch |
| `consumerLoopShouldSurviveProcessorFailuresAndKeepPolling` | regression guard for the error-handling path |

### 3.2 Edge — branch `fix/reconnect-grace` (commit on top of `upstream/master`)

`application/.../service/cloud/rpc/BaseGrpcClientManager.java`
- After a reconnect tick has successfully called `connect()`, subsequent ticks
  wait a grace period of **3 reconnect periods** for the server to deliver
  `EdgeConfiguration` (which cancels the task via `onEdgeUpdate()`) before
  force-reconnecting again. Retry behaviour for genuinely failed handshakes
  is preserved — after the grace period the loop resumes.

## 4. Validation

- Both branches **compile** (`mvn -pl application -am install -DskipTests`).
- `QueueConsumerManagerTest`: **4/4 pass** on cloud master.
- **End-to-end validation on master builds** (docker images
  `tb-node:4.4.0-SNAPSHOT` / `tb-edge-node:4.4.0EDGE-SNAPSHOT` built from the
  fix branches, fresh 4.4 schema, this repository's docker environment):
  - baseline (no outage): **NO LOSS** across all checks;
  - rolling core restart (session migration): **NO LOSS**, zero
    `Failed to await consumer loop stop`;
  - full reproduction (10-min WAN cut + 10-min cloud stop, ~50 k backlog):
    backlog **drained unattended**, stable single edge session afterwards,
    zero consumer stalls; only losses were 5 in-flight messages timestamped
    in the exact second of the hard core kill (inherent to non-graceful
    stop) and the Bug B entity events (see below).
  - **Bug B reproduces on master as well**: 21 of 55 marker devices created
    during the outage windows are permanently missing on the edge —
    additional evidence for the separate upstream issue.
- **Unpatched master baseline** (same scenarios, images built from unpatched
  `origin/master` / `upstream/master`):
  - `Failed to await consumer loop stop` fired on **both cores at every
    session migration** (6 occurrences across rolling-restart + full
    reproduction) — the defective stop path executes exactly as on 4.3.
  - The observed runs **recovered without an edge restart**: upstream's
    `ZombieSessionCleanupService` and the executor `shutdownNow()` fallback
    narrow the race, so full downlink starvation on master is
    **probabilistic rather than deterministic**. The vulnerable
    `QueueConsumerManager.stop()` code is identical to 4.3, where the
    permanent-starvation outcome was reproduced (companion document §5);
    the fix closes the window by construction instead of racing it.
  - **Bug B confirmed on unpatched master at scale**: 74 of 87 entity
    (marker) events created during outage windows permanently lost.
- The same validation was previously performed on the 4.3 backports
  (companion document §5), where the unpatched before/after comparison
  including the full wedge (frozen lag, no group member, edge reconnect
  death loop) lives.
- Note: both masters build with **Java 25**
  (local toolchain: `~/jdks/jdk-25.0.3+9`).

## 5. Suggested upstream submission

1. **PR against `thingsboard/thingsboard`** from `fix/edge-consumer-lifecycle`
   (patch: `patches/master/cloud-consumer-lifecycle-fix-master.patch`).
2. **PR against `thingsboard/thingsboard-edge`** from `fix/reconnect-grace`
   (patch: `patches/master/edge-reconnect-grace-fix-master.patch`).
   Cross-reference the two PRs — the production failure mode is their
   interaction.
3. **Separate issue for Bug B** (entity events silently dropped while the edge
   is offline): `BaseEdgeProcessor.doSaveIfEdgeIsOffline()` excludes
   DEVICE/ASSET lifecycle actions (`ADDED`, `ASSIGNED_TO_EDGE`), so a device
   created and assigned to an edge while it is disconnected is never delivered
   — not even after reconnect or edge restart. This needs an upstream decision
   on persistence semantics rather than a mechanical fix; reproduction
   evidence in the companion document §4.
