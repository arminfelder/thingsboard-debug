# ThingsBoard 4.3 Cloud ↔ Edge Sync: Bug Analysis and Fixes

**Version:** ThingsBoard CE 4.3.0 / ThingsBoard Edge 4.3.0EDGE, Kafka queue mode
**Audience:** operating/deploying the 4.3 production setup
**Status:** root causes identified; fixes implemented and validated end-to-end in this test environment
**Companion document:** [edge-sync-bugs-and-fixes-master.md](edge-sync-bugs-and-fixes-master.md) — the same fixes rebased onto upstream `master` for contribution

---

## 1. The problem as observed in production

The production setup runs ThingsBoard in Azure AKS and ThingsBoard Edge on an
on-premises Kubernetes cluster, connected via GRPC over an ExpressRoute link.

After a cloud platform update (which causes several minutes of downtime), the
following situation occurs regularly:

- The edge **reconnects** to the cloud and is shown as *online*.
- Messages sent **from the edge to the cloud (uplink) work normally**.
- Messages **from the cloud to the edge (downlink) stop arriving entirely**.
- The Prometheus alert
  `avg by (consumergroup) (kafka_consumergroup_lag{consumergroup=~"tb_edge_event.*"}) > 1000`
  fires and the lag keeps growing.
- The only remedy is to **restart the edge**. After the restart the backlog is
  processed and after roughly ten minutes everything is back to normal.

## 2. Background: how downlink delivery works in Kafka mode

1. **Downlink delivery is entirely cloud-driven.** When an edge connects, the
   cloud creates an `EdgeGrpcSession`; in Kafka queue mode a
   `KafkaEdgeGrpcSession`, which starts a **dedicated Kafka consumer** for the
   per-edge topic `tb_edge_event.notifications.<tenantId>.<edgeId>`. The
   consumer group has the same name as the topic and the topic has a **single
   partition** — exactly one consumer can own it at any time.

2. **The consumer loop blocks while delivering.** Each batch of edge events is
   converted into downlink messages; the loop then waits on a future that only
   completes when the edge acknowledges the batch — or when the retry logic
   gives up (3 attempts, 60-second pause between attempts: the loop can be
   blocked for **minutes**).

3. **The edge has a reconnect loop.** When the connection drops, the edge
   schedules a fixed-rate task (every `CLOUD_RECONNECT_TIMEOUT`, default
   **3 seconds**) that force-disconnects and reconnects. This task is only
   cancelled when the edge receives the `EdgeConfiguration` message from the
   cloud — i.e. when the application-level handshake completes.

## 3. Bug A — zombie Kafka consumer starves downlink delivery after reconnect

This is the bug behind the production symptom.

### 3.1 Mechanism

When an edge session is replaced (edge reconnect, or session migration to the
other `tb-core` node during a rolling update), the cloud destroys the old
session and stops its Kafka consumer:

```java
// QueueConsumerManager.stop() — before the fix
public void stop() {
    stopped = true;
    consumer.unsubscribe();
    try {
        consumerTask.get(10, TimeUnit.SECONDS);
    } catch (InterruptedException | ExecutionException | TimeoutException e) {
        log.error("[{}] Failed to await consumer loop stop", name, e);   // ← gives up
    }
}
```

The consumer loop only checks the `stopped` flag **between** iterations, but
at hand-over time it is almost always **inside** an iteration — blocked on the
delivery future of a batch the now-disconnected edge will never acknowledge
(up to ~2 × 60 s of retry sleeps). The 10-second wait times out, the error
`Failed to await consumer loop stop` is logged, and the thread is simply
**abandoned**: `KafkaEdgeGrpcSession.destroy()` follows with a graceful
`consumerExecutor.shutdown()` which never interrupts a running task.

The abandoned thread is a *zombie consumer*: its KafkaConsumer keeps sending
group heartbeats, so it **retains ownership of the single partition** of the
per-edge topic. The consumer started by the *new* session joins the same
group, gets no partition assigned, and reads nothing. Result: session looks
healthy, edge shows *online*, uplink works (different code path), **downlink
is dead** and consumer-group lag grows — exactly the production picture.

In the reproduction this log line appeared at **every single session
migration**.

### 3.2 The compounding edge-side loop

After a cloud restart with a large backlog, the cloud is slow during session
setup (the old session's destroy stalls in the 10-second wait above, and the
first poll of a large backlog is heavy). If the cloud needs more than
3 seconds to deliver `EdgeConfiguration`, the edge's fixed-rate reconnect task
— which has *not* been cancelled yet — fires again and **tears down the
freshly established channel**:

```
edge:  connect ──► cloud: create session, stop old consumer (stalls 10 s …)
edge:  3 s tick → disconnect(true) + connect  ──► cloud: destroy session (stalls again …)
edge:  3 s tick → disconnect(true) + connect  ──► …
```

Observed: ~20 reconnect attempts per 3 minutes, cloud logging
`edge connected successfully` over and over, consumer group with
`CONSUMER-ID: -` and a frozen lag of 46 000+. The two defects feed each other.

Restarting the edge "fixes" it because a fresh edge process has no leaked
reconnect task and connects exactly once; by then the zombie consumer has
usually died on its own, so the single clean session wins the partition and
drains the backlog (~10 minutes at the observed ~160 events/s).

### 3.3 The fixes (4.3 code)

**Cloud — `QueueConsumerManager.stop()`**
(`common/queue/.../consumer/QueueConsumerManager.java`)

- Stop timeout configurable per consumer (`stopTimeoutMs`, default 10 s).
- On timeout the task is **interrupted** (`consumerTask.cancel(true)`) instead
  of abandoned; the interrupt propagates into the blocking delivery wait, the
  loop exits, and the KafkaConsumer releases its group membership.

**Cloud — `KafkaEdgeGrpcSession`**
(`application/.../edge/rpc/KafkaEdgeGrpcSession.java`)

- `destroy()` first completes the pending send-downlink future as
  *interrupted* (`stopCurrentSendDownlinkMsgsTask(true)`), so in the common
  case the loop unblocks immediately and stops **gracefully** — the interrupt
  above becomes a safety net rather than the norm.
- If the consumer executor still does not terminate within 5 seconds,
  `shutdownNow()` is called as a last resort.

**Edge — `BaseGrpcClientManager.scheduleReconnect()`**
(`application/.../cloud/rpc/BaseGrpcClientManager.java`)

- After a reconnect tick has successfully called `connect()`, subsequent ticks
  wait a **grace period of 3 reconnect periods** (9 s with defaults) for the
  server to deliver `EdgeConfiguration` before force-reconnecting again.

### 3.4 Tests

`common/queue/src/test/java/org/thingsboard/server/queue/common/consumer/QueueConsumerManagerTest.java`
(new, JUnit 5 + Mockito):

| Test | What it proves |
|---|---|
| `stopShouldCompleteGracefullyWhenConsumerLoopIsIdle` | normal shutdown path unchanged |
| `stopShouldInterruptConsumerLoopThatIsBlockedInProcessing` | **the bug**: a loop parked in the processor is interrupted, not abandoned |
| `stopShouldReturnImmediatelyWhenConsumerWasNeverLaunched` | no hang when stop precedes launch |
| `consumerLoopShouldSurviveProcessorFailuresAndKeepPolling` | regression guard for the error-handling path |

## 4. Bug B — entity events are silently dropped while the edge is offline

Independent of Bug A and **not** fixed by an edge restart, because the events
are never persisted at all.

Edge events arriving through the notification path are gated on the edge's
activity state (`BaseEdgeProcessor.saveEdgeEvent`): if the edge is *inactive*,
the event is persisted **only** if `doSaveIfEdgeIsOffline()` allows it. The
allowlist covers actions `TIMESERIES_UPDATED`, `ALARM_*`, `DELETED` and entity
types `RULE_CHAIN`, `USER`, `CUSTOMER`, … — **but not DEVICE or ASSET
lifecycle actions** (`ADDED`, `ASSIGNED_TO_EDGE`). Those are silently dropped
(TRACE-level log only).

Consequence: **a device created and assigned to an edge while that edge is
disconnected never appears on the edge** — nothing stored, nothing to replay.
The same window opens briefly after every cloud update, between the cloud
coming up and the edge session re-establishing.

Reproduction: *every* marker device created during a 10-minute WAN cut was
permanently missing from the edge (20 of 20), while telemetry and attribute
updates from the same window were delivered (they travel via the rule-engine
*push to edge* node, which has no such gate).

**Status: deliberately not patched here.** Widening the allowlist changes
persistence semantics for all installations and belongs upstream. In the
meantime, audit production edges for devices/assets assigned during past
outage windows and re-assign them to trigger fresh events.

## 5. Validation results

All validation in this repository's docker-compose environment (MSA cloud:
2× core, 2× rule engine, Kafka, Valkey; edge monolith; toxiproxy as the
simulated ExpressRoute; journaled load generators + verifier, see `README.md`).

**Scenario C — rolling core restart (session migration) with live load:**

| Metric | Before fix | After fix |
|---|---|---|
| `Failed to await consumer loop stop` | every migration | **0** |
| Verifier verdict | — | **NO LOSS** (0/8 914 downlink, 0/10 entities, 0/14 600 uplink) |

**Full reproduction — 10-min WAN cut, then 10-min full cloud stop, ~55 000 event backlog:**

| Metric | Before fix | After fix |
|---|---|---|
| Consumer after reconnect | no group member, lag frozen at 46–66 k | member present, draining immediately |
| Edge reconnect attempts | ~20 per 3 min (death loop) | 0 after reconnection |
| Backlog drain | only after edge restart | **unattended**, ~160 events/s |
| Downlink loss after full drain | wedged indefinitely | 8 of 59 017 — all in the *exact second* of the hard core kill (in-flight, inherent to non-graceful stop) |
| Entity (marker) loss | n/a | 20 of 55 — **Bug B**, expected, untouched by these fixes |

## 6. Deploying to production

Patches (this repository):

- `patches/cloud-consumer-lifecycle-fix.patch` — ThingsBoard cloud source
  (3 files + 1 new test file), rebuild `tb-node`.
- `patches/edge-reconnect-grace-fix.patch` — ThingsBoard Edge source
  (1 file), rebuild `tb-edge-node`.

Equivalent branches in the source checkouts:
`fix/edge-consumer-lifecycle-4.3` (cloud, off `release-4.3`) and
`fix/reconnect-grace-4.3` (edge, off tag `v4.3`).

Either side alone already improves the situation (the cloud fix removes the
zombie consumer; the edge fix removes the channel-killing loop), but they are
designed to be deployed **together** — the failure mode is their interaction.

## 7. Production runbook (until the fixes are rolled out)

When the alert fires and the edge looks online but receives nothing:

```bash
# 1. Is the downlink consumer alive?
kafka-consumer-groups.sh --bootstrap-server <kafka> --describe \
  --group tb_edge_event.notifications.<tenantId>.<edgeId>
# CONSUMER-ID "-"            → consumer dead/starved  (Bug A)
# member present, lag falls  → just draining, wait it out

# 2. Optional: capture evidence for the upstream report
kubectl exec <tb-core-pod> -- jstack 1 | grep -A20 edge-event-consumer
kubectl logs <tb-core-pod> | grep "Failed to await consumer loop stop"

# 3. Recovery: restart the edge (forces one clean session; backlog drains
#    at roughly 150-200 events/s — size the wait expectation accordingly)
```

Note on the alert: the regex `tb_edge_event*` happens to match but means
"tb_edge_even + zero or more t"; use `tb_edge_event.*`. A sustained lag with
an **active** member is slow drain, not the bug — check membership before
restarting anything.
