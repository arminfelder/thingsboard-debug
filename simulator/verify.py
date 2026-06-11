"""Verifier: did the edge receive everything the cloud accepted (and vice versa)?

Checks (per edge-dev-* device):
  1. downlink timeseries: journaled 2xx seqTs writes vs values present on edge
  2. downlink shared attribute: final seqAttr on cloud vs edge
  3. entity downlinks: every journaled marker-* device exists on edge
  4. uplink timeseries: journaled seqEdgeTs publishes vs values on cloud
Plus diagnostics: edge sync cursor attrs + downlink stats from cloud.

Writes reports/<ts>-verify.md. Exit 0 = no loss, 1 = loss detected.
"""
import json
import os
import sys
import time

from tb_client import cloud_client, edge_client

STATE_FILE = "/state/devices.json"
CLOUD_JOURNAL = "/state/cloud_journal.ndjson"
EDGE_JOURNAL = "/state/edge_journal.ndjson"
# Ignore writes newer than this — give in-flight messages time to land.
GRACE_MS = int(os.environ.get("VERIFY_GRACE_SEC", "120")) * 1000

EDGE_STATS_KEYS = ("downlinkMsgsAdded,downlinkMsgsPushed,"
                   "downlinkMsgsPermanentlyFailed,downlinkMsgsTmpFailed,downlinkMsgsLag")


def load_journal(path, kind):
    entries = {}
    if not os.path.exists(path):
        return entries
    cutoff = int(time.time() * 1000) - GRACE_MS
    with open(path) as f:
        for line in f:
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                continue
            if e.get("kind") != kind:
                continue
            if not (200 <= e.get("status", -1) < 300):
                continue
            if e["seq"] > cutoff:
                continue
            entries.setdefault(e["device"], set()).add(e["seq"])
    return entries


def load_markers(path):
    markers = []
    if not os.path.exists(path):
        return markers
    cutoff = int(time.time() * 1000) - GRACE_MS
    with open(path) as f:
        for line in f:
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                continue
            if e.get("kind") == "marker" and 200 <= e.get("status", -1) < 300 \
                    and e.get("wall_ts", 0) <= cutoff:
                markers.append(e["device"])
    return markers


def ts_values(tb, device_id, key):
    data = tb.get_timeseries(device_id, key)
    return {int(v["value"]) for v in data.get(key, [])}


def to_ranges(values):
    """Compress a sorted list of ms timestamps into (start, end, count) ranges."""
    ranges = []
    for v in sorted(values):
        if ranges and v - ranges[-1][1] < 30000:
            ranges[-1][1] = v
            ranges[-1][2] += 1
        else:
            ranges.append([v, v, 1])
    return ranges


def fmt_ranges(ranges):
    def f(ms):
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ms / 1000))
    return "\n".join(f"    - {f(a)} .. {f(b)} ({n} msgs)" for a, b, n in ranges)


def main():
    with open(STATE_FILE) as f:
        state = json.load(f)

    cloud = cloud_client()
    cloud.login()
    edge = edge_client()
    edge.login()

    report = [f"# Verify report — {time.strftime('%Y-%m-%d %H:%M:%S')}", ""]
    loss = False

    # 1. downlink timeseries
    journal_ts = load_journal(CLOUD_JOURNAL, "timeseries")
    total_missing_dl = 0
    dl_details = []
    for dev in state["edge_devices"]:
        want = journal_ts.get(dev["name"], set())
        if not want:
            continue
        have = ts_values(edge, dev["id"], "seqTs")
        missing = want - have
        total_missing_dl += len(missing)
        if missing:
            dl_details.append(f"  {dev['name']}: {len(missing)}/{len(want)} missing")
            dl_details.append(fmt_ranges(to_ranges(missing)))
    report.append(f"## 1. Downlink timeseries (cloud REST -> edge)")
    report.append(f"missing on edge: **{total_missing_dl}** "
                  f"(of {sum(len(v) for v in journal_ts.values())} journaled)")
    report.extend(dl_details)
    if total_missing_dl:
        loss = True

    # 2. shared attributes — the load generator rewrites seqAttr every cycle,
    # so cloud/edge reads are never byte-identical while load runs. A device
    # is stuck only if the edge value lags the cloud value by more than the
    # grace window (seq values ARE wall-clock ms, so the diff is the lag).
    report.append("\n## 2. Shared attribute seqAttr (edge lag vs cloud, "
                  f"stuck = > {GRACE_MS} ms)")
    attr_stuck = 0
    for dev in state["edge_devices"]:
        try:
            c = {a["key"]: a["value"] for a in
                 cloud.get_attributes("DEVICE", dev["id"], "SHARED_SCOPE", "seqAttr")}
            e = {a["key"]: a["value"] for a in
                 edge.get_attributes("DEVICE", dev["id"], "SHARED_SCOPE", "seqAttr")}
        except Exception as ex:
            report.append(f"  {dev['name']}: ERROR {ex}")
            continue
        lag = int(c.get("seqAttr", 0)) - int(e.get("seqAttr", 0))
        if lag > GRACE_MS:
            attr_stuck += 1
            report.append(f"  {dev['name']}: cloud={c.get('seqAttr')} "
                          f"edge={e.get('seqAttr')} lag={lag}ms")
    report.append(f"stuck devices: **{attr_stuck}**")
    if attr_stuck:
        loss = True

    # 3. marker devices
    report.append("\n## 3. Marker devices (entity downlinks)")
    markers = load_markers(CLOUD_JOURNAL)
    edge_markers = {d["name"] for d in edge.find_devices_by_text("marker-")}
    missing_markers = [m for m in markers if m not in edge_markers]
    report.append(f"missing on edge: **{len(missing_markers)}** of {len(markers)}")
    for m in missing_markers[:50]:
        report.append(f"  - {m}")
    if missing_markers:
        loss = True

    # 4. uplink timeseries
    report.append("\n## 4. Uplink timeseries (edge MQTT -> cloud)")
    journal_up = load_journal(EDGE_JOURNAL, "edge_timeseries")
    total_missing_ul = 0
    for dev in state["edge_devices"]:
        want = journal_up.get(dev["name"], set())
        if not want:
            continue
        have = ts_values(cloud, dev["id"], "seqEdgeTs")
        missing = want - have
        total_missing_ul += len(missing)
        if missing:
            report.append(f"  {dev['name']}: {len(missing)}/{len(want)} missing")
            report.append(fmt_ranges(to_ranges(missing)))
    report.append(f"missing on cloud: **{total_missing_ul}** "
                  f"(of {sum(len(v) for v in journal_up.values())} journaled)")
    if total_missing_ul:
        loss = True

    # 5. diagnostics
    report.append("\n## 5. Diagnostics")
    try:
        attrs = cloud.get_attributes("EDGE", state["edge_id"], "SERVER_SCOPE")
        cursor = {a["key"]: a["value"] for a in attrs
                  if a["key"] in ("queueStartTs", "queueStartSeqId")}
        report.append(f"edge sync cursor: `{cursor}`")
    except Exception as ex:
        report.append(f"cursor fetch failed: {ex}")
    try:
        stats = cloud.get_entity_timeseries("EDGE", state["edge_id"], EDGE_STATS_KEYS)
    except Exception:
        stats = {}
    if stats:
        for k, vals in stats.items():
            if vals:
                report.append(f"{k}: latest={vals[0]['value']} (n={len(vals)})")

    verdict = "LOSS DETECTED" if loss else "NO LOSS"
    report.insert(1, f"\n**Verdict: {verdict}**\n")
    out = "\n".join(report)
    print(out, flush=True)
    fname = f"/reports/{time.strftime('%Y%m%d-%H%M%S')}-verify.md"
    os.makedirs("/reports", exist_ok=True)
    with open(fname, "w") as f:
        f.write(out + "\n")
    print(f"\nreport written: {fname}", flush=True)
    sys.exit(1 if loss else 0)


if __name__ == "__main__":
    main()
