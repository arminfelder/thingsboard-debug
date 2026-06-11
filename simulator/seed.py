"""One-shot idempotent provisioning of the test fixture on the cloud.

Creates:
  - edge entity EDGE_NAME with fixed routing key/secret (from env)
  - N_EDGE_DEVICES devices edge-dev-NNN, assigned to the edge
  - N_CLOUD_DEVICES devices cloud-dev-NNN, NOT assigned (background load)
  - "push to edge" node in the root rule chain (default chain does not
    propagate cloud-side telemetry/attribute writes to edges at all)
Saves device ids + access tokens + edge id to /state/devices.json.
"""
import json

from tb_client import cloud_client, env

STATE_FILE = "/state/devices.json"

PUSH_TO_EDGE_TYPE = "org.thingsboard.rule.engine.edge.TbMsgPushToEdgeNode"
# message-type-switch output labels that must reach the edge.
# NOTE: deliberately NOT "Timeseries Updated" — that internal notification
# carries audit-format {"timeseries":[{ts,values}]} which the cloud->edge
# proto conversion mangles into a literal "timeseries" key on the edge
# (JsonConverter.parseWithoutTs treats it as one JSON_V kv). Telemetry must
# flow via device transport ("Post telemetry", flat {"key": value} format).
PUSH_LABELS = ["Post telemetry", "Post attributes", "Attributes Updated",
               "Attributes Deleted"]


def ensure_push_to_edge_node(tb):
    """Add a push-to-edge action node to the root rule chain (idempotent),
    and force its inbound connections to exactly PUSH_LABELS."""
    r = tb.get("/api/ruleChains?pageSize=50&page=0")
    r.raise_for_status()
    root = next(c for c in r.json()["data"] if c.get("root"))
    chain_id = root["id"]["id"]
    r = tb.get(f"/api/ruleChain/{chain_id}/metadata")
    r.raise_for_status()
    meta = r.json()

    switch_idx = next(i for i, n in enumerate(meta["nodes"])
                      if n["type"].endswith("TbMsgTypeSwitchNode"))
    node_idx = next((i for i, n in enumerate(meta["nodes"])
                     if n["type"] == PUSH_TO_EDGE_TYPE), None)
    if node_idx is None:
        meta["nodes"].append({
            "type": PUSH_TO_EDGE_TYPE,
            "name": "push to edge",
            "configuration": {"scope": "SERVER_SCOPE"},
            "configurationVersion": 0,
            "additionalInfo": {"layoutX": 1100, "layoutY": 460},
            "debugSettings": None,
        })
        node_idx = len(meta["nodes"]) - 1

    wanted = [{"fromIndex": switch_idx, "toIndex": node_idx, "type": label}
              for label in PUSH_LABELS]
    others = [c for c in meta["connections"] if c["toIndex"] != node_idx]
    if meta["connections"] != others + wanted:
        meta["connections"] = others + wanted
        r = tb.post("/api/ruleChain/metadata", meta)
        r.raise_for_status()
        print(f"push-to-edge node wired in root rule chain ({chain_id}): "
              f"{PUSH_LABELS}", flush=True)
    else:
        print("push-to-edge node already wired correctly", flush=True)


def main():
    tb = cloud_client()
    print(f"logging in to {tb.base_url} ...", flush=True)
    tb.login()

    ensure_push_to_edge_node(tb)

    edge = tb.get_or_create_edge(
        env("EDGE_NAME"), env("CLOUD_ROUTING_KEY"), env("CLOUD_ROUTING_SECRET")
    )
    edge_id = edge["id"]["id"]
    print(f"edge {env('EDGE_NAME')}: {edge_id}", flush=True)

    state = {"edge_id": edge_id, "edge_devices": [], "cloud_devices": []}

    for i in range(int(env("N_EDGE_DEVICES", "50"))):
        name = f"edge-dev-{i:03d}"
        dev = tb.get_or_create_device(name)
        dev_id = dev["id"]["id"]
        tb.assign_device_to_edge(edge_id, dev_id)
        state["edge_devices"].append(
            {"name": name, "id": dev_id, "token": tb.get_device_token(dev_id)}
        )
        print(f"  {name} -> assigned to edge", flush=True)

    for i in range(int(env("N_CLOUD_DEVICES", "50"))):
        name = f"cloud-dev-{i:03d}"
        dev = tb.get_or_create_device(name)
        dev_id = dev["id"]["id"]
        state["cloud_devices"].append(
            {"name": name, "id": dev_id, "token": tb.get_device_token(dev_id)}
        )

    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)
    print(f"seeded: {len(state['edge_devices'])} edge devices, "
          f"{len(state['cloud_devices'])} cloud devices -> {STATE_FILE}", flush=True)


if __name__ == "__main__":
    main()
