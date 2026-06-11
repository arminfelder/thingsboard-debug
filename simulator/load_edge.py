"""Edge-side load generator (uplink path).

Publishes MQTT telemetry with a monotonic seqEdgeTs key for every edge-dev-*
device against the edge MQTT transport. QoS 1; journaled on publish so the
verifier can check edge->cloud delivery after outages.
"""
import json
import os
import time

import paho.mqtt.client as mqtt

from tb_client import Journal, env

STATE_FILE = "/state/devices.json"
JOURNAL = Journal("/state/edge_journal.ndjson")


def wait_for_state():
    while not os.path.exists(STATE_FILE):
        print("waiting for seed (/state/devices.json) ...", flush=True)
        time.sleep(5)
    with open(STATE_FILE) as f:
        return json.load(f)


def main():
    state = wait_for_state()
    host = env("TB_EDGE_MQTT_HOST")
    port = int(env("TB_EDGE_MQTT_PORT", "1883"))
    period = float(env("WRITE_PERIOD_SEC", "1.0"))

    clients = []
    for dev in state["edge_devices"]:
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"edge-{dev['name']}")
        c.username_pw_set(dev["token"])
        c.connect_async(host, port)
        c.loop_start()
        clients.append((dev, c))

    print(f"load_edge running: {len(clients)} devices -> {host}:{port}", flush=True)
    while True:
        cycle_start = time.time()
        for dev, c in clients:
            seq = int(time.time() * 1000)
            payload = json.dumps({"ts": seq, "values": {"seqEdgeTs": seq}})
            try:
                info = c.publish("v1/devices/me/telemetry", payload, qos=1)
                ok = info.rc == mqtt.MQTT_ERR_SUCCESS
            except Exception:
                ok = False
            JOURNAL.record(kind="edge_timeseries", device=dev["name"],
                           device_id=dev["id"], seq=seq,
                           status=200 if ok else -1)
        elapsed = time.time() - cycle_start
        time.sleep(max(0.0, period - elapsed))


if __name__ == "__main__":
    main()
