"""Cloud-side load generator.

Three loops:
  1. MQTT telemetry for cloud-dev-* via haproxy:1883 — background load through
     transports + rule engine (not verified, just pressure).
  2. Downlink generators for edge-dev-* (THE BUG PATH):
       - seqTs telemetry via MQTT *on the cloud transport* using the edge
         devices' own tokens (flat {"seqTs": n}, QoS 1, journaled on puback).
         Telemetry must enter through "Post telemetry" — the REST
         /timeseries/ANY path emits audit-format TIMESERIES_UPDATED msgs the
         edge conversion mangles (see seed.py PUSH_LABELS note).
       - seqAttr shared attribute via REST (flat kv propagates fine).
     seq value = wall-clock ms at write time (monotonic, restart-safe).
  3. Entity churn: every MARKER_PERIOD_SEC create device marker-<epoch> and
     assign it to the edge (ENTITY_CREATED downlinks).

Keeps running through outages: failures are journaled with their status and
excluded by the verifier.
"""
import json
import os
import threading
import time

import paho.mqtt.client as mqtt
import requests

from tb_client import Journal, cloud_client, env

STATE_FILE = "/state/devices.json"
JOURNAL = Journal("/state/cloud_journal.ndjson")


def wait_for_state():
    while not os.path.exists(STATE_FILE):
        print("waiting for seed (/state/devices.json) ...", flush=True)
        time.sleep(5)
    with open(STATE_FILE) as f:
        return json.load(f)


def mqtt_loop(devices, host, port):
    clients = []
    for dev in devices:
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=dev["name"])
        c.username_pw_set(dev["token"])
        c.connect_async(host, port)
        c.loop_start()
        clients.append((dev, c))
    n = 0
    period = float(env("WRITE_PERIOD_SEC", "1.0"))
    while True:
        for dev, c in clients:
            try:
                c.publish("v1/devices/me/telemetry",
                          json.dumps({"noise": n, "temp": 20 + n % 10}), qos=0)
            except Exception:
                pass
        n += 1
        time.sleep(period)


def downlink_loop(tb, edge_devices):
    period = float(env("WRITE_PERIOD_SEC", "1.0"))
    host = env("TB_CLOUD_MQTT_HOST")
    port = int(env("TB_CLOUD_MQTT_PORT", "1883"))
    clients = {}
    for dev in edge_devices:
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                        client_id=f"cloudside-{dev['name']}")
        c.username_pw_set(dev["token"])
        c.connect_async(host, port)
        c.loop_start()
        clients[dev["name"]] = c
    while True:
        cycle_start = time.time()
        for dev in edge_devices:
            seq = int(time.time() * 1000)
            try:
                st = tb.save_shared_attributes(dev["id"], {"seqAttr": seq})
            except requests.RequestException:
                st = -1
            JOURNAL.record(kind="shared_attr", device=dev["name"],
                           device_id=dev["id"], seq=seq, status=st)
            seq = int(time.time() * 1000)
            try:
                info = clients[dev["name"]].publish(
                    "v1/devices/me/telemetry", json.dumps({"seqTs": seq}), qos=1)
                info.wait_for_publish(timeout=10)
                st = 200 if info.is_published() else -1
            except (ValueError, RuntimeError):
                st = -1
            JOURNAL.record(kind="timeseries", device=dev["name"],
                           device_id=dev["id"], seq=seq, status=st)
        elapsed = time.time() - cycle_start
        time.sleep(max(0.0, period - elapsed))


def marker_loop(tb, edge_id):
    period = float(env("MARKER_PERIOD_SEC", "30"))
    while True:
        name = f"marker-{int(time.time())}"
        try:
            dev = tb.get_or_create_device(name)
            st = tb.assign_device_to_edge(edge_id, dev["id"]["id"])
        except requests.RequestException:
            st = -1
        JOURNAL.record(kind="marker", device=name, status=st)
        time.sleep(period)


def main():
    state = wait_for_state()
    tb_dl = cloud_client()
    tb_dl.login()
    tb_mk = cloud_client()
    tb_mk.login()

    threads = [
        threading.Thread(target=mqtt_loop, daemon=True, name="mqtt",
                         args=(state["cloud_devices"],
                               env("TB_CLOUD_MQTT_HOST"),
                               int(env("TB_CLOUD_MQTT_PORT", "1883")))),
        threading.Thread(target=downlink_loop, daemon=True, name="downlink",
                         args=(tb_dl, state["edge_devices"])),
        threading.Thread(target=marker_loop, daemon=True, name="marker",
                         args=(tb_mk, state["edge_id"])),
    ]
    for t in threads:
        t.start()
    print(f"load_cloud running: {len(state['cloud_devices'])} mqtt devices, "
          f"{len(state['edge_devices'])} downlink targets", flush=True)
    while True:
        time.sleep(60)


if __name__ == "__main__":
    main()
