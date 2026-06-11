"""Minimal ThingsBoard REST client with retry-forever semantics.

Used against both cloud (via haproxy) and edge REST APIs. All write helpers
return the HTTP status code so callers can journal success/failure per write.
"""
import json
import os
import time

import requests

DEFAULT_TIMEOUT = 15


class TbClient:
    def __init__(self, base_url, username, password):
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.token = None
        self.session = requests.Session()

    # --- auth ---------------------------------------------------------
    def login(self, retry_forever=True):
        while True:
            try:
                r = self.session.post(
                    f"{self.base_url}/api/auth/login",
                    json={"username": self.username, "password": self.password},
                    timeout=DEFAULT_TIMEOUT,
                )
                if r.ok:
                    self.token = r.json()["token"]
                    return True
            except requests.RequestException:
                pass
            if not retry_forever:
                return False
            time.sleep(3)

    def _headers(self):
        return {"X-Authorization": f"Bearer {self.token}"}

    def _request(self, method, path, relogin=True, **kwargs):
        """Single attempt; on 401 re-login once. Raises on connection error."""
        if self.token is None:
            self.login()
        r = self.session.request(
            method, f"{self.base_url}{path}", headers=self._headers(),
            timeout=DEFAULT_TIMEOUT, **kwargs,
        )
        if r.status_code == 401 and relogin:
            self.login()
            return self._request(method, path, relogin=False, **kwargs)
        return r

    def get(self, path, **kw):
        return self._request("GET", path, **kw)

    def post(self, path, body=None, **kw):
        return self._request("POST", path, json=body, **kw)

    def delete(self, path, **kw):
        return self._request("DELETE", path, **kw)

    # --- entities ------------------------------------------------------
    def get_or_create_device(self, name, dev_type="default"):
        r = self.get(f"/api/tenant/devices?deviceName={name}")
        if r.ok:
            return r.json()
        r = self.post("/api/device", {"name": name, "type": dev_type})
        r.raise_for_status()
        return r.json()

    def get_device_token(self, device_id):
        r = self.get(f"/api/device/{device_id}/credentials")
        r.raise_for_status()
        return r.json()["credentialsId"]

    def get_or_create_edge(self, name, routing_key, secret, edge_type="default"):
        r = self.get(f"/api/tenant/edges?edgeName={name}")
        if r.ok:
            return r.json()
        r = self.post("/api/edge", {
            "name": name,
            "type": edge_type,
            "routingKey": routing_key,
            "secret": secret,
        })
        r.raise_for_status()
        return r.json()

    def assign_device_to_edge(self, edge_id, device_id):
        r = self.post(f"/api/edge/{edge_id}/device/{device_id}")
        return r.status_code

    # --- telemetry / attributes ----------------------------------------
    def save_shared_attributes(self, device_id, attrs):
        r = self.post(
            f"/api/plugins/telemetry/DEVICE/{device_id}/attributes/SHARED_SCOPE",
            attrs,
        )
        return r.status_code

    def save_timeseries(self, device_id, ts, values):
        r = self.post(
            f"/api/plugins/telemetry/DEVICE/{device_id}/timeseries/ANY",
            {"ts": ts, "values": values},
        )
        return r.status_code

    def get_timeseries(self, device_id, keys, start_ts=0, end_ts=None, limit=200000):
        return self.get_entity_timeseries("DEVICE", device_id, keys, start_ts, end_ts, limit)

    def get_entity_timeseries(self, entity_type, entity_id, keys,
                              start_ts=0, end_ts=None, limit=200000):
        end_ts = end_ts or int(time.time() * 1000)
        r = self.get(
            f"/api/plugins/telemetry/{entity_type}/{entity_id}/values/timeseries"
            f"?keys={keys}&startTs={start_ts}&endTs={end_ts}&limit={limit}&agg=NONE"
        )
        r.raise_for_status()
        return r.json()

    def get_attributes(self, entity_type, entity_id, scope, keys=None):
        path = f"/api/plugins/telemetry/{entity_type}/{entity_id}/values/attributes/{scope}"
        if keys:
            path += f"?keys={keys}"
        r = self.get(path)
        r.raise_for_status()
        return r.json()

    def find_devices_by_text(self, text, page_size=1000):
        r = self.get(f"/api/tenant/devices?pageSize={page_size}&page=0&textSearch={text}")
        r.raise_for_status()
        return r.json().get("data", [])


def env(name, default=None):
    v = os.environ.get(name, default)
    if v is None:
        raise SystemExit(f"missing env var {name}")
    return v


class Journal:
    """Append-only ndjson journal of writes, shared via /state volume."""

    def __init__(self, path):
        self.path = path
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.fh = open(path, "a", buffering=1)

    def record(self, **fields):
        fields.setdefault("wall_ts", int(time.time() * 1000))
        self.fh.write(json.dumps(fields) + "\n")


def cloud_client():
    return TbClient(env("TB_CLOUD_URL"), env("TB_TENANT_USER"), env("TB_TENANT_PASSWORD"))


def edge_client():
    return TbClient(env("TB_EDGE_URL"), env("TB_TENANT_USER"), env("TB_TENANT_PASSWORD"))
