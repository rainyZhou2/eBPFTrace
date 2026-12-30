# SPDX-License-Identifier: Apache-2.0
"""Pinned Kubernetes Lease with one atomic quota record per authority."""

from datetime import datetime, timezone
import http.client
import json
import os
from pathlib import Path
import re
import ssl

from .allocation import SECOND, encoded, integer, require, token
from .checks import endpoint, setting
from .grant_store import unique


RECORD = "etrace.io/grant-ledger"
RECEIPT = "etrace.io/grant-stopped"
MAX_RECORD = 192 << 10
ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")


def micro_time(ns):
    value = datetime.fromtimestamp(ns // SECOND, timezone.utc)
    return value.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ns % SECOND // 1000:06d}Z"


class LeaseStore:
    def __init__(self, name, uid):
        host = setting("KUBERNETES_SERVICE_HOST")
        if ":" in host and not host.startswith("["):
            host = "[" + host + "]"
        port = os.getenv("KUBERNETES_SERVICE_PORT") or "443"
        self.address = endpoint(f"https://{host}:{port}")
        self.tls = ssl.create_default_context(cafile=str(ACCOUNT / "ca.crt"))
        self.namespace = (ACCOUNT / "namespace").read_text().strip()
        for component in (name, self.namespace):
            require(re.fullmatch("[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?", component), "invalid lease name")
        self.name = name
        self.uid = token(uid)
        self.path = f"/apis/coordination.k8s.io/v1/namespaces/{self.namespace}/leases/{name}"

    def request(self, data=None):
        bearer = (ACCOUNT / "token").read_text().strip()
        require(bearer and len(bearer) <= 16384 and bearer.isascii() and bearer.isprintable(),
                "invalid service account")
        headers = {"Authorization": "Bearer " + bearer, "Content-Type": "application/json"}
        conn = http.client.HTTPSConnection(*self.address, context=self.tls, timeout=2)
        try:
            conn.request("PUT" if data is not None else "GET", self.path,
                         body=encoded(data) if data is not None else None, headers=headers)
            response = conn.getresponse()
            require(response.status == 200, "Kubernetes lease unavailable or conflicted: " + str(response.status))
            raw = response.read((1 << 20) + 1)
        finally:
            conn.close()
        require(len(raw) <= 1 << 20, "oversize lease response")
        doc = json.loads(raw, object_pairs_hook=unique)
        require(isinstance(doc, dict) and doc.get("kind") == "Lease" and
                doc.get("apiVersion") == "coordination.k8s.io/v1", "unexpected Kubernetes object")
        meta = doc.get("metadata")
        require(isinstance(meta, dict) and meta.get("name") == self.name and meta.get("uid") == self.uid
                and meta.get("namespace") == self.namespace and not meta.get("deletionTimestamp")
                and isinstance(meta.get("resourceVersion"), str) and meta["resourceVersion"],
                "lease identity changed")
        return doc

    def fetch(self, key):
        doc = self.request()
        annotations = doc["metadata"].get("annotations", {})
        require(isinstance(annotations, dict), "invalid lease annotations")
        payload = annotations.get(key)
        if payload is None:
            return doc, None
        require(isinstance(payload, str) and 0 < len(payload) <= MAX_RECORD, "invalid grant record")
        record = json.loads(payload, object_pairs_hook=unique)
        require(isinstance(record, dict), "invalid grant record")
        if key == RECORD:
            spec = doc.get("spec", {})
            require(spec.get("holderIdentity") == record.get("holder") and
                    spec.get("leaseTransitions") == record.get("term") and
                    spec.get("leaseDurationSeconds") == record.get("duration_seconds") and
                    spec.get("renewTime") == micro_time(integer(record.get("pulse_ns"), "pulse")),
                    "inconsistent Lease ownership")
        return doc, record

    def commit(self, doc, key, record):
        payload = encoded(record)
        require(len(payload) <= MAX_RECORD, "authority record full")
        doc["metadata"].setdefault("annotations", {})[key] = payload.decode()
        if key == RECORD:
            spec = doc.setdefault("spec", {})
            spec.update(holderIdentity=record["holder"], leaseTransitions=integer(record["term"], "term", 1, 2**31-1),
                        leaseDurationSeconds=record["duration_seconds"], renewTime=micro_time(record["pulse_ns"]))
        previous = doc["metadata"]["resourceVersion"]
        committed = self.request(doc)
        require(committed["metadata"]["resourceVersion"] != previous and
                committed["metadata"].get("annotations", {}).get(key) == payload.decode(),
                "unconfirmed authority write")
