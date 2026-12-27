# SPDX-License-Identifier: Apache-2.0
"""Strict conversion of one immutable, authorized capture to host-scoped FactBatch JSON."""

import base64
import hashlib
import json
import re


class InvalidCapture(ValueError):
    """Validation messages contain only fixed, public diagnostic strings."""


def require(condition, reason):
    if not condition:
        raise InvalidCapture(reason)


def token(value):
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9._:+-]{1,128}", value), "invalid identifier")
    return value


def number(value, minimum=1, maximum=(1 << 63) - 1):
    require(type(value) is int and minimum <= value <= maximum, "invalid integer")
    return value


def outcome(value):
    require(value in ("SATISFIED", "ERROR", "TIMED_OUT", "CANCELLED"), "invalid outcome")
    return value


def canonical(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(*fields):
    return hashlib.sha256(canonical(fields).encode()).hexdigest()


def identity(kind, scope, value, generation):
    return dict(kind=kind, scope=token(scope), generation=str(number(generation)),
                opaque_id=base64.b64encode(token(value).encode()).decode("ascii"))


class Batch:
    def __init__(self, capture, job, host, cluster):
        require(number(capture["version"]) == 1 and capture["job"] == job and capture["cluster"] == cluster,
                "unsupported version or unauthorized scope")
        self.job, self.host, self.cluster = token(job), token(host), token(cluster)
        self.capture = token(capture["capture_id"])
        self.generation = number(capture["generation"])
        self.clock_error = number(capture["clock_error_ns"], 0)
        self.observed = number(capture["observed_ns"])
        self.snapshot = token(capture["snapshot_ref"])
        self.policy = token(capture["policy_hash"])
        self.start = number(capture["valid_from_ns"])
        self.stop = number(capture["valid_until_ns"], self.start + 1)
        self.events = []
        self.ids = set()
        self.size = 0

    def stamp(self, ns):
        ns = number(ns, self.clock_error + 1, (1 << 63) - 1 - self.clock_error)
        return dict(domain="unix", normalized_ns=str(ns), raw_ns=str(ns),
                    uncertainty_ns=str(self.clock_error), calibration_epoch="1")

    def emit(self, host, key, ns, **payload):
        # Re-exporting an immutable placement for another operation must not consume another index slot.
        origin = self.snapshot if "topology_binding" in payload else self.capture
        source = digest("storage-v1", self.cluster, self.job, token(host), origin, key)
        require(source not in self.ids and len(self.ids) < 16384, "duplicate record or capture budget")
        self.ids.add(source)
        ref = dict(source_instance="storage-" + source, sequence="1")
        event = dict(id=ref, schema_version=1, contract_revision=1, job_id=self.job, host_id=host,
                     provider="etrace-workload" if "workload_phase" in payload else "etrace-storage",
                     capture_ref=origin, stamp=self.stamp(ns), **payload)
        if host == self.host:
            size = len(canonical(event))
            self.size += size + 1
            require(size < 65536 and self.size < (8 << 20) - 256 and len(self.events) < 4096,
                    "fact batch budget exceeded")
            self.events.append(event)
        return ref

    def result(self):
        require(self.events, "no authorized records for this host")
        return dict(batch_id=digest(self.events), events=self.events)
