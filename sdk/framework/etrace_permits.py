# SPDX-License-Identifier: Apache-2.0
"""Convert trusted Linux resource-manager journals into host-scoped FactBatch records.

Use a fresh source instance for each allocator epoch. The manager supplies the
pool manifest separately from its contiguous journal and supplies the earliest
guaranteed lease expiry in the normalized clock. Hand a TLS IngestServiceStub
and a host/job etrace-linux grant to push(). No ordinary SDK socket is trusted.
"""

import base64
import hashlib
import json
import math

from etrace_flight_recorder import _label, _number


def _digest(*values):
    return hashlib.sha256(json.dumps(values, sort_keys=True, separators=(",", ":")).encode()).digest()


def _identity(kind, scope, generation, *fields):
    return dict(kind=kind, scope=scope, generation=_number(generation, minimum=1),
                opaque_id=base64.b64encode(_digest(*fields)).decode("ascii"))


class PermitJournal:
    """Read-only adapter for an independently provisioned permit pool manifest."""

    def __init__(self, *, job, host, instance, pools):
        self._job = _label(job)
        self._host = _label(host)
        self._source = _digest("permits-v1", job, host, _label(instance)).hex()
        if not isinstance(pools, list) or not 1 <= len(pools) <= 4096:
            raise ValueError("invalid permit pool inventory")
        self._pools = {}
        for pool in pools:
            if not isinstance(pool, dict) or pool.keys() != {"pool", "generation", "capacity", "kind"}:
                raise ValueError("invalid permit pool")
            name = _label(pool["pool"])
            capacity = _number(pool["capacity"], minimum=1)
            kind = pool["kind"]
            generation = _number(pool["generation"], minimum=1)
            if capacity > 64 or kind not in ("exclusive_slot", "exclusive_lease") or name in self._pools:
                raise ValueError("ambiguous or unsupported permit pool")
            self._pools[name] = generation, kind, capacity

    def _stamp(self, row, prefix=""):
        ns = _number(row[prefix + "ns"], 63, 1)
        error = _number(row[prefix + "error_ns"], 63)
        if error >= ns or ns + error >= 1 << 63:
            raise ValueError("invalid calibrated time")
        return dict(domain="unix", raw_ns=ns, normalized_ns=ns, uncertainty_ns=error, calibration_epoch=1)

    def _event(self, row):
        common = {"sequence", "pool", "generation", "ns", "error_ns", "action"}
        if not isinstance(row, dict) or len(row) > 20:
            raise ValueError("invalid resource journal entry")
        name = _label(row["pool"])
        generation, kind, capacity = self._pools[name]
        if _number(row["generation"], minimum=1) != generation:
            raise ValueError("stale pool generation")
        stamp = self._stamp(row)
        event = dict(job_id=self._job, host_id=self._host, provider="etrace-linux", schema_version=1,
                     id=dict(source_instance=self._source, sequence=_number(row["sequence"], minimum=1)),
                     stamp=stamp)
        action = row["action"]

        def permit(index):
            if _number(index) >= capacity:
                raise ValueError("unknown permit")
            return _identity(kind, self._job, generation, name, capacity, index)

        if action in ("CREATE", "DESTROY"):
            if row.keys() != common | {"slot"}:
                raise ValueError("invalid lifecycle fields")
            event["lifecycle"] = dict(action=action, resource=permit(row["slot"]))
            return event
        common |= {"actor", "actor_generation"}
        event["actor"] = _identity("permit_holder", self._host, row["actor_generation"], _label(row["actor"]))
        if action in ("ACQUIRE", "RENEW", "RELEASE"):
            common.add("slot")
            event["resources"] = [permit(row["slot"])]
            sync = dict(action="ACQUIRE" if action == "RENEW" else action, outcome="SATISFIED")
            if action == "RENEW":
                sync["matched_operation"] = "permit_renewal"
            if action != "RELEASE" and (kind == "exclusive_lease" or "lease_until_ns" in row):
                common.add("lease_until_ns")
                until = _number(row["lease_until_ns"], 63, 1)
                if until <= stamp["normalized_ns"] + stamp["uncertainty_ns"]:
                    raise ValueError("uncertain lease expiry")
                sync["lease_until_ns"] = until
            if row.keys() != common or (action == "RENEW" and "lease_until_ns" not in sync):
                raise ValueError("invalid ownership fields")
            event["synchronization"] = sync
            return event
        if action not in ("WAIT", "FINISH"):
            raise ValueError("unknown journal action")
        common |= {"wait_id", "mode", "slots"}
        indices = row["slots"]
        if not isinstance(indices, list) or len(indices) != capacity:
            raise ValueError("missing pool alternatives")
        prerequisites = [permit(index) for index in indices]
        if len(set(indices)) != capacity:
            raise ValueError("duplicate pool alternatives")
        mode = row["mode"]
        wait = dict(wait_id=_label(row["wait_id"]), mode=mode, prerequisites=prerequisites,
                    alternatives_complete=True)
        if mode == "QUORUM":
            common.add("quorum")
            wait["quorum"] = _number(row["quorum"], minimum=1)
            if wait["quorum"] > capacity:
                raise ValueError("unattainable quorum")
        elif mode not in ("ANY", "ALL"):
            raise ValueError("unknown predicate")
        if "timeout_ns" in row:
            common.add("timeout_ns")
            wait["timeout_ns"] = _number(row["timeout_ns"], minimum=1)
        if action == "FINISH":
            common |= {"outcome", "end_ns", "end_error_ns"}
            wait.update(outcome=row["outcome"], end=self._stamp(row, "end_"))
            if (row["outcome"] not in ("SATISFIED", "TIMED_OUT", "CANCELLED", "ERROR")
                    or wait["end"]["raw_ns"] < stamp["raw_ns"]):
                raise ValueError("invalid wait outcome")
        if row.keys() != common:
            raise ValueError("invalid wait fields")
        event["wait"] = wait
        return event

    def batch(self, rows):
        if not isinstance(rows, list) or not 1 <= len(rows) <= 4096:
            raise ValueError("invalid resource journal length")
        events = []
        size = 0
        for row in rows:
            try:
                event = self._event(row)
            except (KeyError, TypeError) as exc:
                raise ValueError("invalid resource journal field") from exc
            if events and events[-1]["id"]["sequence"] + 1 != event["id"]["sequence"]:
                raise ValueError("noncontiguous resource journal")
            size += len(json.dumps(event, separators=(",", ":")))
            if size > 8 * 1024 * 1024:
                raise ValueError("resource journal exceeds batch limit")
            events.append(event)
        return dict(batch_id=_digest(events).hex(), events=events)

    def push(self, rows, *, stub, credential, timeout=3.0):
        """Synchronous, one bounded attempt. Replay identical rows after ambiguous delivery."""
        from causality.v1.service_pb2 import FactBatch
        from google.protobuf.json_format import ParseDict

        if type(timeout) not in (int, float) or not 0 < timeout <= 60 or not math.isfinite(timeout):
            raise ValueError("invalid RPC timeout")
        if not isinstance(credential, str) or not credential.isascii() or not credential.isprintable() or not credential:
            raise ValueError("invalid collector credential")
        request = ParseDict(self.batch(rows), FactBatch())
        return stub.PushFacts(request, metadata=(("authorization", "Bearer " + credential),), timeout=timeout)
