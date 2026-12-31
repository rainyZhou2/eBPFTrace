# SPDX-License-Identifier: Apache-2.0
"""Join independently sealed protocol observations to NCCL callbacks and persisted kernels."""

import base64
import hashlib
import json
from collections import Counter

from etrace_device_facts import _bounds, _collective_key, _event_key, _gpu, _id, _integer, _receipt_time
from etrace_phases import phase_name


def _external(resource):
    return resource["scope"], resource["opaque_id"], _integer(resource["generation"], minimum=1)


def _token(event):
    tokens = [r for r in event.get("resources", []) if r.get("kind") == "cuda_external"]
    if len(tokens) != 1 or tokens[0].get("partial") or tokens[0]["scope"] != event["host_id"] or not tokens[0]["opaque_id"]:
        raise ValueError("ambiguous NCCL launch token")
    return _external(tokens[0])


def _scope(event):
    scope = event["execution_scope"]
    proc = scope["process"]
    boot, host = scope["host_boot_id"], event["host_id"]
    pid = _integer(scope["host_tgid"], 32, 1)
    if (not boot or proc["kind"] != "process" or proc["scope"] != host or proc.get("partial")
            or base64.b64decode(proc["opaque_id"], validate=True) != f"{boot}:{pid}".encode()):
        raise ValueError("invalid NCCL process identity")
    return (boot, pid, _integer(proc["generation"], minimum=1), _integer(scope["namespace_tgid"], 32, 1),
            _integer(scope["pid_namespace"], minimum=1), _gpu(scope["device"], host))


def _descriptor(event):
    c = event["collective"]
    op = c["operation"]
    members = sorted(_integer(i, 32) for i in c["members"])
    if (event.get("contract_revision") != 1 or event["provider"] != "etrace-nccl"
            or c.get("phase_origin") != "nccl_proxy_callback" or c.get("rank_space") != "RANK_LOCAL"
            or op["name"] not in ("AllReduce", "AllGather", "ReduceScatter")
            or c["sequence_namespace"] != "nccl_v5:" + op["name"] or not op["dtype"]
            or not 2 <= len(members) <= 4096 or len(set(members)) != len(members)
            or _integer(c.get("rank", 0), 32) not in members
            or _gpu(c["device"], event["host_id"]) != _scope(event)[-1]
            or c.get("outcome") not in (None, 0, 1, "OUTCOME_UNSPECIFIED", "SATISFIED")):
        raise ValueError("unverified NCCL descriptor")
    return _collective_key(event), members, op, _integer(c["bytes"], minimum=1)


def _kernel(ready, kernel, counts):
    token = _token(ready)
    if (counts[token] != 2 or _token(kernel) != token or kernel["provider"] != "etrace-cupti"
            or kernel["activity"]["activity_kind"] != "cuda_nccl_kernel"
            or _scope(ready) != _scope(kernel) or phase_name(ready["collective"]["phase"]) != "DEVICE_READY"):
        raise ValueError("unbound NCCL device kernel")
    begin = _bounds(kernel)
    end = _bounds({"stamp": kernel["activity"]["end"]})
    bracket = _bounds(ready)
    if not bracket[0] <= begin[0] <= begin[1] <= bracket[1] or begin[1] >= end[0]:
        raise ValueError("NCCL kernel outside callback bounds")
    return begin, end


def _channels(item, pin, rank, start, end):
    channels = item["channels"]
    count = _integer(pin["channels"], 16, 1)
    if (not isinstance(channels, list) or len(channels) != count or count > 256 or not pin["observer"]
            or item["observer"] != pin["observer"] or item["sealed"] is not True or item["sampled"] is not False
            or _integer(item["dropped"]) or {_integer(r["channel"], 16) for r in channels} != set(range(count))):
        raise ValueError("incomplete NCCL protocol witness")
    for row in channels:
        for name in ("begin", "end"):
            _receipt_time(row[name])
            if _integer(row[name]["calibration_epoch"]) != _integer(item[name]["calibration_epoch"]):
                raise ValueError("NCCL channel clock changed")
        if (_integer(row["peer_rank"], 32) != rank or _bounds({"stamp": row["begin"]})[1] > start[0]
                or _bounds({"stamp": row["end"]})[0] < end[1]):
            raise ValueError("channel does not corroborate the entire blocked interval")


class NativeWitnesses:
    def __init__(self, policy, observed):
        self.policy = policy
        self.observed = observed
        self.tokens = Counter(_external(r) for e in observed.values()
                              for r in e.get("resources", []) if r.get("kind") == "cuda_external")
        self.remaining = 32 << 20

    def verify(self, item, peer, done):
        pin = self.policy.get("nccl_witnesses", {}).get(item["evidence_id"])
        if not pin:
            raise ValueError("missing independent NCCL observation pin")
        try:
            return self._verify(item, peer, done, pin)
        except (KeyError, TypeError, AttributeError) as exc:
            raise ValueError("incomplete NCCL observation binding") from exc

    def _verify(self, item, peer, done, pin):
        ready, local, remote = [self.observed[_event_key(item[name])]
                                for name in ("local_ready", "local_kernel", "peer_kernel")]
        if (_event_key(local["id"])[0] != self.policy["source"] or _scope(ready) != _scope(done)
                or _event_key(ready["id"])[0] != _event_key(done["id"])[0]
                or _integer(ready["collective"].get("rank", 0)) != _integer(done["collective"].get("rank", 0))
                or not _descriptor(ready) == _descriptor(done) == _descriptor(peer)):
            raise ValueError("NCCL operation identity changed")
        arrival, finish = _kernel(ready, local, self.tokens)
        upstream, _ = _kernel(peer, remote, self.tokens)
        start = _bounds({"stamp": item["begin"]})
        end = _bounds({"stamp": item["end"]})
        if (arrival[1] > start[0] or end[1] > min(upstream[0], finish[0])
                or not _bounds(done)[0] <= finish[0] <= finish[1] <= _bounds(done)[1]):
            raise ValueError("NCCL interval exceeds verified kernel bounds")
        _channels(item, pin, _integer(peer["collective"].get("rank", 0), 32), start, end)
        records = [peer, done, ready, local, remote]
        body = dict(job_id=self.policy["job_id"], source=self.policy["source"], epoch=_integer(self.policy["epoch"]),
                    observation=item, records=records)
        raw = json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        self.remaining -= len(raw)
        digest = hashlib.sha256(raw).hexdigest()
        if self.remaining < 0 or digest != pin["sha256"]:
            raise ValueError("NCCL witness digest or size conflict")
        return "nccl-wait-v1:" + digest, [_id(record) for record in records]
