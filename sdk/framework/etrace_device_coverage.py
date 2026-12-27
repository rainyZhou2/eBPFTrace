# SPDX-License-Identifier: Apache-2.0
"""Publish conservative peer arrival candidates. Only the Worker evaluates coverage."""

from __future__ import annotations

import argparse
import errno
import hashlib
import json
import os
import secrets
import socket
import time
from typing import Any

from etrace_phases import phase_name


def _integer(value: Any, bits: int = 64, minimum: int = 0) -> int:
    if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 20:
        value = int(value)
    if type(value) is not int or not minimum <= value < 1 << bits:
        raise ValueError("invalid unsigned field")
    return value


def _gpu(identity, host_id):
    if (identity.get("kind") not in ("gpu", "gpu_partition") or not identity.get("opaque_id")
            or identity.get("scope") != host_id or identity.get("partial", False)):
        raise ValueError("unstable device")
    return dict(kind=identity["kind"], opaque_id=identity["opaque_id"], scope=host_id,
                generation=_integer(identity["generation"], minimum=1), partial=False)


def _id(event):
    instance = event["id"]["source_instance"]
    if not isinstance(instance, str) or not 0 < len(instance.encode()) <= 256:
        raise ValueError("invalid source")
    return dict(source_instance=instance, sequence=_integer(event["id"]["sequence"], minimum=1))


def _bounds(event):
    stamp = event["stamp"]
    at, error = _integer(stamp["normalized_ns"], 63), _integer(stamp["uncertainty_ns"], 63)
    if not stamp["domain"] or not _integer(stamp["calibration_epoch"]) or at + error >= 1 << 63:
        raise ValueError("unbounded clock")
    return at - error, at + error


def _collective_key(event):
    c = event["collective"]
    if not c["group_uuid"] or not c["sequence_namespace"]:
        raise ValueError("unscoped collective")
    return (event["provider"], c["group_uuid"], _integer(c["membership_epoch"], minimum=1),
            c["sequence_namespace"], _integer(c.get("sequence", 0)))


def _candidates(group, host_id, error, physical_devices):
    descriptor = None
    ready, complete = {}, {}
    for event in group:
        c = event["collective"]
        phase = phase_name(c["phase"])
        rank = _integer(c.get("rank", 0), 32)
        members = tuple(sorted(_integer(x, 32) for x in c["members"]))
        op = c["operation"]
        name = op["name"].replace("_", "").lower()
        if (name not in {"allreduce", "allgather", "allgatherbase", "reducescatter", "reducescatterbase"}
                or not 2 <= len(members) <= 4096 or len(set(members)) != len(members) or rank not in members
                or not op["dtype"] or "root" in op or op.get("direction")
                or c.get("outcome") not in (None, "SATISFIED", 1, 0, "OUTCOME_UNSPECIFIED")):
            return
        current = (members, name, op["dtype"], _integer(op["count"]), _integer(c.get("bytes", 0)))
        if descriptor is not None and current != descriptor:
            return
        descriptor = current
        if phase == "DEVICE_READY":
            if rank in ready:
                return
            ready[rank] = event
        if phase == "DEVICE_COMPLETE" and event["host_id"] == host_id:
            if rank in complete or c.get("outcome") not in ("SATISFIED", 1):
                return
            complete[rank] = event
    if not descriptor or set(ready) != set(descriptor[0]):
        return
    times = {rank: _bounds(event) for rank, event in ready.items()}
    latest = max(t[0] for t in times.values())
    contributors = sorted(rank for rank, (_, hi) in times.items() if hi >= latest)
    for rank, done in sorted(complete.items()):
        local = ready[rank]
        device = _gpu(done["collective"]["device"], host_id)
        if local["host_id"] != host_id or _gpu(local["collective"]["device"], host_id) != device:
            continue
        parent = device
        if device["kind"] == "gpu_partition":
            parent = _gpu(physical_devices[device["opaque_id"]], host_id)
            if parent["kind"] != "gpu":
                continue
        end_lo, end_hi = _bounds(done)
        lo, hi = times[rank][1] + error, min(latest, end_lo) - error
        if latest > end_hi or lo >= hi or lo < 0:
            continue
        for peer in contributors:
            upstream = ready[peer]
            if upstream["host_id"] == host_id and _gpu(upstream["collective"]["device"], host_id) in (device, parent):
                continue
            yield lo, hi, device, parent, _id(upstream), _id(done)


def compute_verified_device_stalls(
    events: list[dict[str, Any]], host_id: str, job_id: str, *,
    source_instance: str | None = None, uncertainty_ns: int = 0,
    physical_devices: dict[str, dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Compatibility entry point returning only nonempty candidate intervals."""
    if not host_id or not job_id or len(events) > 50000:
        return []
    groups, seen = {}, {}
    instance = source_instance or secrets.token_hex(16)
    out = []
    try:
        error = _integer(uncertainty_ns, 63)
        for event in events:
            if event.get("job_id", job_id) != job_id:
                continue
            if "gap" in event:
                return []
            if "collective" not in event or event.get("job_id") != job_id:
                continue
            event_id = _id(event)
            key = event_id["source_instance"], event_id["sequence"]
            if key in seen:
                if event != seen[key]:
                    return []
                continue
            seen[key] = event
            groups.setdefault(_collective_key(event), []).append(event)

        def stamp(ns):
            return dict(domain="unix", raw_ns=ns, normalized_ns=ns, uncertainty_ns=error, calibration_epoch=1)

        for _, group in sorted(groups.items()):
            for lo, hi, device, parent, peer, done in _candidates(group, host_id, error, physical_devices or {}):
                if len(out) >= 50000:
                    return []
                out.append(dict(schema_version=1, provider="etrace-device-coverage", host_id=host_id,
                                job_id=job_id, id=dict(source_instance=instance, sequence=len(out) + 1),
                                stamp=stamp(lo), resources=[device],
                                device_stall=dict(device=device, physical_device=parent, upstream_phase=peer,
                                                  blocked_phase=done, end=stamp(hi), activity_coverage_complete=False)))
    except (ValueError, TypeError, AttributeError, KeyError):
        return []
    return out


def coverage_manifests(activities, *, job_id, host_id, device, source, attestor, epoch,
                       first_seq, last_seq, event_count, opened, closed, watermark,
                       classes, sampled, dropped, exclusive):
    """Encode one dedicated stream using producer counters and a post-flush watermark."""
    scope = _gpu(device, host_id)
    first_seq = _integer(first_seq, minimum=1)
    last_seq, count = _integer(last_seq), _integer(event_count)
    if (not all(isinstance(s, str) and 0 < len(s.encode()) <= 256 for s in (source, attestor, host_id, job_id))
            or source == attestor or scope["kind"] != "gpu" or len(activities) != count or count > 50000
            or last_seq != first_seq - 1 + count or type(sampled) is not bool or type(exclusive) is not bool
            or not isinstance(classes, (list, tuple)) or len(classes) > 32
            or any(not isinstance(s, str) or not 0 < len(s) <= 64 for s in classes)):
        raise ValueError("invalid stream identity or producer counters")
    for stamp in (opened, closed, watermark):
        _integer(stamp["raw_ns"])
        _bounds(dict(stamp=stamp))
    if not int(opened["normalized_ns"]) <= int(watermark["normalized_ns"]) <= int(closed["normalized_ns"]):
        raise ValueError("invalid coverage window")
    digest = hashlib.sha256()

    def field(value):
        data = str(value).encode()
        digest.update(str(len(data)).encode() + b":" + data)

    for i, event in enumerate(activities, first_seq):
        if (_id(event) != dict(source_instance=source, sequence=i) or event["provider"] != "etrace-cupti"
                or event["job_id"] != job_id or event["host_id"] != host_id
                or not any(_gpu(r, host_id) == scope for r in event["resources"] if r.get("kind") == "gpu")):
            raise ValueError("activity stream mismatch")
        field(source)
        field(i)
        field(event["activity"]["activity_kind"])
        for stamp in (event["stamp"], event["activity"]["end"]):
            field(stamp["domain"])
            field(_integer(stamp["raw_ns"]))

    envelope = dict(schema_version=1, contract_revision=1, provider="etrace-device-coverage",
                    job_id=job_id, host_id=host_id, resources=[scope])
    header = dict(source=source, epoch=_integer(epoch, minimum=1), scope=scope, first_seq=first_seq,
                  classes=list(classes), sampled=sampled, dropped=_integer(dropped), exclusive=exclusive)
    begin = dict(**envelope, id=dict(source_instance=attestor, sequence=1), stamp=dict(opened),
                 coverage_manifest=dict(**header, close_kind="OPEN"))
    end = dict(**envelope, id=dict(source_instance=attestor, sequence=2), stamp=dict(closed),
               coverage_manifest=dict(**header, close_kind="NATURAL_COMPLETION", last_seq=last_seq,
                                      event_count=count, watermark=dict(watermark), digest=digest.hexdigest()))
    return [begin, end]


class TrustedStallPublisher:
    """Datagram publisher for the agent's privileged `trusted_stall_socket`."""

    def __init__(self, socket_path: str) -> None:
        if not socket_path or not socket_path.startswith("/"):
            raise ValueError("trusted_stall_socket must be an absolute path")
        self._path = socket_path
        self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self._sock.setblocking(False)
        try:
            self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4 * 1024 * 1024)
        except OSError:
            pass

    def close(self) -> None:
        self._sock.close()

    def __enter__(self) -> TrustedStallPublisher:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def publish(self, stalls: list[dict[str, Any]]) -> int:
        sent = 0
        for ev in stalls:
            payload = json.dumps(ev, separators=(",", ":")).encode("utf-8")
            if len(payload) > 65536:
                raise ValueError("DeviceStall datagram exceeds 65536 bytes")
            for attempt in range(33):
                try:
                    self._sock.sendto(payload, self._path)
                    sent += 1
                    break
                except OSError as exc:
                    if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.ENOBUFS) and attempt < 32:
                        time.sleep(0.0002)
                        continue
                    raise
        return sent


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish eTrace peer arrival candidates")
    parser.add_argument("--input", required=True, help="JSON/JSONL file of captured window events")
    parser.add_argument("--socket", required=True, help="Agent trusted_stall_socket path")
    parser.add_argument("--host-id", default=os.environ.get("ETRACE_HOST_ID", ""))
    parser.add_argument("--job-id", default=os.environ.get("ETRACE_JOB_ID", ""))
    parser.add_argument("--uncertainty-ns", type=int, default=int(os.environ.get("ETRACE_CLOCK_ERROR_NS", "0")))
    args = parser.parse_args(argv)

    with open(args.input, "r", encoding="utf-8") as fh:
        raw = fh.read().strip()
    if not raw:
        return 0
    if raw.startswith("["):
        events = json.loads(raw)
    else:
        events = [json.loads(line) for line in raw.splitlines() if line.strip()]

    stalls = compute_verified_device_stalls(
        events, args.host_id, args.job_id, uncertainty_ns=args.uncertainty_ns
    )
    with TrustedStallPublisher(args.socket) as pub:
        pub.publish(stalls)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
