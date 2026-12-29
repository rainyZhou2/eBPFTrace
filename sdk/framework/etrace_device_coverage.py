# SPDX-License-Identifier: Apache-2.0
"""Publish conservative peer arrival candidates. Only the Worker evaluates coverage."""

from __future__ import annotations

import argparse
import base64
import errno
import hashlib
import json
import os
import secrets
import socket
import time
from typing import Any

from etrace_capabilities import read_document, supports
from etrace_phases import phase_name
from etrace_owners import owner_lifetimes
from etrace_allocator import fetch_inventory, inventory_digest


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
            or source == attestor or len(activities) != count or count > 50000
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
                or not any(_gpu(r, host_id) == scope for r in event["resources"] if r.get("kind") == scope["kind"])):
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


def _event_key(ref):
    event_id = _id({"id": ref})
    return event_id["source_instance"], event_id["sequence"]


def _receipt_time(stamp):
    _bounds({"stamp": stamp})
    ns = _integer(stamp["raw_ns"], 63, 1)
    if stamp["domain"] != "unix" or ns != _integer(stamp["normalized_ns"]):
        raise ValueError("unmapped receipt clock")
    return ns


def attest(policy, receipt, captured, blocked, *, segmented=False):
    """Check producer receipts against persisted facts, using an independent per-device policy."""
    for key in ("host_id", "job_id", "source"):
        if receipt[key] != policy[key]:
            raise ValueError("receipt outside registered scope")
    host, job, source = policy["host_id"], policy["job_id"], policy["source"]
    device = _gpu(policy["device"], host)
    parent = _gpu(policy["physical_device"], host)
    classes = policy.get("classes", ["communication", "compute", "copy"])
    if (not isinstance(classes, list) or not 1 <= len(classes) <= 3 or len(set(classes)) != len(classes)
            or not set(classes) <= {"communication", "compute", "copy"} or parent["kind"] != "gpu" or (device["kind"] == "gpu" and device != parent)
            or (device["kind"] == "gpu_partition" and device["opaque_id"] == parent["opaque_id"])
            or device != _gpu(receipt["device"], host) or parent != _gpu(receipt["physical_device"], host)
            or _integer(receipt["epoch"], minimum=1) != _integer(policy["epoch"], minimum=1)
            or (not segmented and _integer(receipt["first_seq"]) != 1)
            or policy.get("sharing", "") not in ("", "mps", "shared")
            or policy["exclusive"] is not (not policy.get("sharing")) or receipt["sampled"] is not False or _integer(receipt["dropped"])
            or sorted(receipt["classes"]) != sorted(classes)):
        raise ValueError("unverified device coverage")
    if (not isinstance(captured, list) or len(captured) > 50000 or not isinstance(blocked, list)
            or len(blocked) > 50000 or not isinstance(receipt["records"], list)):
        raise ValueError("attestation budget exceeded")
    opened = _receipt_time(receipt["opened"])
    watermark = _receipt_time(receipt["watermark"])
    closed = _receipt_time(receipt["closed"])
    syncs = receipt["sync_contexts"]
    if (not opened < watermark <= closed or not isinstance(syncs, list) or not 1 <= len(syncs) <= 4096
            or len({_integer(r["context"], 32, 1) for r in syncs}) != len(syncs)
            or sorted(_integer(c, 32, 1) for c in policy["contexts"]) != sorted(_integer(r["context"]) for r in syncs)
            or min(_integer(r["completed_ns"], 63) for r in syncs) != watermark
            or any(_integer(r["completed_ns"], 63) > closed for r in syncs)):
        raise ValueError("missing or inconsistent natural completion")
    observed = {}
    for event in captured:
        if event.get("job_id") != job:
            continue
        key = _event_key(event["id"])
        if key in observed and observed[key] != event:
            raise ValueError("conflicting event identity")
        observed[key] = event
    sessions = set()
    for sync in syncs:
        ref = _event_key(sync["event"])
        event = observed.get(ref)
        sessions.add(ref[0])
        token = base64.b64encode(f"{ref[0]}:{_integer(sync['context'])}".encode()).decode()
        if (not event or event["provider"] != "etrace-cupti" or event["host_id"] != host
                or event.get("activity", {}).get("activity_kind") != "cuda_sync"
                or event["activity"]["end"]["domain"] != "unix"
                or _integer(event["activity"]["end"]["raw_ns"]) != _integer(sync["completed_ns"])
                or not any(r.get("kind") == "cuda_context" and r.get("scope") == host and not r.get("partial")
                           and _integer(r["generation"]) == 1 and r["opaque_id"] == token for r in event["resources"])):
            raise ValueError("missing persisted context completion")
    if len(sessions) != 1:
        raise ValueError("mixed CUPTI sessions")
    activities = [e for (src, _), e in sorted(observed.items()) if src == source]
    if len(activities) != len(receipt["records"]):
        raise ValueError("incomplete activity capture")
    pulses = [event for event in observed.values()
              if event.get("activity", {}).get("coverage_heartbeat", {}).get("source") == source]
    completions = [observed[_event_key(sync["event"])] for sync in syncs]
    if pulses or "heartbeat_ttl_ns" in policy or any("execution_scope" in e for e in completions + activities):
        session = next(iter(sessions))
        _check_pulses(pulses, dict(session=session, epoch=policy["epoch"]), receipt,
                      _integer(policy.get("heartbeat_ttl_ns", 15_000_000_000), 63, 1))
        _check_execution(activities, completions, pulses, session, policy, device, parent)
    kinds = {"cuda_kernel": "compute", "cuda_memcpy": "copy", "cuda_memset": "copy",
             "cuda_nccl_kernel": "communication", "communication_progress": "communication"}
    for event, row in zip(activities, receipt["records"]):
        kind, begin, end = row
        begin, end = _integer(begin, 63), _integer(end, 63)
        activity = event["activity"]
        if (kinds.get(kind) not in classes
                or kind != activity["activity_kind"] or not opened <= begin <= end <= watermark
                or _integer(event["stamp"]["raw_ns"]) != begin or _integer(activity["end"]["raw_ns"]) != end
                or any(stamp["domain"] != "unix" for stamp in (event["stamp"], activity["end"]))
                or not any(_gpu(r, host) == parent for r in event["resources"] if r.get("kind") == "gpu")):
            raise ValueError("mismatched activity receipt")
    scope = {k: receipt[k] for k in ("source", "job_id", "host_id", "epoch", "first_seq", "last_seq",
                                      "event_count", "classes", "sampled", "dropped", "opened", "closed", "watermark")}
    attestor = policy["attestor"]
    proofs = coverage_manifests(activities, **scope, device=device, attestor=attestor, exclusive=policy["exclusive"])
    if len(syncs) > 256:
        raise ValueError("context proof exceeds per-source budget")
    for proof in proofs:
        proof["coverage_manifest"]["sharing"] = policy.get("sharing", "")
        proof["coverage_manifest"]["contexts"] = [
            dict(id=_integer(item["context"], 32, 1), completion=_id(dict(id=item["event"])))
            for item in sorted(syncs, key=lambda item: int(item["context"]))]
    if device != parent:
        for proof in proofs:
            proof["resources"] = [device, parent]
    refs = [p["id"] for p in proofs]
    seen = set()
    for item in blocked:
        evidence = item["evidence_id"]
        start, stop = item["begin"], item["end"]
        if (not isinstance(evidence, str) or not evidence.isprintable() or not 0 < len(evidence.encode()) <= 256
                or evidence in seen or item["kind"] != "PROTOCOL_BLOCKED" or _gpu(item["device"], host) != device
                or not opened <= _receipt_time(start) < _receipt_time(stop) <= watermark
                or _integer(start["calibration_epoch"]) != _integer(stop["calibration_epoch"])
                or _bounds({"stamp": start})[1] >= _bounds({"stamp": stop})[0]):
            raise ValueError("invalid protocol interval")
        seen.add(evidence)
        peer = observed.get(_event_key(item["upstream_phase"]))
        done = observed.get(_event_key(item["blocked_phase"]))
        if (not peer or not done or _collective_key(peer) != _collective_key(done) or done["host_id"] != host
                or phase_name(peer["collective"]["phase"]) != "DEVICE_READY"
                or phase_name(done["collective"]["phase"]) != "DEVICE_COMPLETE"
                or done["collective"].get("outcome") not in (1, "SATISFIED")
                or _gpu(done["collective"]["device"], host) != device
                or _gpu(peer["collective"]["device"], peer["host_id"]) in (device, parent)
                or _integer(peer["collective"].get("rank", 0), 32) == _integer(done["collective"].get("rank", 0), 32)):
            raise ValueError("protocol interval has no matching phases")
        stall = dict(end=stop, device=device, physical_device=parent, upstream_phase=_id(peer), blocked_phase=_id(done),
                     coverage_refs=refs, blocker_refs=[_id(peer), _id(done)], interval_kind="PROTOCOL_BLOCKED",
                     activity_coverage_complete=False, evidence_version=1)
        proofs.append(dict(schema_version=1, contract_revision=1, provider="etrace-device-coverage",
                           job_id=job, host_id=host, id=dict(source_instance=attestor, sequence=len(proofs)+1),
                           stamp=start, capture_ref=evidence, resources=[device], device_stall=stall))
    return proofs


def attest_segments(policy, receipts, captured, blocked):
    if not 1 <= len(receipts) <= 64 or len(captured) > 50000 or len(blocked) > 50000:
        raise ValueError("invalid coverage frame budget")
    ordered = sorted(receipts, key=lambda r: _receipt_time(r["opened"]))
    frames = []
    last, closed = 0, -1
    for receipt in ordered:
        start, stop = _receipt_time(receipt["opened"]), _receipt_time(receipt["closed"])
        if start <= closed or _integer(receipt["first_seq"], minimum=1) != last + 1:
            raise ValueError("coverage frames overlap or skip a sequence")
        last, closed = _integer(receipt["last_seq"]), stop
        frames.append((start, stop, receipt, [], []))
    phases = {}
    for event in captured:
        if event.get("job_id") != policy["job_id"]:
            continue
        key = _event_key(event["id"])
        if key in phases and phases[key] != event:
            raise ValueError("conflicting frame event")
        phases[key] = event
        if (key[0] != policy["source"] and
                event.get("activity", {}).get("coverage_heartbeat", {}).get("source") != policy["source"]):
            continue
        when = _receipt_time(event["stamp"])
        for start, stop, receipt, records, _ in frames:
            if start <= when <= stop:
                records.append(event)
                break
        else:
            raise ValueError("unassigned frame activity")
    for interval in blocked:
        for start, _, receipt, _, intervals in frames:
            if start <= _receipt_time(interval["begin"]) < _receipt_time(interval["end"]) <= _receipt_time(receipt["watermark"]):
                intervals.append(interval)
                break
        else:
            raise ValueError("unassigned protocol interval")
    result = []
    for _, _, receipt, records, intervals in frames:
        refs = [_event_key(item["event"]) for item in receipt["sync_contexts"]]
        refs.extend(_event_key(item[key]) for item in intervals for key in ("upstream_phase", "blocked_phase"))
        records.extend(phases[key] for key in refs if key in phases)
        proofs = attest(policy, receipt, records, intervals, segmented=True)
        for sequence, proof in enumerate(proofs, len(result) + 1):
            proof["id"]["sequence"] = sequence
        result.extend(proofs)
    return result


def _owner_id(value):
    if not isinstance(value, str) or not 0 < len(value) <= 256 or not value.isascii() or any(
            not c.isalnum() and c not in "._:-+" for c in value):
        raise ValueError("invalid inventory identity")
    return value


def _uuid(device):
    raw = base64.b64decode(device["opaque_id"], validate=True)
    if len(raw) != 32 or any(c not in b"0123456789abcdef" for c in raw):
        raise ValueError("invalid inventory GPU UUID")
    return raw.decode("ascii")


def _selected_owners(policy, inventory):
    if (policy["inventory_sha256"] != inventory_digest(inventory) or _integer(inventory["version"]) not in (1, 2)
            or inventory["sealed"] is not True or inventory["sampled"] is not False or _integer(inventory["dropped"])
            or inventory.get("gaps") or inventory.get("gap") or inventory["sharing"] not in ("mps", "shared")
            or _integer(policy["inventory_epoch"], minimum=1) != _integer(inventory["inventory_epoch"])
            or any(_owner_id(policy[k]) != inventory[k] for k in ("tenant", "host_id", "host_boot_id", "sharing"))):
        raise ValueError("untrusted or incomplete owner inventory")
    host = policy["host_id"]
    for key in ("device", "physical_device"):
        if _gpu(policy[key], host) != _gpu(inventory[key], host):
            raise ValueError("inventory device changed")
    start = _integer(policy["begin_ns"], 63, 1)
    stop = _integer(policy["end_ns"], 63, start + 1)
    if len(policy["host_boot_id"]) > 64:
        raise ValueError("invalid boot identity")
    return owner_lifetimes(inventory, start, stop, policy["job_id"])


def _check_owner_scope(event, owner, host, boot):
    scope = event["execution_scope"]
    process = scope["process"]
    pid = _integer(owner["host_tgid"], 32, 1)
    if (scope["host_boot_id"] != boot or _integer(scope["host_tgid"]) != pid
            or _integer(scope["namespace_tgid"]) != _integer(owner["namespace_tgid"], 32, 1)
            or _integer(scope["pid_namespace"]) != _integer(owner["pid_namespace"], minimum=1)
            or process["kind"] != "process" or process["scope"] != host or process.get("partial")
            or _integer(process["generation"]) != _integer(owner["process_generation"], minimum=1)
            or base64.b64decode(process["opaque_id"], validate=True) != f"{boot}:{pid}".encode()):
        raise ValueError("unverified device owner process")
    if event["activity"].get("coverage_heartbeat"):
        return
    ctx = scope["context"]
    if (ctx["kind"] != "cuda_context" or ctx["scope"] != host or ctx.get("partial")
            or _integer(ctx["generation"]) != 1 or ctx not in event["resources"]
            or base64.b64decode(ctx["opaque_id"], validate=True) not in owner["cookies"]):
        raise ValueError("unverified device owner context")
    if "stream" in scope:
        stream = scope["stream"]
        prefix = base64.b64decode(ctx["opaque_id"], validate=True) + b":"
        token = base64.b64decode(stream["opaque_id"], validate=True)
        if (stream["kind"] != "cuda_stream" or stream["scope"] != host or stream.get("partial")
                or not _integer(stream["generation"]) or stream not in event["resources"]
                or not token.startswith(prefix) or not token[len(prefix):].isdigit()
                or _integer(token[len(prefix):].decode(), 32) == 0xffffffff):
            raise ValueError("unverified owner stream")


def _check_execution(activities, completions, pulses, session, policy, device, parent):
    scope = completions[0].get("execution_scope", {})
    if not scope.get("process"):
        raise ValueError("missing process identity")
    owner = dict(host_tgid=scope["host_tgid"], namespace_tgid=scope["namespace_tgid"],
                 pid_namespace=scope["pid_namespace"], process_generation=scope["process"]["generation"],
                 cookies={f"{session}:{_integer(ctx)}".encode() for ctx in policy["contexts"]})
    host, boot = policy["host_id"], scope["host_boot_id"]
    if not boot or policy.get("host_boot_id", boot) != boot:
        raise ValueError("invalid capture boot")
    for event in completions + activities + pulses:
        _check_owner_scope(event, owner, host, boot)
    for event in activities + pulses:
        binding = event["execution_scope"]
        if (_gpu(binding["device"], host) != device or event["host_id"] != host
                or event["provider"] != "etrace-cupti"):
            raise ValueError("owner device changed")
        if event["activity"].get("coverage_heartbeat"):
            if (event["activity"]["activity_kind"] != "coverage_heartbeat" or len(event["resources"]) != 1
                    or _gpu(event["resources"][0], host) != device):
                raise ValueError("invalid owner heartbeat identity")
        elif _gpu(binding["physical_device"], host) != parent:
            raise ValueError("owner physical device changed")


def _check_pulses(events, owner, receipt, ttl):
    cursor = _bounds({"stamp": receipt["opened"]})[0]
    latest_seq, persisted, watermark, raw = 0, 0, None, 0
    closed = _bounds({"stamp": receipt["closed"]})[1]
    live = False
    pulses = sorted(events, key=lambda e: _event_key(e["id"]))
    for event in pulses:
        now = _bounds(event)
        pulse = event["activity"]["coverage_heartbeat"]
        seq = _integer(pulse.get("last_seq", 0))
        saved = _integer(pulse["agent_persisted"])
        if watermark is not None and "watermark" not in pulse:
            raise ValueError("watermark disappeared")
        if "watermark" in pulse:
            bound = _bounds({"stamp": pulse["watermark"]})
            mark = pulse["watermark"]
            if (bound[0] < _bounds({"stamp": receipt["opened"]})[0] or bound[0] > now[1]
                    or bound[0] > _bounds({"stamp": receipt["watermark"]})[1]
                    or not raw <= _integer(mark["raw_ns"]) <= _integer(receipt["watermark"]["raw_ns"])
                    or mark["domain"] != receipt["watermark"]["domain"]
                    or (watermark is not None and (
                        _integer(mark["calibration_epoch"]) != _integer(watermark["calibration_epoch"])
                        or _integer(mark["normalized_ns"]) < _integer(watermark["normalized_ns"])))):
                raise ValueError("invalid owner watermark")
            watermark, raw = mark, _integer(mark["raw_ns"])
        if (now[0] < cursor or now[1] > closed
                or event["id"]["source_instance"] != owner["session"] or pulse.get("invalidated")
                or _integer(pulse.get("dropped", 0)) or _integer(pulse["epoch"]) != _integer(owner["epoch"])
                or not latest_seq <= seq <= _integer(receipt["last_seq"]) or not persisted <= saved <= seq
                or seq != _integer(pulse.get("event_count", 0)) or seq != _integer(pulse["agent_received"])):
            raise ValueError("missing or conflicting owner heartbeat")
        live |= 0 < now[1] - cursor <= ttl
        cursor, latest_seq, persisted = now[0], seq, saved
    if not watermark or persisted != _integer(receipt["last_seq"]):
        raise ValueError("incomplete persisted watermark")
    if not pulses or (not live and not 0 < closed - cursor <= ttl):
        raise ValueError("expired owner heartbeat")


def _inventory_result(policy, inventory, receipts, captured, blocked):
    members = _selected_owners(policy, inventory)
    host, boot, job = policy["host_id"], policy["host_boot_id"], _owner_id(policy["job_id"])
    device, parent = _gpu(policy["device"], host), _gpu(policy["physical_device"], host)
    ttl = _integer(policy["heartbeat_ttl_ns"], 63, 1)
    if (not isinstance(receipts, list) or len(receipts) != len(members) or not members
            or not isinstance(captured, list) or len(captured) > 50000
            or not isinstance(blocked, list) or len(blocked) > 50000):
        raise ValueError("invalid inventory budget")
    by_source = {row["source"]: row for row in receipts}
    owners, streams, ids, registrations = {}, {}, set(), []
    for row in members:
        source, attestor, session = (_owner_id(row[k]) for k in ("source", "attestor", "session"))
        if not isinstance(row["contexts"], list) or not 1 <= len(row["contexts"]) <= 256:
            raise ValueError("invalid owner contexts")
        contexts = sorted(_integer(c, 32, 1) for c in row["contexts"])
        if (source not in by_source or row["capture_job_id"] != job
                or row["role"] not in ("client", "server") or not _owner_id(row["job_id"])
                or len({source, attestor, session}) != 3 or ids.intersection((source, attestor, session))
                or len(set(contexts)) != len(contexts)):
            raise ValueError("ambiguous or unauthorized owner stream")
        ids.update((source, attestor, session))
        owners[source] = dict(row, cookies={f"{session}:{ctx}".encode() for ctx in contexts})
        streams[source] = dict(events=[], pulses=[])
        # A Worker pinned to a prior inventory must not accept this frame's manifests under the old ID.
        seal = json.dumps([policy["inventory_sha256"], job, source, attestor, row["owner_begin_ns"],
                           row["owner_end_ns"], ttl], separators=(",", ":"))
        identity = [boot, *(_integer(row[key], minimum=1) for key in (
            "host_tgid", "namespace_tgid", "pid_namespace", "process_generation")), session]
        principal = hashlib.sha256("\n".join(map(str, identity)).encode()).hexdigest()
        proof_id = "owners-" + hashlib.sha256(seal.encode()).hexdigest() + "." + principal
        config = dict(job=job, host=host, device=_uuid(device), generation=device["generation"], source=source,
                      epoch=_integer(row["epoch"], minimum=1), attestor=proof_id, contexts=contexts,
                      sharing=policy["sharing"], heartbeat_ttl_ns=ttl,
                      owner_begin_ns=row["owner_begin_ns"], owner_end_ns=row["owner_end_ns"])
        if device != parent:
            config.update(physical_device=_uuid(parent), physical_generation=parent["generation"])
        registrations.append(config)
    if any(cfg["attestor"] in ids for cfg in registrations):
        raise ValueError("overlapping proof and activity sources")
    syncs = {}
    for source, receipt in by_source.items():
        opened = _bounds({"stamp": receipt["opened"]})
        watermark = _bounds({"stamp": receipt["watermark"]})
        closed = _bounds({"stamp": receipt["closed"]})
        row = owners[source]
        start, stop = _integer(policy["begin_ns"]), _integer(policy["end_ns"])
        if (opened[0] < row["earliest_open"] or closed[1] >= row["latest_close"]
                or (row["owner_begin_ns"] == start and opened[1] > start)
                or (row["owner_end_ns"] == stop and watermark[0] < stop)
                or opened[1] >= row["owner_end_ns"] or watermark[0] <= row["owner_begin_ns"]
                or not 1 <= len(receipt["sync_contexts"]) <= 256):
            raise ValueError("owner receipt crosses inventory lifetime")
        for sync in receipt["sync_contexts"]:
            ref = _event_key(sync["event"])
            if ref in syncs or ref[0] != owners[source]["session"]:
                raise ValueError("owner session changed")
            syncs[ref] = source
    phases, observed = [], {}
    for event in captured:
        if event.get("job_id") != job:
            raise ValueError("unscoped owner evidence")
        ref = _event_key(event["id"])
        if "gap" in event:
            gap = event["gap"]
            if (gap.get("affected_source", ref[0]) in ids and (
                    "first_time_ns" not in gap or "last_time_ns" not in gap
                    or _integer(gap["first_time_ns"], 63) > _integer(gap["last_time_ns"], 63))):
                raise ValueError("unbounded gap in owner evidence")
            continue
        if ref in observed:
            if observed[ref] != event:
                raise ValueError("conflicting owner event")
            continue
        observed[ref] = event
        if "collective" in event:
            phases.append(event)
            continue
        pulse = event.get("activity", {}).get("coverage_heartbeat")
        source = pulse["source"] if pulse else syncs.get(ref, ref[0])
        if source not in streams:
            if any(r.get("kind") == device["kind"] and r.get("scope") == host and
                   r.get("opaque_id") == device["opaque_id"] for r in event.get("resources", [])):
                raise ValueError("unregistered device activity")
            continue
        if event["host_id"] != host or event["provider"] != "etrace-cupti":
            raise ValueError("foreign owner evidence")
        _check_owner_scope(event, owners[source], host, boot)
        streams[source]["pulses" if pulse else "events"].append(event)
    proofs = []
    protocol = policy.get("protocol_source")
    if blocked and (protocol not in owners or owners[protocol]["job_id"] != job):
        raise ValueError("unbound protocol source")
    for interval in blocked:
        if (_bounds({"stamp": interval["begin"]})[0] < _integer(policy["begin_ns"])
                or _bounds({"stamp": interval["end"]})[1] > _integer(policy["end_ns"])):
            raise ValueError("protocol outside attested window")
    registrations.sort(key=lambda cfg: cfg["source"])
    for cfg in registrations:
        source = cfg["source"]
        stream, receipt = streams[source], by_source[source]
        selected = dict(policy, source=source, epoch=cfg["epoch"], attestor=cfg["attestor"], exclusive=False,
                        contexts=cfg["contexts"])
        events = stream["events"] + stream["pulses"]
        if protocol == source:
            events += phases
        proofs.extend(attest(selected, receipt, events, blocked if protocol == source else []))
    if any(len(json.dumps(p, separators=(",", ":"))) > 65536 for p in proofs):
        raise ValueError("owner proof exceeds datagram limit")
    return {"device_sources": registrations}, proofs


def attest_inventory(policy, inventory, receipts, captured, blocked):
    """Return a Worker config fragment and proofs only for a complete, independently pinned owner interval."""
    try:
        return _inventory_result(policy, inventory, receipts, captured, blocked)
    except (TypeError, KeyError, AttributeError, OverflowError, IndexError, RecursionError) as error:
        raise ValueError("invalid owner inventory or evidence") from error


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


def publish_frame(directory, frame, allocator, send):
    from etrace_inventory_feed import register
    policy = dict(frame["policy"])
    if allocator:
        if "inventory" in frame:
            raise ValueError("conflicting inventory origins")
        inventory = fetch_inventory(policy)
        policy.setdefault("inventory_sha256", inventory_digest(inventory))
    else:
        inventory = frame["inventory"]
    config, proofs = attest_inventory(policy, inventory, frame["receipts"], frame["events"],
                                      frame.get("intervals", []))
    register(directory, policy, config)
    send(proofs)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish eTrace peer arrival candidates")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--input", help="JSON/JSONL file of captured window events")
    mode.add_argument("--follow", help="Private directory of immutable owner frames")
    parser.add_argument("--socket", help="Agent trusted_stall_socket path")
    parser.add_argument("--host-id", default=os.environ.get("ETRACE_HOST_ID", ""))
    parser.add_argument("--job-id", default=os.environ.get("ETRACE_JOB_ID", ""))
    parser.add_argument("--uncertainty-ns", type=int, default=int(os.environ.get("ETRACE_CLOCK_ERROR_NS", "0")))
    parser.add_argument("--receipt", help="CUPTI producer receipt, requires --policy")
    parser.add_argument("--policy", help="Independent attestor registration for one device")
    parser.add_argument("--protocol", help="Trusted measured protocol intervals for this registration")
    origin = parser.add_mutually_exclusive_group()
    origin.add_argument("--inventory", help="Sealed owner inventory named by the independent policy")
    origin.add_argument("--allocator", action="store_true",
                        help="Read a live, sealed owner journal from the Linux allocator peer pinned by --policy")
    parser.add_argument("--device-sources", action="store_true", help="Write validated Worker registrations only")
    parser.add_argument("--inventory-dir", help="Private shared Worker registration journal")
    args = parser.parse_args(argv)
    if args.follow:
        if (not args.inventory_dir or not args.socket or not supports(32, args.socket)
                or any((args.inventory, args.receipt, args.policy, args.protocol, args.device_sources))
                or os.path.realpath(args.follow) == os.path.realpath(args.inventory_dir)):
            parser.error("--follow requires a separate --inventory-dir and supported --socket")
        from etrace_inventory_feed import follow
        try:
            with TrustedStallPublisher(args.socket) as pub:
                follow(args.follow, lambda frame: publish_frame(args.inventory_dir, frame, args.allocator, pub.publish))
        except (OSError, ValueError, KeyError, TypeError, RecursionError):
            parser.error("owner frame publication failed")
        return 0
    if args.inventory_dir and not (args.inventory or args.allocator):
        parser.error("--inventory-dir requires --inventory or --allocator")
    if args.device_sources and (not (args.inventory or args.allocator) or args.socket):
        parser.error("--device-sources requires --inventory or --allocator and no socket")
    if not args.device_sources and not args.socket:
        parser.error("publication requires --socket")
    if args.inventory or args.allocator:
        if not args.receipt or not args.policy or (args.socket and not supports(32, args.socket)):
            parser.error("inventory attestation requires --receipt, --policy and a supported publication mode")
        try:
            policy = read_document(args.policy, 65536)
            if args.allocator:
                inventory = fetch_inventory(policy)
                policy.setdefault("inventory_sha256", inventory_digest(inventory))
            else:
                inventory = read_document(args.inventory, 8 << 20)
            config, proofs = attest_inventory(policy, inventory,
                                              read_document(args.receipt, 32 << 20)["receipts"],
                                              read_document(args.input, 32 << 20)["events"],
                                              read_document(args.protocol, 32 << 20)["intervals"]
                                              if args.protocol else [])
            if args.inventory_dir:
                from etrace_inventory_feed import register
                register(args.inventory_dir, policy, config)
        except (OSError, ValueError, KeyError, TypeError, RecursionError):
            parser.error("incomplete or invalid owner inventory and capture")
        if args.device_sources:
            print(json.dumps(config, sort_keys=True, separators=(",", ":")))
        else:
            with TrustedStallPublisher(args.socket) as pub:
                pub.publish(proofs)
        return 0
    if args.receipt or args.policy or args.protocol:
        if not args.receipt or not args.policy or not supports(32, args.socket):
            parser.error("attestation requires --receipt, --policy and capability 32")
        policy = read_document(args.policy, 65536)
        policy.setdefault("heartbeat_ttl_ns", 15_000_000_000)
        receipts = read_document(args.receipt, 32 << 20)["receipts"]
        matches = [r for r in receipts if r["source"] == policy["source"]]
        if not matches:
            raise ValueError("missing device receipt")
        blocked = read_document(args.protocol, 32 << 20)["intervals"] if args.protocol else []
        captured = read_document(args.input, 32 << 20)["events"]
        proofs = (attest(policy, matches[0], captured, blocked) if len(matches) == 1 else
                  attest_segments(policy, matches, captured, blocked))
        with TrustedStallPublisher(args.socket) as pub:
            pub.publish(proofs)
        return 0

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
