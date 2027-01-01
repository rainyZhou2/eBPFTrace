# SPDX-License-Identifier: Apache-2.0
"""Read-only attribution of CUPTI kernel durations in serialized NCCL delay trials."""

import argparse
import base64
from collections import Counter
from dataclasses import dataclass, field
import json
from pathlib import Path
import re
import tarfile

import analyze
from analyze import OPERATIONS, ROUNDS, geometry, read_rows, uint, unique
from attribution import api_audit, ref, token
from evidence import distribution, require


@dataclass
class Registry:
    tokens: set = field(default_factory=set)
    sources: set = field(default_factory=set)


def bounds(stamp, domain):
    at = uint(stamp["raw_ns"], 1)
    error = uint(stamp["uncertainty_ns"])
    require(
        stamp["domain"] == domain and uint(stamp["normalized_ns"]) == at
        and uint(stamp["calibration_epoch"], 1) and error <= at and at + error < 1 << 63,
        "unbounded or unmapped clock",
    )
    return at - error, at + error


def gpu(device, identity):
    require(
        device["kind"] == "gpu" and device["scope"] == identity["host"]
        and device.get("partial", False) is False and uint(device["generation"], 1)
        and device["opaque_id"] == base64.b64encode(identity["device"].encode()).decode(),
        "unstable device identity",
    )
    return device["generation"]


def check_receipt(data, events, identity, job):
    receipts = json.loads(data, object_pairs_hook=unique)["receipts"]
    require(isinstance(receipts, list) and len(receipts) == 1, "expected a single activity stream")
    receipt = receipts[0]
    stream = [e for e in events if e["id"]["source_instance"] == identity["source"]]
    require(
        receipt["source"] == identity["source"] and receipt["job_id"] == job
        and receipt["host_id"] == identity["host"] and uint(receipt["epoch"], 1)
        and receipt["sampled"] is False and uint(receipt["dropped"]) == 0
        and sorted(receipt["classes"]) == ["communication", "compute", "copy"]
        and uint(receipt["first_seq"]) == 1
        and uint(receipt["last_seq"]) == uint(receipt["event_count"]) == len(stream) == len(receipt["records"])
        and gpu(receipt["device"], identity) == gpu(receipt["physical_device"], identity),
        "incomplete CUPTI receipt",
    )
    opened, watermark, closed = (receipt[k] for k in ("opened", "watermark", "closed"))
    for stamp in (opened, watermark, closed):
        bounds(stamp, "unix")
    require(opened["raw_ns"] < watermark["raw_ns"] <= closed["raw_ns"], "invalid CUPTI watermark")
    for seq, (event, row) in enumerate(zip(stream, receipt["records"]), 1):
        activity = event["activity"]
        start, stop = event["stamp"]["raw_ns"], activity["end"]["raw_ns"]
        require(
            event["provider"] == "etrace-cupti" and uint(event["id"]["sequence"]) == seq
            and row == [activity["activity_kind"], start, stop]
            and opened["raw_ns"] <= start <= stop <= watermark["raw_ns"],
            "CUPTI receipt and activity stream disagree",
        )
    return receipt["device"]["generation"]


def launch_token(event):
    key = token(event)
    require(key is not None and uint(key[1]) == 1, "missing or ambiguous launch token")
    raw = base64.b64decode(key[2], validate=True)
    require(
        re.fullmatch(rb"[1-9][0-9]{0,19}", raw) and int(raw) < 1 << 64
        and base64.b64encode(raw).decode() == key[2],
        "invalid launch token",
    )
    return key


def index_events(events, identity, generation, registry):
    phases = {"DEVICE_READY": {}, "DEVICE_COMPLETE": {}}
    kernels, owners, sources = {}, {}, set()
    for event in events:
        sources.add(event["id"]["source_instance"])
        c = event.get("collective", {})
        phase = c.get("phase")
        kernel = event.get("activity", {}).get("activity_kind") == "cuda_nccl_kernel"
        external = [r for r in event.get("resources", []) if r["kind"] == "cuda_external"]
        if external:
            require(
                (kernel or phase == "DEVICE_READY") and len(external) == 1
                and external[0].get("partial", False) is False,
                "unrelated or duplicate launch token",
            )
        if kernel:
            key = launch_token(event)
            devices = [r for r in event["resources"] if r["kind"] in ("gpu", "gpu_partition")]
            require(
                key not in kernels and not c and event["provider"] == "etrace-cupti"
                and event["id"]["source_instance"] == identity["source"]
                and len(devices) == 1 and gpu(devices[0], identity) == generation,
                "ambiguous kernel identity",
            )
            kernels[key] = event
        elif phase in phases:
            seq = uint(c["sequence"])
            require(
                c["phase_origin"] == "nccl_proxy_callback" and gpu(c["device"], identity) == generation
                and uint(c.get("attempt", 0)) == 0 and seq not in phases[phase],
                "ambiguous NCCL callback",
            )
            if phase == "DEVICE_READY":
                key = launch_token(event)
                require(key not in registry.tokens and key not in owners, "launch token reused on host")
                owners[key] = seq
            phases[phase][seq] = event
    require(
        kernels.keys() == owners.keys() and len(owners) == OPERATIONS
        and all(rows.keys() == set(range(OPERATIONS)) for rows in phases.values()),
        "incomplete READY to kernel binding",
    )
    require(sources.isdisjoint(registry.sources), "source reused across ranks")
    registry.sources.update(sources)
    registry.tokens.update(owners)
    return phases, {seq: kernels[key] for key, seq in owners.items()}


def observations(events, identity, generation, registry):
    phases, kernels = index_events(events, identity, generation, registry)
    result = []
    previous_end = previous_seq = 0
    stream = kernels[0]["actor"]
    require(
        stream["kind"] == "cuda_stream" and stream["scope"] == identity["host"]
        and stream["opaque_id"] and uint(stream["generation"], 1) and not stream.get("partial"),
        "unstable CUDA stream",
    )
    for seq in range(OPERATIONS):
        ready, done = phases["DEVICE_READY"][seq], phases["DEVICE_COMPLETE"][seq]
        kernel = kernels[seq]
        activity = kernel["activity"]
        start, stop = kernel["stamp"], activity["end"]
        require(
            ready["id"]["source_instance"] == done["id"]["source_instance"]
            and kernel["actor"] == stream and uint(activity["stream_sequence"], 1) > previous_seq
            and previous_end <= start["raw_ns"] < stop["raw_ns"]
            and len({s["calibration_epoch"] for s in (start, stop, ready["stamp"], done["stamp"])}) == 1,
            "kernel order or calibration mismatch",
        )
        previous_end, previous_seq = stop["raw_ns"], activity["stream_sequence"]
        begin, end = bounds(start, "unix"), bounds(stop, "unix")
        launch, finish = bounds(ready["stamp"], "unix_proxy"), bounds(done["stamp"], "unix_proxy")
        result.append(dict(
            seq=seq, ready=ref(ready), kernel=ref(kernel), done=ref(done),
            duration_ns=stop["raw_ns"] - start["raw_ns"],
            ready_contains_start=launch[0] <= begin[0] <= begin[1] <= launch[1],
            complete_contains_end=finish[0] <= end[0] <= end[1] <= finish[1],
            proxy_definitely_early=finish[1] < end[0],
            proxy_lead_lower_ns=end[0] - finish[1], proxy_lead_upper_ns=end[1] - finish[0],
            separated_endpoints=begin[1] < end[0],
        ))
    return result


def audit_rank(files, job, rank, registry):
    variant, nranks = geometry(job)
    rows = analyze.operations(files, job, variant, rank, nranks)
    sdk = analyze.sdk_channels(files, rows)
    identity = json.loads(files["identity.json"], object_pairs_hook=unique)
    require(
        identity["boot"] and uint(identity["pidns"], 1) and uint(identity["generation"], 1)
        and identity["source"] == f"activity-{job}-{rank}",
        "missing process or source identity",
    )
    events = read_rows(files["events.jsonl"])
    generation = check_receipt(files["receipt"], events, identity, job)
    codes, pairs, prior = api_audit(events)
    require(
        sum(codes.values()) == prior == 2 * pairs,
        "unexplained CUDA error or error during a measured operation",
    )
    kernels = observations(events, identity, generation, registry)
    return rows, dict(rank=rank, group=sdk["group"], epoch=sdk["epoch"], api_errors_before_first_collective=codes,
                      observations=kernels)


def trials(members):
    for iteration in range(ROUNDS):
        seq = 2 + 3 * iteration
        late = (iteration % 2) * (len(members) - 1)
        for rank, member in enumerate(members):
            if rank == late:
                continue
            before, measured, after = (row["duration_ns"] for row in member["observations"][seq-1:seq+2])
            yield dict(
                iteration=iteration + 1, seq=seq, late_rank=late, waiting_rank=rank, control_ns=before,
                late_ns=measured, recovery_ns=after, delta_ns=measured - (before + after) / 2,
            )


def audit_job(root, job):
    _, size = geometry(job)
    registry = Registry()
    groups, members = [], []
    for host in range(2):
        for rank, files, digest in analyze.host_inputs(root, job, host, size // 2):
            rows, member = audit_rank(files, job, rank, registry)
            groups.append(rows)
            members.append(dict(member, manifest_sha256=digest))
        require(len({r[0]["host"] for r in groups[-(size // 2):]}) == 1, "mixed hosts in one archive")
    require(
        len(groups) == size and len({r[0]["host"] for r in groups}) == 2
        and len({r[0]["gpu"].lower() for r in groups}) == size
        and len({(r[0]["host"], r[0]["pid"]) for r in groups}) == size
        and len({(m["group"], m["epoch"]) for m in members}) == 1
        and len({(r[0]["comm_digest"], r[0]["start_ns"]) for r in groups}) == 1,
        "cross-rank run mismatch",
    )
    controller = analyze.check_controller(root / f"{job}.json", job, groups)
    sample = list(trials(members))
    all_rows = [row for member in members for row in member["observations"]]
    errors = Counter()
    for member in members:
        errors.update(member["api_errors_before_first_collective"])
    return dict(
        status="KERNEL_TIMINGS_ONLY", verified_device_impact=False, controller_sha256=controller,
        nranks=size, bound=len(all_rows), api_errors_before_first_collective=errors,
        proxy_definitely_early=sum(row["proxy_definitely_early"] for row in all_rows),
        complete_misses_end=sum(not row["complete_contains_end"] for row in all_rows),
        ready_misses_start=sum(not row["ready_contains_start"] for row in all_rows),
        separated_endpoints=sum(row["separated_endpoints"] for row in all_rows),
        delta_ns=distribution(row["delta_ns"] for row in sample),
        per_rank={str(i): distribution(t["delta_ns"] for t in sample if t["waiting_rank"] == i)
                  for i in range(size)},
        trials=sample, streams=members,
    )


def audit(root, jobs):
    require(1 <= len(jobs) <= 24 and len(set(jobs)) == len(jobs), "invalid job count or duplicate job")
    results = {}
    for job in jobs:
        geometry(job)
        try:
            results[job] = audit_job(root, job)
        except (OSError, ValueError, TypeError, KeyError, AttributeError, IndexError, tarfile.TarError, EOFError) as exc:
            results[job] = dict(status="UNVERIFIED", verified_device_impact=False, reason=str(exc))
    return dict(schema="etrace.nccl-kernel-audit/v1", jobs=results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("jobs", nargs="+")
    args = parser.parse_args()
    report = audit(args.root, args.jobs)
    print(json.dumps(report, sort_keys=True, allow_nan=False))
    if any(entry["status"] == "UNVERIFIED" for entry in report["jobs"].values()):
        raise SystemExit(2)
