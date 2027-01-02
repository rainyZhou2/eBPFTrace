# SPDX-License-Identifier: Apache-2.0
"""Reconcile same-process training, CUPTI and NCCL records before scoring."""

from bisect import bisect_right
from collections import Counter, defaultdict
import hashlib
from itertools import chain
import json
import math
import re

from business import rows, verify_training_events
from evidence import eid, require
from full_proof import check_command, check_coverage, check_streams, decoded, end, resource, start
from replay.inputs import clock_bounds, validate_channel_marker
from training_stability import check_delivery

# Gradient volume of the two biased FP32 Linear layers in distributed_ab.workload.
DDP_ELEMENTS = 2 * (512 * 512 + 512)


def check_rank_pair(first, second):
    require(
        all(
            first[k] == second[k]
            for k in ("host", "boot", "uuid", "rank", "output", "cpus", "workers", "capture")
        )
        and first["pid"] != second["pid"]
        and first["end"] < second["begin"]
        and re.fullmatch("[0-9a-f]{64}", first["output"])
        and math.isfinite(first["ddp"]["checksum"])
        and first["ddp"]["checksum"] == second["ddp"]["checksum"]
        and first["reduce"]["checksum"] == second["reduce"]["checksum"] == 136 * 262144,
        "different placement, result or non-isolated pair",
    )


def token(event):
    value = resource(event, "cuda_external")
    return value["scope"], value["generation"], value["opaque_id"]


def collectives(events, rank, device):
    operations = defaultdict(dict)
    groups = set()
    for event in events:
        c = event["collective"]
        require(
            c["rank"] == rank
            and c["members"] == list(range(16))
            and c["membership_epoch"] == 1
            and c["device"] == device
            and c["attempt"] == 0
            and c.get("rank_space") == "RANK_LOCAL"
            and c["sequence_namespace"] == "nccl_v5:" + c["operation"]["name"]
            and type(c["sequence"]) is int and 0 <= c["sequence"] < 1 << 64
            and c.get("phase_origin") == (
                "nccl_task_callback" if c["phase"] in ("HOST_ARRIVAL", "ENQUEUED") else "nccl_proxy_callback"
            )
            and c["group_uuid"],
            "foreign communicator or rank",
        )
        groups.add(c["group_uuid"])
        if c["phase"] == "TRANSFER":
            continue
        phases = operations[c["sequence_namespace"], c["sequence"]]
        require(c["phase"] not in phases, "duplicate collective phase")
        phases[c["phase"]] = event
    require(len(groups) == 1, "expected a single NCCL communicator")
    ready = {}
    for phases in operations.values():
        require(
            set(phases) == {"DEVICE_READY", "DEVICE_COMPLETE", "HOST_ARRIVAL", "ENQUEUED"},
            "missing collective phase",
        )
        record = phases["DEVICE_READY"]
        key = token(record)
        op = record["collective"]
        require(
            key not in ready
            and phases["DEVICE_COMPLETE"]["collective"].get("outcome") == "SATISFIED"
            and all(
                e["collective"]["operation"] == op["operation"] and e["collective"]["bytes"] == op["bytes"]
                for e in phases.values()
            ),
            "ambiguous or inconsistent collective",
        )
        ready[key] = phases
    return groups.pop(), ready


def check_callback_bounds(binding, kernel):
    # Overlap rules out contradictory clocks only. It cannot certify a device wait.
    for phase, point in (("DEVICE_READY", kernel["stamp"]), ("DEVICE_COMPLETE", kernel["activity"]["end"])):
        callback = binding[phase]["stamp"]
        lo, hi = clock_bounds(callback, "unix_proxy")
        begin, finish = clock_bounds(point, "unix")
        require(
            callback["calibration_epoch"] == point["calibration_epoch"] == 1
            and lo <= finish and begin <= hi,
            "NCCL callback conflicts with device clock",
        )


def match_steps(phases, cuda, events, rank, device):
    group, pending = collectives(events, rank, device)
    uses = Counter(
        (r["scope"], r["generation"], r["opaque_id"])
        for event in chain(cuda, events)
        for r in event.get("resources", [])
        if r["kind"] == "cuda_external"
    )
    require(all(uses[key] == 2 for key in pending), "missing or reused NCCL launch token")
    intervals = sorted((lo, hi, key) for key, (lo, hi) in phases.items())
    require(
        all(lo < hi and (not i or intervals[i - 1][1] <= lo) for i, (lo, hi, _) in enumerate(intervals)),
        "overlapping or empty training intervals",
    )
    begins = [lo for lo, _, _ in intervals]

    def step_at(timestamp):
        index = bisect_right(begins, timestamp) - 1
        return index if index >= 0 and timestamp < intervals[index][1] else None

    counts = defaultdict(Counter)
    elements = Counter()
    descriptors = []
    for event in cuda:
        kind = event.get("activity", {}).get("activity_kind")
        if kind not in ("cuda_kernel", "cuda_nccl_kernel"):
            continue
        index = step_at(start(event))
        require(start(event) < end(event), "empty kernel")
        op = None
        if kind == "cuda_nccl_kernel":
            binding = pending.pop(token(event), None)
            require(binding, "missing or reused ready token")
            op = binding["DEVICE_READY"]["collective"]
            check_callback_bounds(binding, event)
            require(
                index == step_at(start(binding["HOST_ARRIVAL"])) == step_at(start(binding["ENQUEUED"])),
                "cross-step collective submission",
            )
        if index is None:
            # Warm-up and verification operations also need valid tokens.
            following = bisect_right(begins, start(event))
            require(following == len(intervals) or end(event) <= begins[following], "kernel straddles step")
            continue
        _, hi, key = intervals[index]
        require(end(event) <= hi, "kernel outside training interval")
        if op is not None:
            size = op["operation"]["count"]
            require(
                op["operation"]["name"] == "AllReduce"
                and op["operation"]["dtype"] == "ncclFloat32"
                and type(size) is int and size > 0 and type(op["bytes"]) is int and op["bytes"] == 4 * size,
                "unexpected measured AllReduce descriptor",
            )
            elements[key] += size
            complete = binding["DEVICE_COMPLETE"]
            mask = resource(complete, "nccl_kernel_channels")
            validate_channel_marker(complete, mask)
            descriptors.append(
                (
                    key,
                    op["sequence_namespace"],
                    op["sequence"],
                    op["operation"]["count"],
                    op["operation"]["dtype"],
                    op["bytes"],
                    mask["opaque_id"],
                )
            )
        counts[key][kind] += 1
    require(not pending, "unmatched NCCL submission")
    for key in phases:
        n = counts[key]["cuda_nccl_kernel"]
        if key[0] == "STEP":
            require(elements[key] == DDP_ELEMENTS and counts[key]["cuda_kernel"], "missing DDP gradients or compute")
        else:
            require(key[0] == "COLLECTIVE" and n == 1 and elements[key] == 262144, "expected one 1 MiB AllReduce")
    signature = hashlib.sha256(json.dumps(sorted(descriptors), separators=(",", ":")).encode()).hexdigest()
    return group, len(descriptors), signature


def check_dependencies(events, devices, apis):
    def command(e, cid):
        require(cid in apis, "missing CUDA submission")
        check_command(e, apis[cid])

    def key(identity):
        return identity["scope"], identity["generation"], identity["opaque_id"]

    streams = defaultdict(list)
    for e in devices:
        activity = e["activity"]
        command(e, activity["correlation_id"])
        stream = resource(e, "cuda_stream")
        require(
            e["actor"] == stream
            and activity.get("predecessors_complete") is True
            and type(activity.get("stream_sequence")) is int,
            "missing CUDA stream order",
        )
        streams[key(stream)].append(activity["stream_sequence"])
    for order in streams.values():
        require(sorted(order) == list(range(1, len(order) + 1)), "incomplete CUDA stream")
    markers, required = set(), set()
    for e in events:
        if "synchronization" in e:
            point = e["synchronization"]
            actor = e["actor"]
            prefix = point.get("stream_prefix", 0)
            require(
                actor["kind"] == "cuda_stream"
                and actor["scope"] == e["host_id"]
                and not actor["partial"]
                and actor["generation"] > 0
                and type(prefix) is int
                and 0 <= prefix <= len(streams.get(key(actor), ())),
                "invalid CUDA stream prefix",
            )
            record = key(resource(e, "cuda_event_record"))
            if point["action"] == "CUDA_EVENT_COMPLETE":
                require(record not in markers, "duplicate CUDA event completion")
                markers.add(record)
            else:
                require(resource(e, "cuda_stream") == actor, "changed gate stream")
                required.add(record)
        elif "wait" in e:
            record = resource(e, "cuda_event_record")
            wait = e["wait"]
            require(
                wait["mode"] == "ALL"
                and wait["completion_relation"] == "CUDA_EVENT_RECORD"
                and wait["prerequisites"] == [record],
                "missing event prerequisite",
            )
            required.add(key(record))
            command(e, int(decoded(resource(e, "cuda_command")).rsplit(":", 1)[1]))
        elif e.get("activity", {}).get("activity_kind") == "cuda_sync":
            command(e, e["activity"]["correlation_id"])
    require(required <= markers, "unbound event dependency")


def check_gpu(events, receipts, stats, identity, receipt, heartbeat, job, phases):
    host, rank = identity["host"], identity["rank"]
    by_provider = defaultdict(list)
    sequence = Counter()
    for event in events:
        source, number = eid(event["id"])
        sequence[source] += 1
        require(
            event["host_id"] == host
            and event["job_id"] == job
            and event["schema_version"] == 1
            and sequence[source] == number
            and "gap" not in event
            and not any(r["kind"] == "cuda_capture_mode" for r in event.get("resources", [])),
            "wrong scope, gap or timing-only event",
        )
        by_provider[event["provider"]].append(event)
    require(
        set(by_provider) == {"etrace-nccl", "etrace-cupti"}
        and stats["events"] == len(events)
        and stats["control"] == len(receipts),
        "incomplete joint session",
    )
    cuda = by_provider["etrace-cupti"]
    require(cuda and by_provider["etrace-nccl"], "missing activity streams")
    controls = [row for row in receipts if row["provider"] == "etrace-cupti"]
    source = check_streams(
        cuda, controls, dict(stats, events=len(cuda), control=len(controls)), identity, job=job
    )
    nccl = by_provider["etrace-nccl"]
    pulses = [row for row in receipts if row["provider"] == "etrace-nccl"]
    require(
        len(controls) + len(pulses) == len(receipts) and len(pulses) >= 2 and len(sequence) == 3,
        "missing NCCL stream",
    )
    stream = nccl[0]["id"]["source_instance"]
    mark = 0
    for i, row in enumerate(pulses, 1):
        require(
            row["source"] == stream
            and row["job"] == job
            and row["host"] == host
            and row["dropped"] == 0
            and row["pulse"] == i
            and row["closed"] is (i == len(pulses))
            and row["first"] == int(row["last"] > 0)
            and (i > 1 or row["last"] == 0)
            and mark <= row["last"] == row["sent"] == row["watermark"],
            "NCCL stream loss",
        )
        mark = row["last"]
    require(mark == len(nccl) == sequence[stream], "wrong NCCL event count")
    devices, beats, apis, fences = [], [], {}, {}
    pending = 0
    first = min(lo for lo, _ in phases.values())
    for e in cuda:
        kind = e.get("activity", {}).get("activity_kind")
        if kind in ("cuda_kernel", "cuda_nccl_kernel", "cuda_memcpy", "cuda_memset"):
            require(eid(e["id"])[0] == identity["source"], "wrong device stream")
            devices.append(e)
            continue
        require(eid(e["id"])[0] == source, "wrong CUDA stream")
        if "synchronization" in e:
            point = e["synchronization"]
            require(
                point["action"] in ("CUDA_EVENT_COMPLETE", "CUDA_EVENT_GATE")
                and point["outcome"] == "SATISFIED"
                and e.get("point_predecessors_complete") is True,
                "missing event dependencies",
            )
        elif "wait" in e:
            require(e["wait"].get("outcome") == "SATISFIED", "unsatisfied CUDA wait")
        elif kind == "coverage_heartbeat":
            beats.append(e)
        elif kind == "cuda_sync":
            fences[eid(e["id"])] = e
        elif kind == "cuda_api":
            cid = e["activity"]["correlation_id"]
            require(
                decoded(e["actor"]).split(":")[0] == str(identity["pid"])
                and e["actor"]["generation"] == identity["generation"]
                and e["actor"]["scope"] == host
                and e["actor"]["kind"] == "thread"
                and e["actor"]["partial"] is False,
                "foreign CUDA process",
            )
            # A not-ready event query has no submission and must never authorize a command.
            if e["resources"] == [] and "predecessors_complete" not in e["activity"]:
                pending += 1
                continue
            require(
                cid > 0
                and cid not in apis
                and e["activity"].get("predecessors_complete") is True
                and decoded(resource(e, "cuda_command")) == f"{source}:{cid}",
                "ambiguous CUDA API",
            )
            apis[cid] = e
        else:
            require(
                "lifecycle" in e or (kind == "cuda_api_error" and start(e) < first),
                "unexpected CUDA event or runtime failure during measurement",
            )
    (sync,) = receipt["sync_contexts"]
    fence = fences.get(eid(sync["event"]))
    require(fence and devices, "missing final CUDA fence")
    check_dependencies(cuda, devices, apis)
    check_coverage(receipt, heartbeat, beats, devices, fence, identity, job=job)
    return (*match_steps(phases, cuda, nccl, rank, receipt["device"]), pending)


def check_capture(directory, window, steps, sources):
    def read(name, limit=32 << 20):
        p = directory / name
        require(p.is_file() and not p.is_symlink() and 0 < p.stat().st_size <= limit, "invalid " + name)
        return p.read_bytes()

    job = window["job"]
    identity = json.loads(read("identity.json"))
    require(
        all(identity[k] == window[k] for k in ("rank", "host", "boot", "pid"))
        and identity["device"] == window["uuid"][4:].replace("-", "").lower(),
        "device or process mismatch",
    )
    require(
        set(window["delivery"])
        == {"queue_drops", "delivery_errors", "sender_drops", "unsupported", "receipt_errors", "invalid"}
        and not any(window["delivery"].values())
        and window["evidence"]["complete"] is True
        and not (directory / "training").is_symlink(),
        "training delivery failure",
    )
    files = {name: read("training/" + name) for name in ("events.jsonl", "receipts.jsonl")}
    phases = verify_training_events(files, "", window, steps, job=job)
    check_delivery(files, "", job, {window["host"]}, sources)
    (receipt,) = json.loads(read("receipt"))["receipts"]
    receipts = rows(read("streams.jsonl"))
    gpu_sources = {r["source"] for r in receipts}
    require(sources.isdisjoint(gpu_sources), "reused source")
    result = check_gpu(
        rows(read("events.jsonl", 256 << 20)),
        receipts,
        json.loads(read("stats.json")),
        identity,
        receipt,
        json.loads(read("receipt.heartbeat")),
        job,
        phases,
    )
    sources.update(gpu_sources)
    return result
