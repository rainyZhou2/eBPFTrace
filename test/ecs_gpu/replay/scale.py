"""Bounded high-cardinality tests of the actual etrace causality-replay CLI."""

import argparse
import base64
import copy
import hashlib
import json
import os
import random
import re
import resource
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from etrace_membership import registrations
from inputs import capture, encode, require, save, targets

BINARY = "/build/etrace"
LIMIT = 32 * 1024 * 1024


def field(value):
    return base64.b64encode(value.encode()).decode()


def seed_events(sources):
    available = targets(sources[0])
    key = ("AllReduce", 3) if ("AllReduce", 3) in available else min(available)
    group = available[key]["collective"]["group_uuid"]
    result = []
    for rank in range(len(sources)):
        pair = []
        for event in sources[rank]:
            c = event.get("collective")
            if c and (c["operation"]["name"], c["sequence"]) == key and c["group_uuid"] == group:
                if c["phase"] in ("DEVICE_READY", "DEVICE_COMPLETE"):
                    pair.append(event)
        require(
            [e["collective"]["phase"] for e in pair] == ["DEVICE_READY", "DEVICE_COMPLETE"],
            "each rank must contribute one unique ready and completion",
        )
        result.append(pair)
    return key, result


def expand_membership(events, job, begin, end):
    """Replace inline group metadata with the SDK's chunked rank mapping."""
    mappings = []
    first = events[0]
    group = "expanded"
    for index, event in enumerate(events[::2]):
        process = dict(kind="process", scope=event["host_id"], generation=1, opaque_id=field(f"p{index}"))
        mappings.append(
            dict(
                local_rank=index,
                global_rank=index,
                process=process,
                device=event["collective"]["device"],
                valid_from_ns=begin,
                valid_until_ns=end,
            )
        )
    epoch = first["collective"]["membership_epoch"]
    leader = next(registrations(group, epoch, "RANK_LOCAL", mappings))
    for pos, event in enumerate(events):
        rank = pos // 2
        c = event["collective"]
        del c["members"]
        c.update(rank=rank, group_uuid=group, membership_ref=leader["digest"])
        # Proxy endpoints and physical channel participation belong to the original communicator.
        event["resources"] = [
            dict(scope=job, kind="collective_group", generation=epoch, opaque_id=field(group)),
            mappings[rank]["process"],
        ]
    header = {k: leader[k] for k in ("group_uuid", "epoch", "rank_space", "count", "digest")}
    for index, chunk in enumerate(leader["chunks"]):
        membership = dict(**header, chunk_index=index, chunk_count=len(leader["chunks"]), mappings=chunk)
        events.append(
            dict(
                id=dict(source_instance="snapshot", sequence=index + 1),
                stamp=first["stamp"],
                schema_version=1,
                contract_revision=1,
                provider=first["provider"],
                job_id=job,
                host_id=first["host_id"],
                group_membership=membership,
            )
        )


def validate_channel_marker(event, marker):
    c = event["collective"]
    epoch = c["membership_epoch"]
    token = marker.get("opaque_id")
    require(
        event["provider"] == "etrace-nccl" and event.get("contract_revision") == 1
        and c["phase"] == "DEVICE_COMPLETE" and c.get("outcome") == "SATISFIED"
        and c.get("phase_origin") == "nccl_proxy_callback"
        and marker.get("scope") == event["host_id"] and marker.get("partial", False) is False
        and type(epoch) is int and 0 < epoch < 1 << 64
        and type(marker.get("generation")) is int and marker["generation"] == epoch
        and isinstance(token, str) and len(token) == 28,
        "invalid NCCL channel marker binding",
    )
    try:
        value = base64.b64decode(token, validate=True).decode("ascii")
    except ValueError as exc:
        raise ValueError("invalid NCCL channel marker encoding") from exc
    require(
        re.fullmatch(r"v1:[0-9a-f]{16}", value) and int(value[3:], 16) and field(value) == token,
        "invalid NCCL channel marker mask",
    )


def projection(seed, hosts, gpus, wide=False):
    """Preserve event times. Use either independent groups or one expanded communicator."""
    size = len(seed)
    require(size <= gpus <= 10032 and gpus % size == 0 and 1 <= hosts <= gpus, "bad scale")
    job = "replay"
    events = []
    for index in range(gpus):
        host = f"h{index // 8 if wide else index % hosts}"
        group = f"g{index // size}"
        for seq, template in enumerate(seed[index % size], 1):
            event = copy.deepcopy(template)
            event["job_id"] = job
            event["host_id"] = host
            event["id"] = dict(source_instance=f"s{index}", sequence=seq)
            c = event["collective"]
            original = c["group_uuid"]
            c["group_uuid"] = group
            c["device"].update(scope=host, opaque_id=field(f"gpu{index}"))
            channel_marker = False
            for ref in event["resources"]:
                if ref["kind"] == "collective_group":
                    ref.update(scope=job, opaque_id=field(group))
                elif ref["kind"] == "collective_transfer":
                    transfer = base64.b64decode(ref["opaque_id"], validate=True).decode()
                    require(transfer.startswith(original + ":"), "wrong transfer communicator")
                    ref.update(scope=job, opaque_id=field(group + transfer[len(original) :]))
                elif ref["kind"] == "cuda_external":
                    ref.update(scope=host, opaque_id=field(str(index + 1)))
                elif ref["kind"] == "nccl_kernel_channels":
                    require(not channel_marker, "duplicate NCCL channel marker")
                    validate_channel_marker(template, ref)
                    channel_marker = True
                    ref["scope"] = host
                else:
                    raise ValueError("unmapped identity in projection")
            require(
                not event.get("dependencies") and not event.get("execution_scope"),
                "unsupported identity model in projection",
            )
            events.append(event)
    stamps = [event["stamp"] for event in events]
    begin = min(int(s["normalized_ns"]) - int(s["uncertainty_ns"]) for s in stamps) - 1
    end = max(int(s["normalized_ns"]) + int(s["uncertainty_ns"]) for s in stamps) + 1
    if wide:
        require(hosts * 8 == gpus, "expected eight virtual GPUs per node")
        expand_membership(events, job, begin, end)
    return dict(
        tenant="replay",
        job_id=job,
        begin_ns=begin,
        end_ns=end,
        target=events[1]["id"].copy(),
        revision=1,
        events=events,
    )


def invoke(path, output, result, shards):
    """Use a fresh process so RUSAGE_CHILDREN records only this CLI invocation."""
    with open(output, "xb") as stream:
        start = time.perf_counter_ns()
        proc = subprocess.run(
            [BINARY, "causality-replay", "-json", "-input", path, "-partition-shadow", shards],
            stdout=stream,
            stderr=subprocess.PIPE,
            timeout=60,
        )
        elapsed = time.perf_counter_ns() - start
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    save(
        Path(result),
        dict(
            exit_code=proc.returncode,
            elapsed_ns=elapsed,
            peak_rss_kib=usage.ru_maxrss,
            cpu_s=usage.ru_utime + usage.ru_stime,
            stderr=proc.stderr[:512].decode(errors="replace"),
        ),
    )


def trial(data, folder, name, oversize=False, shards=0, limited=False):
    with tempfile.TemporaryDirectory() as work:
        path = Path(work) / "input.json"
        path.write_bytes(data)
        result = folder / (name + ".json")
        stats = Path(work) / "stats"
        subprocess.run(
            [sys.executable, "-B", __file__, "--invoke", path, result, stats, str(shards)],
            check=True,
            timeout=70,
        )
        row = json.loads(stats.read_bytes())
    row.update(name=name, input_bytes=len(data), input_sha256=hashlib.sha256(data).hexdigest())
    if oversize:
        require(
            row["exit_code"] == 1
            and "input exceeds the byte limit" in row["stderr"]
            and not result.stat().st_size,
            "missing byte budget rejection",
        )
        result.unlink()
        return row, None
    require(row["exit_code"] == 0, row["stderr"])
    doc = json.loads(result.read_bytes())
    require(doc["status"] in ("PARTIAL", "COMPLETE") and doc["truncated"] == limited, "invalid result")
    if shards:
        require(f"partition_shadow=equivalent shards={shards} " in row["stderr"], "shadow result drift")
    require(
        doc.get("peer_gpu_impact_ns") is None and doc.get("critical_path_delay_ns") is None,
        "unexpected impact without independent device evidence",
    )
    row.update(coverage=doc["coverage"], diagnosis=doc["status"], reasons=doc["unknown_reasons"])
    return row, doc


def negative_tests(base, folder):
    rows = []
    reference = None
    for case in ("clean", "reverse", "duplicate", "conflict", "sequence_gap"):
        window = copy.deepcopy(base)
        events = window["events"]
        if case == "reverse":
            events.reverse()
        elif case == "duplicate":
            events.append(events[0])
        elif case == "conflict":
            duplicate = copy.deepcopy(events[0])
            duplicate["stamp"]["uncertainty_ns"] += 1
            events.append(duplicate)
        elif case == "sequence_gap":
            events[1]["id"]["sequence"] = 3
            window["target"] = events[1]["id"]
        row, doc = trial(encode(window), folder, case)
        coverage = row["coverage"]
        require(
            coverage["rejected_events"] == 0
            and coverage["conflicting_ids"] == int(case == "conflict")
            and coverage["duplicate_events"] == int(case == "duplicate")
            and coverage["sources_with_gaps"] == int(case in ("conflict", "sequence_gap"))
            and coverage["accepted_events"] == len(base["events"]) - int(case == "conflict"),
            case,
        )
        comparable = {k: doc[k] for k in ["status", "unknown_reasons", "target", "nodes", "edges"]}
        if case == "clean":
            reference = comparable
        if case in ("reverse", "duplicate"):
            require(reference == comparable, "non-idempotent diagnosis")
        if case in ("conflict", "sequence_gap"):
            require(doc["status"] == "PARTIAL", "missing degradation")
        rows.append(row)
    # Legal JSON with trailing whitespace exercises the CLI byte budget before parsing.
    rows.append(trial(encode(base).ljust(LIMIT + 1, b" "), folder, "oversize", True)[0])
    saturated = copy.deepcopy(base)
    template = saturated["events"][0]
    for index in range(50001 - len(base["events"])):
        saturated["events"].append(
            dict(
                id=dict(source_instance="budget-load", sequence=index + 1),
                stamp=template["stamp"],
                host_id=template["host_id"],
                provider="offline-load",
                job_id=base["job_id"],
                schema_version=1,
                execution=dict(kind="TARGET_BOUNDARY", end=template["stamp"]),
            )
        )
    row, doc = trial(encode(saturated), folder, "event_limit", limited=True)
    require(
        doc["status"] == "PARTIAL"
        and any(b["reason"] == "input_budget_exhausted" for b in doc["boundaries"]),
        "missing solver budget signal",
    )
    rows.append(row)
    return rows


def benchmark(sources, metadata, folder, repeats):
    key, seed = seed_events(sources)
    width = len(seed)
    require(width == 16 and metadata["hosts"] == 2, "scale measurement requires the two-host 16 GPU source")
    gates = negative_tests(projection(seed, 2, width), folder)
    sizes = [(f"node{n}", n, ((n + width - 1) // width) * width) for n in (100, 1000, 10000)]
    sizes += [(f"gpu{n}", n // 8, n) for n in (128, 512, 1024, 4096)]
    rows = []
    for repeat in range(repeats):
        order = sizes.copy()
        random.Random(901 + repeat).shuffle(order)
        for name, hosts, gpus in order:
            wide = name.startswith("gpu")
            window = projection(seed, hosts, gpus, wide)
            data = encode(window)
            require(len(data) <= LIMIT, "window exceeds JSON byte budget")
            row, doc = trial(data, folder, f"{name}-{repeat}")
            count = len(window["events"])
            require(
                row["coverage"]
                == dict(
                    accepted_events=count,
                    rejected_events=0,
                    duplicate_events=0,
                    conflicting_ids=0,
                    sources_with_gaps=0,
                ),
                "incomplete projection",
            )
            members = gpus if wide else width
            require(
                len(doc["aggregate_nodes"]) == 1
                and doc["aggregate_nodes"][0]["complete"]
                and len(doc["aggregate_nodes"][0]["members"]) == members
                and len(doc["aggregate_edges"]) == members + 1,
                "aggregate graph integrity",
            )
            row.update(
                scenario=name,
                hosts=hosts,
                gpus=gpus,
                events=count,
                groups=gpus // members,
                members=members,
                partitions=len(doc["aggregate_nodes"][0]["partitions"]),
                events_per_s=round(count * 1e9 / row["elapsed_ns"], 1),
            )
            rows.append(row)
            if wide and repeat == 0:
                gates.append(trial(data, folder, f"shadow-{name}", shards=8)[0])
            print(row["name"], count, row["elapsed_ns"], row["peak_rss_kib"], flush=True)
    metrics = []
    for name, hosts, gpus in sizes:
        samples = [r for r in rows if r["scenario"] == name]
        median = {
            k: statistics.median(r[k] for r in samples)
            for k in ("events_per_s", "elapsed_ns", "peak_rss_kib", "cpu_s")
        }
        metrics.append(dict(scenario=name, hosts=hosts, gpus=gpus, events=samples[0]["events"], **median))
    save(
        folder / "summary.json",
        dict(
            status="PASS",
            mode="offline_projection",
            source=metadata,
            key=key,
            checks=gates,
            samples=rows,
            medians=metrics,
        ),
    )


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", required=True)
    parser.add_argument("--repeat", type=int, choices=range(1, 11), default=3)
    args = parser.parse_args()
    sources, metadata = capture(Path("/data"), args.job)
    folder = Path("/result/scale")
    folder.mkdir()
    benchmark(sources, metadata, folder, args.repeat)


if __name__ == "__main__":
    if len(sys.argv) == 6 and sys.argv[1] == "--invoke":
        invoke(*sys.argv[2:])
    else:
        main()
