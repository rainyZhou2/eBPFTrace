"""Reconcile raw CUPTI/SDK events, independent device timers and benchmark samples."""

import base64
import csv
import json
import math
import random
import re
import statistics as st
import tarfile
from collections import Counter, defaultdict
from pathlib import Path


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def verify_contention(background, samples):
    require(
        0 < len(background) <= 16384
        and all(
            row["mode"] == "stress" and row["i"] == i and 0 < row["start_ns"] < row["end_ns"]
            for i, row in enumerate(background)
        )
        and all(a["end_ns"] <= b["start_ns"] for a, b in zip(background, background[1:]))
        and background[0]["start_ns"] <= samples[0]["start_ns"]
        and background[-1]["end_ns"] >= samples[-1]["end_ns"],
        "background work did not span the foreground trial",
    )


def write_csv(name, rows):
    with Path(name).open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def percentile(values, p):
    return sorted(values)[math.ceil(p * len(values)) - 1]


def interval(values):
    rng = random.Random(3701)
    resampled = [st.mean(rng.choices(values, k=len(values))) for _ in range(5000)]
    lo, hi = percentile(resampled, 0.025), percentile(resampled, 0.975)
    return dict(
        mean=st.mean(values),
        low=lo,
        high=hi,
        status="PASS" if hi <= 1 else "FAIL" if lo > 1 else "INCONCLUSIVE",
    )


def bench():
    rows = []
    keys = set()
    for path in sorted(Path("bench").glob("*.json")):
        cfg = json.loads(path.read_text())
        text = path.with_suffix(".log").read_text()
        require(not any(cfg["exit"]) and "# Out of bounds values : 0 OK" in text, path)
        hosts, width = cfg["nodes"], cfg["width"]
        network = "intra"
        if hosts == 2:
            require("Using network Socket" in text and "Using network IB" not in text, path)
            network = "Socket"
        key = (hosts, width, cfg["op"], cfg["algorithm"])
        require(key not in keys, key)
        keys.add(key)
        sizes = set()
        for row in text.splitlines():
            cols = row.split()
            if len(cols) != 13 or not cols[0].isdigit() or cols[2] != "float":
                continue
            size = int(cols[0])
            require(size not in sizes and cols[8] == "0" and cols[12] in ("0", "N/A"), row)
            sizes.add(size)
            for start, layout in [(5, "out"), (9, "in")]:
                rows.append(
                    dict(
                        nodes=hosts,
                        gpu_per_node=width,
                        op=cfg["op"],
                        route=network,
                        algorithm_request=cfg["algorithm"],
                        size=size,
                        layout=layout,
                        us=float(cols[start]),
                        algbw_GBps=float(cols[start + 1]),
                        busbw_GBps=float(cols[start + 2]),
                        validation="PASS" if cols[start + 3] == "0" else "UNSUPPORTED",
                        raw=path.with_suffix(".log").as_posix(),
                    )
                )
        require(sizes == {4096, 65536, 1048576, 16777216}, (path, sizes))
    required = {
        (n, w, op, "auto")
        for n in (1, 2)
        for w in (1, 2, 4, 8)
        for op in ("all_reduce", "all_gather", "alltoall", "reduce_scatter", "reduce", "broadcast")
    }
    require(keys == required | {(2, 8, "all_reduce", a) for a in ["Ring", "Tree"]}, keys)
    write_csv("nccl.csv", rows)
    return dict(runs=len(keys), rows=len(rows), validation=Counter(row["validation"] for row in rows))


def read(t, name):
    m = t.getmember(name)
    require(m.isfile() and m.size < 128 << 20, name)
    return t.extractfile(m).read()


def lines(t, name):
    return [json.loads(s) for s in read(t, name).splitlines()]


def validate(t, prefix):
    stats = json.loads(read(t, prefix + "/stats.json"))
    require(
        stats["closed"] and not stats["shutdown_error"] and not stats["errors"] and stats["cupti_dropped"] == 0,
        stats,
    )
    events = lines(t, prefix + "/events.jsonl")
    require(not any("gap" in e for e in events), prefix)
    receipts = lines(t, prefix + "/streams.jsonl")
    sources = defaultdict(list)
    for e in events:
        sources[e["id"]["source_instance"]].append(int(e["id"]["sequence"]))
    end = [r for r in receipts if r["closed"]]
    require(
        len(end) == len(sources) and stats["events"] == len(events) and stats["control"] == len(receipts),
        prefix,
    )
    require({r["source"] for r in end} == sources.keys(), prefix)
    for r in end:
        seen = sources[r["source"]]
        require(
            not r["dropped"] and r["sent"] == len(seen) and sorted(seen) == list(range(1, r["last"] + 1)),
            prefix,
        )
    return events


def copy_direction(event):
    attrs = {
        v["kind"]: base64.b64decode(v["opaque_id"], validate=True).decode()
        for v in event["resources"]
        if v["kind"].startswith("cuda_memcpy")
    }
    require(int(attrs["cuda_memcpy_bytes"]) == 16 << 20, attrs)
    return attrs["cuda_memcpy_kind"]


def device(index):
    with tarfile.open(f"device-{index}.tgz") as t:
        raw = lines(t, "device/peer.jsonl")
        peers = [
            dict(
                host=index,
                src=v["src"],
                dst=v["dst"],
                status=v["status"],
                bytes=v.get("bytes"),
                ns=v.get("median_ns"),
                GBps=v["bytes"] / v["median_ns"] if v.get("bytes") else None,
            )
            for v in raw
        ]
        require(
            {(p["src"], p["dst"]) for p in peers} == {(a, b) for a in range(8) for b in range(8) if a != b},
            index,
        )
        stats = {}
        for mode in ("trace", "faults"):
            root = "device/" + mode
            events = validate(t, root)
            rows = lines(t, root + "/steps.jsonl")
            kinds = Counter(e.get("activity", {}).get("activity_kind") for e in events)
            copies = Counter()
            kernels = []
            entries = {}
            for e in events:
                act = e.get("activity", {})
                kind = act.get("activity_kind")
                if kind == "cuda_kernel":
                    kernels.append(e)
                if kind == "cuda_api":
                    entries[act["correlation_id"]] = e["stamp"]["raw_ns"]
                if kind == "cuda_memcpy":
                    copies[copy_direction(e)] += 1
            require(copies == {"H2D": 38, "D2H": 38, "D2D": 38} and len(kernels) == 38, copies)
            kernels.sort(key=lambda e: e["stamp"]["raw_ns"])
            durations = [e["activity"]["end"]["raw_ns"] - e["stamp"]["raw_ns"] for e in kernels]
            starts = [e["stamp"]["raw_ns"] - entries[e["activity"]["correlation_id"]] for e in kernels]
            measured = [d for i, d in enumerate(durations) if not rows[i]["warmup"] and not rows[i]["slow"]]
            slow = [d for i, d in enumerate(durations) if rows[i]["slow"]]
            if mode == "faults":
                require(rows[-1]["kind"] == "oom" and rows[-1]["status"] == 2 and rows[-1]["recovered"], "oom")
            stats[mode] = dict(
                events=len(events),
                copies=copies,
                kernels=len(kernels),
                error_api=kinds["cuda_api_error"],
                median_kernel_ns=st.median(measured),
                all_kernel_ns=st.median(durations),
                slow_kernel_ns=st.median(slow) if slow else None,
                api_entry_to_start_ns=st.median(starts),
                oom_recovered=mode == "faults",
            )
        ref = list(csv.DictReader(read(t, "device/reference_cuda_gpu_kern_sum.csv").decode().splitlines()))
        require(len(ref) == 1 and int(ref[0]["Instances"]) == 38, ref)
        stats["nsys_median_ns"] = float(ref[0]["Med (ns)"])
        stats["nsys_difference_pct"] = 100 * (stats["trace"]["all_kernel_ns"] / stats["nsys_median_ns"] - 1)
        samples = [
            r.split() for r in read(t, "device/dmon.log").decode().splitlines() if r.startswith("GPU 0 ")
        ]
        stats["dcgm"] = {
            k: max((float(s[j]) for s in samples if s[j].replace(".", "").isdigit()), default=None)
            for j, k in enumerate(["graphics", "sm_active", "dram_active", "watts", "degrees", "gpu_util"], 2)
        }
        rows = [e for e in lines(t, "device/numa.jsonl") if not e["warmup"]]
        stats["numa_h2d_ns"] = {
            core: st.median(e["gpu_ns"]["h2d"] for e in rows if e["cpu"] == [core]) for core in (4, 36)
        }
        return peers, stats


def verify_gpu_steps(events, samples):
    """Each synchronous window must cover the full two-stream dependency chain."""
    operations = []
    for event in events:
        activity = event.get("activity", {})
        kind = activity.get("activity_kind")
        if kind not in ("cuda_kernel", "cuda_memcpy"):
            continue
        operation = copy_direction(event) if kind == "cuda_memcpy" else kind
        operations.append((int(event["stamp"]["raw_ns"]), int(activity["end"]["raw_ns"]), operation))
    verify_gpu_sequence(operations, samples)


def verify_gpu_sequence(operations, samples):
    chain = ("H2D", "D2D", "cuda_kernel", "D2H")
    require(len(operations) == len(chain) * len(samples), "incomplete GPU trace")
    ordered = iter(sorted(operations))
    last_end = 0
    for sample in samples:
        require(last_end <= sample["start_ns"], "overlapping GPU windows")
        for expected in chain:
            start, end, actual = next(ordered)
            require(
                actual == expected and sample["start_ns"] <= start < end <= sample["end_ns"],
                "missing or misattributed GPU operation",
            )
        last_end = sample["end_ns"]


def verify_gpu_samples(samples, expected):
    require(len(samples) == 38 and all(
        e["i"] == step and e["warmup"] is (step < 6) and e["mode"] == expected
        and e["host_elapsed_ns"] == e["end_ns"] - e["start_ns"] > 0
        for step, e in enumerate(samples)
    ), "GPU window schedule or timing mismatch")


def verify_timing_profile(events, identity):
    marker = base64.b64encode(b"timing_v1").decode()
    gpu = base64.b64encode(identity["device"].encode()).decode()
    for event in events:
        activity = event["activity"]
        resources = event["resources"]
        require(
            event["provider"] == "etrace-cupti" and event["host_id"] == identity["host"]
            and event["actor"]["kind"] == "cuda_timing_stream"
            and activity["activity_kind"] in ("cuda_kernel", "cuda_memcpy", "cuda_memset")
            and not activity.get("predecessors_complete") and not activity.get("stream_sequence")
            and not any(r["kind"] in ("cuda_command", "cuda_stream", "cuda_external") for r in resources)
            and [r["opaque_id"] for r in resources if r["kind"] == "cuda_capture_mode"] == [marker]
            and [r["opaque_id"] for r in resources if r["kind"] == "gpu" and int(r["generation"]) == 1] == [gpu],
            "wrong device identity or causal fields in a timing-only record",
        )


def ab(index=0, job="trials", *, timing_only=False):
    require(type(index) is int and index in (0, 1), "invalid host")
    require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", job), "invalid job")
    obs = []
    stress = []
    traced = "timing" if timing_only else "trace"
    with tarfile.open(f"{job}-{index}.tgz") as t:
        schedule = json.loads(read(t, f"{job}/schedule.json"))
        require(
            schedule.count(["control", traced]) == schedule.count([traced, "control"]) == 6
            and len(schedule) == 12, "schedule"
        )
        for i, modes in enumerate(schedule + [["control", "runqueue", "shared", "peer", "distant", "control"]]):
            values = {}
            for j, mode in enumerate(modes):
                root = f"{job}/{i}-{j}-{mode}"
                inject = json.loads(read(t, root + "/inject.json"))
                require(all(inject["active_at_end"]), root)
                samples = lines(t, root + "/trial/steps.jsonl")
                if mode in ("shared", "peer", "distant"):
                    verify_contention(lines(t, root + "/background/steps.jsonl"), samples)
                if i == len(schedule) or mode == traced:
                    prefix = root + "/trial"
                    events = validate(t, prefix)
                    verify_gpu_steps(events, samples)
                    stats = json.loads(read(t, prefix + "/stats.json"))
                    require(stats.get("timing_only", False) is timing_only, "capture mode mismatch")
                    if timing_only:
                        require(prefix + "/receipt" not in t.getnames(), "unexpected coverage receipt")
                        verify_timing_profile(events, json.loads(read(t, prefix + "/identity.json")))
                expected = traced if i == len(schedule) else mode
                verify_gpu_samples(samples, expected)
                rows = samples[6:]
                ns = [e["host_elapsed_ns"] for e in rows]
                values[mode] = dict(mean=st.mean(ns), p99=percentile(ns, 0.99), median=st.median(ns))
                if i == len(schedule):
                    stress.append(
                        dict(
                            mode=mode,
                            **values[mode],
                            h2d_ns=st.median(s["gpu_ns"]["h2d"] for s in rows),
                            start_ns=rows[0]["start_ns"],
                            end_ns=rows[-1]["end_ns"],
                        )
                    )
            if i == len(schedule):
                continue
            a, b = values["control"], values[traced]
            obs.append(
                dict(
                    pair=i,
                    first=modes[0],
                    baseline_ns=a["mean"],
                    traced_ns=b["mean"],
                    throughput_loss=100 * (1 - a["mean"] / b["mean"]),
                    latency_growth=100 * (b["mean"] / a["mean"] - 1),
                    p99_growth=100 * (b["p99"] / a["p99"] - 1),
                )
            )
    suffix = (f"-{index}" if index else "") if job == "trials" else f"-{job}-{index}"
    write_csv(f"gpu-ab{suffix}.csv", obs)
    write_csv(f"contention{suffix}.csv", stress)
    return {k: interval([o[k] for o in obs]) for k in ("throughput_loss", "latency_growth", "p99_growth")}


def main():
    result = dict(bench=bench(), devices=[], gpu_ab=ab())
    peers = []
    for i in range(2):
        pairs, stats = device(i)
        peers.extend(pairs)
        result["devices"].append(stats)
    write_csv("peer.csv", peers)
    result["peer_directions"] = sum(1 for p in peers if p["bytes"] == 16 << 20)
    Path("gpu-summary.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result))


if __name__ == "__main__":
    main()
