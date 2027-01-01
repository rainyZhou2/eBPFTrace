"""Reconcile raw CUPTI/SDK events, independent device timers and benchmark samples."""

import base64
import csv
import json
import math
import random
import statistics as st
import tarfile
from collections import Counter, defaultdict
from pathlib import Path


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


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
                    attrs = {
                        v["kind"]: base64.b64decode(v["opaque_id"]).decode()
                        for v in e["resources"]
                        if v["kind"].startswith("cuda_memcpy")
                    }
                    require(int(attrs["cuda_memcpy_bytes"]) == 16 << 20, attrs)
                    copies[attrs["cuda_memcpy_kind"]] += 1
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


def ab():
    obs = []
    stress = []
    with tarfile.open("trials-0.tgz") as t:
        schedule = json.loads(read(t, "trials/schedule.json"))
        require(len(schedule) == 12 and sum(p[0] == "control" for p in schedule) == 6, "schedule")
        for i, modes in enumerate(schedule + [["control", "runqueue", "shared", "peer", "distant", "control"]]):
            values = {}
            for j, mode in enumerate(modes):
                root = f"trials/{i}-{j}-{mode}"
                inject = json.loads(read(t, root + "/inject.json"))
                require(all(inject["active_at_end"]), root)
                if i == len(schedule) or mode == "trace":
                    events = validate(t, root + "/trial")
                    require(
                        sum(e.get("activity", {}).get("activity_kind") == "cuda_kernel" for e in events) == 38,
                        root,
                    )
                rows = [e for e in lines(t, root + "/trial/steps.jsonl") if not e["warmup"]]
                require(len(rows) == 32, root)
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
            a, b = values["control"], values["trace"]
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
    write_csv("gpu-ab.csv", obs)
    write_csv("contention.csv", stress)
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
