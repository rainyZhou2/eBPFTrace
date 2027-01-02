# SPDX-License-Identifier: Apache-2.0
"""Score four predeclared two-host restarts from raw archives, retaining every pair."""

import argparse
from collections import Counter
import json
from pathlib import Path
import random
import statistics

from business import rows, summarize, training_report
from evidence import archive, require
from metrics import percentile
from paired_plan import PAIRS, RESTARTS


def receiver_lifecycle(files, rank, windows):
    key = f"{rank}/receiver.json"
    if key not in files:
        require(all(row.get("collector_pid") is None for row in windows), "missing receiver lifecycle")
        return None
    info = json.loads(files[key])
    require(
        isinstance(info, dict)
        and all(
            type(info.get(name)) is int and info[name] > 0
            for name in ("startup_ns", "shutdown_ns", "pid", "windows")
        )
        and info["windows"] == PAIRS,
        "invalid receiver lifecycle",
    )
    for row in windows:
        expected = info["pid"] if row["traced"] else None
        actual = row.get("collector_pid")
        require(
            row["pid"] != info["pid"] and type(actual) is type(expected) and actual == expected,
            "wrong receiver",
        )
    return info


def check_arm(files, rank, pair, hosts, sources):
    arm = f"arm-{pair}"
    prefix = f"{rank}/{arm}/"
    check_delivery(files, prefix, arm, hosts, sources)


def check_delivery(files, prefix, arm, hosts, sources):
    identities, closed = {}, set()
    pulses, watermarks = Counter(), Counter()
    for item in rows(files[prefix + "receipts.jsonl"]):
        provider, source = item["provider"], item["source"]
        require(isinstance(source, str) and 0 < len(source) <= 256, "invalid training source")
        pulses[source] += 1
        require(
            item["host"] in hosts
            and item["job"] == arm
            and item["dropped"] == 0
            and source not in closed
            and item["pulse"] == pulses[source]
            and type(item["closed"]) is bool
            and (item["pulse"] > 1 or (not item["closed"] and item["last"] == 0))
            and watermarks[source] <= item["last"] == item["sent"] == item["watermark"]
            and item["first"] == int(item["last"] > 0),
            "receipt scope or delivery failure",
        )
        require(identities.setdefault(provider, source) == source, "changed stream")
        watermarks[source] = item["last"]
        if item["closed"]:
            closed.add(source)
    require(
        set(identities) == {"etrace-workload", "etrace-pytorch"}
        and len(closed) == 2
        and closed == set(identities.values())
        and sources.isdisjoint(closed),
        "missing or repeated training stream",
    )
    sequences = Counter()
    for event in rows(files[prefix + "events.jsonl"]):
        source = event["id"]["source_instance"]
        sequences[source] += 1
        require(
            event["host_id"] in hosts
            and identities.get(event["provider"]) == source
            and int(event["id"]["sequence"]) == sequences[source],
            "event ownership or order mismatch",
        )
    require(sequences == watermarks, "training receipt count mismatch")
    sources.update(closed)


def check_rank(files, rank, hosts, sources):
    windows = rows(files[f"{rank}/windows.jsonl"])
    require(len(windows) == 2 * PAIRS, "missing windows")
    pid = windows[0]["pid"]
    require(type(pid) is int and pid > 0 and all(type(w["pid"]) is int and w["pid"] == pid for w in windows),
            "training worker changed across windows")
    receiver = receiver_lifecycle(files, rank, windows)
    placement = set()
    for row in windows:
        cpus = tuple(tuple(row[k]) for k in ("worker_cpus", "capture_cpus", "cpus"))
        require(len(cpus[0]) > 0 and len(cpus[1]) == 2 and len(cpus[2]) == 1, "unisolated worker")
        placement.add((row["uuid"], cpus))
        if row["traced"]:
            check_arm(files, rank, row["pair"], hosts, sources)
    require(len(placement) == 1, "training placement changed")
    return placement.pop(), receiver, pid


def placement_proof(report, sources):
    placement, launches = [], []
    for i in (0, 1):
        files = archive(Path("."), report["job"], i)
        hosts = {
            json.loads(v)["host"]
            for k, v in files.items()
            if k.startswith("counters/") and k.endswith("-before.json")
        }
        require(len(hosts) == 1, "ambiguous host")
        assigned = set()
        processes = set()
        for rank in range(i * 8, i * 8 + 8):
            (gpu, cpus), receiver, worker = check_rank(files, rank, hosts, sources)
            rank_pids = (worker, receiver["pid"]) if receiver else (worker,)
            for pid in rank_pids:
                require(pid not in processes, "shared process across ranks")
                processes.add(pid)
            for group in cpus:
                for cpu in group:
                    require(type(cpu) is int and cpu >= 0 and cpu not in assigned, "shared or invalid CPU")
                    assigned.add(cpu)
            placement.append((next(iter(hosts)), gpu, cpus, receiver is not None))
            launches.append(receiver)
    require(len({entry[-1] for entry in placement}) == 1, "mixed receiver modes")
    if launches[0]:
        report["receivers"] = launches
    return placement


def clustered_interval(values):
    require(len(values) == RESTARTS and all(len(v) == PAIRS for v in values), "incomplete restart coverage")
    rng = random.Random(3701)
    samples = [
        statistics.mean(v for run in rng.choices(values, k=RESTARTS) for v in rng.choices(run, k=PAIRS))
        for _ in range(5000)
    ]
    return dict(low=percentile(samples, 0.025), high=percentile(samples, 0.975))


def comparison(reports, case):
    groups = [[v for v in job["pairs"] if v["case"] == case] for job in reports]
    intervals = {k: clustered_interval([[v[k] for v in run] for run in groups]) for k in ("loss", "p99")}
    individual = [job["measurements"][case]["loss"] for job in reports]
    return dict(
        pooled=summarize([v for run in groups for v in run]),
        clustered=intervals,
        stable=all(item["high"] <= 1 for item in individual) and intervals["loss"]["high"] <= 1,
    )


def review(jobs, library, steps, ports, *, schedule_seed=None):
    require(len(set(jobs)) == len(jobs) == RESTARTS, "four distinct launch names required")
    sources, comms = set(), set()
    reports = []
    baseline = None
    for i, job in enumerate(jobs):
        report = training_report(job, library, steps, ports, schedule_seed=schedule_seed,
                                 restart=i if schedule_seed is not None else None)
        comm = report["network"]["comm_id"]
        require(comm not in comms, "repeated NCCL communicator")
        comms.add(comm)
        placement = placement_proof(report, sources)
        if baseline is None:
            baseline = placement
        require(placement == baseline, "GPU, host, CPU or receiver mode changed")
        reports.append(report)
    return dict(
        steps=steps,
        runs=reports,
        distinct_streams=len(sources),
        results={case: comparison(reports, case) for case in ("ddp", "reduce")},
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jobs", nargs=RESTARTS)
    parser.add_argument("--native-sha256", required=True)
    parser.add_argument("--schedule-seed", type=int)
    parser.add_argument("--steps", type=int, default=500)
    parser.add_argument("--hca", action="append", required=True)
    args = parser.parse_args()
    result = review(args.jobs, args.native_sha256, args.steps, args.hca, schedule_seed=args.schedule_seed)
    print(json.dumps(result, allow_nan=False, indent=2))
