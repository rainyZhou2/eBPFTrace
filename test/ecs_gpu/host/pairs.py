"""Balanced paired lockchain overhead using the real resident agent and its local SDK."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import random
import signal
import statistics
import subprocess
import sys
import time

from host_session import PROFILES, ROOT, inspect, running, save, session, snapshot

sys.path.insert(0, str(ROOT / "benchmark/overhead"))
from local import digest, latency, percentile, process


def schedule(counts, seed):
    rng = random.Random(seed)
    blocks = []
    for mode, count in counts.items():
        if mode not in PROFILES or type(count) is not int or not 0 <= count <= 60:
            raise ValueError("invalid experiment dimensions")
        blocks.extend([[mode, "off"] if i % 2 else ["off", mode] for i in range(count)])
    rng.shuffle(blocks)
    return blocks


def trial(binary, folder, target_bin, mode, seconds, warmup):
    folder.mkdir()
    trace = folder / "rounds.txt"
    with ExitStack() as stack:
        out = stack.enter_context(trace.open("xb"))
        log = stack.enter_context((folder / "target.log").open("xb"))
        target = stack.enter_context(running([target_bin, "3000"], log, stdin=subprocess.PIPE, stdout=out))
        if mode != "off":
            agent, client = stack.enter_context(session(binary, folder, target.pid, mode))
        target.stdin.write(b"x")
        target.stdin.flush()
        time.sleep(warmup)
        samples = []
        start = time.monotonic_ns()
        for n in range(seconds + 1):
            time.sleep(max(0, n - (time.monotonic_ns() - start) / 1e9))
            sample = dict(time_ns=time.monotonic_ns(), target=process(target.pid))
            if mode != "off":
                sample.update(agent=process(agent.pid), status=client.get_status())
                if sample["status"]["target_pid"] != target.pid:
                    raise RuntimeError("agent followed wrong PID")
                if mode == "blackbox" and n == 1:
                    sample["request"] = client.snapshot(
                        request_id="host-evidence", before_ms=1000, after_ms=1000
                    )
            samples.append(sample)
        if target.poll() is not None or mode != "off" and agent.poll() is not None:
            raise RuntimeError("unexpected exit")
        if mode == "blackbox":
            snapshot(client, agent, folder, 1000, 1000)
    if mode == "blackbox":
        inspect(binary, folder / "snapshot.etrace")
    row = dict(mode=mode, samples=samples, target_pid=target.pid)
    t0, t1 = samples[0]["time_ns"], samples[-1]["time_ns"]
    row.update(latency(trace, t0, t1))
    if mode != "off":
        first, last = samples[0]["agent"], samples[-1]["agent"]
        statuses = [s["status"] for s in samples]
        row["resource"] = dict(
            cpu_cores=(last["cpu_s"] - first["cpu_s"]) * 1e9 / (t1 - t0),
            rss_bytes=last["peak_rss_bytes"],
            write_bytes_s=(last["write_bytes"] - first["write_bytes"]) * 1e9 / (t1 - t0),
            map_bytes_estimate=max(s["map_bytes_estimate"] or 0 for s in statuses) or None,
            bpf_timing_known=all(s["bpf_runtime_known"] for s in statuses),
            gaps=statuses[-1]["etrace_recorder_gap_total"],
            captures=statuses[-1]["etrace_local_capture_total"],
            samples=int(statuses[-1]["samples"]) - int(statuses[0]["samples"]),
            archived=int(statuses[-1]["archived"]) - int(statuses[0]["archived"]),
            pressure=sorted(set(s["delivery_pressure"] for s in statuses)),
        )
    save(folder / "trial.json", row)
    return row


def interval(values, seed):
    rng = random.Random(seed)
    means = [statistics.fmean(rng.choices(values, k=len(values))) for _ in range(5000)]
    lower, upper = percentile(means, 2.5), percentile(means, 97.5)
    status = "INCONCLUSIVE"
    if len(values) >= 30:
        if upper <= 0.01:
            status = "PASS"
        elif lower > 0.01:
            status = "FAIL"
    return dict(mean=statistics.fmean(values), ci95=[lower, upper], status=status)


def summary(rows, seed):
    pairs = {}
    for row in rows:
        if row["mode"] in pairs.setdefault(row["pair"], {}):
            raise ValueError("duplicate arm")
        pairs[row["pair"]][row["mode"]] = row
    if any(len(p) != 2 or "off" not in p or not set(p) <= set(PROFILES) | {"off"} for p in pairs.values()):
        raise ValueError("missing control or mixed treatment pair")
    results = {}
    for mode in PROFILES:
        matched = [pair for pair in pairs.values() if mode in pair]
        if not matched:
            continue
        loss = [1 - p[mode]["rounds_s"] / p["off"]["rounds_s"] for p in matched]
        growth = [p[mode]["latency_ms"]["99"] / p["off"]["latency_ms"]["99"] - 1 for p in matched]
        costs = [p[mode]["resource"] for p in matched]
        results[mode] = dict(
            pairs=len(matched),
            throughput_loss=interval(loss, seed),
            p99_growth=interval(growth, seed),
            mean_agent_cores=statistics.fmean(c["cpu_cores"] for c in costs),
            peak_rss_bytes=max(c["rss_bytes"] for c in costs),
            peak_map_estimate_bytes=max(c["map_bytes_estimate"] or 0 for c in costs) or None,
            mean_write_bytes_s=statistics.fmean(c["write_bytes_s"] for c in costs),
            bpf_timing_known=all(c["bpf_timing_known"] for c in costs),
            captures={k: sum(c["captures"][k] for c in costs) for k in costs[0]["captures"]},
            gaps={k: sum(c["gaps"][k] for c in costs) for k in costs[0]["gaps"]},
            pressure=sorted(set(x for c in costs for x in c["pressure"])),
            inactive=sum(c["samples"] <= 0 or c["archived"] <= 0 for c in costs),
            short_trials=sum(r["rounds"] < 100 for p in matched for r in p.values()),
        )
        result = results[mode]
        if result["inactive"] or result["short_trials"] or any(result["gaps"].values()):
            for metric in ("throughput_loss", "p99_growth"):
                if result[metric]["status"] == "PASS":
                    result[metric]["status"] = "INCONCLUSIVE"
    return results


def run(args):
    args.out.mkdir(mode=0o700)
    target = args.out / "lockchain"
    source = ROOT / "test/scenario/lockchain.c"
    wrapper = ROOT / "benchmark/overhead/timestamp.c"
    subprocess.run(
        [
            "gcc",
            "-pthread",
            "-O1",
            "-fno-omit-frame-pointer",
            "-Wl,--wrap=fflush",
            source,
            wrapper,
            "-o",
            target,
        ],
        timeout=30,
        check=True,
    )
    blocks = schedule({m: args.standard if m == "standard" else args.other for m in PROFILES}, args.seed)
    plan = dict(
        schedule=blocks,
        affinity=sorted(os.sched_getaffinity(0)),
        seconds=args.seconds,
        warmup=args.warmup,
        seed=args.seed,
        sha256={p.name: digest(p) for p in (args.binary, source, wrapper, target)},
    )
    save(args.out / "plan.json", plan)
    rows = []
    with (args.out / "trials.jsonl").open("x") as log:
        for i, arms in enumerate(blocks):
            for mode in arms:
                subdir = args.out / f"{i:03}-{mode}"
                print(time.time_ns(), subdir, flush=True)
                row = trial(args.binary, subdir, target, mode, args.seconds, args.warmup)
                row.update(pair=i, path=subdir.name)
                rows.append(row)
                print(json.dumps(row, allow_nan=False), file=log, flush=True)
                os.fsync(log.fileno())
    save(args.out / "summary.json", summary(rows, args.seed))


def terminate(signum, _frame):
    raise InterruptedError(f"received signal {signum}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--standard", type=int, default=30)
    parser.add_argument("--other", type=int, default=0)
    parser.add_argument("--seconds", type=int, default=5, choices=range(3, 31))
    parser.add_argument("--warmup", type=int, default=2, choices=range(1, 11))
    parser.add_argument("--seed", type=int, default=20270101)
    args = parser.parse_args()
    args.binary = args.binary.resolve(strict=True)
    args.out = args.out.absolute()
    if not (args.standard or args.other):
        parser.error("no pairs requested")
    os.umask(0o077)
    signal.signal(signal.SIGTERM, terminate)
    run(args)
