"""Paired lockchain measurements for the Linux local recorder."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "sdk/capture/python"))
from etrace_capture import CaptureClient

LIMITS = dict(cpu_cores=0.2, rss_bytes=256 << 20, map_bytes_estimate=64 << 20,
              write_bytes_s=2 << 20, throughput_loss=0.01, latency_growth=0.03)


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def percentile(values, p):
    return sorted(values)[math.ceil(len(values) * p / 100) - 1]


def latency(path, start, end):
    stamps = [int(line[1:]) for line in path.read_text().splitlines() if line.startswith("@")]
    stamps = [ts for ts in stamps if start <= ts <= end]
    durations = [b - a for a, b in zip(stamps, stamps[1:])]
    if not durations or min(durations) <= 0:
        raise ValueError("missing or invalid lockchain timestamps")
    elapsed = (stamps[-1] - stamps[0]) / 1e9
    return dict(rounds=len(durations), elapsed_s=elapsed, rounds_s=len(durations) / elapsed,
                latency_ms={str(p): percentile(durations, p) / 1e6 for p in (50, 95, 99, 100)})


def process(pid):
    root = Path("/proc") / str(pid)
    stat = (root / "stat").read_text().rsplit(")", 1)[1].split()
    status = dict(line.split(":", 1) for line in (root / "status").read_text().splitlines())
    io = dict(line.split(":", 1) for line in (root / "io").read_text().splitlines())
    return dict(cpu_s=(int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK"),
                peak_rss_bytes=int(status["VmHWM"].split()[0]) * 1024,
                rss_bytes=int(status["VmRSS"].split()[0]) * 1024,
                threads=int(status["Threads"]), fds=len(list((root / "fd").iterdir())),
                write_bytes=int(io["write_bytes"]))


@contextmanager
def child(command, log, **kw):
    with subprocess.Popen(command, stderr=log, **kw) as proc:
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=25)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
                    raise


def start_agent(stack, binary, target, folder, row):
    workspace = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="et-local-", dir="/tmp")))
    sock = workspace / "control.sock"
    config = folder / "local.yaml"
    config.write_text(f"""schema: etrace.local/v1
host_id: {platform.node()}
tenant: local
state_dir: {workspace}/state
control: {{socket: {sock}, allowed_uids: [{os.geteuid()}]}}
baseline: {{sample_percent: 10, min_block: 2ms, interval: 1s, chain_depth: 1, user_stacks: false}}
causality: {{job_id: overhead, target_pid: {target.pid}, linux_events: false}}
""")
    log = stack.enter_context((folder / "agent.log").open("xb"))
    agent = stack.enter_context(child([binary, "agent", "--local", "--config", config],
                                      log, stdout=log, stdin=subprocess.DEVNULL))
    deadline = time.monotonic() + 15
    while not sock.is_socket():
        if agent.poll() is not None or time.monotonic() >= deadline:
            raise RuntimeError(f"agent unavailable, see {folder}/agent.log")
        time.sleep(0.05)
    client = CaptureClient(sock, job="overhead", agent_uid=os.geteuid(), timeout_ms=10000)
    row["capabilities"] = client.get_capabilities()
    return agent, client


def trial(options, row):
    folder = options.out / f"{row['pair']:03}-{row['mode']}"
    folder.mkdir()
    trace = folder / "rounds.txt"
    agent = None
    with ExitStack() as stack:
        output = stack.enter_context(trace.open("xb"))
        log = stack.enter_context((folder / "target.log").open("xb"))
        target = stack.enter_context(child([options.out / "lockchain", str(30 * (options.seconds + 40))],
                                           log, stdin=subprocess.PIPE, stdout=output))
        if row["mode"] == "local":
            agent, client = start_agent(stack, options.binary, target, folder, row)
        target.stdin.write(b"x")
        target.stdin.flush()
        time.sleep(2)
        start = time.monotonic_ns()
        for second in range(options.seconds + 1):
            time.sleep(max(0, second - (time.monotonic_ns() - start) / 1e9))
            sample = dict(time_ns=time.monotonic_ns(), target=process(target.pid))
            if agent:
                sample["agent"] = process(agent.pid)
                status = sample["status"] = client.get_status()
                if status["target_pid"] != target.pid or status["capture_id"] != row["capabilities"]["capture_id"]:
                    raise RuntimeError("stale agent or target")
            row["samples"].append(sample)
        if target.poll() is not None or (agent and agent.poll() is not None):
            raise RuntimeError("early process exit")
    if agent and agent.returncode:
        raise RuntimeError(f"agent exited {agent.returncode}")
    samples = row["samples"]
    row.update(latency(trace, samples[0]["time_ns"], samples[-1]["time_ns"]))
    elapsed = (samples[-1]["time_ns"] - samples[0]["time_ns"]) / 1e9
    row["measurement_s"] = elapsed
    for name in ("target", "agent") if agent else ("target",):
        first, last = samples[0][name], samples[-1][name]
        row[name] = dict(cpu_cores=(last["cpu_s"] - first["cpu_s"]) / elapsed,
                         rss_bytes=last["peak_rss_bytes"],
                         write_bytes_s=(last["write_bytes"] - first["write_bytes"]) / elapsed)
    if agent:
        return resources(row)
    return []


def resources(row):
    agent = row["agent"]
    status = [s["status"] for s in row["samples"]]
    bpf = [s["bpf_cpu_cores"] for s in status if s["bpf_runtime_known"]]
    agent["bpf_cpu_cores"] = statistics.mean(bpf) if len(bpf) == len(status) else None
    agent["map_bytes_estimate"] = max(s["map_bytes_estimate"] or 0 for s in status) or None
    if not agent["map_bytes_estimate"] or int(status[-1]["archived"]) <= int(status[0]["archived"]):
        raise RuntimeError("missing live map or recorder progress")
    if int(status[-1]["samples"]) <= int(status[0]["samples"]):
        raise RuntimeError("no off-CPU workload samples observed")
    failures = [key for key in ("rss_bytes", "map_bytes_estimate", "write_bytes_s")
                if agent[key] > LIMITS[key]]
    if agent["cpu_cores"] + (agent["bpf_cpu_cores"] or 0) > LIMITS["cpu_cores"]:
        failures.append("cpu_cores")
    if any(s["state"] != "BASELINE" or s["delivery_pressure"] != "normal" for s in status):
        failures.append("policy_pressure")
    for name, count in status[-1]["etrace_recorder_gap_total"].items():
        if name != "evicted" and int(count):
            failures.append("gap_" + name)
    return failures


def paired(rows, seed):
    pairs = {}
    for row in rows:
        pairs.setdefault(row["pair"], {})[row["mode"]] = row
    loss, growth = [], []
    for pair in pairs.values():
        baseline, local = pair["baseline"], pair["local"]
        loss.append(1 - local["rounds_s"] / baseline["rounds_s"])
        growth.append(local["latency_ms"]["99"] / baseline["latency_ms"]["99"] - 1)
    result = {}
    for name, values in (("throughput_loss", loss), ("latency_growth", growth)):
        rng = random.Random(seed)
        upper = None
        if len(values) >= 30:
            means = [statistics.mean(rng.choices(values, k=len(values))) for _ in range(5000)]
            upper = percentile(means, 95)
        result[name] = dict(raw=values, mean=statistics.mean(values), upper95=upper)
    return result


def run(args):
    source = ROOT / "test/scenario/lockchain.c"
    compiler = ["gcc", "-O1", "-pthread", "-fno-omit-frame-pointer", "-Wl,--wrap=fflush"]
    subprocess.run(compiler + [source, HERE / "timestamp.c", "-o", args.out / "lockchain"],
                   check=True, timeout=30)
    report = dict(workload="lockchain", kernel=platform.release(), arch=platform.machine(),
                  possible_cpus=Path("/sys/devices/system/cpu/possible").read_text().strip(),
                  affinity=sorted(os.sched_getaffinity(0)), revision=args.revision,
                  sha256={p.name: digest(p) for p in (args.binary, source, HERE / "timestamp.c", args.out / "lockchain")},
                  pairs=args.pairs, seconds=args.seconds, seed=args.seed, limits=LIMITS,
                  trials=[], failures=[], missing=[], outcome="INCOMPLETE")
    result = args.out / "report.json"
    order = [i % 2 for i in range(args.pairs)]
    random.Random(args.seed).shuffle(order)
    try:
        for i, reverse in enumerate(order):
            for mode in (("local", "baseline") if reverse else ("baseline", "local")):
                row = dict(pair=i, mode=mode, samples=[])
                report["trials"].append(row)
                row["failures"] = trial(args, row)
                report["failures"].extend(f"{i}:{item}" for item in row["failures"])
                if row["rounds"] < 100:
                    report["missing"].append(f"{i}:{mode}:100_rounds")
                if mode == "local" and row["agent"]["bpf_cpu_cores"] is None:
                    report["missing"].append(f"{i}:bpf_cpu")
                result.write_text(json.dumps(report, indent=2))
        report["paired"] = paired(report["trials"], args.seed)
        if args.pairs < 30:
            report["missing"].append("30_pairs")
        for key, values in report["paired"].items():
            if values["upper95"] is not None and values["upper95"] > LIMITS[key]:
                report["failures"].append(key)
        report["outcome"] = "FAIL" if report["failures"] else (
            "INSUFFICIENT" if report["missing"] else "WITHIN_MEASURED_LIMITS")
        return int(bool(report["failures"]))
    except Exception as exc:
        report["error"] = str(exc)
        return 2
    finally:
        result.write_text(json.dumps(report, indent=2))
        print(result, report["outcome"], report.get("error", report["failures"]), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--pairs", type=int, default=2)
    parser.add_argument("--seconds", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--revision", default=os.getenv("GIT_SHA"))
    args = parser.parse_args()
    if not (1 <= args.pairs <= 200 and 5 <= args.seconds <= 300):
        parser.error("require 1–200 pairs and 5–300 seconds")
    args.binary = args.binary.resolve(strict=True)
    args.out = args.out.absolute()
    args.out.mkdir(mode=0o700)
    if not args.revision and (ROOT / ".git").is_dir() and shutil.which("git"):
        git = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD"], capture_output=True, timeout=5)
        if git.returncode == 0:
            args.revision = git.stdout.decode().strip()
    def terminate(signum, _frame):
        raise InterruptedError(f"received signal {signum}")

    signal.signal(signal.SIGTERM, terminate)
    sys.exit(run(args))
