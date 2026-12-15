"""Linux CPU control, scheduler baseline and targeted futex capture on one PID."""
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile
import threading
import time
import urllib.request


def measure():
    event = threading.Event()
    samples = []
    started = time.monotonic_ns()
    for _ in range(300):
        before = time.monotonic_ns()
        event.wait(.004)
        samples.append(time.monotonic_ns() - before)
    duration = time.monotonic_ns() - started
    return dict(ops_per_s=len(samples) * 1e9 / duration, p99_ns=sorted(samples)[296],
                median_ns=statistics.median(samples))


def cpu(pid):
    values = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(values[11]) + int(values[12])) / os.sysconf("SC_CLK_TCK")


def ready(proc):
    for _ in range(100):
        if proc.poll() is not None:
            break
        try:
            with urllib.request.urlopen("http://127.0.0.1:9431/readyz", timeout=1) as response:
                if response.status == 200:
                    return
        except OSError:
            time.sleep(.1)
    raise RuntimeError("agent not ready")


def run(mode):
    if mode == "control":
        return measure()
    with tempfile.TemporaryDirectory() as root:
        config = Path(root) / "agent.yaml"
        content = Path("/config/agent.yaml").read_text().split("  adaptive:")[0]
        if mode == "futex_sync":
            content += "  startup_probes: [futex_sync]\n"
        config.write_text(content)
        env = dict(os.environ, ETRACE_PID=str(os.getpid()), ETRACE_JOB_ID="benchmark-" + mode,
                   ETRACE_FACT_SOCKET=str(Path(root) / "agent.sock"))
        proc = subprocess.Popen(["etrace", "agent", "-config", str(config)], env=env)
        try:
            ready(proc)
            time.sleep(.5)
            before = cpu(proc.pid)
            start = time.monotonic()
            result = measure()
            result["agent_cores"] = (cpu(proc.pid) - before) / (time.monotonic() - start)
            with urllib.request.urlopen("http://127.0.0.1:9431/metrics", timeout=2) as response:
                metrics = response.read(1 << 20).decode()
            counters = {line.split()[0]: float(line.split()[1]) for line in metrics.splitlines()
                        if line.startswith("etrace_agent_fact_") and len(line.split()) >= 2}
            if not counters.get("etrace_agent_fact_batches_sent_total"):
                raise RuntimeError("no delivery measured")
            result["rss_kib"] = next(int(line.split()[1]) for line in
                                     Path(f"/proc/{proc.pid}/status").read_text().splitlines()
                                     if line.startswith("VmRSS:"))
            result["counters"] = counters
            return result
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            if proc.returncode:
                raise RuntimeError(f"agent exit {proc.returncode}")


if __name__ == "__main__":
    modes = ["control", "sched_base", "futex_sync"]
    for iteration in range(5):
        for mode in modes:
            print(json.dumps(dict(iteration=iteration, mode=mode, **run(mode))), flush=True)
        modes.append(modes.pop(0))
