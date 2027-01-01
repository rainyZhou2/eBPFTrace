"""Private PID-scoped eTrace agent lifecycle for Linux host acceptance."""

from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "sdk/capture/python"))

# sampling %, events/s, Linux facts, wakeup depth
PROFILES = {
    "minimum": (1, 1500, False, 0),
    "standard": (10, 2500, False, 1),
    "tiered": (10, 2500, True, 1),
    "adaptive": (10, 2500, True, 1),
    "deep": (100, 10000, True, 4),
    "blackbox": (10, 2500, True, 1),
}
PROBES = ["sched_detail", "futex_sync", "pthread_lock", "vm_fault", "block_io", "irq_activity"]


def configuration(pid, work, mode, probes=None, rate=None, map_mib=None, sample_percent=None):
    percent, eps, linux, depth = PROFILES[mode]
    if sample_percent is not None:
        if type(sample_percent) is not int or not 1 <= sample_percent <= 100:
            raise ValueError("sampling rate must be 1–100%")
        percent = sample_percent
    # Linux-enabled profiles initially reserve half the cap for the off-CPU source.
    if map_mib is None:
        map_mib = 192 if linux else 96
    if type(map_mib) is not int or not 1 <= map_mib <= 512:
        raise ValueError("map budget must be 1–512 MiB")
    cfg = dict(
        schema="etrace.local/v1",
        host_id=platform.node(),
        tenant="local",
        state_dir=str(work / "state"),
        control=dict(socket=str(work / "control.sock"), allowed_uids=[os.geteuid()]),
        baseline=dict(
            sample_percent=percent,
            min_block="10us" if mode == "deep" else "2ms",
            chain_depth=depth,
            interval="1s",
            user_stacks=mode == "deep",
        ),
        causality=dict(
            job_id="host-accept",
            target_pid=pid,
            linux_events=linux,
            events_per_second=rate or eps,
            max_map_bytes=map_mib << 20,
        ),
    )
    if mode == "adaptive":
        cfg["causality"].update(adaptive=True, trigger_wait_ns=15000000, allowed_probes=PROBES)
        cfg["incident"] = dict(enabled=True, before="1s", after="1s", max_probe_ttl="2s")
    elif mode == "deep":
        cfg["causality"]["startup_probes"] = PROBES if probes is None else probes
    elif mode == "tiered":
        cfg["causality"]["startup_probes"] = ["futex_sync"]
    return cfg


def save(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def wait_for(predicate, proc, timeout):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if proc.poll() is not None:
            raise RuntimeError(f"process {proc.pid} exited with status {proc.returncode}")
        value = predicate()
        if value:
            return value
        time.sleep(0.05)
    raise TimeoutError(f"timeout waiting on process {proc.pid}")


@contextmanager
def running(argv, log, **kwargs):
    with subprocess.Popen(argv, stderr=log, **kwargs) as proc:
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


@contextmanager
def session(binary, folder, pid, mode, *, work=None, abrupt=False, **kwargs):
    from etrace_capture import CaptureClient

    with ExitStack() as stack:
        if work is None:
            work = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=folder.parent, prefix="s-")))
        config = folder / "local.yaml"
        spec = configuration(pid, work, mode, **kwargs)
        save(config, spec)
        sock = work / "control.sock"
        log = stack.enter_context((folder / "agent.log").open("xb"))
        proc = stack.enter_context(
            running(
                [binary, "agent", "--local", "--config", config],
                log,
                stdout=log,
                stdin=subprocess.DEVNULL,
            )
        )

        # After SIGKILL a socket inode can survive the old process.
        def live_socket():
            if not sock.is_socket():
                return False
            try:
                client = CaptureClient(sock, job="host-accept", agent_uid=os.geteuid(), timeout_ms=8000)
            except (FileNotFoundError, ConnectionRefusedError):
                return False
            return client

        client = wait_for(live_socket, proc, 20)
        caps = client.get_capabilities()
        save(folder / "capabilities.json", caps)
        if client.get_status()["target_pid"] != pid:
            raise RuntimeError("stale or misdirected session")
        yield proc, client
    if proc.returncode != (-9 if abrupt else 0):
        raise RuntimeError(f"agent shutdown status {proc.returncode}")


def snapshot(client, proc, folder, before_ms, after_ms, *, request_id="host-evidence"):
    options = dict(request_id=request_id, before_ms=before_ms, after_ms=after_ms)
    result = client.snapshot(**options)
    incident = result["incident_id"]
    if client.snapshot(**options)["incident_id"] != incident:
        raise RuntimeError("snapshot request was not idempotent")
    wait_for(lambda: client.get_status(incident)["state"] == "published", proc, 25)
    save(folder / "snapshot.json", client.get_status(incident))
    with client.read_result(incident) as source, (folder / "snapshot.etrace").open("xb") as target:
        shutil.copyfileobj(source, target, 1 << 20)


def inspect(binary, path, html=False):
    for command, extension, args in (
        ("inspect", ".inspect.json", ["--verify"]),
        ("analyze", ".analysis.json", ["--format", "json"]),
    ):
        with path.with_suffix(extension).open("xb") as fp:
            subprocess.run([binary, command, "--input", path, *args], check=True, timeout=45, stdout=fp)
    if not json.loads(path.with_suffix(".inspect.json").read_text())["verified"]:
        raise RuntimeError("archive verification failed")
    if html:
        subprocess.run(
            [binary, "report", "--input", path, "--out", path.with_suffix(".html")], check=True, timeout=45
        )
