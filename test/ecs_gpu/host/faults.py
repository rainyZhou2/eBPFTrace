"""Target-local, recoverable host fault tests with unmodified eTrace PID scopes."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import time

from host_session import HERE, inspect, running, save, session, snapshot, wait_for


def command(cmd, folder, name, codes=(0,), timeout=35):
    result = subprocess.run(cmd, capture_output=True, timeout=timeout)
    (folder / (name + ".out")).write_bytes(result.stdout)
    (folder / (name + ".err")).write_bytes(result.stderr)
    if result.returncode not in codes:
        raise RuntimeError(f"{name} returned {result.returncode}")
    return result


def stress(binary, folder, focused=False):
    folder.mkdir()
    argv = [sys.executable, "-B", HERE / "workload.py", folder]
    with (
        (folder / "target.log").open("xb") as log,
        running(argv, log, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as target,
    ):
        settings = dict(mode="standard", sample_percent=100) if focused else dict(mode="deep")
        with session(binary, folder, target.pid, **settings) as (agent, client):
            identity = dict(
                pid=target.pid,
                affinity=sorted(os.sched_getaffinity(target.pid)),
                cgroup=Path(f"/proc/{target.pid}/cgroup").read_text(),
                namespaces={
                    kind: os.readlink(f"/proc/{target.pid}/ns/{kind}")
                    for kind in ("pid", "mnt", "net", "cgroup")
                },
            )
            save(folder / "target.json", identity)
            with (
                (folder / "pidstat.txt").open("xb") as stats,
                running(["pidstat", "-rudw", "-p", str(target.pid), "1", "30"], log, stdout=stats),
            ):
                target.stdin.write(b"x")
                target.stdin.flush()
                if not select.select([target.stdout], [], [], 45)[0]:
                    raise TimeoutError("workload timeout")
                timeline = json.loads(target.stdout.readline(1 << 20))
                save(folder / "timeline.json", timeline)
            time.sleep(1.2)
            snapshot(client, agent, folder, 3000 if focused else 15000, 500)
            save(folder / "status.json", client.get_status())
        target.stdin.write(b"q")
        target.stdin.close()
        if target.wait(timeout=5) != 0:
            raise RuntimeError("target exit failed")
    inspect(binary, folder / "snapshot.etrace", html=True)


def crash(binary, folder, lockchain):
    from etrace_capture import ControlError

    folder.mkdir()
    with (
        (folder / "target.log").open("xb") as log,
        running([lockchain, "3000"], log, stdin=subprocess.PIPE, stdout=log) as target,
        tempfile.TemporaryDirectory(dir=folder, prefix="s-") as work,
    ):
        target.stdin.write(b"x")
        target.stdin.flush()
        before = folder / "before"
        after = folder / "after"
        before.mkdir()
        after.mkdir()
        with session(binary, before, target.pid, "standard", work=Path(work), abrupt=True) as (agent, client):
            time.sleep(2.2)
            snapshot(client, agent, before, 1500, 500)
            prior = client.get_status()
            save(before / "status.json", prior)
            if int(prior["samples"]) <= 0:
                raise RuntimeError("inactive agent before crash")
            rejected = command(
                [
                    binary,
                    "record",
                    "--pid",
                    str(target.pid),
                    "--duration",
                    "1s",
                    "--out",
                    before / "duplicate.etrace",
                ],
                before,
                "duplicate",
                (3,),
            )
            if b"already being recorded" not in rejected.stderr:
                raise RuntimeError("overlap rejection unrelated to PID ownership")
            t0 = time.time_ns()
            agent.kill()
            if agent.wait(timeout=5) != -signal.SIGKILL:
                raise RuntimeError("failed crash injection")
        with session(binary, after, target.pid, "standard", work=Path(work)) as (agent, client):
            t1 = time.time_ns()
            wait_for(lambda: int(client.get_status()["samples"]) > 0, agent, 8)
            live = client.get_status()
            save(after / "status.json", live)
            if prior["capture_id"] == live["capture_id"] or prior["generation"] != live["generation"]:
                raise RuntimeError("invalid process identity or capture fencing")
            save(
                folder / "timeline.json",
                dict(
                    kill_ns=t0,
                    restart_ready_ns=t1,
                    sample_visible_ns=time.time_ns(),
                    target_pid=target.pid,
                    prior_id=prior["capture_id"],
                    recovered_id=live["capture_id"],
                ),
            )
            try:
                client.snapshot(request_id="host-evidence", before_ms=1000, after_ms=1000)
            except ControlError as error:
                if error.code != 2 or "already bound" not in str(error):
                    raise
                save(after / "replay-rejected.json", dict(code=error.code, message=str(error)))
            else:
                raise RuntimeError("restart allowed reusing a persisted key with changed parameters")
            snapshot(client, agent, after, 1000, 1000, request_id="host-recovered")
    for case in (before, after):
        inspect(binary, case / "snapshot.etrace")
    original = (after / "snapshot.etrace").read_bytes()
    bad = folder / "truncated.etrace"
    bad.write_bytes(original[:-8])
    rejected = command([binary, "inspect", "--input", bad, "--verify"], folder, "truncated", (1, 2, 3, 4, 5))
    save(
        folder / "negative.json",
        dict(
            original=hashlib.sha256(original).hexdigest(),
            deleted_trailer_bytes=8,
            rejection=rejected.returncode,
        ),
    )


def terminate(signum, _frame):
    raise InterruptedError(f"received signal {signum}")


if __name__ == "__main__":
    os.umask(0o077)
    signal.signal(signal.SIGTERM, terminate)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("out", type=Path)
    case = parser.add_mutually_exclusive_group()
    case.add_argument("--lockchain", type=Path)
    case.add_argument("--focused", action="store_true", help="repeat with 100% off-CPU and no Linux details")
    options = parser.parse_args()
    app = options.binary.resolve(strict=True)
    dst = options.out.absolute()
    if options.lockchain:
        crash(app, dst, options.lockchain.resolve(strict=True))
    else:
        stress(app, dst, options.focused)
