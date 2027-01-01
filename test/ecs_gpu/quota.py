"""Apply cgroup v2 limits only inside a new, short-lived group for one test child."""

import json
import os
from pathlib import Path
import secrets
import select
import subprocess
import sys
import time
import tempfile

CGROUP = Path("/sys/fs/cgroup")
MIB = 1 << 20


def stats(group):
    result = {}
    for name in ("cpu.stat", "memory.events", "memory.stat"):
        result[name] = {
            k: int(v)
            for k, v in (
                line.split() for line in (group / name).read_text().splitlines()
            )
        }
    for name in (
        "cpu.max",
        "memory.high",
        "memory.current",
        "memory.max",
        "cgroup.procs",
    ):
        result[name] = (group / name).read_text().strip()
    return result


def wait_message(stream):
    if not select.select([stream], [], [], 30)[0]:
        raise TimeoutError("quota control deadline")
    data = stream.readline(1 << 16)
    if not data:
        raise RuntimeError("quota trial stopped")
    return data.strip()


def child():
    os.sched_setaffinity(0, {26})
    print(os.getpid(), flush=True)
    for mode in ("control", "cpu", "memory", "recovery"):
        if wait_message(sys.stdin) != mode:
            raise ValueError("trial order")
        begin = time.time_ns()
        start = time.process_time_ns()
        if mode == "memory":
            # Use reclaimable clean pages to keep the experiment bounded under memory.high.
            with tempfile.TemporaryFile(dir=Path.cwd()) as handle:
                block = bytes(MIB)
                for _ in range(32):
                    handle.write(block)
                    handle.flush()
                    os.fsync(handle.fileno())
        else:
            total = sum(i * i for i in range(3000000))
            if total <= 0:
                raise ValueError("unexpected computation")
        print(
            json.dumps(
                dict(
                    begin_ns=begin,
                    end_ns=time.time_ns(),
                    cpu_ns=time.process_time_ns() - start,
                )
            ),
            flush=True,
        )
    if wait_message(sys.stdin) != "stop":
        raise RuntimeError("shutdown failed")


def phase(group, proc, mode):
    if (group / "cgroup.procs").read_text().split() != [str(proc.pid)]:
        raise RuntimeError("unexpected group members")
    if mode == "cpu":
        (group / "cpu.max").write_text("10000 100000")
    if mode == "memory":
        (group / "memory.high").write_text(str(24 * MIB))
    begin = stats(group)
    print(mode, file=proc.stdin, flush=True)
    result = json.loads(wait_message(proc.stdout))
    end = stats(group)
    if mode == "cpu":
        (group / "cpu.max").write_text("max 100000")
    if mode == "memory":
        (group / "memory.high").write_text("max")
    return dict(mode=mode, begin=begin, end=end, **result)


def experiment(folder, group):
    sys.path.insert(0, "host/test/ecs_gpu/host")
    from host_session import inspect, running, session, save, snapshot

    binary = Path("host/etrace").resolve()
    (group / "memory.max").write_text(str(128 * MIB))
    (group / "pids.max").write_text("2")
    with (
        (folder / "child.log").open("xb") as log,
        running(
            [sys.executable, "-B", __file__, "child"],
            log,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        ) as proc,
    ):
        if int(wait_message(proc.stdout)) != proc.pid:
            raise ValueError("PID mismatch")
        (group / "cgroup.procs").write_text(str(proc.pid))
        with session(
            binary,
            folder,
            proc.pid,
            "deep",
            probes=["cgroup_quota", "vm_fault"],
            rate=1000,
        ) as (agent, client):
            rows = []
            for mode in ("control", "cpu", "memory", "recovery"):
                rows.append(phase(group, proc, mode))
                save(
                    folder / "evidence.json",
                    dict(pid=proc.pid, group=group.name, rows=rows),
                )
            time.sleep(1.1)
            snapshot(client, agent, folder, 10000, 400)
            save(folder / "status.json", client.get_status())
        print("stop", file=proc.stdin, flush=True)
        if proc.wait(timeout=5):
            raise RuntimeError("quota child failed")
    inspect(binary, folder / "snapshot.etrace")
    for row in rows:
        print(
            row["mode"],
            row["end_ns"] - row["begin_ns"],
            row["end"]["cpu.stat"]["nr_throttled"]
            - row["begin"]["cpu.stat"]["nr_throttled"],
            row["end"]["memory.events"]["high"] - row["begin"]["memory.events"]["high"],
        )


if __name__ == "__main__":
    if sys.argv[1] == "child":
        child()
    else:
        if not {"cpu", "memory", "pids"}.issubset(
            (CGROUP / "cgroup.subtree_control").read_text().split()
        ):
            raise RuntimeError("no delegated CPU, memory and PID controllers")
        folder = Path(sys.argv[1]).resolve()
        folder.mkdir(mode=0o700)
        group = CGROUP / ("etrace-accept-" + secrets.token_hex(8))
        group.mkdir(mode=0o700)
        try:
            experiment(folder, group)
        finally:
            group.rmdir()
            print("removed", group.name, flush=True)
