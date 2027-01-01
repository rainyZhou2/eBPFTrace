# SPDX-License-Identifier: Apache-2.0
"""Supervise one isolated NCCL rank per GPU under the host's process-group deadline."""

from contextlib import ExitStack
import os
from pathlib import Path
import socket
import sys
import subprocess

from collectives import send, smi
from control import ERDMA_PORTS, broadcast, geometry, receive, stop


def inventory(job, phase):
    probe = Path(__file__).resolve().parents[1] / "fabric/probe.py"
    folder = Path("counters")
    if phase == "before":
        folder.mkdir(mode=0o700)
    for endpoint in ERDMA_PORTS:
        hca, port = endpoint.split(":")
        cmd = [sys.executable, "-B", str(probe), "--job", job, "--host", socket.gethostname(),
               "--hca", hca, "--port", port]
        with (folder / f"{hca}-{phase}.json").open("xb") as stream:
            subprocess.run(cmd, stdout=stream, timeout=5, check=True)


def worker(group, rank, world, job):
    root = Path(__file__).resolve().parents[1]
    runtime = root / "rt"
    cwd = root / job
    if world > 2:
        cwd /= str(rank)
        cwd.mkdir(mode=0o700)
    cmd = [
        str(runtime / "ld-linux-x86-64.so.2"),
        "--library-path",
        str(runtime) + ":" + os.environ["LD_LIBRARY_PATH"],
        "/usr/bin/python3",
        "-u",
        "-B",
        str(root / "protocol/runner.py"),
        str(rank),
        job,
    ]
    proc = subprocess.Popen(
        cmd,
        cwd=cwd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=group.enter_context((cwd / "stderr").open("xb")),
        text=True,
    )
    group.enter_context(proc)
    group.callback(stop, proc)
    return proc


def run(index, job):
    _, world = geometry(job)
    if index not in (0, 1) or Path.cwd().name != job:
        raise ValueError("unexpected host index or job")
    if smi("compute-apps=gpu_uuid,pid"):
        raise RuntimeError("host has active GPU compute processes")
    width = world // 2
    offset = index * width
    erdma = os.environ.get("ETRACE_WAIT_ERDMA") == "1"
    if erdma:
        inventory(job, "before")
    with ExitStack() as group:
        procs = [worker(group, offset + i, world, job) for i in range(width)]
        send(rank=index, uid=receive(procs, "uid", offset)[0]["uid"])
        broadcast(procs, input())
        rows = receive(procs, "ready", offset)
        owners = sorted(line.split(", ") for line in smi("compute-apps=gpu_uuid,pid"))
        if owners != sorted([row["gpu"], str(proc.pid)] for row, proc in zip(rows, procs)):
            raise RuntimeError("GPU owner mismatch")
        send(rank=index, ready=rows)
        broadcast(procs, int(input()))
        receive(procs, "done", offset)
        if any(proc.wait(timeout=10) for proc in procs):
            raise RuntimeError("rank exit failure")
    if erdma:
        inventory(job, "after")
    send(rank=index, done=True)


if __name__ == "__main__":
    run(int(sys.argv[1]), sys.argv[2])
