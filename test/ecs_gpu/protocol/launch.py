# SPDX-License-Identifier: Apache-2.0
"""Start an isolated NCCL group over the existing pinned SSH connections."""

from contextlib import ExitStack
import argparse
import json
from pathlib import Path
import re
import signal
import subprocess
import time

from control import broadcast, geometry, receive, stop
from lab import ENV, fetch, ssh


def expire(*_):
    raise TimeoutError("two-host protocol deadline")


def start(group, rank, job, duplex, erdma):
    cmd = (
        ENV
        + f"""
export PYTHONPATH=$PWD/sdk/framework:$PWD
export ETRACE_WAIT_DUPLEX={int(duplex)}
export ETRACE_WAIT_ERDMA={int(erdma)}
mkdir {job}
cd {job}
chronyc tracking >clock-before
exec timeout -k 4 80 /usr/bin/python3 -u -B ../protocol/node.py {rank} {job}
"""
    )
    proc = subprocess.Popen(
        ssh(rank) + [cmd],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=group.enter_context(Path(f"{job}-{rank}.err").open("xb")),
        text=True,
    )
    group.enter_context(proc)
    group.callback(stop, proc)
    return proc


def experiment(job, duplex=False, erdma=False):
    variant, world = geometry(job)
    if duplex and variant != "measured":
        raise ValueError("duplex observation requires the instrumented NCCL library")
    previous = signal.signal(signal.SIGALRM, expire)
    try:
        signal.alarm(90)
        with ExitStack() as group:
            procs = [start(group, rank, job, duplex, erdma) for rank in range(2)]
            uid = receive(procs, "uid")[0]["uid"]
            if not re.fullmatch("[0-9a-f]{256}", uid):
                raise ValueError("invalid communicator")
            broadcast(procs, uid)
            nodes = receive(procs, "ready")
            rows = [row for node in nodes for row in node["ready"]]
            if (
                [row["rank"] for row in rows] != list(range(world))
                or len({row["comm_digest"] for row in rows}) != 1
                or len({row["gpu"] for row in rows}) != world
                or len({row["host"] for row in rows}) != 2
                or any(row["job"] != job or row["nranks"] != world for row in rows)
                or any(row.get("transport", "socket") != ("erdma" if erdma else "socket") for row in rows)
            ):
                raise ValueError("communicator or host mismatch")
            start_ns = time.time_ns() + 4_000_000_000
            broadcast(procs, start_ns)
            receive(procs, "done")
            if any(p.wait(timeout=10) for p in procs):
                raise RuntimeError("failed rank")
        with Path(job + ".json").open("x") as out:
            json.dump(dict(job=job, start_ns=start_ns, ranks=rows), out)
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previous)
    for rank in range(2):
        fetch(job, rank)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job")
    parser.add_argument("--duplex", action="store_true", help="use the isolated send/receive observer")
    parser.add_argument("--erdma", action="store_true", help="require the two private eRDMA HCAs on both nodes")
    args = parser.parse_args()
    experiment(args.job, args.duplex, args.erdma)
