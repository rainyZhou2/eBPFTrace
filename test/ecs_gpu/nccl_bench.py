"""Relay the Open MPI daemon launch over two pinned controller connections."""

import json
import shlex
import signal
import subprocess as sp
import sys
from pathlib import Path

from lab import ENV, NET, ssh

OPS = ("all_reduce", "all_gather", "reduce_scatter", "alltoall", "broadcast", "reduce")
SIZES = [(h, w) for h in (1, 2) for w in (1, 2, 4, 8)]


def expire(*_):
    raise TimeoutError("MPI deadline")


def bench(h, w, op, algo="auto"):
    key = f"{h}x{w}-{op}-{algo}"
    filename = Path("bench") / (key + ".log")
    if filename.exists():
        raise FileExistsError(key)
    hosts = ",".join(f"{addr}:{w}" for addr in NET[:h])
    exe = "/usr/local/nccl_tests_cuda_12.8/build/" + op + "_perf"
    options = "-x NCCL_DEBUG=INFO -x NCCL_DEBUG_SUBSYS=INIT,NET -x NCCL_SOCKET_IFNAME -x NCCL_SOCKET_FAMILY"
    if algo != "auto":
        options += " -x NCCL_ALGO=" + algo + " -x NCCL_IB_DISABLE=1"
    command = f"timeout -k 4 85 mpirun --allow-run-as-root --bind-to none --mca btl_tcp_if_include eth0 --mca oob_tcp_if_include eth0 --mca plm_rsh_agent /bin/echo -np {h * w} --host {hosts} {options} {exe} -b 4K -e 16M -f 16 -g 1 -n 6 -w 3 -c 1"
    signal.alarm(100)
    peers = []
    try:
        with filename.open("x") as out, filename.with_suffix(".err").open("x") as err:
            leader = sp.Popen(ssh(0) + [ENV + command], stdout=sp.PIPE, stderr=err, text=True)
            peers.append(leader)
            if h == 2:
                line = leader.stdout.readline()
                argv = shlex.split(line)
                if argv[:2] != [NET[1], "orted"] or len(argv) > 100 or "orte_hnp_uri" not in argv:
                    out.write(line)
                    raise RuntimeError("missing MPI launcher", line)
                peer = sp.Popen(
                    ssh(1)
                    + [
                        ENV
                        + shlex.join(["timeout", "-k", "3", "82", "/usr/local/openmpi/bin/orted", *argv[2:]])
                    ],
                    stdout=err,
                    stderr=err,
                )
                peers.append(peer)
            for line in leader.stdout:
                out.write(line)
            rc = [p.wait(timeout=12) for p in peers]
            print(key, rc, flush=True)
        data = filename.read_text()
        if (
            any(rc)
            or "# Out of bounds values : 0 OK" not in data
            or (h == 2 and "Using network Socket" not in data and "Using network IB" not in data)
        ):
            raise RuntimeError(key, rc, data[-400:])
        filename.with_suffix(".json").write_text(
            json.dumps(dict(nodes=h, width=w, op=op, algorithm=algo, exit=rc, command=command))
        )
    finally:
        signal.alarm(0)
        for p in peers:
            if p.poll() is None:
                p.terminate()
                p.wait(timeout=10)


if __name__ == "__main__":
    signal.signal(signal.SIGALRM, expire)
    Path("bench").mkdir(exist_ok=True)
    for h, w in reversed(SIZES):
        for op in OPS:
            for algo in ["auto", "Ring", "Tree"] if h == 2 and w == 8 and op == "all_reduce" else ["auto"]:
                key = f"{h}x{w}-{op}-{algo}"
                if Path(f"bench/{key}.json").exists():
                    continue
                bench(h, w, op, algo)
                if "--once" in sys.argv:
                    sys.exit()
