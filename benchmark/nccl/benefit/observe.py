# SPDX-License-Identifier: Apache-2.0
"""Time isolated DDP interventions from a process outside every rank."""

import argparse
from contextlib import ExitStack
import math
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import time

from contract import HERE, SPLITS, TIMEOUT_S, launches, load_plan
from assurance import cli, digest, encoded, file_digest, parse, read, require, save
from audit import pair_metrics


def terminate(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=3)


def remaining(deadline):
    left = deadline - time.monotonic()
    require(left > 0, "launch deadline exceeded")
    return left


def environment(backend):
    forbidden = ("LD_PRELOAD", "CUDA_INJECTION64_PATH", "NCCL_PROFILER_PLUGIN", "DYLD_INSERT_LIBRARIES")
    require(not any(os.environ.get(key) for key in forbidden), "remove instrumentation before measurement")
    env = dict(os.environ, OMP_NUM_THREADS="1", MKL_NUM_THREADS="1")
    if backend == "gloo":
        env["GLOO_SOCKET_IFNAME"] = "lo0" if sys.platform == "darwin" else "lo"
    else:
        env.update(NCCL_DEBUG="INFO", NCCL_DEBUG_SUBSYS="INIT")
    return env


def launch(root, registered, spec, env):
    work = root / spec["run_id"]
    work.mkdir(mode=0o700)
    world = registered["world"]
    attempt = secrets.token_hex(32)
    save(work / "launch.json", dict(**spec, attempt_id=attempt))
    deadline = time.monotonic() + TIMEOUT_S
    workers = []
    with ExitStack() as stack:
        parent, child = socket.socketpair()
        stack.enter_context(parent)
        stack.enter_context(child)
        for rank in range(world):
            fd = child.fileno() if rank == 0 else -1
            cmd = [sys.executable, str(HERE / "worker.py"), str(work), str(rank), str(fd)]
            child_env = env if spec["backend"] == "gloo" else dict(env, NCCL_DEBUG_FILE=str(work / f"nccl-{rank}.log"))
            process = subprocess.Popen(cmd, pass_fds=(fd,) if rank == 0 else (), env=child_env,
                                       stdin=subprocess.DEVNULL)
            stack.callback(terminate, process)
            workers.append(process)
        child.close()
        parent.settimeout(remaining(deadline))
        require(parent.recv(1) == b"R", "rank zero failed before measurement")
        parent.settimeout(remaining(deadline))
        start = time.monotonic_ns()
        parent.sendall(b"G")
        require(parent.recv(1) == b"D", "rank zero failed during measurement")
        end = time.monotonic_ns()
        for process in workers:
            require(process.wait(timeout=remaining(deadline)) == 0, "DDP worker failed")

    ranks = [parse(read(work / f"rank-{i}.json", 65536)) for i in range(world)]
    logs = []
    if registered["backend"] == "nccl":
        logs = [file_digest(work / f"nccl-{i}.log", 8 << 20) for i in range(world)]
    return dict(run_id=spec["run_id"], attempt_id=attempt, worker_pids=[p.pid for p in workers],
                observer_pid=os.getpid(), start_ns=start, end_ns=end, ranks=ranks, nccl_logs=logs)


def observe(root, registered, split, training_pin):
    env = environment(registered["backend"])
    keys = ("OMP_", "NCCL_", "TORCH_", "CUDA_", "CUBLAS_", "MKL_")
    settings = digest(encoded({k: v for k, v in env.items() if k.startswith(keys) and
                               k not in ("CUDA_VISIBLE_DEVICES", "NCCL_DEBUG_FILE")}))
    root.mkdir(mode=0o700)
    path = root / "observer.jsonl"
    triple = {}
    with path.open("xb") as journal:
        for spec in launches(registered, split, training_pin):
            row = launch(root, registered, spec, env)
            row.update(settings=settings, resolution_ns=math.ceil(time.get_clock_info("monotonic").resolution * 1e9))
            journal.write(encoded(row))
            journal.flush()
            os.fsync(journal.fileno())
            triple[spec["arm"]] = row
            if spec["arm"] == "R":
                pair_metrics(triple, registered["steps"])
                triple.clear()
        os.fchmod(journal.fileno(), 0o400)
    return dict(status="MEASURED", split=split, observer_sha256=file_digest(path, 64 << 20), release_eligible=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("split", choices=SPLITS)
    parser.add_argument("output", type=Path)
    parser.add_argument("--plan-sha256", required=True)
    parser.add_argument("--training-sha256", help="independently retained training receipt pin for holdout")
    args = parser.parse_args()
    os.umask(0o077)
    registered = load_plan(args.plan, args.plan_sha256)
    try:
        return observe(args.output.resolve(), registered, args.split, args.training_sha256)
    except subprocess.TimeoutExpired as error:
        raise ValueError("DDP worker timeout") from error


if __name__ == "__main__":
    raise SystemExit(cli(main))
