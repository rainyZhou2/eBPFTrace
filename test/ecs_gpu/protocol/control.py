# SPDX-License-Identifier: Apache-2.0
"""Bounded line protocol shared by the pinned controller and per-node supervisor."""

import json
import re
import subprocess

ERDMA_PORTS = ("erdma_0:1", "erdma_1:1")


def network_options(mode):
    if mode == "0":
        return {"NCCL_IB_DISABLE": "1"}
    if mode != "1":
        raise ValueError("unexpected transport mode")
    return dict(NCCL_NET="IB", NCCL_IB_DISABLE="0", NCCL_IB_HCA="=" + ",".join(ERDMA_PORTS),
                NCCL_IB_MERGE_NICS="0", NCCL_IB_QPS_PER_CONNECTION="1")


def geometry(job):
    match = re.fullmatch(r"(vendor|baseline|measured)([0-9]{1,4}|f16[0-9]{0,3})", job)
    if not match:
        raise ValueError("unsupported experiment ID")
    return match[1], 16 if match[2].startswith("f") else 2


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=4)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=4)


def receive(procs, stage, offset=0):
    rows = []
    for rank, proc in enumerate(procs, offset):
        line = proc.stdout.readline(16384)
        if not line or not line.endswith("\n"):
            raise RuntimeError(f"incomplete {stage} from rank {rank}")
        message = json.loads(line)
        if message["rank"] != rank or stage not in message:
            raise RuntimeError(f"unexpected {stage} from rank {rank}")
        rows.append(message)
    return rows


def broadcast(procs, value):
    for proc in procs:
        proc.stdin.write(str(value) + "\n")
        proc.stdin.flush()
