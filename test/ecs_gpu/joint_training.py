# SPDX-License-Identifier: Apache-2.0
"""One isolated two-host training arm per torchrun. Start CUPTI before CUDA."""

import argparse
from contextlib import ExitStack, nullcontext
from datetime import timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import time

from evidence import require
from paired_plan import PAIRS, schedule
from placement import assigned, layout


def plan_arm(seed, restart, pair, side):
    require(type(pair) is int and 0 <= pair < PAIRS and type(side) is int and side in (0, 1), "bad arm")
    require(seed is not None, "missing schedule seed")
    traced = schedule(seed, restart)[pair][side]
    return dict(
        schedule_seed=seed,
        restart=restart,
        pair=pair,
        side=side,
        traced=traced,
        job=f"abj{seed}r{restart}p{pair}a{side}",
    )


def visible_device(raw, local):
    ids = raw.split(",")
    unique = {s.removeprefix("GPU-").replace("-", "").lower() for s in ids}
    require(
        len(ids) == len(unique) == 8
        and all(s.startswith("GPU-") for s in ids)
        and all(re.fullmatch("[a-f0-9]{32}", uid) for uid in unique)
        and 0 <= local < 8,
        "expected eight distinct GPU UUIDs",
    )
    return ids[local]


def measure(row, placement, library, steps):
    import torch
    from torch import distributed as dist

    from distributed_ab import workload, timed
    from facts import capture, audit
    from inference import DistributedTraining

    rank = row["rank"]
    torch.cuda.set_device(0)
    dist.init_process_group("nccl", timeout=timedelta(seconds=50))
    try:
        require(dist.get_world_size() == 16 and dist.get_rank() == rank, "unexpected process group")
        reset, ddp, collective, snapshot = workload(rank, 0)
        reset()
        job = row["job"]

        def setup(sender):
            return DistributedTraining.from_torch(
                sender,
                parallel_mode="DDP",
                step_contract="ALL",
                run_key=job,
                engine_epoch=1,
                native_library=library,
            )

        window = nullcontext((None, {}))
        path = Path("training")
        if row["traced"]:
            path.mkdir(mode=0o700)
            window = capture(path, str(torch.__version__), 1, 50000000, callback=setup, job=job)
        with ExitStack() as run:
            with assigned(placement.capture):
                cb, counts = run.enter_context(window)
                emit = {
                    k: cb.bind_phase(k, parallel_group="world") if cb else None
                    for k in ("STEP", "COLLECTIVE")
                }
            with assigned([placement.main]):
                row.update(
                    begin=time.time_ns(),
                    ddp=timed(ddp, rank, cb, "STEP", steps, emit["STEP"]),
                    reduce=timed(collective, rank, cb, "COLLECTIVE", steps, emit["COLLECTIVE"]),
                    end=time.time_ns(),
                )
        params = snapshot()
        require(torch.isfinite(params).all().item(), "nonfinite parameters")
        row["output"] = hashlib.sha256(params.numpy().tobytes()).hexdigest()
        if row["traced"]:
            row.update(evidence=audit(path), delivery=counts)
            require(not any(counts.values()) and row["evidence"]["complete"], "incomplete training capture")
        dist.barrier(device_ids=[0])
    finally:
        dist.destroy_process_group()
    torch.cuda.synchronize()


def launch(args):
    plan = plan_arm(args.schedule_seed, args.restart, args.pair, args.side)
    require(args.output.name == plan["job"], "job does not match planned arm")
    require(
        not any(
            k in os.environ
            for k in (
                "NCCL_PROFILER_PLUGIN",
                "CUDA_INJECTION64_PATH",
                "LD_PRELOAD",
                "ETRACE_FACT_SOCKET",
                "ETRACE_COVERAGE_RECEIPT",
                "ETRACE_DEVICE_MAP_FILE",
                "OLD",
            )
        ),
        "inherited instrumentation",
    )
    local, rank = int(os.environ["LOCAL_RANK"]), int(os.environ["RANK"])
    require(0 <= rank < 16 and local == rank % 8 and os.environ["WORLD_SIZE"] == "16", "rank topology")
    place = layout(args.cpu_plan, os.sched_getaffinity(0))[local]
    device = visible_device(os.environ["CUDA_VISIBLE_DEVICES"], local)
    os.environ.update(CUDA_VISIBLE_DEVICES=device, TEST_JOB=plan["job"])
    directory = args.output.resolve() / str(rank)
    directory.mkdir(mode=0o700)
    os.chdir(directory)
    os.sched_setaffinity(0, place.workers)
    adapter = Path(__file__).resolve().parent / "adapter"
    libs = [args.native_library, adapter / "libetrace-cupti.so", adapter / "libnccl-profiler-etrace.so"]
    row = dict(
        **plan,
        rank=rank,
        host=socket.gethostname(),
        pid=os.getpid(),
        uuid=device,
        boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        workers=place.workers,
        cpus=[place.main],
        capture=place.capture,
        libraries=[hashlib.sha256(p.read_bytes()).hexdigest() for p in libs],
    )
    started = time.monotonic_ns()
    with ExitStack() as run:
        if plan["traced"]:
            from observe import record

            with assigned(place.capture):
                run.enter_context(record(rank, 16))
        measure(row, place, args.native_library, args.steps)
    row["session_ns"] = time.monotonic_ns() - started
    with Path("windows.jsonl").open("x") as fp:
        print(json.dumps(row, allow_nan=False), file=fp)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--native-library", type=Path, required=True)
    parser.add_argument("--cpu-plan", required=True)
    for key in ("schedule-seed", "restart", "pair", "side"):
        parser.add_argument("--" + key, type=int, required=True)
    parser.add_argument("--steps", type=int, default=500)
    args = parser.parse_args()
    if not args.native_library.is_absolute() or not 100 <= args.steps <= 500:
        parser.error("absolute training library path and 100..500 measured steps required")
    launch(args)
