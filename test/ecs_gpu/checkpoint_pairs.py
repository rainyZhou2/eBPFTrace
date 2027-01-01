"""End-to-end DDP windows. Time includes host snapshot, readback and completion fence."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import random
import time

import torch
from torch import distributed as dist

from train import checkpoint


def digest(sample):
    return hashlib.sha256(sample.numpy().tobytes()).hexdigest()


def compare_checkpoints(out: Path, local, work):
    rank = dist.get_rank()
    if dist.get_world_size() != 16 or local != rank % 8:
        raise RuntimeError("requires 16 dedicated workers")
    schedule = [(True, False), (False, True)] * 6
    random.Random(3917).shuffle(schedule)
    reset, step, _, snapshot = work
    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        (out / f"{rank}.jsonl").open("x", buffering=1) as file,
    ):
        for pair, order in enumerate(schedule):
            for background in order:
                reset()
                for _ in range(12):
                    step()
                future = None
                timings = []
                dist.barrier(device_ids=[local])
                torch.cuda.synchronize()
                begin = time.time_ns()
                start = time.monotonic_ns()
                for i in range(48):
                    tick = time.time_ns()
                    step()
                    if i == 7:
                        sample = snapshot()
                        if background:
                            future = pool.submit(checkpoint, out, sample)
                        else:
                            receipt = checkpoint(out, sample)
                    timings.append([tick, time.time_ns()])
                if future:
                    receipt = future.result(timeout=20)
                dist.barrier(device_ids=[local])
                torch.cuda.synchronize()
                elapsed = time.monotonic_ns() - start
                end = time.time_ns()
                final = snapshot()
                if (
                    not torch.isfinite(final).all()
                    or not begin <= receipt["begin"] <= receipt["end"] <= end
                ):
                    raise ValueError("checkpoint verification")
                row = dict(
                    rank=rank,
                    uuid=str(torch.cuda.get_device_properties(local).uuid),
                    pair=pair,
                    async_write=background,
                    begin=begin,
                    end=end,
                    elapsed=elapsed,
                    steps=timings,
                    receipt=receipt,
                    saved=digest(sample),
                    final=digest(final),
                )
                print(json.dumps(row), file=file)
            if rank == 0:
                print("pair", pair, flush=True)
