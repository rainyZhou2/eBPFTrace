"""Compare host SDK boundaries with identical uninstrumented DDP and AllReduce loops."""

import json
import os
from contextlib import nullcontext
from datetime import timedelta
from pathlib import Path
import random
import sys
import time

import torch
from torch import distributed as dist, nn

from facts import capture, audit
from inference import DistributedTraining, TrainingUnit

WARM = 12
MEASURE = 100
PAIRS = 12


def workload(rank, local):
    torch.manual_seed(471)
    model = nn.parallel.DistributedDataParallel(
        nn.Sequential(nn.Linear(512, 512), nn.ReLU(), nn.Linear(512, 512)).cuda(),
        device_ids=[local],
        bucket_cap_mb=1,
    )
    opt = torch.optim.SGD(model.parameters(), lr=0.01)
    original = [p.detach().clone() for p in model.parameters()]
    torch.manual_seed(492 + rank)
    batch = torch.randn(128, 512, device="cuda")
    payload = torch.empty(262144, device="cuda")

    def reset():
        with torch.no_grad():
            for param, start in zip(model.parameters(), original, strict=True):
                param.copy_(start)

    def ddp():
        opt.zero_grad(set_to_none=True)
        with torch.autocast("cuda", dtype=torch.bfloat16):
            loss = model(batch).float().square().mean()
        loss.backward()
        opt.step()
        torch.cuda.synchronize()
        return loss.detach()

    def collective():
        payload.fill_(rank + 1)
        dist.all_reduce(payload)
        torch.cuda.synchronize()
        return payload

    def snapshot():
        return torch.cat(
            [p.detach().float().flatten() for p in model.parameters()]
        ).cpu()

    return reset, ddp, collective, snapshot


def timed(action, rank, cb, phase):
    for _ in range(WARM):
        action()
    dist.barrier(device_ids=[torch.cuda.current_device()])
    torch.cuda.synchronize()
    times = []
    start = time.monotonic_ns()
    for i in range(MEASURE):
        tick = time.monotonic_ns()
        t = time.time_ns()
        result = action()
        if cb:
            cb.phase(TrainingUnit(i, 0, 0, "world", rank), phase, t, time.time_ns())
        times.append(time.monotonic_ns() - tick)
    elapsed = time.monotonic_ns() - start
    if not torch.isfinite(result).all().item():
        raise ValueError("nonfinite output")
    if phase == "COLLECTIVE" and not (result == 136).all().item():
        raise ValueError("AllReduce mismatch")
    return dict(elapsed=elapsed, steps=times, checksum=result.sum().item())


def compare(out, local):
    rank = dist.get_rank()
    if dist.get_world_size() != 16 or local != rank % 8:
        raise RuntimeError("two eight-GPU hosts required")
    out = out / str(rank)
    out.mkdir(mode=0o700)
    reset, ddp, collective, _ = workload(rank, local)
    schedule = [(True, False), (False, True)] * (PAIRS // 2)
    random.Random(3778).shuffle(schedule)
    with (out / "windows.jsonl").open("x", buffering=1) as fp:
        for n, pair in enumerate(schedule):
            for traced in pair:
                reset()
                key = f"arm-{n}"
                dest = out / key
                ctx = nullcontext((None, {}))
                if traced:
                    dest.mkdir()

                    def setup(sender):
                        return DistributedTraining.from_torch(
                            sender,
                            parallel_mode="DDP",
                            step_contract="ALL",
                            run_key=key,
                            engine_epoch=1,
                        )

                    ctx = capture(
                        dest,
                        str(torch.__version__),
                        1,
                        50000000,
                        callback=setup,
                        job=key,
                    )
                with ctx as (cb, counts):
                    row = dict(
                        rank=rank,
                        pair=n,
                        traced=traced,
                        pid=os.getpid(),
                        uuid=str(torch.cuda.get_device_properties(local).uuid),
                        begin=time.time_ns(),
                        ddp=timed(ddp, rank, cb, "STEP"),
                        reduce=timed(collective, rank, cb, "COLLECTIVE"),
                        end=time.time_ns(),
                    )
                if traced:
                    evidence = audit(dest)
                    row.update(evidence=evidence, delivery=counts)
                    if (
                        not evidence["complete"]
                        or any(counts.values())
                        or any(
                            evidence["kinds"][p] != MEASURE
                            for p in ("STEP", "COLLECTIVE")
                        )
                    ):
                        raise ValueError(("event delivery", counts, evidence))
                print(json.dumps(row, allow_nan=False), file=fp)
            if rank == 0:
                print("pair", n, flush=True)
    dist.barrier(device_ids=[torch.cuda.current_device()])
    # Independent Kineto reference, strictly after the last pair and sender shutdown.
    profile = (
        torch.profiler.profile(
            activities=[
                torch.profiler.ProfilerActivity.CPU,
                torch.profiler.ProfilerActivity.CUDA,
            ]
        )
        if rank == 0
        else nullcontext()
    )
    with profile as trace:
        for _ in range(4):
            ddp()
            collective()
    if trace:
        trace.export_chrome_trace(str(out / "torch.trace.json.gz"))


if __name__ == "__main__":
    local = int(os.environ["LOCAL_RANK"])
    torch.cuda.set_device(local)
    dist.init_process_group("nccl", timeout=timedelta(seconds=50))
    try:
        if len(sys.argv) == 2:
            compare(Path(sys.argv[1]), local)
        elif sys.argv[2:] == ["--checkpoints"]:
            from checkpoint_pairs import compare_checkpoints

            compare_checkpoints(
                Path(sys.argv[1]), local, workload(dist.get_rank(), local)
            )
        else:
            raise ValueError("bad trial")
    finally:
        dist.destroy_process_group()
