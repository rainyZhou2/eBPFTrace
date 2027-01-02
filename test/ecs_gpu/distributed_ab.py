"""Compare host SDK boundaries with identical uninstrumented DDP and AllReduce loops."""

import argparse
import hashlib
import json
import os
from contextlib import ExitStack, nullcontext
from datetime import timedelta
from pathlib import Path
import time

import torch
from torch import distributed as dist, nn

from facts import capture, audit
from inference import DistributedTraining, TrainingUnit
from paired_plan import PAIRS, schedule
from placement import assigned, layout

WARM = 12
MEASURE = 100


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


def timed(action, rank, cb, phase, steps, emit):
    for _ in range(WARM):
        action()
    dist.barrier(device_ids=[torch.cuda.current_device()])
    torch.cuda.synchronize()
    times = []
    start = time.monotonic_ns()
    for i in range(steps):
        tick = time.monotonic_ns()
        t = time.time_ns()
        result = action()
        if emit is not None:
            emit(i, t, time.time_ns())
        elif cb:
            cb.phase(TrainingUnit(i, 0, 0, "world", rank), phase, t, time.time_ns())
        times.append(time.monotonic_ns() - tick)
    elapsed = time.monotonic_ns() - start
    if not torch.isfinite(result).all().item():
        raise ValueError("nonfinite output")
    if phase == "COLLECTIVE" and not (result == 136).all().item():
        raise ValueError("AllReduce mismatch")
    return dict(elapsed=elapsed, steps=times, checksum=result.sum().item())


def compare(
    out, local, native_library=None, placement=None, steps=MEASURE, *, reuse_collector=False, noise_control=False,
    schedule_seed=None, restart=None,
):
    rank = dist.get_rank()
    if dist.get_world_size() != 16 or local != rank % 8:
        raise RuntimeError("two eight-GPU hosts required")
    out = out / str(rank)
    out.mkdir(mode=0o700)
    reset, ddp, collective, _ = workload(rank, local)
    digest = (
        hashlib.sha256(native_library.read_bytes()).hexdigest()
        if native_library
        else None
    )
    orders = schedule(schedule_seed, restart)
    collector = None
    with ExitStack() as run, (out / "windows.jsonl").open("x", buffering=1) as fp:
        if reuse_collector:
            from rank_receiver import rank_receiver

            with assigned(placement.capture[:1] if placement else None):
                collector = run.enter_context(rank_receiver(out))
        capture_cpus = placement.capture if placement else None
        if collector and capture_cpus:
            capture_cpus = capture_cpus[1:]
        for n, pair in enumerate(orders):
            for treatment in pair:
                traced = treatment and not noise_control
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
                            native_library=native_library,
                        )

                    ctx = capture(
                        dest,
                        str(torch.__version__),
                        1,
                        50000000,
                        callback=setup,
                        job=key,
                        collector=collector,
                    )
                started = time.monotonic_ns()
                with ExitStack() as resources:
                    # The collector process and sender threads inherit the caller's mask at creation.
                    with assigned(capture_cpus):
                        cb, counts = resources.enter_context(ctx)
                        emit = {
                            k: cb.bind_phase(k, parallel_group="world")
                            if cb and native_library
                            else None
                            for k in ("STEP", "COLLECTIVE")
                        }
                    resources.enter_context(
                        assigned([placement.main] if placement else None)
                    )
                    row = dict(
                        rank=rank,
                        pair=n,
                        traced=traced,
                        training_library_sha256=digest,
                        pid=os.getpid(),
                        collector_pid=collector.lifecycle["pid"] if traced and collector else None,
                        cpus=sorted(os.sched_getaffinity(0)),
                        capture_cpus=placement.capture if placement else None,
                        worker_cpus=placement.workers if placement else None,
                        uuid=str(torch.cuda.get_device_properties(local).uuid),
                        begin=time.time_ns(),
                        ddp=timed(ddp, rank, cb, "STEP", steps, emit["STEP"]),
                        reduce=timed(
                            collective,
                            rank,
                            cb,
                            "COLLECTIVE",
                            steps,
                            emit["COLLECTIVE"],
                        ),
                        end=time.time_ns(),
                    )
                    before_close = time.monotonic_ns()
                finished = time.monotonic_ns()
                row.update(
                    session_ns=finished - started, close_ns=finished - before_close
                )
                if noise_control:
                    row["second_control"] = treatment
                if schedule_seed is not None:
                    row.update(schedule_seed=schedule_seed, restart=restart)
                if traced:
                    evidence = audit(dest)
                    row.update(evidence=evidence, delivery=counts)
                    if (
                        not evidence["complete"]
                        or any(counts.values())
                        or any(
                            evidence["kinds"][p] != steps
                            for p in ("STEP", "COLLECTIVE")
                        )
                    ):
                        raise ValueError(("event delivery", counts, evidence))
                print(json.dumps(row, allow_nan=False), file=fp)
            if rank == 0:
                print("pair", n, flush=True)
    if collector:
        if collector.lifecycle["windows"] != PAIRS:
            raise RuntimeError("incomplete rank receiver session")
        with (out / "receiver.json").open("x") as record:
            json.dump(collector.lifecycle, record)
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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--steps", type=int, default=MEASURE)
    parser.add_argument("--schedule-seed", type=int)
    parser.add_argument("--restart", type=int)
    parser.add_argument(
        "--cpu-plan", help="JSON arrays of disjoint logical CPUs, one per local rank"
    )
    parser.add_argument("--reuse-collector", action="store_true", help="one receiver per rank across arms")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--native-library", type=Path)
    mode.add_argument("--checkpoints", action="store_true")
    mode.add_argument("--noise-control", action="store_true", help="measure two uninstrumented arms only")
    args = parser.parse_args()
    schedule(args.schedule_seed, args.restart)
    if args.checkpoints and args.schedule_seed is not None:
        parser.error("restart plans require the training benchmark")
    if args.noise_control and args.reuse_collector:
        parser.error("noise controls cannot launch a collector")
    if not MEASURE <= args.steps <= 500 or (
        args.checkpoints and (args.steps != MEASURE or args.cpu_plan or args.reuse_collector)
    ):
        parser.error(
            "steps must be 100..500 and placement, collector reuse and steps require the training benchmark"
        )
    if args.native_library and not args.native_library.is_absolute():
        parser.error("an absolute path to the training library is required")
    local = int(os.environ["LOCAL_RANK"])
    placement = (
        layout(args.cpu_plan, os.sched_getaffinity(0))[local]
        if args.cpu_plan is not None
        else None
    )
    if placement:
        os.sched_setaffinity(0, placement.workers)
    torch.cuda.set_device(local)
    dist.init_process_group("nccl", timeout=timedelta(seconds=50))
    try:
        if args.checkpoints:
            from checkpoint_pairs import compare_checkpoints

            compare_checkpoints(args.output, local, workload(dist.get_rank(), local))
        else:
            compare(
                args.output, local, args.native_library, placement, args.steps,
                reuse_collector=args.reuse_collector, noise_control=args.noise_control,
                schedule_seed=args.schedule_seed, restart=args.restart,
            )
    finally:
        dist.destroy_process_group()
