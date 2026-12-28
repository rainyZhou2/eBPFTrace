# SPDX-License-Identifier: Apache-2.0
"""Measure independent pairs of distributed FP32 training attempts on one isolated host."""

import argparse
from contextlib import contextmanager
from datetime import timedelta
import json
import math
import multiprocessing
import os
from pathlib import Path
import platform
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "benchmark/diagnosis"))
sys.path.insert(0, str(ROOT / "sdk/framework"))
import paired
from score import canonical_digest


def write(stream, row):
    print(json.dumps(row, separators=(",", ":"), allow_nan=False), file=stream, flush=True)


@contextmanager
def capture(work, attempt, rank, counters, clock_error):
    from etrace_flight_recorder import EventSender
    from inference import DistributedTraining

    if attempt["mode"] == "baseline":
        yield None
        return
    stop = threading.Event()
    failures = []
    with tempfile.TemporaryDirectory() as private, socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as rx:
        path = str(Path(private) / "facts")
        rx.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 256 * 1024)
        rx.settimeout(.05)
        rx.bind(path)

        def drain():
            try:
                with (work / f"events-{rank}").open("x", encoding="utf-8") as stream:
                    while True:
                        try:
                            data = rx.recv(65537)
                        except socket.timeout:
                            if stop.is_set():
                                return
                            continue
                        if len(data) > 65536:
                            raise ValueError("oversized datagram")
                        fact = json.loads(data)
                        if fact["job_id"] != attempt["run_id"]:
                            raise ValueError("foreign job")
                        write(stream, dict(run_id=attempt["run_id"], rank=rank, event=fact))
                        counters["facts"] += 1
            except (KeyError, ValueError, TypeError, OSError) as error:
                failures.append(error)

        worker = threading.Thread(target=drain, daemon=True)
        worker.start()
        try:
            with EventSender(path, job_id=attempt["run_id"], host_id="local", clock_error_ns=clock_error) as sender:
                with DistributedTraining.from_torch(sender, run_key=attempt["run_id"], engine_epoch=1,
                                                    parallel_mode=counters["strategy"], step_contract="ALL",
                                                    contract_revision=1) as callbacks:
                    yield callbacks
                counters["dropped"] = callbacks.dropped + callbacks.delivery_errors
        finally:
            stop.set()
            worker.join(5)
            if worker.is_alive():
                raise TimeoutError("capture did not drain")
            if failures:
                raise RuntimeError("capture failed") from failures[0]


def training_rank(directory, rendezvous, spec, attempt, rank):
    import torch
    import torch.distributed as dist
    from inference import TrainingUnit

    work = Path(directory)
    torch.set_num_threads(1)
    cuda = spec["backend"] == "nccl"
    world, strategy = spec["world_size"], spec["strategy"]
    if cuda:
        torch.cuda.set_device(rank)
        torch.backends.cuda.matmul.allow_tf32 = False
    device = torch.device("cuda", rank) if cuda else torch.device("cpu")
    dist.init_process_group(spec["backend"], init_method=rendezvous, rank=rank, world_size=world,
                            timeout=timedelta(seconds=60))
    try:
        width = spec["width"]
        local_width = width // world if strategy == "TP" else width
        torch.manual_seed(attempt["data_seed"] + (rank if strategy == "TP" else 0))
        model = torch.nn.Sequential(torch.nn.Linear(width, local_width, bias=False), torch.nn.ReLU(),
                                    torch.nn.Linear(local_width, width, bias=False)).to(device)
        if strategy == "DDP":
            model = torch.nn.parallel.DistributedDataParallel(model, device_ids=[rank] if cuda else None)
        elif strategy == "FSDP":
            from torch.distributed.fsdp import FullyShardedDataParallel
            model = FullyShardedDataParallel(model, device_id=device)
        else:
            from torch.distributed.nn.functional import all_reduce
        optimizer = torch.optim.SGD(model.parameters(), lr=.01)
        torch.manual_seed(attempt["data_seed"] + (0 if strategy == "TP" else rank))
        data = torch.randn(spec["tokens"], width, device=device, requires_grad=True)
        counters = dict(facts=0, dropped=0, strategy=strategy)
        steps, injections = [], []

        def step(index, callbacks):
            begin = time.time_ns()
            batches = spec["microbatches"]
            if index >= 0 and rank in spec["delay_ranks"] and spec["delay_ms"] and index % 2 == 1:
                injected = time.time_ns()
                time.sleep(spec["delay_ms"] / 1000)
                injections.append(dict(step=index, begin_ns=injected, end_ns=time.time_ns()))
            optimizer.zero_grad(set_to_none=True)
            data.grad = None
            timeline = []
            for microbatch, part in enumerate(data.chunk(batches)):
                before = time.time_ns()
                result = model(part)
                if strategy == "TP":
                    result = all_reduce(result)
                loss = result.square().mean() / batches
                if strategy == "TP":
                    loss = loss / world
                forward = time.time_ns()
                loss.backward()
                timeline.append((microbatch, before, forward, time.time_ns()))
            backward = time.time_ns()
            optimizer.step()
            if cuda:
                torch.cuda.synchronize(device)
            optimized = time.time_ns()
            dist.barrier()
            if cuda:
                torch.cuda.synchronize(device)
            end = time.time_ns()
            if callbacks:
                prefix = f"r{rank}.s{index}."
                gradients = []
                for number, before, forward, finished in timeline:
                    unit = TrainingUnit(index, number, 0, "world", rank)
                    fwd, bwd = prefix + f"f{number}", prefix + f"b{number}"
                    callbacks.phase(unit, "FORWARD", before, forward, operation_id=fwd,
                                    requires=gradients[-1:])
                    callbacks.phase(unit, "BACKWARD", forward, finished, operation_id=bwd, requires=[fwd])
                    gradients.append(bwd)
                if batches > 1:
                    callbacks.phase(unit, "GRADIENT_ACCUMULATION", backward, backward,
                                    operation_id=prefix + "acc", requires=gradients)
                    gradients = [prefix + "acc"]
                callbacks.phase(unit, "OPTIMIZER", backward, optimized, operation_id=prefix + "opt",
                                requires=gradients)
                callbacks.phase(unit, "STEP", begin, end, operation_id=prefix + "step", requires=[prefix + "opt"])
            return loss

        for _ in range(spec["warmup"]):
            step(-1, None)
        with capture(work, attempt, rank, counters, spec["clock_error_ns"]) as callbacks:
            dist.barrier()
            if cuda:
                torch.cuda.synchronize(device)
            started = time.perf_counter_ns()
            for index in range(spec["steps"]):
                before = time.perf_counter_ns()
                last = step(index, callbacks)
                steps.append(time.perf_counter_ns() - before)
            wall = time.perf_counter_ns() - started
            if not torch.isfinite(last).item():
                raise RuntimeError("nonfinite training loss")
        expected = paired.facts_per_step(spec) * len(steps) if attempt["mode"] == "framework" else 0
        if counters["facts"] != expected:
            counters["dropped"] = max(counters["dropped"], abs(counters["facts"] - expected))
        environment = dict(device=torch.cuda.get_device_name(rank) if cuda else platform.machine(),
                           torch=str(torch.__version__), cuda=torch.version.cuda,
                           nccl=torch.cuda.nccl.version() if cuda else None)
        with (work / f"rank-{rank}").open("x", encoding="utf-8") as stream:
            write(stream, dict(**attempt, **counters, rank=rank, status="OK", step_ns=steps, wall_ns=wall,
                               environment=environment, injections=injections))
    finally:
        dist.destroy_process_group()


def launch(work, spec, attempt, timeout):
    processes = []
    deadline = time.monotonic() + timeout
    context = multiprocessing.get_context("spawn")
    try:
        for rank in range(spec["world_size"]):
            process = context.Process(target=training_rank, args=(str(work), (work / "store").as_uri(),
                                                                  spec, attempt, rank))
            process.start()
            processes.append(process)
        for process in processes:
            process.join(max(0, deadline - time.monotonic()))
            if process.exitcode is None:
                return "TIMEOUT"
            if process.exitcode != 0:
                return "FAILED"
        return "OK"
    finally:
        for process in processes:
            if process.is_alive():
                process.terminate()
                process.join(5)
                if process.is_alive():
                    process.kill()
                    process.join(5)
            if not process.is_alive():
                process.close()


def collect(output, spec, timeout, skip):
    output.mkdir(mode=0o700)
    with (output / "manifest.json").open("x", encoding="utf-8") as manifest:
        write(manifest, spec)
    plan_digest = canonical_digest(spec)
    with (output / "timings.jsonl").open("x") as timings, (output / "events.jsonl").open("x") as events, \
            (output / "truth.jsonl").open("x") as truth, (output / "coverage.jsonl").open("x") as coverage:
        for attempt in spec["runs"]:
            with tempfile.TemporaryDirectory(dir=output) as tmp:
                work = Path(tmp).resolve()
                status = "SKIPPED" if skip else launch(work, spec, attempt, timeout)
                for rank in range(spec["world_size"]):
                    result = work / f"rank-{rank}"
                    raw = work / f"events-{rank}"
                    row = dict(**attempt, status=status, rank=rank, reason=skip)
                    if result.exists():
                        row.update(json.loads(result.read_text()), status=status)
                    write(truth, dict(run_id=attempt["run_id"], rank=rank, requested_ms=spec["delay_ms"],
                                      injected=row.pop("injections", []), restored=status == "OK"))
                    write(coverage, dict(run_id=attempt["run_id"], rank=rank, status=status,
                                         facts=row.get("facts"), dropped=row.get("dropped")))
                    write(timings, dict(**row, plan_digest=plan_digest))
                    if raw.exists():
                        with raw.open() as stream:
                            shutil.copyfileobj(stream, events)
    return paired.report(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--backend", choices=("gloo", "nccl"), default="nccl")
    parser.add_argument("--strategy", choices=("DDP", "FSDP", "TP"), default="DDP")
    parser.add_argument("--world-size", type=int, default=2)
    parser.add_argument("--pairs", type=int, default=5)
    parser.add_argument("--steps", type=int, default=100)
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument("--width", type=int, default=512)
    parser.add_argument("--tokens", type=int, default=128)
    parser.add_argument("--microbatches", type=int, default=1)
    parser.add_argument("--seed", type=int, default=71)
    parser.add_argument("--delay-ms", type=int, default=0)
    parser.add_argument("--delay-ranks", type=int, nargs="+", default=[0])
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--peak-flops-s", type=int, nargs="+")
    parser.add_argument("--peak-source")
    args = parser.parse_args()
    try:
        spec = paired.plan(args.pairs, seed=args.seed, world_size=args.world_size, steps=args.steps,
                           warmup=args.warmup, tokens=args.tokens, width=args.width, strategy=args.strategy)
        spec["microbatches"] = args.microbatches
        paired.facts_per_step(spec)
        if (not 0 <= args.delay_ms <= 2000 or not 10 <= args.timeout <= 3600
                or any(rank < 0 or rank >= args.world_size for rank in args.delay_ranks)
                or len(set(args.delay_ranks)) != len(args.delay_ranks)):
            parser.error("invalid injection or timeout")
        if args.peak_flops_s is not None and (not args.peak_source or len(args.peak_source) > 128
                or len(args.peak_flops_s) != args.world_size or any(not 0 < n < 1 << 63 for n in args.peak_flops_s)):
            parser.error("one FP32 peak per device and a source identifier required")
        if any(os.getenv(k) for k in ("NCCL_PROFILER_PLUGIN", "CUDA_INJECTION64_PATH")):
            parser.error("remove profiling hooks for the paired baseline")
        skip = None
        try:
            import torch
            if not torch.distributed.is_available() or (args.backend == "gloo" and not torch.distributed.is_gloo_available()):
                skip = "distributed backend unavailable"
            elif args.backend == "nccl" and (not torch.distributed.is_nccl_available()
                                              or torch.cuda.device_count() < args.world_size):
                skip = "requires NCCL and one CUDA device per rank"
        except ImportError:
            skip = "PyTorch unavailable"
        git = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, timeout=5, text=True)
        spec.update(backend=args.backend, peak_flops_s=args.peak_flops_s, peak_source=args.peak_source,
                    delay_ms=args.delay_ms, delay_ranks=args.delay_ranks, git_sha=git.stdout.strip() or None,
                    image_digest=os.environ.get("ETRACE_IMAGE_DIGEST"), platform=platform.system(),
                    python=platform.python_version(), topology="single_host", capture="private_unix_socket",
                    clock_error_ns=math.ceil(time.get_clock_info("time").resolution * 1e9),
                    clock="rank_local_monotonic", event_clock="local_wall_resolution_only",
                    cross_host_calibrated=False, skip_reason=skip)
        result = collect(args.output, spec, args.timeout, skip)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        parser.error(str(error))
    if skip:
        print("SKIP", skip)
        return 77
    print(json.dumps(result["thresholds"]))
    return int(bool(result["failures"]) or result["thresholds"]["status"] == "FAIL")


if __name__ == "__main__":
    raise SystemExit(main())
