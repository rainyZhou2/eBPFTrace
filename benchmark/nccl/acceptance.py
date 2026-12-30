"""Run via torchrun. Emit independent workload timings to stdout for offline comparison."""
import argparse
import contextlib
import json
import os
import pathlib
import sys
import time
from datetime import timedelta


def skip(reason):
    print(f"SKIP: {reason}", flush=True)
    return 77


def gpu_matrix(torch):
    stream = torch.cuda.Stream()
    other = torch.cuda.Stream()
    event = torch.cuda.Event()
    with torch.cuda.stream(stream):
        tensor = torch.ones((512, 512), device="cuda")
        for _ in range(3):
            tensor.add_(1)
        event.record(stream)
    with torch.cuda.stream(other):
        other.wait_event(event)
        result = tensor.clone()
    with torch.cuda.stream(stream):
        event.record(stream)
    torch.cuda.synchronize()
    graph = torch.cuda.CUDAGraph()
    with torch.cuda.graph(graph, stream=stream):
        result.add_(1)
    graph.replay()
    graph.replay()
    torch.cuda.synchronize()
    if result[0, 0].item() != 6:
        raise RuntimeError("CUDA stream or graph replay mismatch")


def driver_version():
    try:
        version = pathlib.Path("/sys/module/nvidia/version").read_text(encoding="ascii").strip()
    except (OSError, UnicodeError):
        return None
    return version if version and len(version) <= 64 else None


def summarise(values):
    ordered = sorted(values)
    if not ordered or ordered[0] < 0:
        raise ValueError("missing or invalid timings")
    return dict(samples=len(ordered), p50_ns=ordered[(50*len(ordered)-1)//100],
                p99_ns=ordered[(99*len(ordered)-1)//100])


def run(args, torch, dist, sender, activity, epoch):
    rank = dist.get_rank()
    local = int(os.environ["LOCAL_RANK"])
    device = torch.device("cuda", local)
    world = dist.get_world_size()
    groups = [dist.group.WORLD, dist.new_group(list(range(world)), timeout=timedelta(seconds=60))]
    if sender:
        from etrace_process_group import ProcessGroupTrace
        traces = [ProcessGroupTrace(sender, pg, group_uuid=f"control-{i}", membership_epoch=epoch)
                  for i, pg in enumerate(groups)]
    gpu_matrix(torch)
    tensor = torch.ones(1 << 18, device=device)
    payload = tensor.numel() * tensor.element_size()
    print(json.dumps(dict(record="environment", rank=rank, local_rank=local, world_size=world,
                          node_rank=os.getenv("GROUP_RANK"), local_world_size=os.getenv("LOCAL_WORLD_SIZE"),
                          torch=torch.__version__, cuda=torch.version.cuda, nccl=torch.cuda.nccl.version(),
                          gpu=torch.cuda.get_device_name(local), driver=driver_version(), mode=args.mode,
                          topology=args.topology, sampling=args.sampling, payload_bytes=payload,
                          steps=args.steps, delay_ms=args.delay_ms, include_broadcast=args.include_broadcast,
                          flight_recorder=args.flight_recorder, membership_epoch=epoch)), flush=True)
    timings = {}

    def record(op, step, before, after, duration, injected_ms=0):
        scenario = "delay" if step % 4 >= 2 else "control"
        timings.setdefault((op, scenario), []).append(duration)
        print(json.dumps(dict(rank=rank, step=step, group=step % 2, op=op, scenario=scenario,
                              host_before_ns=before, host_after_ns=after, elapsed_ns=duration,
                              injected_ms=injected_ms, mode=args.mode, payload_bytes=payload)), flush=True)

    for pg in groups:
        dist.all_reduce(tensor, group=pg)
    dist.barrier()
    torch.cuda.synchronize()
    started = time.monotonic_ns()
    for step in range(args.steps):
        index = step % 2
        dist.barrier()
        delayed = bool(step % 4 >= 2 and rank == 0)
        if delayed:
            time.sleep(args.delay_ms / 1000)
        with activity.prerequisite() if activity else contextlib.nullcontext() as token:
            tensor.fill_(rank + 1)
        start = time.monotonic_ns()
        before = time.time_ns()
        if sender:
            pending = traces[index].all_reduce(tensor, sequence=step, external_id=token)
        else:
            dist.all_reduce(tensor, group=groups[index])
        torch.cuda.synchronize()
        after = time.time_ns()
        elapsed = time.monotonic_ns() - start
        if sender and not pending.poll():
            raise RuntimeError("collective marker incomplete after synchronization")
        if tensor[0].item() != world * (world + 1) // 2:
            raise RuntimeError("all-reduce mismatch")
        record("all_reduce", step, before, after, elapsed, args.delay_ms if delayed else 0)
        if args.include_broadcast:
            bcast_delayed = bool(step % 4 >= 2 and rank == 0)
            if bcast_delayed:
                time.sleep(args.delay_ms / 1000)
            with activity.prerequisite() if activity else contextlib.nullcontext() as btoken:
                tensor.fill_(100 + step if rank == 0 else 0)
            start = time.monotonic_ns()
            b_before = time.time_ns()
            if sender:
                bpending = traces[index].broadcast(tensor, src=0, sequence=step, external_id=btoken)
            else:
                dist.broadcast(tensor, src=0, group=groups[index])
            torch.cuda.synchronize()
            b_after = time.time_ns()
            elapsed = time.monotonic_ns() - start
            if sender and not bpending.poll():
                raise RuntimeError("broadcast marker incomplete after synchronization")
            if tensor[0].item() != 100 + step:
                raise RuntimeError("broadcast mismatch")
            record("broadcast", step, b_before, b_after, elapsed, args.delay_ms if bcast_delayed else 0)
        if rank in (0, 1):
            tensor.fill_(step + 1 if rank == 0 else -1)
            start = time.monotonic_ns()
            before = time.time_ns()
            if sender:
                transfer = traces[index].point_to_point(tensor, sequence=step, src=0, dst=1)
            elif rank == 0:
                dist.send(tensor, 1, group=groups[index])
            else:
                dist.recv(tensor, 0, group=groups[index])
            torch.cuda.synchronize()
            after = time.time_ns()
            elapsed = time.monotonic_ns() - start
            if sender and not transfer.poll():
                raise RuntimeError("point-to-point marker incomplete after synchronization")
            if tensor[0].item() != step + 1:
                raise RuntimeError("point-to-point mismatch")
            record("send" if rank == 0 else "recv", step, before, after, elapsed)
    dist.barrier()
    elapsed = time.monotonic_ns() - started
    print(json.dumps(dict(record="rank_summary", rank=rank, world_size=world, mode=args.mode,
                          elapsed_ns=elapsed, steps_per_second=args.steps * 1e9 / elapsed,
                          timings=[dict(op=op, scenario=scenario, **summarise(samples))
                                   for (op, scenario), samples in sorted(timings.items())])), flush=True)
    if args.flight_recorder:
        records = sender.capture(membership_epoch=epoch)
        print(json.dumps(dict(rank=rank, flight_recorder=records, unsupported=sender.invalid)), flush=True)
        if not records:
            raise RuntimeError("no Flight Recorder entries")
    if sender and sender.dropped:
        raise RuntimeError(f"framework dropped {sender.dropped} datagrams")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["baseline", "framework", "device"], default="device")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--steps", type=int, default=20)
    parser.add_argument("--delay-ms", type=int, default=40)
    parser.add_argument("--flight-recorder", action="store_true")
    parser.add_argument("--include-broadcast", action="store_true")
    parser.add_argument("--topology", help="anonymized hardware and fabric topology identifier")
    parser.add_argument("--sampling", help="probe sampling configuration identifier")
    args = parser.parse_args()
    for value in (args.topology, args.sampling):
        if value is not None and (not value.isprintable() or not value.strip() or len(value) > 128):
            parser.error("topology and sampling labels must be 1..128 printable characters")
    if not 0 <= args.delay_ms <= 2000 or not 4 <= args.steps <= 10000:
        parser.error("--delay-ms must be 0..2000 and --steps must be 4..10000")
    if args.flight_recorder and args.mode == "baseline":
        parser.error("Flight Recorder requires an instrumented run")
    if int(os.getenv("WORLD_SIZE", "0")) < 2:
        return skip("requires torchrun with two or more ranks")
    if args.flight_recorder:
        os.environ.setdefault("TORCH_NCCL_TRACE_BUFFER_SIZE", "4096")
    if args.mode == "baseline" and any(os.getenv(k) for k in ("CUDA_INJECTION64_PATH", "NCCL_PROFILER_PLUGIN")):
        parser.error("unset profiling hooks for baseline")
    try:
        import torch
        import torch.distributed as dist
    except ImportError:
        return skip("PyTorch unavailable")
    if not dist.is_nccl_available() or torch.version.cuda is None:
        return skip("PyTorch NCCL backend unavailable")
    local = int(os.environ["LOCAL_RANK"])
    with contextlib.ExitStack() as stack:
        sender = activity = None
        epoch = None
        if args.mode != "baseline":
            sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "sdk/framework"))
            from etrace_flight_recorder import EventSender
            from etrace_process_group import ActivitySession
            path = os.environ["ETRACE_FACT_SOCKET"]
            if not pathlib.Path(path).is_socket():
                return skip("agent socket unavailable")
            epoch = int(os.environ["ETRACE_MEMBERSHIP_EPOCH"])
            sender = stack.enter_context(EventSender(path, job_id=os.environ["ETRACE_JOB_ID"], host_monotonic=True,
                                                     clock_error_ns=int(os.environ["ETRACE_CLOCK_ERROR_NS"])))
            if args.mode == "device":
                plugin = pathlib.Path(os.environ["NCCL_PROFILER_PLUGIN"])
                if not plugin.is_absolute() or not plugin.is_file():
                    return skip("NCCL plugin path unavailable")
                adapters = {toolkit: os.environ[key] for toolkit, key in
                            (("12.8", "ETRACE_CUPTI_LIBRARY_12_8"), ("13.0", "ETRACE_CUPTI_LIBRARY_13_0"))
                            if os.getenv(key)}
                explicit = os.getenv("ETRACE_CUPTI_LIBRARY")
                if bool(adapters) == bool(explicit) or os.getenv("CUDA_INJECTION64_PATH"):
                    parser.error("set either versioned CUPTI libraries or one explicit library without injection")
                session = ActivitySession.for_visible_devices(adapters) if adapters else ActivitySession(explicit)
                activity = stack.enter_context(session)
        if not torch.cuda.is_available() or torch.cuda.device_count() <= local:
            return skip("one CUDA device per local rank required")
        torch.cuda.set_device(local)
        if activity and os.getenv("ETRACE_CUPTI_UVM") == "1" and not activity.enable_uvm():
            return skip("UVM counters unavailable on this driver/device")
        if args.check:
            return 0
        dist.init_process_group("nccl", timeout=timedelta(seconds=60))
        stack.callback(dist.destroy_process_group)
        run(args, torch, dist, sender, activity, epoch)
    if activity and (activity.shutdown_error or activity.dropped):
        raise RuntimeError(f"CUPTI shutdown error={activity.shutdown_error}, dropped={activity.dropped}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
