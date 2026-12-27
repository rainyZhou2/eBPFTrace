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
    for pg in groups:
        dist.all_reduce(tensor, group=pg)
    dist.barrier()
    torch.cuda.synchronize()
    for step in range(args.steps):
        index = step % 2
        dist.barrier()
        delayed = bool(step % 4 >= 2 and rank == 0)
        if delayed:
            time.sleep(args.delay_ms / 1000)
        with activity.prerequisite() if activity else contextlib.nullcontext() as token:
            tensor.fill_(rank + 1)
        before = time.time_ns()
        if sender:
            pending = traces[index].all_reduce(tensor, sequence=step, external_id=token)
        else:
            dist.all_reduce(tensor, group=groups[index])
        torch.cuda.synchronize()
        after = time.time_ns()
        if sender and not pending.poll():
            raise RuntimeError("collective marker incomplete after synchronization")
        if tensor[0].item() != world * (world + 1) // 2:
            raise RuntimeError("all-reduce mismatch")
        print(json.dumps(dict(rank=rank, step=step, group=index, op="all_reduce",
                              host_before_ns=before, host_after_ns=after,
                              injected_ms=args.delay_ms if delayed else 0,
                              mode=args.mode)), flush=True)
        if args.include_broadcast:
            bcast_delayed = bool(step % 4 >= 2 and rank == 0)
            if bcast_delayed:
                time.sleep(args.delay_ms / 1000)
            with activity.prerequisite() if activity else contextlib.nullcontext() as btoken:
                tensor.fill_(100 + step if rank == 0 else 0)
            b_before = time.time_ns()
            if sender:
                bpending = traces[index].broadcast(tensor, src=0, sequence=step, external_id=btoken)
            else:
                dist.broadcast(tensor, src=0, group=groups[index])
            torch.cuda.synchronize()
            b_after = time.time_ns()
            if sender and not bpending.poll():
                raise RuntimeError("broadcast marker incomplete after synchronization")
            if tensor[0].item() != 100 + step:
                raise RuntimeError("broadcast mismatch")
            print(json.dumps(dict(rank=rank, step=step, group=index, op="broadcast",
                                  host_before_ns=b_before, host_after_ns=b_after,
                                  injected_ms=args.delay_ms if bcast_delayed else 0,
                                  mode=args.mode)), flush=True)
        if rank in (0, 1):
            tensor.fill_(step + 1 if rank == 0 else -1)
            if sender:
                transfer = traces[index].point_to_point(tensor, sequence=step, src=0, dst=1)
            elif rank == 0:
                dist.send(tensor, 1, group=groups[index])
            else:
                dist.recv(tensor, 0, group=groups[index])
            torch.cuda.synchronize()
            if sender and not transfer.poll():
                raise RuntimeError("point-to-point marker incomplete after synchronization")
            if tensor[0].item() != step + 1:
                raise RuntimeError("point-to-point mismatch")
    dist.barrier()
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
    args = parser.parse_args()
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
                activity = stack.enter_context(ActivitySession(os.environ["ETRACE_CUPTI_LIBRARY"]))
        if not torch.cuda.is_available() or torch.cuda.device_count() <= local:
            return skip("one CUDA device per local rank required")
        torch.cuda.set_device(local)
        if activity and os.getenv("ETRACE_CUPTI_UVM") == "1" and not activity.enable_uvm():
            return skip("UVM counters unavailable on this driver/device")
        if args.check:
            return 0
        dist.init_process_group("nccl", timeout=timedelta(seconds=60))
        stack.callback(dist.destroy_process_group)
        print(json.dumps(dict(rank=dist.get_rank(), torch=torch.__version__, cuda=torch.version.cuda,
                              nccl=torch.cuda.nccl.version(), gpu=torch.cuda.get_device_name(local))), flush=True)
        run(args, torch, dist, sender, activity, epoch)
    if activity and (activity.shutdown_error or activity.dropped):
        raise RuntimeError(f"CUPTI shutdown error={activity.shutdown_error}, dropped={activity.dropped}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
