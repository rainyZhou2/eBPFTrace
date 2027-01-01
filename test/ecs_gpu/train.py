"""One process per GPU, private files only, measured synchronous training windows."""

import argparse
import hashlib
import json
import math
import os
import socket
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import timedelta
from pathlib import Path


class TrainingInput:
    def __init__(self, data, delayed):
        self.data = data
        self.delayed = delayed

    def __len__(self):
        return 144

    def __getitem__(self, index):
        start = time.time_ns()
        delay_ms = 40 if self.delayed and index in (50, 52, 54) else 0
        if delay_ms:
            time.sleep(delay_ms / 1000)
        return self.data[index % 8], os.getpid(), start, time.time_ns(), delay_ms


def checkpoint(folder, sample):
    import torch

    path = folder / f"ckpt-{os.getpid()}.pt"
    start = time.time_ns()
    try:
        with path.open("xb") as f:
            torch.save(sample, f)
            f.flush()
            os.fsync(f.fileno())
        contents = path.read_bytes()
        restored = torch.load(path, weights_only=True, map_location="cpu")
        if not torch.equal(restored, sample):
            raise ValueError("checkpoint changed")
        return dict(
            begin=start, end=time.time_ns(), size=len(contents), sha256=hashlib.sha256(contents).hexdigest()
        )
    finally:
        path.unlink(missing_ok=True)


def train(args):
    import torch
    import torch.distributed as dist
    from torch import nn
    from torch.nn.parallel import DistributedDataParallel
    from torch.utils.data import DataLoader

    rank = int(os.environ["RANK"])
    n = int(os.environ["WORLD_SIZE"])
    local = int(os.environ["LOCAL_RANK"])
    device = torch.device("cuda", local)
    torch.cuda.set_device(device)
    ident = dict(
        pid=os.getpid(),
        rank=rank,
        world=n,
        host=socket.gethostname(),
        local=local,
        mode=args.mode,
        boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        cgroup=Path("/proc/self/cgroup").read_text().strip(),
        torch=torch.__version__,
        gpu=subprocess.check_output(
            ["nvidia-smi", "-i", str(local), "--query-gpu=uuid", "--format=csv,noheader"], timeout=5, text=True
        ).strip(),
    )
    visible = str(torch.cuda.get_device_properties(device).uuid).lower().removeprefix("gpu-").replace("-", "")
    if visible != ident["gpu"][4:].lower().replace("-", ""):
        raise ValueError(("GPU identity", visible, ident["gpu"]))
    torch.manual_seed(729)
    model = nn.Sequential(nn.Linear(512, 512), nn.ReLU(), nn.Linear(512, 512)).to(device)
    if args.mode == "fsdp":
        from torch.distributed.fsdp import FullyShardedDataParallel

        model = FullyShardedDataParallel(model, device_id=local)
    elif n > 1:
        model = DistributedDataParallel(model, device_ids=[local], gradient_as_bucket_view=True)
    optimizer = torch.optim.SGD(model.parameters(), lr=0.01)
    torch.manual_seed(370 + rank)
    batches = DataLoader(
        TrainingInput(torch.randn(8, 64, 512), rank == n - 1),
        batch_size=None,
        pin_memory=True,
        num_workers=1,
        prefetch_factor=1,
        multiprocessing_context="spawn",
    )
    source = iter(batches)
    start_event = torch.cuda.Event(enable_timing=True)
    end_event = torch.cuda.Event(enable_timing=True)
    folder = Path(args.out)
    path = folder / f"{rank}.jsonl"
    from facts import audit, capture

    from inference import DistributedTraining, TrainingCallbacks, TrainingUnit

    destination = folder / f"rank{rank}"
    destination.mkdir()

    def setup(sender):
        opts = dict(run_key=folder.name, engine_epoch=1)
        if n == 1:
            return TrainingCallbacks(sender, engine_version=str(torch.__version__), **opts)
        return DistributedTraining.from_torch(
            sender, parallel_mode=args.mode.upper(), step_contract="ALL", **opts
        )

    with (
        ThreadPoolExecutor(max_workers=1) as executor,
        path.open("x", buffering=1) as fp,
        capture(destination, str(torch.__version__), 1, 50000000, callback=setup, job=folder.name) as (
            cb,
            counts,
        ),
    ):

        def emit(**values):
            print(json.dumps(dict(**ident, **values)), file=fp)

        pending = None
        for i in range(72):
            if pending is not None and i == 55:
                receipt = pending.result(timeout=10)
                cb.phase(
                    TrainingUnit(i - 2, 0, 0, "world", rank),
                    "CHECKPOINT_WRITE",
                    receipt["begin"],
                    receipt["end"],
                    checkpoint_id=f"async-{rank}",
                    resource_id=f"file-{rank}",
                )
                emit(kind="async_checkpoint", step=i - 2, **receipt)
                pending = None
            if n > 1:
                dist.barrier(device_ids=[local])
            torch.cuda.synchronize()
            t = time.time_ns()
            begin = time.monotonic_ns()
            unit = TrainingUnit(i, 0, 0, "world", rank)
            boundaries = []
            loads = []
            losses = []
            compute = []
            delay = 0
            extra = 0
            cause = "normal"
            if i in (25, 26, 27) and rank == n - 1:
                cause = "slow_input"
            if 36 <= i <= 38 and rank == 0:
                extra = 18
                cause = "additional_compute"
            optimizer.zero_grad(set_to_none=True)
            start_event.record()
            for micro in range(2):
                item = TrainingUnit(i, micro, 0, "world", rank)
                read_at = time.time_ns()
                data, worker, entered, finished, lag = next(source)
                copy_at = time.time_ns()
                x = data.to(device, non_blocking=True)
                boundaries.extend(
                    [(item, "DATALOADER", read_at, copy_at), (item, "H2D", copy_at, time.time_ns())]
                )
                delay += lag
                loads.append(
                    dict(
                        worker=worker,
                        entered=entered,
                        finished=finished,
                        delay_ms=lag,
                        wait_ns=copy_at - read_at,
                    )
                )
                if extra:
                    start_extra = time.time_ns()
                    shadow = x
                    for _ in range(extra):
                        shadow = shadow.sin()
                    compute.append([start_extra, time.time_ns()])
                with model.no_sync() if micro == 0 and n > 1 else nullcontext():
                    forward = time.time_ns()
                    with torch.autocast(device_type="cuda", dtype=torch.bfloat16):
                        loss = model(x).float().square().mean() / 2
                    backward = time.time_ns()
                    loss.backward()
                    losses.append(loss.detach())
                    boundaries.extend(
                        [(item, "FORWARD", forward, backward), (item, "BACKWARD", backward, time.time_ns())]
                    )
            update = time.time_ns()
            optimizer.step()
            boundaries.append((unit, "OPTIMIZER", update, time.time_ns()))
            end_event.record()
            end_event.synchronize()
            cp = None
            if i in (46, 53):
                # Each worker persists its local parameters, including FSDP shards.
                sample = torch.cat([p.detach().float().reshape(-1) for p in model.parameters()]).cpu()
                if i == 46:
                    cause = "sync_checkpoint"
                    cp = checkpoint(folder, sample)
                else:
                    cause = "async_submit"
                    pending = executor.submit(checkpoint, folder, sample)
            duration = time.monotonic_ns() - begin
            end = time.time_ns()
            for interval in boundaries:
                cb.phase(*interval)
            cb.phase(unit, "STEP", t, end)
            if cp:
                cb.phase(
                    unit,
                    "CHECKPOINT_WRITE",
                    cp["begin"],
                    cp["end"],
                    checkpoint_id=f"sync-{rank}",
                    resource_id=f"file-{rank}",
                )
            value = sum(tensor.item() for tensor in losses)
            if not math.isfinite(value):
                raise ValueError("non-finite loss")
            emit(
                kind="step",
                step=i,
                start=t,
                end=end,
                wall_ns=duration,
                stream_ms=start_event.elapsed_time(end_event),
                loss=value,
                delay_ms=delay,
                extra=extra,
                loads=loads,
                extra_launches=compute,
                condition=cause,
                warmup=i < 12,
                checkpoint=cp,
                examples=128,
            )
        checksum = torch.tensor([rank + 1], device=device, dtype=torch.int64)
        if n > 1:
            dist.all_reduce(checksum)
        if checksum.item() != n * (n + 1) // 2:
            raise ValueError("allreduce failed")
        with torch.no_grad():
            model_sum = sum(p.float().sum() for p in model.parameters()).item()
        if not math.isfinite(model_sum):
            raise ValueError("bad state")
        emit(
            kind="done",
            checksum=checksum.item(),
            model_sum=model_sum,
            max_allocated=torch.cuda.max_memory_allocated(),
        )
        os.fsync(fp.fileno())
    result = audit(destination)
    (destination / "audit.json").write_text(json.dumps(dict(result=result, counts=counts)))
    if not result["complete"] or any(counts.values()) or result["kinds"]["STEP"] != 72:
        raise ValueError(("training evidence incomplete", result, counts))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("single", "ddp", "fsdp"))
    parser.add_argument("out")
    args = parser.parse_args()
    n = int(os.environ["WORLD_SIZE"])
    if n not in (1, 8, 16) or (args.mode == "single") != (n == 1):
        raise ValueError("world size")
    if n == 1:
        train(args)
    else:
        import torch
        import torch.distributed as dist

        torch.cuda.set_device(int(os.environ["LOCAL_RANK"]))
        dist.init_process_group("nccl", timeout=timedelta(seconds=45))
        try:
            train(args)
        finally:
            dist.destroy_process_group()
