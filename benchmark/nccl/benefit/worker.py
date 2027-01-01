# SPDX-License-Identifier: Apache-2.0
"""One isolated DDP rank. The observer owns the whole-window clock."""

from array import array
from datetime import timedelta
import hashlib
import os
from pathlib import Path
import socket
import sys
import time

from contract import TIMEOUT_S
from assurance import digest, encoded, parse, read, require, save
from multihost.training import layout, train_loss, training_model


def parameters(model):
    checksum = hashlib.sha256()
    for parameter in model.parameters():
        checksum.update(array("f", parameter.detach().cpu().flatten().tolist()))
    return checksum.hexdigest()


def inventory(torch, rank, nccl):
    if not nccl:
        return dict(node_uid="cpu", boot_id="local", device_uuid=f"cpu-{rank}", device="cpu", driver=None,
                    torch_version=str(torch.__version__), cuda=None, nccl=None)
    prop = torch.cuda.get_device_properties(rank)
    return dict(node_uid=digest(Path("/etc/machine-id").read_bytes()),
                boot_id=digest(Path("/proc/sys/kernel/random/boot_id").read_bytes()),
                device_uuid=str(prop.uuid), device=[prop.name, prop.major, prop.minor, prop.total_memory],
                driver=digest(Path("/proc/driver/nvidia/version").read_bytes()),
                torch_version=str(torch.__version__), cuda=torch.version.cuda, nccl=torch.cuda.nccl.version())


def measure(torch, dist, spec, rank, observer):
    workload = spec["workload"]
    world = workload["job"]["expected_world_size"]
    nccl = spec["backend"] == "nccl"
    device = torch.device("cuda", rank) if nccl else torch.device("cpu")
    group = dict(group_uuid="world", membership_epoch="1")
    topology = layout([dict(group, kind="world_all", ranks=list(range(world)))], workload, rank)
    model, _ = training_model(torch, dist, device, topology, workload["workload_seed"], TIMEOUT_S,
                              gradient_as_bucket_view=workload["gradient_as_bucket_view"])
    require(model.gradient_as_bucket_view is workload["gradient_as_bucket_view"], "DDP option not applied")
    optimizer = torch.optim.SGD(model.parameters(), lr=.001)
    initial = parameters(model)
    times = []
    for step in range(-workload["warmup"], workload["steps"]):
        if step == 0:
            dist.barrier()
            if observer:
                observer.sendall(b"R")
                require(observer.recv(1) == b"G", "observer missing")
        dist.barrier()
        if nccl:
            torch.cuda.synchronize(device)
        begin = time.monotonic_ns()
        optimizer.zero_grad(set_to_none=True)
        loss = train_loss(model, torch.randn(128, 256, device=device), None, 1, None)
        loss.backward()
        optimizer.step()
        if nccl:
            torch.cuda.synchronize(device)
        end = time.monotonic_ns()
        if step == 0:
            first = begin
        if step >= 0:
            times.append(end - begin)
    dist.barrier()
    if observer:
        observer.sendall(b"D")
    checksum = torch.tensor([rank + 1], device=device)
    dist.all_reduce(checksum)
    require(checksum.item() == world * (world + 1) // 2 and torch.isfinite(loss).item(), "invalid DDP output")
    return dict(**inventory(torch, rank, nccl), run_id=spec["run_id"], attempt_id=spec["attempt_id"],
                rank=rank, local_rank=rank, world_size=world, pid=os.getpid(), backend=dist.get_backend(),
                groups=[group], clock_domain="host_monotonic", strategy="DDP", workload=workload,
                config_digest=digest(encoded(workload)), world_checksum=checksum.item(), injected=[],
                first_ns=first, last_ns=end, step_ns=times, final_loss=loss.item(), initial_sha256=initial,
                final_sha256=parameters(model), release_eligible=False)


def run(directory, rank, observer_fd):
    import torch
    import torch.distributed as dist

    spec = parse(read(directory / "launch.json", 16384))
    world = spec["workload"]["job"]["expected_world_size"]
    torch.set_num_threads(1)
    if spec["backend"] == "nccl":
        torch.cuda.set_device(rank)
        require(torch.cuda.device_count() == world, "visible GPU count differs from the plan")
    dist.init_process_group(spec["backend"], init_method=(directory / "store").as_uri(),
                            rank=rank, world_size=world, timeout=timedelta(seconds=TIMEOUT_S))
    try:
        if rank == 0:
            with socket.socket(fileno=observer_fd) as observer:
                observer.settimeout(TIMEOUT_S)
                result = measure(torch, dist, spec, rank, observer)
        else:
            result = measure(torch, dist, spec, rank, None)
        save(directory / f"rank-{rank}.json", result)
    finally:
        dist.destroy_process_group()


if __name__ == "__main__":
    run(Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]))
