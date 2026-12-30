#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""H2 DDP workload task for an existing isolated torchrun allocation."""

import argparse
from datetime import timedelta
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from allocation import read_json
from assurance import cli, digest, encoded, number, parse, read, require, save
from multihost.plan import validate_lease


def check_device(entry):
    require(Path("/proc/sys/kernel/random/boot_id").read_text().strip() == entry["boot_id"], "foreign boot")
    bdf = entry["pci_bdf"].lower()
    info = Path("/proc/driver/nvidia/gpus") / bdf / "information"
    uuids = [
        line.split(":", 1)[1].strip() for line in info.read_text().splitlines() if line.startswith("GPU UUID:")
    ]
    require(uuids == [entry["device_uuid"]], "GPU UUID mismatch")
    numa = int((Path("/sys/bus/pci/devices") / bdf / "numa_node").read_text())
    require(
        numa == entry["numa"]
        and Path(entry["nic"]).name == entry["nic"]
        and (Path("/sys/class/net") / entry["nic"]).exists(),
        "network/NUMA mismatch",
    )


def run(lease, manifest, output):
    workload = manifest["workload"]
    timeout = number(manifest["timeout_s"], "timeout", 30, 3600)
    validate_lease(lease, workload, timeout, time.time_ns())
    require(
        manifest["allocation_digest"] == digest(encoded(lease))
        and workload["stage"] == "H2"
        and workload["strategy"] == "DDP"
        and workload["injection"] in ("data_ready", "compute_complete", "none"),
        "unsupported H2 DDP configuration",
    )
    rank = int(os.environ["RANK"])
    local = int(os.environ["LOCAL_RANK"])
    world = int(os.environ["WORLD_SIZE"])
    require(
        world == workload["job"]["expected_world_size"]
        and os.environ["TORCHELASTIC_RUN_ID"] == manifest["rendezvous_id"]
        and os.environ["MASTER_ADDR"] == lease["master_addr"]
        and int(os.environ["MASTER_PORT"]) == lease["master_port"],
        "unapproved rendezvous",
    )
    (entry,) = [r for r in lease["ranks"] if r["rank"] == rank]
    visible = os.environ["CUDA_VISIBLE_DEVICES"].split(",")
    require(
        local == entry["local_rank"] and local < len(visible) and visible[local] == entry["device_uuid"],
        "CUDA allocation mismatch",
    )
    check_device(entry)
    import torch
    import torch.distributed as dist
    from torch.nn.parallel import DistributedDataParallel

    torch.cuda.set_device(local)
    torch.manual_seed(workload["workload_seed"])
    device = torch.device("cuda", local)
    step = number(workload["delay_step"], "injection step", 0, workload["steps"] - 1)
    spans, timings = [], []
    deadline = time.monotonic() + timeout
    dist.init_process_group(backend="nccl", timeout=timedelta(seconds=timeout))
    try:
        require(dist.get_rank() == rank and dist.get_world_size() == world, "unexpected training group")
        model = DistributedDataParallel(
            torch.nn.Sequential(torch.nn.Linear(256, 256), torch.nn.ReLU(), torch.nn.Linear(256, 256)).to(
                device
            ),
            device_ids=[local],
        )
        optimizer = torch.optim.SGD(model.parameters(), lr=0.001)
        torch.manual_seed(workload["workload_seed"] + rank)
        for i in range(-workload["warmup"], workload["steps"]):
            require(time.monotonic() < deadline, "measurement deadline")

            def inject(stage):
                if i == step and stage == workload["injection"] and rank in workload["target_ranks"]:
                    begin = time.monotonic_ns()
                    time.sleep(workload["delay_ms"] / 1000)
                    spans.append(dict(stage=stage, step=i, begin_ns=begin, end_ns=time.monotonic_ns()))

            begin = time.monotonic_ns()
            optimizer.zero_grad(set_to_none=True)
            data = torch.randn(128, 256, device=device)
            inject("data_ready")
            loss = model(data).square().mean()
            # The DDP reducer may interleave gradient computation with collective launches.
            loss.backward()
            inject("compute_complete")
            optimizer.step()
            torch.cuda.synchronize(device)
            if i >= 0:
                timings.append(time.monotonic_ns() - begin)
        require(bool(spans) == (rank in workload["target_ranks"]), "injection receipt missing")
        result = dict(
            run_id=manifest["run_id"],
            attempt_id=manifest["attempt_id"],
            rank=rank,
            local_rank=local,
            world_size=world,
            device_uuid=entry["device_uuid"],
            boot_id=entry["boot_id"],
            step_ns=timings,
            injected=spans,
            torch_version=str(torch.__version__),
            cuda=torch.version.cuda,
            nccl=torch.cuda.nccl.version(),
            clock_domain="host_monotonic",
            release_eligible=False,
        )
        save(output, result)
    finally:
        dist.destroy_process_group()
    return dict(status="MEASURED", rank=rank)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("allocation", type=Path)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    return run(read_json(args.allocation, 8 << 20), parse(read(args.manifest)), args.output)


if __name__ == "__main__":
    raise SystemExit(cli(main))
