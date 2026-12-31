# SPDX-License-Identifier: Apache-2.0
"""Validate registered geometry before joining the measured process groups."""

from dataclasses import dataclass
from datetime import timedelta

from assurance import require
from multihost.layout_spec import resolve_layout

GPU_HOSTS = {"G0": 1, "G1": 2, "G2": 8, "G3": 32, "G4": 64, "G5": 128}


def visible_entry(lease, rank, local, visible):
    entry = next((row for row in lease["ranks"] if row["rank"] == rank), None)
    require(entry and entry["local_rank"] == local, "unregistered process")
    ordered = sorted(
        (row for row in lease["ranks"] if row["node_uid"] == entry["node_uid"]),
        key=lambda row: row["local_rank"],
    )
    require([row["device_uuid"] for row in ordered] == visible, "CUDA allocation mismatch")
    return entry


@dataclass(frozen=True)
class Layout:
    strategy: str
    column: int
    replica: int
    width: int
    groups: tuple
    memberships: tuple
    layout_digest: str = ""


def layout(groups, workload, rank):
    world = workload["job"]["expected_world_size"]
    strategy = workload["strategy"]
    tp_width = workload.get("tp_width")
    caps = workload.get("capabilities", ())
    resolved = resolve_layout(strategy, world, tp_width, groups, capabilities=caps, rank=rank)
    return Layout(
        resolved.strategy,
        resolved.column,
        resolved.replica,
        resolved.width,
        resolved.groups,
        resolved.memberships,
        resolved.layout_digest,
    )


def training_model(torch, dist, device, topology, seed, timeout, *, gradient_as_bucket_view=False):
    require(type(gradient_as_bucket_view) is bool and (not gradient_as_bucket_view or topology.strategy == "DDP"),
            "bucket views require DDP")
    rank = dist.get_rank()
    local_groups = {}
    # All processes construct every subgroup in one deterministic order.
    for kind, members in topology.groups:
        group = dist.new_group(ranks=list(members), timeout=timedelta(seconds=timeout))
        if rank in members:
            require(
                dist.get_world_size(group) == len(members) and dist.get_rank(group) == members.index(rank),
                "unexpected subgroup",
            )
            local_groups[kind] = group

    torch.manual_seed(seed + topology.column)
    width = 256 // topology.width
    model = torch.nn.Sequential(
        torch.nn.Linear(256, width), torch.nn.ReLU(), torch.nn.Linear(width, 256, bias=topology.width == 1)
    ).to(device)
    if topology.strategy == "FSDP":
        from torch.distributed.fsdp import FullyShardedDataParallel

        model = FullyShardedDataParallel(model, device_id=device)
    elif topology.strategy == "DDP" or "dp" in local_groups:
        model = torch.nn.parallel.DistributedDataParallel(
            model,
            device_ids=[device.index] if device.type == "cuda" else None,
            process_group=local_groups.get("dp"),
            gradient_as_bucket_view=gradient_as_bucket_view,
        )
    torch.manual_seed(seed + topology.replica)
    return model, local_groups.get("tp")


def train_loss(model, data, tensor_group, width, inject):
    output = model(data)
    if tensor_group is not None:
        from torch.distributed.nn.functional import all_reduce

        inject("before_collective")
        output = all_reduce(output, group=tensor_group)
    # The replicated loss participates in every shard's backward reduction.
    return output.square().mean() / width
