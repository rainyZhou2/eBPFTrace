# SPDX-License-Identifier: Apache-2.0
"""Validate registered geometry before joining the measured process groups."""

from dataclasses import dataclass
from datetime import timedelta

from assurance import require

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


def layout(groups, workload, rank):
    world = workload["job"]["expected_world_size"]
    strategy = workload["strategy"]
    require(0 <= rank < world and strategy in ("DDP", "FSDP", "TP"), "unsupported rank or strategy")
    accepted = {"world_all", "tp", "dp"} if strategy == "TP" else {"world_all"}
    worlds = [row for row in groups if row["kind"] == "world_all"]
    require(
        len(worlds) == 1
        and sorted(worlds[0]["ranks"]) == list(range(world))
        and all(row["kind"] in accepted for row in groups),
        "unimplemented or ambiguous group",
    )
    memberships = tuple(
        (row["group_uuid"], row["membership_epoch"]) for row in groups if rank in row["ranks"]
    )
    if strategy != "TP":
        return Layout(strategy, 0, rank, 1, (), memberships)

    def rows(kind):
        return sorted(tuple(sorted(group["ranks"])) for group in groups if group["kind"] == kind)

    tensor = rows("tp")
    data = rows("dp")
    require(
        tensor and sorted(r for group in tensor for r in group) == list(range(world)),
        "tensor groups must partition the world",
    )
    width = len(tensor[0])
    require(
        width >= 2 and 256 % width == 0 and all(len(row) == width for row in tensor),
        "inconsistent tensor widths",
    )
    columns = sorted(tuple(sorted(col)) for col in zip(*tensor))
    require(data == (columns if len(tensor) > 1 else []), "data groups must join corresponding shards")
    replica = next(i for i, group in enumerate(tensor) if rank in group)
    groups = tuple(("tp", group) for group in tensor) + tuple(("dp", group) for group in data)
    return Layout(strategy, tensor[replica].index(rank), replica, width, groups, memberships)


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
