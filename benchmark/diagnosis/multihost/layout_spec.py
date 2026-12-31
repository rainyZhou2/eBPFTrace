# SPDX-License-Identifier: Apache-2.0
"""Canonical distributed topology resolution without runtime framework coupling."""

from copy import deepcopy
from dataclasses import dataclass

from assurance import digest, encoded, identity, number, require, token


@dataclass(frozen=True)
class ResolvedLayout:
    strategy: str
    world: int
    width: int
    column: int
    replica: int
    groups: tuple
    memberships: tuple
    layout_digest: str


def resolve_layout(strategy, world, tp_width, groups, capabilities=None, rank=0):
    world = number(world, "world", 1, 1024)
    require(0 <= rank < world, "rank outside world")
    require(strategy in ("DDP", "FSDP", "TP", "PP"), "unsupported strategy")
    caps = set(capabilities or ())

    seen_keys = set()
    for row in groups:
        key = identity(row, "group_uuid", "membership_epoch")
        kind = token(row["kind"], "group type")
        require(kind != "model_parallel", "legacy model_parallel group is ambiguous")
        require(key not in seen_keys, "duplicate group identity")
        seen_keys.add(key)

    worlds = [row for row in groups if row["kind"] == "world_all"]
    require(
        len(worlds) == 1 and sorted(worlds[0]["ranks"]) == list(range(world)),
        "unimplemented or ambiguous group",
    )

    memberships = tuple(
        identity(row, "group_uuid", "membership_epoch") for row in groups if rank in row["ranks"]
    )

    if strategy in ("DDP", "FSDP"):
        require(all(row["kind"] == "world_all" for row in groups), "unimplemented or ambiguous group")
        canonical = (("world_all", tuple(range(world))),)
        return ResolvedLayout(
            strategy=strategy,
            world=world,
            width=1,
            column=0,
            replica=rank,
            groups=(),
            memberships=memberships,
            layout_digest=digest(encoded(dict(strategy=strategy, world=world, width=1, groups=canonical))),
        )

    if strategy == "PP":
        require("pp_stage" in caps, "PP layout requires pp_stage capability")
        require(all(row["kind"] in {"world_all", "pp"} for row in groups), "unimplemented or ambiguous group")
        stages = sorted(tuple(sorted(row["ranks"])) for row in groups if row["kind"] == "pp")
        require(
            stages and sorted(r for stage in stages for r in stage) == list(range(world)),
            "pipeline stages must partition the world",
        )
        stage_idx = next(i for i, members in enumerate(stages) if rank in members)
        ordered = tuple(("pp", members) for members in stages)
        return ResolvedLayout(
            strategy="PP",
            world=world,
            width=len(stages[stage_idx]),
            column=stages[stage_idx].index(rank),
            replica=stage_idx,
            groups=ordered,
            memberships=memberships,
            layout_digest=digest(encoded(dict(strategy="PP", world=world, groups=ordered))),
        )

    require(all(row["kind"] in {"world_all", "tp", "dp"} for row in groups), "unimplemented or ambiguous group")

    def sorted_groups(kind):
        return sorted(tuple(sorted(group["ranks"])) for group in groups if group["kind"] == kind)

    tensor = sorted_groups("tp")
    data = sorted_groups("dp")
    require(
        tensor and sorted(r for group in tensor for r in group) == list(range(world)),
        "tensor groups must partition the world",
    )
    width = len(tensor[0])
    if tp_width is not None:
        require(width == number(tp_width, "tp_width", 2, world), "tp_width mismatch")
    require(
        width >= 2 and 256 % width == 0 and all(len(row) == width for row in tensor),
        "inconsistent tensor widths",
    )
    columns = sorted(tuple(sorted(col)) for col in zip(*tensor))
    require(data == (columns if len(tensor) > 1 else []), "data groups must join corresponding shards")
    replica = next(i for i, group in enumerate(tensor) if rank in group)
    ordered = tuple(("tp", group) for group in tensor) + tuple(("dp", group) for group in data)
    return ResolvedLayout(
        strategy="TP",
        world=world,
        width=width,
        column=tensor[replica].index(rank),
        replica=replica,
        groups=ordered,
        memberships=memberships,
        layout_digest=digest(encoded(dict(strategy="TP", world=world, width=width, groups=ordered))),
    )


def migrate_scale_plan(plan, *, strategy, tp_width=None, authority):
    token(authority, "authority")
    require(strategy in ("DDP", "FSDP", "TP", "PP"), "unsupported migration strategy")
    updated = deepcopy(plan)
    job = updated["job"]
    world = number(job["expected_world_size"], "world", 1, 1024)
    old_groups = list(job["required_groups"])
    if strategy in ("DDP", "FSDP"):
        new_groups = ["world_all"]
    elif strategy == "PP":
        new_groups = ["world_all", "pp"]
    else:
        width = number(tp_width, "tp_width", 2, world)
        require(world % width == 0 and 256 % width == 0, "tp_width must divide world and hidden dimension")
        new_groups = ["world_all", "tp"] if width == world else ["world_all", "tp", "dp"]
    job["required_groups"] = new_groups
    diff = dict(
        authority=authority,
        strategy=strategy,
        tp_width=tp_width,
        required_groups=dict(before=old_groups, after=new_groups),
        previous_digest=digest(encoded(plan)),
        migrated_digest=digest(encoded(updated)),
    )
    return updated, diff
