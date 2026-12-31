# SPDX-License-Identifier: Apache-2.0
"""Compare the scheduler, node monitor and workload views of one attempt."""

import argparse
from collections import defaultdict
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import cli, config, identity, number, require, rows, token


def scope(value):
    return identity(value, "run_id", "attempt_id", "tenant", "job_id")


def placement(value):
    node, boot, device, generation, nic = identity(
        value, "node_uid", "boot_id", "device_uuid", "generation", "nic"
    )
    require(
        re.fullmatch("GPU-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", device)
        and value["exclusive"] is True
        and value.get("partition") is None
        and value.get("mps") is False,
        "physical exclusive GPU required",
    )
    bdf = value["pci_bdf"].lower()
    require(re.fullmatch("[0-9a-f]{4,8}:[0-9a-f]{2}:[0-9a-f]{2}\\.[0-7]", bdf), "invalid PCI BDF")
    return (
        node,
        boot,
        device.lower(),
        generation,
        nic,
        number(value["local_rank"], "local rank"),
        int(bdf.replace(":", "").replace(".", ""), 16),
        number(value["numa"], "NUMA"),
    )


def registered(spec, job):
    world = number(job["expected_world_size"], "world", 1, 1024)
    require(world == job["hosts"] * job["physical_gpus_per_host"], "world mismatch")
    expected, nodes, boots, devices, pci = {}, defaultdict(set), {}, set(), set()
    for row in spec["ranks"]:
        rank = number(row["rank"], "rank", 0, world - 1)
        loc = placement(row)
        node, boot, device, _, _, local, bdf, _ = loc
        require(
            rank not in expected
            and device not in devices
            and (node, bdf) not in pci
            and local not in nodes[node]
            and boots.setdefault(boot, node) == node,
            "duplicate rank, GPU, boot or PCI location",
        )
        expected[rank] = loc
        nodes[node].add(local)
        devices.add(device)
        pci.add((node, bdf))
    require(
        len(nodes) == len(boots) == job["hosts"]
        and len(expected) == world
        and all(ids == set(range(job["physical_gpus_per_host"])) for ids in nodes.values()),
        "incomplete allocation",
    )
    groups, kinds = {}, set()
    for group in spec["groups"]:
        key = identity(group, "group_uuid", "membership_epoch")
        kind = token(group["kind"], "group type")
        require(kind != "model_parallel", "legacy model_parallel group is ambiguous")
        ranks = group["ranks"]
        require(
            isinstance(ranks, list) and 0 < len(ranks) <= world and len(groups) < 4096, "group exceeds limits"
        )
        members = {number(i, "member", 0, world - 1) for i in ranks}
        require(len(members) == len(ranks) and key not in groups, "duplicate member or group")
        require(kind != "world_all" or members == set(expected), "partial world group")
        groups[key] = members
        kinds.add(kind)
    require("model_parallel" not in job["required_groups"], "legacy model_parallel group requires explicit tp/dp or pp")
    require(set(job["required_groups"]) <= kinds and "world_all" in kinds, "required group missing")
    return expected, groups


def membership(spec, job, observed):
    expected, groups = registered(spec, job)
    membership_by_rank = defaultdict(set)
    for key, ranks in groups.items():
        for rank in ranks:
            membership_by_rank[rank].add(key)
    seen, processes, sources = set(), set(), set()
    for item in observed:
        rank = number(item["rank"], "rank", 0, len(expected) - 1)
        require(scope(item) == scope(spec) and rank not in seen, "foreign attempt or duplicate rank")
        node, caller = item["monitor"], item["workload"]
        require(placement(node) == placement(caller) == expected[rank], "inconsistent GPU owner")
        require(
            node["source"] != caller["source"]
            and node["source"] != spec["authority"]
            and caller["source"] != spec["authority"],
            "independent evidence required",
        )
        process = (node["node_uid"], number(node["host_tgid"], "tgid", 1), number(node["birth"], "birth", 1))
        require(
            process not in processes and (caller["host_tgid"], caller["birth"]) == process[1:],
            "process conflict",
        )
        source = token(caller["source_instance"], "source")
        require(source not in sources, "reused event source")
        actual = [identity(group, "group_uuid", "membership_epoch") for group in caller["groups"]]
        require(len(set(actual)) == len(actual) and set(actual) == membership_by_rank[rank], "group mismatch")
        require(caller["submitted"] is True and caller["consumed"] is True, "missing final consumption")
        processes.add(process)
        sources.add(source)
        seen.add(rank)
    missing = sorted(set(expected) - seen)
    return dict(
        status="MISSING" if missing else "PASS",
        missing_ranks=missing,
        registered=len(expected),
        observed=len(seen),
        groups=len(groups),
        release_eligible=False,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    return membership(
        config(args.directory / "inventory.json"),
        config(args.plan)["job"],
        rows(args.directory / "group_membership.jsonl", count=1024),
    )


if __name__ == "__main__":
    raise SystemExit(cli(main))
