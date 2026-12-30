# SPDX-License-Identifier: Apache-2.0
"""Seal the scheduler's registered host set before any measurement."""

import argparse
from collections import Counter
import os
from pathlib import Path
import stat
import time

from scale_plan import estimate
from assurance import cli, config, digest, encoded, identity, number, parse, publish, opened, require, save, sha


def inventory(plan, allocation, hosts, at_ns):
    bill = estimate(plan)
    require(plan["mode"] == "audit" and not bill["outstanding"], "unapproved plan or insufficient site grants")
    require(
        allocation["plan_digest"] == bill["plan_digest"]
        and allocation["dedicated"] is True
        and allocation["authority"] == plan["authority"]
        and allocation["observer"] == plan["observer"]
        and allocation["rollback"] == plan["rollback"],
        "allocation does not authorize plan",
    )
    identity(allocation, "run_id", "attempt_id", "allocation_id", "version", "workload")
    for field in ("binary_digest", "config_digest", "inventory_digest"):
        sha(allocation[field])
    require(
        number(allocation["start_ns"], "start") <= at_ns < number(allocation["expiry_ns"], "expiry"),
        "allocation out of date",
    )
    scope, mode = allocation["scope"], allocation["mode"]
    require(scope in ("fleet", "job", "combined") and mode in ("local", "summary", "remote"), "invalid scope")
    expected = plan["job"]["hosts"] if scope == "job" else bill["nodes"]
    require(
        len(hosts) == expected and digest(b"".join(map(encoded, hosts))) == allocation["inventory_digest"],
        "inventory count or digest mismatch",
    )
    clusters = Counter()
    unique_nodes, boots, physical = set(), set(), set()
    for host in hosts:
        cluster, uid, boot, machine = identity(host, "cluster_uid", "node_uid", "boot_id", "physical_host")
        identity(
            host,
            "rack",
            "kernel",
            "cpu_model",
            "storage",
            "agent_version",
            "node_generation",
            "rack_generation",
        )
        number(host["cgroup_millicores"], "CPU quota", 1)
        sha(host["btf_digest"])
        sha(host["probe_digest"])
        require(
            host["virtualization"] in ("physical", "vm") and boot not in boots and uid not in unique_nodes,
            "duplicate node or boot identity",
        )
        require(
            host["run_id"] == allocation["run_id"] and host["attempt_id"] == allocation["attempt_id"],
            "wrong inventory attempt",
        )
        if host["virtualization"] == "physical":
            require(machine not in physical, "duplicate physical host")
        boots.add(boot)
        physical.add(machine)
        unique_nodes.add(uid)
        clusters[cluster] += 1
    if scope != "job":
        f = plan["fleet"]
        require(
            len(clusters) == f["expected_clusters"]
            and set(clusters.values()) == {f["expected_nodes_per_cluster"]},
            "cluster inventory mismatch",
        )
    require(len(physical) == expected, "insufficient independent hosts")
    return dict(
        logical_nodes=len(unique_nodes),
        physical_hosts=len(physical),
        clusters=dict(clusters),
        virtualization=dict(Counter(row["virtualization"] for row in hosts)),
    )


def authority(path, *, expected_digest=None):
    with opened(path, 64 << 20) as stream:
        info = os.fstat(stream.fileno())
        require(
            stat.S_ISREG(info.st_mode)
            and info.st_uid in (0, os.getuid())
            and not info.st_mode & 0o077
            and info.st_nlink == 1,
            "allocation must be private and scheduler-provided",
        )
        data = stream.read((64 << 20) + 1)
        require(len(data) == info.st_size, "allocation changed during read")
        if expected_digest is not None:
            require(digest(data) == sha(expected_digest), "authority digest mismatch")
        return parse(data)


def bind(plan, path, target):
    allocation = authority(path)
    hosts = allocation.pop("hosts")
    permitted = {
        "run_id",
        "attempt_id",
        "allocation_id",
        "authority",
        "observer",
        "rollback",
        "dedicated",
        "version",
        "workload",
        "binary_digest",
        "config_digest",
        "inventory_digest",
        "plan_digest",
        "start_ns",
        "expiry_ns",
        "scope",
        "mode",
        "job_digest",
        "strata",
    }
    require(allocation.keys() <= permitted, "unsupported allocation fields")
    now = time.time_ns()
    counts = inventory(plan, allocation, hosts, now)
    target.mkdir(mode=0o700)
    publish(target / "node_inventory.jsonl", b"".join(map(encoded, hosts)))
    result = dict(status="BOUND", bound_ns=now, allocation=allocation, counts=counts)
    result["manifest_digest"] = save(target / "manifest.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("allocation", type=Path)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    return bind(config(args.plan), args.allocation, args.directory)


if __name__ == "__main__":
    raise SystemExit(cli(main))
