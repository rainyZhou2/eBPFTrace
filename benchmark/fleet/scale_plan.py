# SPDX-License-Identifier: Apache-2.0
"""Validate resource envelopes without installing limits or issuing credentials."""

import argparse
import math
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "diagnosis"))
from assurance import cli, config, digest, encoded, number, require, save, token


def dimensions(plan):
    require(
        plan["schema"] == "etrace.scale/v1"
        and plan["mode"] in ("plan_only", "audit")
        and plan["phase"] in ("P0", "P1", "P2"),
        "unsupported plan",
    )
    safety, fleet, job = plan["safety"], plan["fleet"], plan["job"]
    require(
        safety["fail_closed_on_missing_authority"] is True
        and all(
            safety[key] is False
            for key in ("allow_fault_injection", "publish_partition_results", "live_routes")
        ),
        "unsafe plan",
    )
    leaf = number(safety["max_leaf_bytes"], "leaf budget", 1, 32 << 20)
    number(safety["max_plan_bytes"], "plan budget", leaf, 6 << 30)
    clusters = number(fleet["expected_clusters"], "clusters", 1, 10000)
    nodes = clusters * number(fleet["expected_nodes_per_cluster"], "cluster size", 1, 10000)
    require(nodes <= 10000 and fleet.get("expected_nodes", nodes) == nodes, "inconsistent fleet size")
    number(fleet["steady_days"], "steady days", 1, 365)
    limits = fleet["grant_limits"]
    maximum = number(limits["global"], "global grants", 1, nodes)
    per_site = number(limits["cluster"], "cluster grants", 1, min(maximum, nodes // clusters))
    for scope in ("rack", "tenant_in_cluster"):
        number(limits[scope], scope, 1, per_site)
    number(limits["host"], "host", 1, 1)
    shares = fleet.get("site_grants", [per_site] * clusters)
    require(isinstance(shares, list) and len(shares) == clusters, "missing cluster share")
    total = sum(number(v, "site grant", 0, per_site) for v in shares)
    require(total <= maximum, "cluster grants exceed parent")
    ttl = number(fleet["binding_ttl_seconds"], "binding TTL", 2, 90)
    number(fleet["renewal_seconds"], "renewal", 1, ttl - 1)
    number(fleet["grant_ttl_seconds"], "grant TTL", 1, min(30, ttl))
    world = number(job["hosts"], "hosts", 1, 128) * number(job["physical_gpus_per_host"], "GPUs", 1, 8)
    require(
        number(job["expected_world_size"], "world size", 1, 1024) == world
        and job["mapping"] == "one_process_per_gpu"
        and job["require_device_ownership"] is True
        and job["holdout_required_for_gain"] is True,
        "device/ownership contract",
    )
    groups = job["required_groups"]
    require(
        isinstance(groups, list)
        and "world_all" in groups
        and len(groups) <= 256
        and len(set(token(x, "group") for x in groups)) == len(groups),
        "invalid groups",
    )
    number(job["minimum_independent_launches"], "launches", 30, 1024)
    number(job["minimum_target_windows"], "windows", 200, 100000)
    return nodes, shares


def estimate(plan):
    nodes, shares = dimensions(plan)
    f, job = plan["fleet"], plan["job"]
    summary = number(f["summary_bytes_per_second_per_node"], "summary", 0, 1 << 30)
    extra = number(f["extra_bytes_per_second_per_grant"], "enhancement", 0, 1 << 30)
    base, enhanced = nodes * summary, sum(shares) * extra
    needed = []
    for item in ("observer", "authority", "rollback"):
        if not plan.get(item):
            needed.append(item)
        else:
            token(plan[item], item)
    shortfall = f["grant_limits"]["global"] - sum(shares)
    if shortfall:
        needed.append("insufficient_site_grants")
    receiver = plan.get("receiver")
    sites = []
    for index, share in enumerate(shares):
        load = summary * f["expected_nodes_per_cluster"] + share * extra
        site = dict(index=index, grants=share, payload_Bps=load)
        if receiver:
            control = number(receiver["control_Bps"], "control", 0, 1 << 40)
            replay = number(receiver["replay_Bps"], "replay", 0, 1 << 40)
            overhead = number(receiver["overhead_percent"], "overhead", 100, 10000)
            q = number(receiver["sustainable_Bps"], "sustainable rate", 1, 1 << 40)
            utilization = number(receiver["utilization_percent"], "utilization", 1, 100)
            losses = number(receiver["lost_replicas"], "lost replicas", 0, 100)
            demand = (load + control + replay) * overhead
            site.update(
                wire_Bps=(demand + 99) // 100,
                min_replicas_bandwidth_only=(demand + q * utilization - 1) // (q * utilization) + losses,
            )
        sites.append(site)
    seconds = f["steady_days"] * 86400
    return dict(
        status="PLANNED",
        plan_digest=digest(encoded(plan)),
        nodes=nodes,
        sites=sites,
        approved=False,
        release_eligible=False,
        outstanding=needed,
        deficit_grants=shortfall,
        world_size=job["expected_world_size"],
        max_enhanced_hosts_per_job=min(
            4, math.ceil(job["hosts"] / 20), f["grant_limits"]["tenant_in_cluster"], max(shares)
        ),
        summary_Bps=base,
        extra_Bps=enhanced,
        peak_payload_Bps=base + enhanced,
        steady_seconds=seconds,
        local_central_bytes=0,
        summary_bytes=base * seconds,
        extra_bytes_per_round=enhanced * f["grant_ttl_seconds"],
        full_duty_payload_bytes=(base + enhanced) * seconds,
        node_renewals_per_second=nodes / f["renewal_seconds"],
        job_raw_bytes_at_600k_300s=job["hosts"] * 600000 * 300,
        logical_history_bytes_at_192KiBps=nodes * (192 << 10) * seconds,
        reserved_node_bytes_including_free=nodes * (4224 << 20),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    result = estimate(config(args.plan))
    if args.out:
        save(args.out, result)
    return result


if __name__ == "__main__":
    raise SystemExit(cli(main))
