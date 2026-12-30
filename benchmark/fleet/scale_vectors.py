# SPDX-License-Identifier: Apache-2.0
"""Independent CPU-only checks of archived window costs, storm replay and exact ALL."""

import argparse
from collections import Counter
from pathlib import Path
from random import Random

from scale_plan import estimate
from storm_driver import replay
from assurance import cli, config, require, rows, scalar
from measurements import quantiles
from window_profile import measure


def reduce_all(ranks, parts):
    seen, winners = set(), set()
    first = second = None
    for part in parts:
        for rank, ready in part:
            require(rank in ranks and rank not in seen, "membership conflict")
            seen.add(rank)
            if first is None or ready > first:
                second, first, winners = first, ready, {rank}
            elif ready == first:
                second = first
                winners.add(rank)
            elif second is None or ready > second:
                second = ready
    if second is None or seen != ranks:
        return None
    return first, second, winners


def all_vector():
    rng, members = Random(71), set(range(1024))
    for trial in range(500):
        items = [(rank, rng.randrange(5000)) for rank in range(1024)]
        if trial % 2 == 0:
            items[0], items[-1] = (0, 9000), (1023, 9000)
        rng.shuffle(items)
        width = (8, 64, 128, 256)[trial % 4]
        leaves = [items[i : i + width] for i in range(0, 1024, width)]
        rng.shuffle(leaves)
        first, second = sorted((x for _, x in items), reverse=True)[:2]
        require(
            reduce_all(members, leaves) == (first, second, {r for r, t in items if t == first}),
            "wrong exact ALL",
        )
        require(reduce_all(members, leaves[1:]) is None, "accepted missing leaf")
        try:
            reduce_all(members, [*leaves, leaves[0]])
        except ValueError:
            continue
        raise ValueError("accepted duplicate leaf")
    return dict(exact=500, missing=500, duplicate=500)


def storm(plan, clusters, count, tenants):
    hosts, requests = [], []
    for site in range(clusters):
        for host in range(count):
            job = dict(tenant=f"t{host % tenants}", job_id=f"j{site}-{host % tenants}", job_attempt="a")
            node = f"n{site:02d}-{host:03d}"
            hosts.append(dict(node_uid=node, cluster_uid=f"c{site}", rack=f"r{host // 25}", jobs=[job]))
            requests.append(dict(node_uid=node, request_id=node, **job))
    return replay(plan, hosts, requests * 2)


def baseline(path):
    samples = list(rows(path, count=200))
    original = measure(samples)
    timings = {}
    for field in ("end_to_end_ms", "arrival_to_query_ms", "submit_to_poll_ms"):
        timings[field] = quantiles([row[field][0] for row in samples])
    for stage in ("input", "solver", "persist"):
        timings[stage + "_ms"] = quantiles([scalar(row["worker"][stage]["total_ms"], stage) for row in samples])
    return dict(
        original=original,
        timings=timings,
        slower_than_5s=[row["trial"] for row in samples if row["arrival_to_query_ms"][0] > 5000],
        states=dict(Counter(x for row in samples for x in row.get("statuses", ["UNSPECIFIED"]))),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    args = parser.parse_args()
    plan = config(args.plan)
    root = Path(__file__).parent
    estimates = estimate(plan)
    admitted = [storm(plan, *dims)["accepted"] for dims in ((20, 500, 2), (1, 25, 2), (1, 19, 1), (1, 128, 1))]
    require(admitted == [80, 2, 1, 2], "reference storm mismatch")
    return dict(
        status="SYNTHETIC",
        release_eligible=False,
        approved=admitted,
        peak_Bps=estimates["peak_payload_Bps"],
        exact_all=all_vector(),
        history={
            tag: baseline(root / f"window-{tag}-20261229.jsonl") for tag in ("reference", "burst-checked")
        },
    )


if __name__ == "__main__":
    raise SystemExit(cli(main))
