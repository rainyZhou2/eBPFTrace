# SPDX-License-Identifier: Apache-2.0
"""Offline review of complete two-host matrices. Never score a partial run."""

import argparse
import json
from pathlib import Path
import re

from business import summarize, training_pairs
from evidence import require
from fabric.nccl_routes import audit_nodes
from joint_proof import check_capture, check_rank_pair
from joint_training import plan_arm
from metrics import interval
from paired_plan import PAIRS, RESTARTS, schedule
from training_stability import comparison


def read_window(folder, rank, plan, libraries, steps):
    path = folder / "windows.jsonl"
    require(
        not folder.is_symlink()
        and path.is_file()
        and not path.is_symlink()
        and 0 < path.stat().st_size <= 2 << 20,
        "invalid window file",
    )
    row = json.loads(path.read_bytes())
    require(
        all(type(row[k]) is type(v) and row[k] == v for k, v in plan.items())
        and type(row["rank"]) is int
        and row["rank"] == rank
        and row["libraries"] == libraries,
        "unplanned arm, rank or libraries",
    )
    if not plan["traced"]:
        require(
            set(folder.iterdir()) == {path} and "delivery" not in row and "evidence" not in row,
            "capture in baseline",
        )
    for key in ("ddp", "reduce"):
        sample = row[key]
        require(
            type(sample["elapsed"]) is int
            and len(sample["steps"]) == steps
            and all(type(v) is int and v > 0 for v in sample["steps"])
            and sum(sample["steps"]) <= sample["elapsed"],
            "bad step series",
        )
    measured = row["ddp"]["elapsed"] + row["reduce"]["elapsed"]
    require(
        all(type(row[k]) is int and row[k] > 0 for k in ("pid", "begin", "end", "session_ns"))
        and row["session_ns"] >= measured
        and row["end"] > row["begin"],
        "bad session",
    )
    return row


def validate_placement(windows):
    require(
        len(windows) == 16
        and len({w["uuid"] for w in windows}) == 16
        and len({w["host"] for w in windows}) == 2
        and len({w["boot"] for w in windows}) == 2,
        "expected two hosts and sixteen GPUs",
    )
    require(len({w["output"] for w in windows}) == 1, "different final parameters across ranks")
    for start in (0, 8):
        host = windows[start : start + 8]
        require(
            len({w["pid"] for w in host}) == 8
            and len({w["host"] for w in host}) == 1
            and len({w["boot"] for w in host}) == 1,
            "wrong worker topology",
        )
        cpus = set()
        for w in host:
            assigned = w["cpus"] + w["workers"] + w["capture"]
            require(
                len(w["cpus"]) == 1
                and w["workers"]
                and len(w["capture"]) == 2
                and len(assigned) == len(set(assigned))
                and cpus.isdisjoint(assigned)
                and all(type(c) is int and c >= 0 for c in assigned),
                "overlapping CPU placement",
            )
            cpus.update(assigned)


def summarize_restart(groups, seed, restart, steps):
    require(
        set(groups) == {(n, t) for n in range(PAIRS) for t in (True, False)}
        and all(len(group) == 16 for group in groups.values()),
        "incomplete joint matrix",
    )
    pairs = training_pairs(groups, [a for a, _ in schedule(seed, restart)], steps)
    growth = []
    for n in range(PAIRS):
        a, b = [max(row["session_ns"] for row in groups[n, t]) for t in (False, True)]
        growth.append(100 * (b / a - 1))
    return dict(
        restart=restart,
        pairs=pairs,
        session_growth_percent=interval(growth),
        measurements={case: summarize([p for p in pairs if p["case"] == case]) for case in ("ddp", "reduce")},
    )


def check_bindings(comm, bindings, traced):
    if not traced:
        require(not bindings, "capture in baseline")
        return 0, 0
    require(len(bindings) == 16, "missing plugin evidence")
    groups, counts, signatures, pending = zip(*bindings, strict=True)
    require(
        set(groups) == {f"nccl-{int(comm, 16):016x}"} and len(set(counts)) == len(set(signatures)) == 1,
        "inconsistent communicator or measured collective descriptors",
    )
    return sum(counts), sum(pending)


def read_arm(root, plan, libraries, steps, ports, sources):
    windows, bindings, files = [], [], [{}, {}]
    for node, records in enumerate(files):
        run = root / str(node) / plan["job"]
        require(not run.parent.is_symlink() and not run.is_symlink(), "linked capture directory")
        for rank in range(node * 8, node * 8 + 8):
            folder = run / str(rank)
            row = read_window(folder, rank, plan, libraries, steps)
            log = run / f"{row['pid']}.nccl.log"
            require(
                log.is_file() and not log.is_symlink() and 0 < log.stat().st_size <= 4 << 20,
                "missing rank log",
            )
            owner = {k: row[k] for k in ("host", "rank", "uuid", "pid", "begin", "end")}
            records[f"{rank}/windows.jsonl"] = json.dumps(owner).encode()
            records[log.name] = log.read_bytes()
            if plan["traced"]:
                bindings.append(check_capture(folder, row, steps, sources))
            windows.append(row)
        require(all(p.name in records for p in run.glob("*.nccl.log")), "unexpected NCCL process")
    validate_placement(windows)
    routes = audit_nodes(plan["job"], ports, files.__getitem__, single_visible_gpu=True)
    comm = routes["comm_id"]
    matched, pending = check_bindings(comm, bindings, plan["traced"])
    return windows, int(comm, 16), matched, pending


def review(root, seed, libraries, steps, ports):
    require(
        100 <= steps <= 500
        and len(libraries) == 3
        and all(re.fullmatch("[a-f0-9]{64}", pin) for pin in libraries)
        and len(ports) == len(set(ports)) == 2,
        "invalid joint controls",
    )
    sources, comms, reports, previous = set(), set(), [], None
    for restart in range(RESTARTS):
        groups, counts, pending = {}, 0, 0
        for pair in range(PAIRS):
            for side in (0, 1):
                plan = plan_arm(seed, restart, pair, side)
                arm, comm, matched, queries = read_arm(root, plan, libraries, steps, set(ports), sources)
                require(comm not in comms, "replayed communicator")
                comms.add(comm)
                if previous:
                    for before, after in zip(previous, arm, strict=True):
                        check_rank_pair(before, after)
                previous = arm
                counts += matched
                pending += queries
                groups[pair, plan["traced"]] = arm
        report = summarize_restart(groups, seed, restart, steps)
        reports.append(dict(report, measured_collective_kernels=counts, pending_queries=pending))
    return dict(
        scope="training_cupti_nccl",
        schedule_seed=seed,
        steps=steps,
        libraries=libraries,
        independent_communicators=len(comms),
        distinct_streams=len(sources),
        runs=reports,
        results={case: comparison(reports, case) for case in ("ddp", "reduce")},
        peer_gpu_impact_ns=None,
        critical_path_delay_ns=None,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--schedule-seed", required=True, type=int)
    parser.add_argument("--libraries", required=True, nargs=3, metavar=("TRAINING", "CUPTI", "NCCL"))
    parser.add_argument("--steps", type=int, default=500)
    parser.add_argument("--hca", required=True, action="append")
    args = parser.parse_args()
    result = review(args.root, args.schedule_seed, args.libraries, args.steps, args.hca)
    print(json.dumps(result, indent=2, allow_nan=False))
    if not all(r["stable"] for r in result["results"].values()):
        raise SystemExit(1)
