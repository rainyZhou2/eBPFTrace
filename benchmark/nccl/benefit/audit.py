# SPDX-License-Identifier: Apache-2.0
"""Recompute paired DDP results from independently pinned raw observer journals."""

import argparse
from dataclasses import dataclass
from pathlib import Path
import re
from statistics import fmean, median

from contract import MIN_PAIRS, SPLITS, TIMEOUT_S, launches, load_plan
from assurance import cli, digest, encoded, number, read, require, rows, save, sha
from communicator import communicator
from multihost.training_effect import compare
from score import bootstrap


@dataclass(frozen=True)
class Placement:
    machine: str
    boot: str
    devices: tuple
    runtime: str
    settings: str
    observer: int
    topology: tuple = ()


def check_artifacts(directory, spec, row):
    require(not directory.is_symlink(), "symlink in evidence")
    expected = dict(**spec, attempt_id=sha(row["attempt_id"]))
    require(read(directory / "launch.json", 16384) == encoded(expected), "launch artifact mismatch")
    for i, rank in enumerate(row["ranks"]):
        require(read(directory / f"rank-{i}.json", 65536) == encoded(rank),
                f"rank artifact mismatch at rank {i}")


def check_fences(ranks, step_maxima):
    if len(step_maxima) == 1:
        require(all(r["last_ns"] - r["first_ns"] == r["step_ns"][0] for r in ranks),
                "single step differs from rank window")
        return
    # Each step starts after a group barrier. Even with zero barrier latency, the
    # slowest interior steps must fit between these two same-host boundaries.
    first_finished = max(r["first_ns"] + r["step_ns"][0] for r in ranks)
    last_started = min(r["last_ns"] - r["step_ns"][-1] for r in ranks)
    require(first_finished + sum(step_maxima[1:-1]) <= last_started,
            "inconsistent synchronized step windows")


def pair_metrics(triple, steps):
    arms = [triple[k] for k in "ABR"]
    result = compare(*(arm["ranks"] for arm in arms))
    for arm, maxima in zip(arms, result["step_maxima_ns"], strict=True):
        check_fences(arm["ranks"], maxima)
    initial = {sha(row["initial_sha256"]) for arm in arms for row in arm["ranks"]}
    final = {sha(row["final_sha256"]) for arm in arms for row in arm["ranks"]}
    require(len(initial) == len(final) == 1 and initial != final, "divergent or unchanged model")
    wall = [(a["end_ns"] - a["start_ns"]) / steps for a in arms]
    critical = [fmean(series) for series in result["step_maxima_ns"]]
    return dict(order="".join(triple)[:2], baseline_ns=wall[0], treatment_ns=wall[1], rollback_ns=wall[2],
                signed_delta_ns=wall[0] - wall[1], rank_delta_ns=critical[0] - critical[1],
                rank_rollback_drift_ns=critical[2] - critical[0], launches=result["launches"])


def check_arm(root, spec, row, previous_end, communicators):
    world = spec["workload"]["job"]["expected_world_size"]
    require(row["run_id"] == spec["run_id"] and len(row["ranks"]) == world, "wrong run or missing ranks")
    directory = root / spec["run_id"]
    check_artifacts(directory, spec, row)
    begin = number(row["start_ns"], "start", previous_end + 1)
    end = number(row["end_ns"], "end", begin + 1, begin + TIMEOUT_S * 10**9)
    number(row["resolution_ns"], "clock resolution", 1, 10**9)
    pids = [number(pid, "worker pid", 1) for pid in row["worker_pids"]]
    observer = number(row["observer_pid"], "observer pid", 1)
    require(len(pids) == len(set(pids)) == world and observer not in pids, "observer or rank reused")
    devices, runtime, host = [], set(), set()
    for i, rank in enumerate(row["ranks"]):
        require(rank["rank"] == rank["local_rank"] == i and number(rank["pid"], "pid", 1) == pids[i]
                and rank["groups"] == [dict(group_uuid="world", membership_epoch="1")]
                and rank["backend"] == spec["backend"] and rank["run_id"] == spec["run_id"]
                and rank["attempt_id"] == sha(row["attempt_id"])
                and encoded(rank["workload"]) == encoded(spec["workload"]), "unbound measurement")
        first = number(rank["first_ns"], "first step", begin, end - 1)
        last = number(rank["last_ns"], "last step", first + 1, end)
        require(sum(rank["step_ns"]) <= last - first, "rank durations outside observation")
        runtime.add(encoded([rank[k] for k in ("device", "driver", "torch_version", "cuda", "nccl")]))
        host.add((rank["node_uid"], rank["boot_id"]))
        device = rank["device_uuid"]
        if spec["backend"] == "nccl":
            require(isinstance(device, str), "missing CUDA UUID")
            device = device.lower().removeprefix("gpu-").replace("-", "")
            require(re.fullmatch("[a-f0-9]{32}", device), "invalid CUDA UUID")
        devices.append(device)
    require(len(runtime) == len(host) == 1 and len(set(devices)) == world, "unstable runtime or rank placement")
    node, boot = next(iter(host))
    topology = ()
    if spec["backend"] == "nccl":
        sha(node)
        sha(boot)
        sha(row["ranks"][0]["driver"])
        comm, topology = communicator(directory, row)
        require(comm not in communicators, "communicator replay")
        communicators.add(comm)
    else:
        require(row["nccl_logs"] == [], "unexpected NCCL logs")
    return Placement(node, boot, tuple(devices), digest(next(iter(runtime))), sha(row["settings"]), observer, topology)


def read_split(root, pin, registered, split, training_pin, attempts, communicators, starts):
    stream = rows(root / "observer.jsonl", 64 << 20, 3 * registered["pairs"], expected_digest=pin)
    pairs, triple, context = [], {}, set()
    previous_end = resolution = 0
    for spec, row in zip(launches(registered, split, training_pin), stream, strict=True):
        context.add(check_arm(root, spec, row, previous_end, communicators))
        previous_end = row["end_ns"]
        resolution = max(resolution, row["resolution_ns"])
        require(row["attempt_id"] not in attempts, "attempt replay")
        attempts.add(row["attempt_id"])
        triple[spec["arm"]] = row
        if spec["arm"] == "R":
            pairs.append(pair_metrics(triple, registered["steps"]))
            initial = row["ranks"][0]["initial_sha256"]
            require(initial not in starts, "replayed model initialization")
            starts.add(initial)
            triple.clear()
    require(len(context) == 1, "placement, runtime or observer drift")
    return pairs, context.pop(), resolution


def summarize(pairs, seed, noise):
    effects = [p["signed_delta_ns"] for p in pairs]
    ranks = [p["rank_delta_ns"] for p in pairs]
    drift = [abs(p["rollback_ns"] - p["baseline_ns"]) for p in pairs]
    rank_drift = [abs(p["rank_rollback_drift_ns"]) for p in pairs]
    return dict(pairs=pairs, baseline_ns=fmean(p["baseline_ns"] for p in pairs),
                signed_delta_ns=fmean(effects), ci95_ns=bootstrap(effects, seed),
                noise_floor_ns=max(noise, median(drift)), rank_ci95_ns=bootstrap(ranks, seed),
                rank_noise_floor_ns=max(noise, median(rank_drift)))


def evaluate(plan, measurements):
    blockers, summaries = [], {}
    if plan["backend"] != "nccl":
        blockers.append("cpu_only")
    if plan["pairs"] < MIN_PAIRS:
        blockers.append("insufficient_pairs")
    if plan["warmup"] < 10 or plan["steps"] < 32:
        blockers.append("insufficient_steps")
    for i, split in enumerate(SPLITS):
        pairs, _, resolution = measurements[split]
        summary = summarize(pairs, plan["seed"] + i, max(plan["noise_ns"], resolution))
        summaries[split] = summary
        for order in ("AB", "BA"):
            group = [p["signed_delta_ns"] for p in pairs if p["order"] == order]
            if not group or fmean(group) <= 0:
                blockers.append(f"{split}_{order}_order_effect")
        if summary["ci95_ns"][0] <= summary["noise_floor_ns"]:
            blockers.append(split + "_no_clear_gain")
        if summary["rank_ci95_ns"][0] <= summary["rank_noise_floor_ns"]:
            blockers.append(split + "_rank_evidence_inconclusive")
        if any(abs(p["rollback_ns"] - p["baseline_ns"]) * 10 > p["baseline_ns"] for p in pairs):
            blockers.append(split + "_rollback_drift")
    training, holdout = (measurements[k][1] for k in SPLITS)
    if (training.machine == holdout.machine or training.boot == holdout.boot
            or set(training.devices) & set(holdout.devices)):
        blockers.append("shared_placement")
    if training.runtime != holdout.runtime or training.settings != holdout.settings:
        blockers.append("different_runtime")
    for metric in ("baseline_ns", "signed_delta_ns"):
        observed = summaries["holdout"][metric]
        if abs(summaries["training"][metric] - observed) * 10 > abs(observed):
            blockers.append(metric + "_drift")
    return dict(schema="etrace.ddp-benefit-audit/v1", metric="observer_wall_per_fenced_step_ns",
                backend=plan["backend"], intervention=plan["intervention"],
                status="FAIL" if blockers else "REPLICATED", blockers=blockers, splits=summaries,
                query_validation_ref=None, release_eligible=False, gpu_benefit_ns=None)


def verify(registered, folders, pins):
    attempts, communicators, starts = set(), set(), set()
    results = {split: read_split(folders[split], pins[split], registered, split,
                                pins["training"] if split == "holdout" else None, attempts, communicators, starts)
               for split in SPLITS}
    return dict(evaluate(registered, results), plan_sha256=digest(encoded(registered)), observer_sha256=pins)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("plan", *SPLITS):
        parser.add_argument(name, type=Path)
        parser.add_argument("--" + name + "-sha256", required=True)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    registered = load_plan(args.plan, args.plan_sha256)
    report = verify(registered, {k: getattr(args, k) for k in SPLITS},
                    {k: getattr(args, k + "_sha256") for k in SPLITS})
    return dict(status=report["status"], blockers=report["blockers"], report_sha256=save(args.out, report))


if __name__ == "__main__":
    raise SystemExit(cli(main))
