# SPDX-License-Identifier: Apache-2.0
"""Audit three independently pinned, synchronized DDP launches. Positive differences mean time saved."""

import argparse
import math
from pathlib import Path
import statistics
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import cli, digest, encoded, identity, number, require, rows, save, token


def step_maxima(timings):
    require(1 <= len(timings) <= 1024, "invalid world")
    size = number(len(timings[0]), "steps", 1, 10000)
    require(all(len(series) == size for series in timings), "misaligned step counts")
    return [max(number(ns, "duration", 1) for ns in step) for step in zip(*timings)]


def _launch(records, variant):
    require(2 <= len(records) <= 1024, "invalid rank count")
    first = records[0]
    workload = first["workload"]
    world = number(workload["job"]["expected_world_size"], "world", 2, 1024)
    steps = number(workload["steps"], "steps", 1, 10000)
    number(workload["warmup"], "warmup", 1, 1000)
    number(workload["workload_seed"], "seed", 0, 2**31-1)
    require(len(records) == world and workload["strategy"] == "DDP" and workload["synchronized_steps"] is True
            and workload["gradient_as_bucket_view"] is variant and workload["injection"] == "none"
            and workload["delay_ms"] == 0 and workload["target_ranks"] == [], "invalid intervention")
    checksum = digest(encoded(workload))
    launch = identity(first, "run_id", "attempt_id")
    backend = token(first["backend"], "backend")
    require(backend in ("nccl", "gloo"), "unsupported backend")
    placements, losses, devices, slots = {}, {}, set(), set()
    version = [first[k] for k in ("torch_version", "cuda", "nccl")]
    require(version[0] and (all(version) if backend == "nccl" else not any(version[1:])), "invalid runtime")
    for row in records:
        rank = number(row["rank"], "rank", 0, world - 1)
        node, boot, device = identity(row, "node_uid", "boot_id", "device_uuid")
        slot = (node, number(row["local_rank"], "local rank", 0, world - 1))
        require(rank not in placements and device not in devices and slot not in slots, "duplicate rank or device")
        devices.add(device)
        slots.add(slot)
        require(identity(row, "run_id", "attempt_id") == launch and row["config_digest"] == checksum
                and digest(encoded(row["workload"])) == checksum and row["strategy"] == "DDP"
                and row["world_size"] == world and row["world_checksum"] == world * (world + 1) // 2
                and row["backend"] == backend and [row[k] for k in ("torch_version", "cuda", "nccl")] == version
                and row["clock_domain"] == "host_monotonic" and row["injected"] == []
                and row["release_eligible"] is False and len(row["step_ns"]) == steps,
                "unpaired or incomplete measurement")
        loss = row["final_loss"]
        require(type(loss) in (int, float) and math.isfinite(loss) and loss >= 0, "invalid final loss")
        losses[rank] = loss
        require(row["groups"] == first["groups"] and len(row["groups"]) == 1, "inconsistent DDP group")
        placements[rank] = (slot, boot, device, identity(row["groups"][0], "group_uuid", "membership_epoch"))
    common = {k: v for k, v in workload.items() if k != "gradient_as_bucket_view"}
    return launch, (digest(encoded(common)), backend, version, placements), losses, step_maxima(
        [r["step_ns"] for r in records])


def compare(baseline, treatment, rollback):
    trials = [_launch(batch, variant) for batch, variant in
              ((baseline, False), (treatment, True), (rollback, False))]
    launches, scopes, losses, times = zip(*trials)
    require(all(len(set(column)) == 3 for column in zip(*launches)), "reused run or attempt")
    require(scopes[0] == scopes[1] == scopes[2], "configuration or placement changed")
    for rank, loss in losses[0].items():
        require(all(math.isclose(loss, other[rank], rel_tol=1e-5, abs_tol=1e-8) for other in losses[1:]),
                "training loss changed")
    savings = [a - b for a, b in zip(times[0], times[1])]
    drift = [r - a for a, r in zip(times[0], times[2])]
    return dict(schema="etrace.training-effect/v1", backend=scopes[0][1], launches=launches,
                metric="max_rank_synchronized_step_ns", step_maxima_ns=times,
                signed_savings_ns=savings, median_savings_ns=statistics.median(savings),
                rollback_drift_ns=drift, median_rollback_drift_ns=statistics.median(drift),
                gpu_benefit_ns=None, independent_pairs=1, release_eligible=False,
                limitations=["single_pair", "independent_holdout_required"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path, nargs=3, help="baseline, treatment and rollback JSONL")
    parser.add_argument("--sha256", nargs=3, required=True, help="ordered input digests from the observer")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    measurements = [list(rows(path, size=64 << 20, count=1024, expected_digest=pin))
                    for path, pin in zip(args.inputs, args.sha256)]
    report = compare(*measurements)
    report["input_sha256"] = args.sha256
    return dict(report_sha256=save(args.output, report), release_eligible=False)


if __name__ == "__main__":
    raise SystemExit(cli(main))
