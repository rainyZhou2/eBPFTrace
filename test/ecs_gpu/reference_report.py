# SPDX-License-Identifier: Apache-2.0
"""Measure the CUPTI reference independently from complete SDK sessions."""

import argparse
from collections import Counter
import json
from pathlib import Path
import re
import statistics

from evidence import archive, require
from metrics import interval, verify_gpu_samples, verify_gpu_sequence


def verify_reference(records, samples, kind):
    *activities, end = records
    require(
        end["kind"] == "summary"
        and end["mode"] == int(kind == "activities")
        and end["errors"] == end["dropped"] == end["first_cupti_error"] == 0
        and end["kernels"] == end["h2d"] == end["d2h"] == end["d2d"] == 38
        and end["copies"] == 114,
        "failed CUPTI reference",
    )
    for key in ("runtime", "driver", "sync", "events"):
        require(
            end[key] > 0 if kind == "activities" else end[key] == 0,
            "wrong activity selection",
        )
    # CUpti_ActivityMemcpyKind values for HTOD, DTOH and DTOD.
    directions = {1: "H2D", 2: "D2H", 8: "D2D"}
    operations = []
    for row in activities:
        if row["activity_kind"] == "cuda_kernel":
            require(row["bytes"] == 0 and row["copy_kind"] == 0, "invalid kernel")
            op = "cuda_kernel"
        else:
            require(
                row["activity_kind"] == "cuda_memcpy" and row["bytes"] == 16 << 20,
                "invalid copy",
            )
            op = directions[row["copy_kind"]]
        operations.append((row["start"], row["end"], op))
    verify_gpu_sequence(operations, samples)
    return end


def report(directory, kind, host, *, job=None):
    name = "ref" + kind if job is None else job
    require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", name), "invalid reference archive")
    data = archive(directory, name, host)
    schedule = json.loads(data["schedule.json"])
    require(
        Counter(map(tuple, schedule))
        == {("control", "trace"): 6, ("trace", "control"): 6},
        "unbalanced GPU reference",
    )
    pairs = []
    for i, order in enumerate(schedule):
        times = {}
        summary = None
        for j, mode in enumerate(order):
            prefix = f"{i}-{j}-{mode}/trial/"
            samples = [
                json.loads(row) for row in data[prefix + "steps.jsonl"].splitlines()
            ]
            verify_gpu_samples(samples, mode)
            trace = prefix + "reference.jsonl"
            require((trace in data) == (mode == "trace"), "reference arm mismatch")
            if mode == "trace":
                summary = verify_reference(
                    [json.loads(row) for row in data[trace].splitlines()], samples, kind
                )
            times[mode] = statistics.mean(row["host_elapsed_ns"] for row in samples[6:])
        pairs.append(
            dict(
                pair=i,
                first=order[0],
                mean_ns=times,
                capture=summary,
                loss=100 * (1 - times["control"] / times["trace"]),
            )
        )
    return dict(
        reference=kind,
        sdk_enabled=False,
        host=host,
        pairs=pairs,
        throughput_loss=interval([row["loss"] for row in pairs]),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("kind", choices=("device", "activities"))
    parser.add_argument("host", type=int, choices=(0, 1))
    parser.add_argument("--job", help="use a separately archived reference run")
    args = parser.parse_args()
    print(
        json.dumps(
            report(args.directory, args.kind, args.host, job=args.job), indent=2, allow_nan=False
        )
    )
