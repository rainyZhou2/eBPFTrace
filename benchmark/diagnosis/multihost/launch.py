# SPDX-License-Identifier: Apache-2.0
"""Bounded, one-attempt coordinator for pre-existing scheduler tasks."""

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from allocation import private, read_json
from assurance import cli, digest, encoded, file_digest, number, parse, publish, read, require, save, sha
from bounded import execute
from multihost.plan import validate_lease

PHASES = ("Prepare", "Arm", "Capture", "Seal", "Collect", "Close")


def invoke(adapter, request, deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("phase deadline")
    code, result = execute(
        [str(adapter)], encoded(request), remaining, 1 << 20, env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"}
    )
    require(code == 0, f"scheduler adapter failed ({code})")
    row = parse(result)
    require(
        all(row[k] == request[k] for k in ("run_id", "attempt_id", "node_uid", "phase", "request_id")),
        "unbound scheduler receipt",
    )
    require(row["accepted"] is True, "scheduler refused request")
    phase = request["phase"]
    if phase == "Prepare":
        require(
            row["permitted"] is True and row["probes"] is True and row["boot_id"] == request["boot_id"],
            "host capability mismatch",
        )
        number(row["free_bytes"], "free", request["max_capture_bytes"])
        number(row["clock_error_ns"], "clock error", 0, request["max_clock_error_ns"])
    elif phase == "Arm":
        require(row["reserved"] is True and row["expires_ns"] == request["expires_ns"], "invalid reservation")
    elif phase == "Capture":
        require(row["started"] is True, "capture not started")
    elif phase in ("Seal", "Collect"):
        sha(row["bundle_digest"])
        number(row["size_bytes"], "bundle", 1, request["max_capture_bytes"])
        if phase == "Collect":
            require(row["bundle_digest"] == request["bundle_digest"], "changed bundle")
    elif phase == "Close":
        require(
            row["restored"] is True
            and row["before"]
            and row["before"] == row["after"]
            and row["remaining_processes"] == 0,
            "recovery unverified",
        )
    return row


def coordinate(directory, lease, adapter):
    private(directory)
    spec = parse(read(directory / "manifest.json"))
    workload = spec["workload"]
    duration = number(spec["timeout_s"], "timeout", 30, 3600)
    validate_lease(lease, workload, duration, time.time_ns())
    require(
        spec["allocation_digest"] == digest(encoded(lease))
        and spec["config_digest"] == lease["workload_digest"]
        and spec["host_inventory_digest"] == file_digest(directory / "inventory.json"),
        "modified plan",
    )
    require(
        adapter.is_absolute()
        and os.access(adapter, os.X_OK)
        and file_digest(adapter) == sha(lease["adapter_digest"]),
        "unapproved scheduler adapter",
    )
    tasks = defaultdict(list)
    for rank in lease["ranks"]:
        tasks[rank["node_uid"]].append(rank)
    start_ns = time.time_ns()
    expires_ns = start_ns + duration * 10**9
    require(expires_ns <= lease["expires_ns"], "expired allocation")
    save(directory / "attempts.jsonl", {**spec, "started_ns": start_ns})
    stop = time.monotonic() + duration
    stage_limit = stop - min(30, duration / 3)
    receipts, errors, bundles = [], [], {}

    def call(node, phase):
        row = {key: spec[key] for key in ("run_id", "attempt_id", "trial_id", "rendezvous_id", "config_digest")}
        row.update(
            phase=phase,
            allocation_id=lease["allocation_id"],
            node_uid=node,
            ranks=tasks[node],
            boot_id=tasks[node][0]["boot_id"],
            expires_ns=expires_ns,
            rollback=lease["rollback"],
            max_capture_bytes=number(lease["max_capture_bytes"], "capture", 1, 4 << 30),
            max_clock_error_ns=number(lease["max_clock_error_ns"], "clock"),
        )
        if phase == "Capture":
            row["workload"] = workload
        if phase == "Collect":
            row["bundle_digest"] = bundles[node]
        row["request_id"] = digest(encoded(row))
        return invoke(adapter, row, stop if phase == "Close" else stage_limit)

    def run_phase(pool, phase):
        pending = {node: pool.submit(call, node, phase) for node in sorted(tasks)}
        for node, future in pending.items():
            try:
                receipt = future.result()
                receipts.append(receipt)
                if phase == "Seal":
                    bundles[node] = receipt["bundle_digest"]
            except (OSError, KeyError, ValueError, TypeError, subprocess.TimeoutExpired) as error:
                errors.append(dict(node=node, phase=phase, reason=type(error).__name__))

    with ThreadPoolExecutor(max_workers=min(16, len(tasks))) as pool:
        try:
            for phase in PHASES[:-1]:
                run_phase(pool, phase)
                if errors:
                    break
        finally:
            run_phase(pool, "Close")
            publish(directory / "capture_receipts.jsonl", b"".join(map(encoded, receipts)))
            save(
                directory / "restore.json",
                dict(restored=not any(e["phase"] == "Close" for e in errors), errors=errors),
            )
    return dict(status="FAIL" if errors else "CAPTURED", errors=errors, bundles=bundles, release_eligible=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("allocation", type=Path)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--adapter", type=Path, required=True)
    args = parser.parse_args()
    return coordinate(args.directory, read_json(args.allocation, 8 << 20), args.adapter)


if __name__ == "__main__":
    raise SystemExit(cli(main))
