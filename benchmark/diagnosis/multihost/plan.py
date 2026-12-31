# SPDX-License-Identifier: Apache-2.0
"""Register a fresh attempt inside a scheduler-owned, dedicated allocation."""

import argparse
from pathlib import Path
import secrets
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from multihost.layout_spec import resolve_layout
from multihost.membership_check import registered
from multihost.training import GPU_HOSTS
from allocation import read_json
from assurance import cli, config, digest, encoded, identity, number, require, save, sha, token

STAGES = {f"H{i}" for i in range(7)} | set(GPU_HOSTS) | {"GPU_TRIAL"}


def delay_step(workload):
    fallback = None if workload["delay_ms"] else 0
    return number(workload.get("delay_step", fallback), "injection step", 0, workload["steps"] - 1)


def validate_lease(lease, workload, duration, now):
    require(
        lease["isolated"] is True and lease["automatic_expiry"] is True and lease["version"] == 1,
        "dedicated expiring allocation required",
    )
    require(
        number(lease["expires_ns"], "lease") >= now + duration * 10**9, "insufficient allocation lifetime"
    )
    require(sha(lease["workload_digest"]) == digest(encoded(workload)), "workload not authorized")
    identity(lease, "tenant", "job_id", "allocation_id", "authority", "observer", "rollback")
    require(lease["authority"] != lease["observer"], "observer must be independent")
    number(workload["warmup"], "warmup", 1, 1000)
    number(workload["steps"], "steps", 1, 10000)
    number(workload["workload_seed"], "seed", 0, (1 << 31) - 1)
    require(workload["stage"] in STAGES and workload["mode"] in lease["modes"], "unapproved workload")
    require(
        workload["injection"] in ("none", "data_ready", "compute_complete", "before_collective"), "injection"
    )
    delay = number(workload["delay_ms"], "delay", 0, 50)
    if delay:
        require(
            lease["allow_test_hook"] is True and workload["injection"] != "none",
            "no authority for isolated test hook",
        )
    else:
        require(workload["injection"] == "none", "inconsistent control")
    expected, _ = registered(lease, workload["job"])
    if "strategy" in workload:
        resolve_layout(
            workload["strategy"],
            workload["job"]["expected_world_size"],
            workload.get("tp_width"),
            lease["groups"],
            capabilities=workload.get("capabilities", ()),
            rank=0,
        )
    targets = workload["target_ranks"]
    require(
        isinstance(targets, list)
        and len(targets) == len(set(targets)) <= 2
        and bool(targets) == bool(delay)
        and set(targets) <= set(expected),
        "target outside job",
    )
    hosts = workload["job"]["hosts"]
    synchronized = workload.get("synchronized_steps", False)
    require(type(synchronized) is bool, "invalid step synchronization")
    if synchronized:
        delay_step(workload)
    if "gradient_as_bucket_view" in workload:
        require(type(workload["gradient_as_bucket_view"]) is bool and synchronized
                and workload["strategy"] == "DDP" and not delay, "invalid paired DDP workload")
    if workload["stage"] == "GPU_TRIAL":
        require(lease.get("independent_device_monitor") is True and synchronized
                and workload["strategy"] in ("DDP", "FSDP", "TP") and hosts >= 2
                and 1 <= workload["job"]["physical_gpus_per_host"] <= 16, "invalid GPU trial")
    if workload["stage"] in GPU_HOSTS:
        require(
            hosts == GPU_HOSTS[workload["stage"]] and workload["job"]["physical_gpus_per_host"] == 8,
            "invalid physical GPU geometry",
        )
        require(lease.get("independent_device_monitor") is True, "missing device monitor")
    if workload["stage"] == "H2":
        require(
            hosts == 2 and workload["job"]["physical_gpus_per_host"] == 2,
            "H2 requires two hosts with two GPUs each",
        )
    if workload["stage"] == "H3":
        require(
            hosts >= 3 and lease.get("independent_storage") is True,
            "H3 requires independent controls and storage",
        )
    if workload["stage"] in ("H4", "H5"):
        require(hosts >= 2 and lease.get("independent_device_monitor") is True, "missing device monitor")
    token(workload["truth_version"], "truth version")


def prepare(lease, workload, output, duration):
    number(duration, "timeout", 30, 3600)
    now = time.time_ns()
    validate_lease(lease, workload, duration, now)
    output.mkdir(mode=0o700)
    ids = {field: secrets.token_hex(16) for field in ("trial_id", "run_id", "attempt_id", "rendezvous_id")}
    inventory = {key: lease[key] for key in ("authority", "tenant", "job_id", "ranks", "groups")}
    inventory.update(ids)
    inventory_digest = save(output / "inventory.json", inventory)
    manifest = dict(
        schema="etrace.multihost/v1",
        **ids,
        host_inventory_digest=inventory_digest,
        allocation_digest=digest(encoded(lease)),
        config_digest=digest(encoded(workload)),
        workload=workload,
        admitted_ns=now,
        timeout_s=duration,
        status="PLANNED",
        release_eligible=False,
    )
    save(output / "manifest.json", manifest)
    return {**ids, "status": "PLANNED", "inventory_digest": inventory_digest}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("allocation", type=Path)
    parser.add_argument("workload", type=Path)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--timeout", type=int, default=900)
    args = parser.parse_args()
    return prepare(read_json(args.allocation, 8 << 20), config(args.workload), args.directory, args.timeout)


if __name__ == "__main__":
    raise SystemExit(cli(main))
