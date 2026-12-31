# SPDX-License-Identifier: Apache-2.0
"""Produce a scoped, non-authorizing scale verdict from sealed independent evidence."""

import argparse
from pathlib import Path
import time

from inventory_check import authority, inventory
from scale_plan import estimate
from storm_driver import audit
from assurance import cli, config, digest, identity, number, parse, read, require, rows, save, sha
from measurements import costs, coverage, latency, paired_costs, quantiles
from multihost.cut_replay import common_cut
from multihost.evidence_binding import verify_evidence_set
from multihost.membership_check import membership
from multihost.receipt_diff import audit_receipts
from multihost.training import GPU_HOSTS

FLEET = {
    "F0": ((1, 10), 1, "idle search lock burst snapshot disk_full killed restart"),
    "F1": ((50, 100), 7, "multi_pod multi_rank rebuild quota rack_storm"),
    "F2": ((500,), 7, "concurrent_recovery upgrade receiver_loss hot_job"),
    "F3": ((2000,), 7, "mixed_versions site_loss mixed_modes controller_loss"),
    "F4": ((10000,), 14, "peak_cycle hot_rack recovery_burst independent_census"),
}
JOBS = {
    "G0": (GPU_HOSTS["G0"], "host_wait stream_rebind partial_overlap full_overlap revoke"),
    "G1": (GPU_HOSTS["G1"], "ddp swapped tied new_attempt missing_host"),
    "G2": (GPU_HOSTS["G2"], "fsdp tp subgroup sender consumer sync_checkpoint async_checkpoint backup_ack"),
    "G3": (GPU_HOSTS["G3"], "cross_rack late elastic boundary255 boundary256 boundary257"),
    "G4": (GPU_HOSTS["G4"], "pages multi_group mixed_parallel missing_leaf takeover"),
    "G5": (GPU_HOSTS["G5"], "world_all dp tp pp async_checkpoint masked branch_switch G5-a G5-b G5-c G5-d G5-e G5-f"),
}
COMBINED = "healthy other_site_burst training_site_burst receiver_loss recovery"
MAX_NEW_VISIBLE_MS = 30000
MAX_DRAIN_MS = 300000
MAX_PUBLISH_MS = 60000
MIN_DISCONNECT_SECONDS = 120


def requirements(plan, allocation):
    scope, mode = allocation["scope"], allocation["mode"]
    stages, scenarios, windows = [], {"rollback", "offline_replay", "missing_evidence"}, set()
    if scope != "job":
        n = plan["fleet"]["expected_clusters"] * plan["fleet"]["expected_nodes_per_cluster"]
        tier = next((k for k, (sizes, _, _) in FLEET.items() if n in sizes), None)
        require(tier and plan["fleet"]["steady_days"] >= FLEET[tier][1], "unregistered fleet size or duration")
        stages.append(tier)
        scenarios.update(FLEET[tier][2].split())
        windows.add("local" if mode == "local" else "remote")
    if scope != "fleet":
        tier = next((k for k, (size, _) in JOBS.items() if size == plan["job"]["hosts"]), None)
        require(
            tier and plan["job"]["physical_gpus_per_host"] == 8,
            "G-series requires eight physical GPUs per host",
        )
        stages.append(tier)
        scenarios.update(JOBS[tier][1].split())
        if tier == "G5":
            windows.update(("summary", "full", "update"))
    if scope == "combined":
        require(stages == ["F4", "G5"], "combined trial requires F4 and G5")
        scenarios.update(COMBINED.split())
    if mode != "local":
        scenarios.update(
            (
                "disconnect",
                "n_minus_one",
                "steady_1x",
                "burst_2x",
                "lease_loss",
                "single_root",
                "routing_rollback",
            )
        )
    return stages, scenarios, windows


def recovery(records, scenarios, failures, missing):
    seen, withdrawals = set(), []
    for row in records:
        case = row["case"]
        require(case in scenarios and case not in seen, "duplicate or unexpected exercise")
        seen.add(case)
        sha(row["evidence_digest"])
        if row["status"] == "MISSING":
            missing.append(case)
            continue
        if row["status"] != "PASS" or row["restored"] is not True:
            failures.append(case)
        if case == "disconnect":
            number(row["outage_s"], "disconnection", MIN_DISCONNECT_SECONDS)
            if (
                number(row["visibility_ms"], "visibility") > MAX_NEW_VISIBLE_MS
                or number(row["drain_ms"], "drain") > MAX_DRAIN_MS
            ):
                failures.append("recovery_timeout")
        if case == "lease_loss" and number(row["publish_ms"], "publish") > MAX_PUBLISH_MS:
            failures.append("publication_recovery")
        if case == "rollback":
            withdrawals = [number(v, "withdrawal latency") for v in row["withdrawal_ms"]]
            if any(
                number(row[key], key)
                for key in ("active_probes", "plans", "sockets", "locks", "file_descriptors")
            ):
                failures.append("rollback_leak")
    missing.extend(scenarios - seen)
    if not withdrawals:
        missing.append("withdrawal_latency")
    elif quantiles(withdrawals)["p99"] > 5000:
        failures.append("withdrawal_latency")
    return dict(cases=sorted(seen), withdrawal_ms=quantiles(withdrawals))


def evaluate(plan, directory, observer, *, observer_digest=None):
    report = {
        "status": "MISSING",
        "release_eligible": False,
        "budget": estimate(plan),
        "missing": [],
        "failures": [],
    }
    failures, missing = report["failures"], report["missing"]
    if plan["mode"] != "audit" or not observer:
        missing.append("sealed_scheduler_and_observer_evidence")
        return report
    seal = authority(observer, expected_digest=observer_digest)
    manifest_bytes = read(directory / "manifest.json")
    manifest = parse(manifest_bytes)
    bound, allocation = manifest["bound_ns"], manifest["allocation"]
    require(
        sha(seal["manifest_digest"]) == digest(manifest_bytes)
        and identity(seal, "run_id", "attempt_id", "observer")
        == identity(allocation, "run_id", "attempt_id", "observer")
        and seal["observer"] != allocation["authority"]
        and seal["environment"] == "dedicated_hardware",
        "unauthorized or non-hardware evidence",
    )
    stages, scenarios, windows = requirements(plan, allocation)
    report.update(stages=stages, allocation=allocation, manifest_digest=seal["manifest_digest"], files={})
    files = {
        "node_inventory.jsonl",
        "installed_limits.jsonl",
        "node_costs.jsonl",
        "grants.jsonl",
        "coverage.jsonl",
        "failover.jsonl",
        "pairs.jsonl",
    }
    if windows:
        files.add("windows.jsonl")
    if allocation["scope"] != "fleet":
        files.update(
            (
                "inventory.json",
                "group_membership.jsonl",
                "cut.json",
                "clock.jsonl",
                "leaf_receipts.jsonl",
                "root.json",
            )
        )
    for name in sorted(files):
        path = directory / name
        if not path.exists() or not seal["files"].get(name):
            missing.append(name)
            continue
        report["files"][name] = sha(seal["files"][name])
    if missing:
        return report

    def check_origin(row, name):
        require(
            identity(row, "run_id", "attempt_id") == identity(allocation, "run_id", "attempt_id"),
            "mismatched trial for " + name,
        )
        require(row.get("synthetic", False) is False, "synthetic scale input: " + name)
        if observer_digest is not None and "scope_digest" in row:
            require(row["scope_digest"] == seal["scope_digest"], "foreign evidence scope: " + name)

    def records(name):
        key = name + ".jsonl"
        for row in rows(directory / key, expected_digest=report["files"][key]):
            check_origin(row, name)
            yield row

    def meta(name):
        key = name + ".json"
        raw = read(directory / key)
        require(digest(raw) == report["files"][key], "artifact digest mismatch")
        item = parse(raw)
        check_origin(item, name)
        return item

    hosts = list(records("node_inventory"))
    report["inventory"] = inventory(plan, allocation, hosts, bound)
    minutes = plan["fleet"]["steady_days"] * 1440
    end = number(seal["closed_ns"], "closed", bound, min(time.time_ns(), allocation["expiry_ns"]))
    if allocation["scope"] == "job":
        minutes = max(1, (end - bound) // (60 * 10**9))
    elif end - bound < minutes * 60 * 10**9:
        missing.append("steady_duration")
    for key in (
        "wrong_confirmations",
        "unmarked_loss",
        "expired_probes",
        "cross_tenant",
        "conflicting_roots",
        "unauthorized_bindings",
    ):
        if number(seal[key], key):
            failures.append(key)
    report["coverage"] = coverage(hosts, records("coverage"), minutes, failures, missing)
    report["costs"] = costs(
        hosts, records("installed_limits"), records("node_costs"), minutes, failures, missing
    )
    report["recovery"] = recovery(records("failover"), scenarios, failures, missing)
    report["grants"] = audit(plan, hosts, records("grants"), begin_ns=bound, end_ns=end)
    if not report["grants"]["observed"]:
        missing.append("independent_probe_counts")
    strata = allocation["strata"]
    require({r["capture"] for r in strata.values()} == {"steady", "enhanced"}, "separate cost strata required")
    report["business"] = paired_costs(records("pairs"), strata, failures, missing)
    if windows:
        report["latency"] = latency(records("windows"), windows, plan["job"], failures, missing)
    if allocation["scope"] != "fleet":
        spec = meta("inventory")
        nodes = {(row["node_uid"], row["boot_id"]) for row in hosts}
        require(
            all((r["node_uid"], r["boot_id"]) in nodes for r in spec["ranks"])
            and spec["authority"] == allocation["authority"]
            and sha(allocation["job_digest"]) == report["files"]["inventory.json"],
            "job outside authorized inventory",
        )
        observed_members = list(records("group_membership"))
        cut_meta = meta("cut")
        clock_records = list(records("clock"))
        report["membership"] = membership(spec, plan["job"], observed_members)
        report["cut"] = common_cut(cut_meta, clock_records)
        report["binding"] = verify_evidence_set(
            allocation["authority"],
            spec,
            spec.get("bindings"),
            observed_members,
            None,
            cut_meta,
            clock_records,
        )
        require(report["binding"]["grade"] != "INVALID", "invalid bound evidence set")
        report["root"] = audit_receipts(meta("root"), records("leaf_receipts"), plan["safety"])
        missing.extend(name for name in ("membership", "cut", "root") if report[name]["status"] != "PASS")
        if report["binding"]["grade"] != "COLLECTED":
            missing.append("binding")
    report.update(
        missing=sorted(set(missing)),
        failures=sorted(set(failures)),
        status="FAIL" if failures else "MISSING" if missing else "PASS",
    )
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--observer", type=Path)
    args = parser.parse_args()
    result = evaluate(config(args.plan), args.directory, args.observer)
    save(args.directory / "rollout_verdict.json", result)
    return result


if __name__ == "__main__":
    raise SystemExit(cli(main))
