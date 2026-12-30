# SPDX-License-Identifier: Apache-2.0
"""Collect independent observations from approved exercises without injecting faults."""

import argparse
from pathlib import Path
import time

from scale_report import (
    MAX_NEW_VISIBLE_MS,
    MAX_DRAIN_MS,
    MAX_PUBLISH_MS,
    MIN_DISCONNECT_SECONDS,
    recovery,
    requirements,
)
from inventory_check import inventory
from assurance import (
    config,
    digest,
    encoded,
    identity,
    number,
    parse,
    publish,
    read,
    require,
    rows,
    save,
    sha,
    token,
    cli,
)


LOCAL_LOSS = {"sdk_exit", "wal_before_sync", "wal_after_sync", "disk_loss", "disk_full", "killed", "restart"}
TAKEOVERS = {"lease_loss", "after_leaf", "before_commit", "after_commit"}
REMOTE = TAKEOVERS | {"api_outage", "replica_lag", "site_partition", "slow_storage"}


def exercises(plan, allocation):
    _, cases, _ = requirements(plan, allocation)
    extra = set(LOCAL_LOSS)
    if allocation["mode"] != "local":
        extra.update(REMOTE)
    return cases, cases | extra


def interval_ms(start, end):
    return (end - start + 999999) // 1000000


def durability(row, result, errors):
    # These are contiguous high watermarks of one independent source starting at sequence 1.
    token(row["source_instance"], "source")
    source = number(row["source_last"], "source frontier", 1)
    synced = number(row["wal_synced"], "WAL frontier", 1, source)
    copied = number(row["replica_verified"], "durable copy", 0, synced)
    required = copied if row["case"] == "disk_loss" else synced
    restored = number(row["recovered_prefix"], "recovered prefix", 0, source)
    result.update(
        synced=synced,
        replicated=copied,
        unconfirmed=source - synced,
        exposed=synced - required,
        lost_durable=max(0, required - restored),
        missing_suffix=source - restored,
    )
    if not required or restored < required or number(row["reported_gap"], "reported gap") != source - restored:
        errors.append("durability")
    if sha(row["source_prefix_digest"]) != sha(row["recovered_prefix_digest"]):
        errors.append("recovered_data_mismatch")


def rollback(row, result, errors, start, stop, nodes):
    withdrawals = row["withdrawals"]
    require(isinstance(withdrawals, list) and len(withdrawals) <= 10000, "withdrawal budget")
    latencies, seen = [], set()
    for withdrawal in withdrawals:
        uid = token(withdrawal["node_uid"], "node")
        require(uid in nodes and uid not in seen, "unknown or duplicate withdrawal")
        seen.add(uid)
        issued = number(withdrawal["issued_ns"], "withdrawal issued", start, stop)
        removed = number(withdrawal["removed_ns"], "probe removed", issued, stop)
        latencies.append(interval_ms(issued, removed))
    if seen != nodes:
        errors.append("withdrawal_census")
    result["withdrawal_ms"] = latencies
    for key in ("active_probes", "plans", "sockets", "locks", "file_descriptors", "maps", "bindings"):
        result[key] = number(row[key], key)
        if result[key]:
            errors.append("rollback_leak:" + key)
    if any(row[key] is not True for key in ("old_binary_running", "old_query_readable", "business_restored")):
        errors.append("rollback_failed")


def measure(row, manifest, end_ns, nodes):
    allocation = manifest["allocation"]
    case = token(row["case"], "case")
    require(
        identity(row, "run_id", "attempt_id", "observer")
        == identity(allocation, "run_id", "attempt_id", "observer")
        and row["observer"] not in (allocation["authority"], token(row["injector"], "injector")),
        "unbound or non-independent observer",
    )
    result = {k: row[k] for k in ("case", "run_id", "attempt_id")}
    result.update(evidence_digest=digest(encoded(row)), restored=False)
    state = row["status"]
    if state in ("MISSING", "UNSUPPORTED", "FAILED"):
        return dict(
            result, status="FAIL" if state == "FAILED" else state, reason=token(row["reason"], "reason")
        )
    require(
        state == "OBSERVED"
        and row["environment"] == "dedicated_hardware"
        and row.get("synthetic", False) is False
        and row["independent_readback"] is True,
        "untrusted exercise",
    )
    token(row["clock_domain"], "observer clock")
    start = number(row["fault_ns"], "fault time", manifest["bound_ns"], end_ns)
    healthy = number(row["service_ns"], "service restored", start, end_ns)
    verified = number(row["verified_ns"], "verification", healthy, end_ns)
    errors = []
    result.update(
        fault_to_verified_ms=interval_ms(start, verified),
        healthy_to_verified_ms=interval_ms(healthy, verified),
        restored=sha(row["before_digest"]) == sha(row["after_digest"]),
    )
    if not result["restored"]:
        errors.append("state_not_restored")
    if sha(row["expected_digest"]) != sha(row["observed_digest"]):
        errors.append("unexpected_outcome")
    for key in ("unmarked_loss", "wrong_confirmations", "cross_tenant", "expired_probes"):
        if number(row[key], key):
            errors.append(key)
    if case in LOCAL_LOSS or case in ("disconnect", "slow_storage", "site_partition"):
        durability(row, result, errors)
    if case == "rollback":
        rollback(row, result, errors, start, verified, nodes)
    if case in ("disconnect", "slow_storage", "site_partition"):
        visible = number(row["visible_ns"], "visible", healthy, verified)
        drained = number(row["drained_ns"], "drained", healthy, verified)
        result.update(
            outage_s=(healthy - start) // 10**9,
            visibility_ms=interval_ms(healthy, visible),
            drain_ms=interval_ms(healthy, drained),
            fault_to_visible_ms=interval_ms(start, visible),
        )
        if result["visibility_ms"] > MAX_NEW_VISIBLE_MS or result["drain_ms"] > MAX_DRAIN_MS:
            errors.append("recovery_timeout")
        if case == "disconnect" and result["outage_s"] < MIN_DISCONNECT_SECONDS:
            errors.append("short_disconnect")
        if row["late_revision_verified"] is not True or row["restarted_queue_empty"] is not True:
            errors.append("incomplete_recovery")
    if case in TAKEOVERS:
        acquired = number(row["acquired_ns"], "lease acquisition", healthy, verified)
        published = number(row["published_ns"], "publication", acquired, verified)
        result["publish_ms"] = interval_ms(acquired, published)
        writes = number(row["stale_writes"], "stale attempts", 1)
        if (
            number(row["rejected_writes"], "fenced writes") != writes
            or number(row["valid_roots"], "roots") != 1
            or number(row["revision_regressions"], "regressions")
            or result["publish_ms"] > MAX_PUBLISH_MS
        ):
            errors.append("unsafe_takeover")
    if case == "api_outage":
        if (
            number(row["new_grants"], "grants")
            or number(row["slot_lifetime_ns"], "slot") > 20 * 10**9
            or number(row["unchanged_pulse_ns"], "pulse") < 21 * 10**9
            or number(row["deadline_overruns"], "overruns")
        ):
            errors.append("unsafe_authorization")
    if case in ("replica_lag", "routing_rollback"):
        if (
            any(number(row[key], key) for key in ("old_only", "new_only", "early_ack"))
            or row["old_revision_readable"] is not True
        ):
            errors.append("unsafe_route")
    return dict(result, status="FAIL" if errors else "PASS", errors=errors)


def collect(plan, directory, expected_digest, *, closed_ns=None, manifest_digest=None):
    raw = read(directory / "manifest.json")
    manifest = parse(raw)
    anchor = digest(raw)
    if manifest_digest is not None:
        require(anchor == sha(manifest_digest), "exercise manifest changed")
    a = manifest["allocation"]
    require(manifest["status"] == "BOUND", "exercise outside registered plan")
    end = min(time.time_ns(), a["expiry_ns"]) if closed_ns is None else closed_ns
    number(end, "end", manifest["bound_ns"], min(time.time_ns(), a["expiry_ns"]))
    hosts = list(rows(directory / "node_inventory.jsonl", count=10000, expected_digest=a["inventory_digest"]))
    require(inventory(plan, a, hosts, manifest["bound_ns"]) == manifest["counts"], "node census mismatch")
    nodes = {row["node_uid"] for row in hosts}
    kernels = sorted({row["kernel"] for row in hosts})
    versions = sorted({row["agent_version"] for row in hosts})
    cases, expected = exercises(plan, a)
    by_case = {}
    for row in rows(
        directory / "observations.jsonl",
        count=256,
        size=32 << 20,
        row_limit=4 << 20,
        expected_digest=sha(expected_digest),
    ):
        case = token(row["case"], "case")
        require(
            row["manifest_digest"] == anchor and case in expected and case not in by_case,
            "foreign, unexpected or duplicate exercise",
        )
        by_case[case] = measure(row, manifest, end, nodes)
    failures = sorted(k for k, v in by_case.items() if v["status"] == "FAIL")
    missing = sorted(expected - by_case.keys() | {k for k, v in by_case.items() if v["status"] == "MISSING"})
    unsupported = sorted(k for k, v in by_case.items() if v["status"] == "UNSUPPORTED")
    completed = [by_case[k] for k in sorted(cases & by_case.keys()) if by_case[k]["status"] == "PASS"]
    if not missing and not unsupported and not failures:
        recovery(completed, cases, failures, missing)
    status = "FAIL" if failures else "MISSING" if missing or unsupported else "PASS"
    summary = dict(
        schema="etrace.exercises/v1",
        status=status,
        failures=failures,
        missing=missing,
        unsupported=unsupported,
        results=by_case,
        kernel=kernels[0] if len(kernels) == 1 else digest(encoded(kernels)),
        versions=versions,
        manifest_digest=anchor,
        observations_digest=expected_digest,
        release_eligible=False,
    )
    return summary, b"".join(map(encoded, completed))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("directory", type=Path)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--observations-sha256")
    source.add_argument("--list-cases", action="store_true")
    parser.add_argument("--observations", type=Path)
    args = parser.parse_args()
    plan = config(args.plan)
    if args.list_cases:
        allocation = parse(read(args.directory / "manifest.json"))["allocation"]
        return dict(status="PLANNED", cases=sorted(exercises(plan, allocation)[1]), release_eligible=False)
    source_path = args.observations or args.directory / "observations.jsonl"
    if not source_path.exists():
        return dict(status="MISSING", missing=["observations.jsonl"], release_eligible=False)
    if args.observations:
        observations = read(args.observations, 32 << 20)
        require(digest(observations) == sha(args.observations_sha256), "changed exercise observations")
        publish(args.directory / "observations.jsonl", observations)
    result, data = collect(plan, args.directory, args.observations_sha256)
    if result["status"] == "PASS":
        publish(args.directory / "failover.jsonl", data)
    save(args.directory / "exercises.json", result)
    return {k: v for k, v in result.items() if k != "results"}


if __name__ == "__main__":
    raise SystemExit(cli(main))
