# SPDX-License-Identifier: Apache-2.0
"""Reduce sealed probe assignment, delivery and independent observation records."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path

from assurance import (
    cli,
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
)

CONDITIONS = (
    "tenant",
    "job_id",
    "host",
    "kernel",
    "workload_shape",
    "sampling",
    "profile",
    "source",
    "version",
    "gap",
)
COSTS = (
    "user_cpu_ppm",
    "bpf_cpu_ppm",
    "rss_bytes",
    "map_bytes",
    "export_bytes_per_second",
    "queue_ppm",
    "latency_ns",
)
TERMINAL = ("EXPIRED", "REVOKED", "REJECTED", "FAILED")


def attempt(row):
    return (
        *identity(row, "tenant", "job_id", "host"),
        sha(row["diagnosis_id"]),
        number(row["revision"], "revision", 1),
        sha(row["plan_id"]),
        *identity(row, "source", "version", "gap"),
    )


def validate_cost(cost):
    if cost is None:
        return
    require(isinstance(cost, dict) and set(cost).issubset(COSTS), "invalid cost")
    for key, value in cost.items():
        number(value, key, maximum=1_000_000 if key == "queue_ppm" else (1 << 64) - 1)


def allocations(records):
    attempts = {}
    for row in records:
        require(row["kind"] in ("shadow", "assignment", "declined"), "unknown decision kind")
        if row["kind"] == "shadow":
            continue
        key = attempt(row)
        require(row["authorized"] is True, "unauthorized allocation")
        identity(row, *CONDITIONS, "incident_id", "reason")
        sha(row["profile"])
        number(row["assigned_ns"], "assigned_ns", 1)
        if row["kind"] == "assignment":
            fence = number(row["fence"], "fence", 1)
            require(
                number(row["policy_epoch"], "policy_epoch", 1, (1 << 64) - 1) == 2 * fence, "incorrect epoch"
            )
        validate_cost(row["estimated_cost"])
        require(attempts.setdefault(key, row) == row, "conflicting decision")
    return attempts


def outcomes(records, attempts):
    revisions = defaultdict(dict)
    for row in records:
        key = attempt(row)
        grant = attempts.get(key)
        require(grant is not None and grant["kind"] == "assignment", "outcome lacks assignment")
        require(
            number(row["fence"], "fence", 1) == grant["fence"]
            and number(row["policy_epoch"], "policy_epoch", 1, (1 << 64) - 1) == grant["policy_epoch"],
            "stale receipt",
        )
        require(row["state"] in TERMINAL, "expected a final receipt")
        revision = number(row["delivery_revision"], "delivery_revision", 0, 2)
        require(type(row["activation_readback"]) is bool, "missing activation readback")
        for field in ("reproduced", "independent_evidence", "closed"):
            require(row[field] is None or type(row[field]) is bool, "invalid observation")
        require(
            row["closed"] is not True
            or (
                row["reproduced"] is True
                and row["independent_evidence"] is True
                and row["activation_readback"]
                and row["state"] == "EXPIRED"
            ),
            "unsupported closure",
        )
        if row["reproduced"] is not None or row["closed"] is not None:
            sha(row["observation_digest"])
        if row["baseline_restored_ns"] is not None:
            number(row["baseline_restored_ns"], "baseline_restored_ns", grant["assigned_ns"])
        for name in ("before_width_ns", "after_width_ns"):
            if row[name] is not None:
                number(row[name], name)
        validate_cost(row["incremental_cost"])
        number(row["pending"], "pending")
        require(revisions[key].setdefault(revision, row) == row, "conflicting delivery revision")
    latest = {}
    for key, group in revisions.items():
        require(set(group) in ({0}, {1}, {1, 2}), "invalid correction sequence")
        if 2 in group:
            original, update = group[1], group[2]
            require(original["pending"] > 0 and update["pending"] == 0, "invalid pending correction")
            mutable = {"pending", "incremental_cost", "delivery_revision"}
            require(
                {k: v for k, v in original.items() if k not in mutable}
                == {k: v for k, v in update.items() if k not in mutable},
                "correction changed observation",
            )
            for name in COSTS:
                if name != "export_bytes_per_second":
                    require(
                        (original["incremental_cost"] or {}).get(name)
                        == (update["incremental_cost"] or {}).get(name),
                        "correction changed activation cost",
                    )
        latest[key] = group[max(group)]
    return latest


def classify(receipt):
    if not receipt:
        return "MISSING"
    if receipt["state"] != "EXPIRED":
        return receipt["state"]
    if not receipt["activation_readback"] or receipt["pending"] or receipt["reproduced"] is None:
        return "UNDETERMINED"
    if not receipt["reproduced"]:
        return "NOT_REPRODUCED"
    if receipt["closed"] is None or receipt["independent_evidence"] is None:
        return "UNDETERMINED"
    return "CLOSED" if receipt["closed"] else "OPEN"


def summarize(attempts, receipts):
    groups = defaultdict(Counter)
    seen, audit = set(), []
    for key in sorted(attempts, key=lambda k: (attempts[k]["assigned_ns"], k)):
        grant = attempts[key]
        receipt = receipts.get(key)
        audit_row = dict(decision=grant, receipt=receipt, counted=False, narrowed=None, recovery_ns=None)
        audit.append(audit_row)
        if grant["kind"] == "declined":
            continue
        if receipt:
            before, after = receipt["before_width_ns"], receipt["after_width_ns"]
            if before is not None and after is not None:
                audit_row["narrowed"] = after < before
            if receipt["baseline_restored_ns"] is not None:
                audit_row["recovery_ns"] = receipt["baseline_restored_ns"] - grant["assigned_ns"]
        conditions = identity(grant, *CONDITIONS)
        counts = groups[conditions]
        state = classify(receipt)
        audit_row["result"] = state
        counts["assignments"] += 1
        counts["assigned_" + state] += 1
        incident = (*conditions, grant["incident_id"])
        if incident in seen:
            counts["repeat_triggers"] += 1
            continue
        seen.add(incident)
        counts["incidents"] += 1
        counts["incident_" + state] += 1
        audit_row["counted"] = True
    reports = []
    for key, counts in sorted(groups.items()):
        resolved = counts["incident_CLOSED"]
        n = resolved + counts["incident_OPEN"]
        reports.append(
            dict(
                conditions=dict(zip(CONDITIONS, key)),
                counts=counts,
                all_assignments=dict(n=counts["assignments"], x=counts["assigned_CLOSED"]),
                unique_incidents=dict(n=counts["incidents"], x=resolved),
                adjudicated_reproductions=dict(n=n, x=resolved),
                cold=n < 30,
            )
        )
    return audit, reports


def evaluate(directory, seal, output):
    require(seal["schema"] == "etrace.probe_trials/v1", "unknown seal")

    def feed(name):
        return rows(
            directory / (name + ".jsonl"),
            size=32 << 20,
            count=50000,
            row_limit=8192,
            expected_digest=sha(seal[name]),
        )

    attempts = allocations(feed("allocations"))
    receipts = outcomes(feed("outcomes"), attempts)
    audit, reports = summarize(attempts, receipts)
    output.mkdir(mode=0o700)
    checksum = publish(output / "attempts.jsonl", b"".join(map(encoded, audit)))
    result = dict(
        status="EVALUATED" if reports else "MISSING",
        release_eligible=False,
        seal_digest=digest(encoded(seal)),
        attempts_digest=checksum,
        cohorts=reports,
    )
    save(output / "report.json", result)
    return dict(status=result["status"], release_eligible=False, cohorts=len(reports))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("seal", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    return evaluate(args.directory, parse(read(args.seal)), args.output)


if __name__ == "__main__":
    raise SystemExit(cli(main))
