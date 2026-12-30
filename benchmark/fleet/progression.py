# SPDX-License-Identifier: Apache-2.0
"""Recompute independent fleet and single-job ladders before combined sign-off."""

import argparse
from pathlib import Path
import re
import time

from inventory_check import authority
from production_review import review
from scale_report import FLEET, JOBS
from assurance import cli, config, require, save, sha

FLEET_STEPS = tuple(f"{tier}-{size}" for tier, (sizes, _, _) in FLEET.items() for size in sizes)
JOB_STEPS = tuple(JOBS)
STEPS = (*FLEET_STEPS, *JOB_STEPS, "combined")


def assess(records):
    now = time.time_ns()
    failures, missing, blocked = [], [], []
    for key in STEPS:
        row = records.get(key)
        if not row or row["status"] == "MISSING":
            missing.append(key)
        elif row["status"] != "PASS" or row["expires_ns"] <= now:
            failures.append(key)

    def advance(steps, previous=0):
        highest = None
        for key in steps:
            if key in missing or key in failures:
                previous = None
            elif previous is None:
                blocked.append(key)
            elif records[key]["start_ns"] < previous:
                failures.append(key)
                previous = None
            else:
                previous = records[key]["reviewed_ns"]
                if key in FLEET_STEPS:
                    tier, size = key.split("-")
                    if int(size) == FLEET[tier][0][-1]:
                        highest = tier
                else:
                    highest = key
        return highest, previous

    fleet, fleet_end = advance(FLEET_STEPS)
    job, job_end = advance(JOB_STEPS)
    first = None if None in (fleet_end, job_end) else max(fleet_end, job_end)
    combined, _ = advance(("combined",), first)
    return dict(
        schema="etrace.progression-result/v1",
        status="FAIL" if failures else "MISSING" if missing else "PASS",
        fleet=fleet,
        job=job,
        combined_verified=combined is not None,
        missing=missing,
        failures=failures,
        blocked=blocked,
        attempts=records,
        release_eligible=False,
    )


def replay(root, register, pin):
    index = authority(register, expected_digest=sha(pin))
    approvals = index["approvals"]
    require(
        set(index) == {"schema", "commit", "binary_digest", "mode", "approvals"}
        and index["schema"] == "etrace.progression/v1"
        and index["mode"] in ("local", "summary", "remote")
        and re.fullmatch("[0-9a-f]{40}|[0-9a-f]{64}", index["commit"])
        and isinstance(approvals, dict)
        and set(approvals) <= set(STEPS),
        "invalid progression register",
    )
    sha(index["binary_digest"])
    attempts, seen = {}, set()
    for key in STEPS:
        if key not in approvals:
            continue
        folder = root / key
        approval = sha(approvals[key])
        try:
            plan = config(folder / "plan")
            result = review(plan, folder / "trial", folder / "approval", approval)
        except FileNotFoundError:
            result = dict(status="MISSING", missing=["plan"])
        row = attempts[key] = dict(status=result["status"], approval_digest=approval)
        for field in ("failures", "missing", "unsupported"):
            if result.get(field):
                row[field] = result[field]
        if result["status"] != "PASS":
            continue
        scope = result["scope"]
        expected = "job" if key in JOB_STEPS else "fleet" if key in FLEET_STEPS else "combined"
        stages = ["F4", "G5"] if key == "combined" else [key.split("-")[0]]
        require(
            scope["scope"] == expected
            and result["stages"] == stages
            and all(scope[field] == index[field] for field in ("commit", "binary_digest", "mode")),
            "progression scope mismatch",
        )
        if expected == "fleet":
            fleet = plan["fleet"]
            count = fleet["expected_clusters"] * fleet["expected_nodes_per_cluster"]
            require(key.endswith(f"-{count}"), "fleet size mismatch")
        attempt = (scope["run_id"], scope["attempt_id"])
        require(attempt not in seen, "attempt reused between tiers")
        seen.add(attempt)
        row.update(
            scope=scope, **{field: result[field] for field in ("start_ns", "reviewed_ns", "expires_ns")}
        )
    result = assess(attempts)
    result.update(
        register_digest=pin, mode=index["mode"], commit=index["commit"], binary_digest=index["binary_digest"]
    )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--register", type=Path, required=True)
    parser.add_argument("--register-sha256", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    result = replay(args.root, args.register, args.register_sha256)
    save(args.out, result)
    return {k: v for k, v in result.items() if k != "attempts"}


if __name__ == "__main__":
    raise SystemExit(cli(main))
