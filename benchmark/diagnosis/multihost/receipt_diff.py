# SPDX-License-Identifier: Apache-2.0
"""Audit immutable leaf ownership, retries, and full-versus-partitioned output."""

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import cli, config, digest, encoded, identity, number, require, rows, sha, token


def audit_receipts(spec, records, safety):
    expected = {token(row["leaf_id"], "leaf"): row for row in spec["leaves"]}
    require(0 < len(expected) == len(spec["leaves"]) <= 512, "invalid leaf set")
    number(spec["revision"], "revision", 1)
    for key, item in expected.items():
        predecessors = item["predecessors"]
        require(
            isinstance(predecessors, list)
            and len(set(predecessors)) == len(predecessors)
            and set(predecessors) <= expected.keys()
            and key not in predecessors,
            "invalid predecessor references",
        )
    total, seen, partial, duplicates = 0, {}, [], 0
    for row in records:
        key = token(row["leaf_id"], "leaf")
        require(
            key in expected
            and identity(row, "run_id", "attempt_id") == identity(spec, "run_id", "attempt_id")
            and sha(row["plan_digest"]) == sha(spec["plan_digest"])
            and number(row["revision"], "revision", 1) == spec["revision"],
            "foreign receipt",
        )
        registered = expected[key]
        require(
            sha(row["input_digest"]) == sha(registered["input_digest"])
            and number(row["fence"], "fence", 1) == registered["fence"]
            and row["predecessors"] == registered["predecessors"],
            "stale or conflicting owner",
        )
        if key in seen:
            require(seen[key] == row, "conflicting leaf retry")
            duplicates += 1
            continue
        total += number(row["input_bytes"], "input bytes", 1, safety["max_leaf_bytes"])
        number(row["events"], "events", 1, 50000)
        number(row["edges"], "edges", 0, 100000)
        number(row["output_bytes"], "result bytes", 1, 8 << 20)
        sha(row["result_digest"])
        require(isinstance(row["gaps"], list), "expected gap list")
        if row["gaps"]:
            partial.append(key)
        seen[key] = row
    require(total <= safety["max_plan_bytes"], "plan input over budget")
    missing = sorted(set(expected) - set(seen))
    complete = not missing and not partial
    if complete:
        root = digest(encoded({key: row["result_digest"] for key, row in seen.items()}))
        require(root == sha(spec["root_digest"]), "leaf root mismatch")
        require(
            sha(spec["full_semantic_digest"]) == sha(spec["partition_semantic_digest"]),
            "partition disagrees with full replay",
        )
    else:
        require(spec.get("complete") is not True, "published incomplete root")
    return dict(
        status="PASS" if complete else "MISSING",
        missing_leaves=missing,
        partial=partial,
        duplicates=duplicates,
        bytes=total,
        release_eligible=False,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("root", type=Path)
    parser.add_argument("receipts", type=Path)
    args = parser.parse_args()
    return audit_receipts(config(args.root), rows(args.receipts), config(args.plan)["safety"])


if __name__ == "__main__":
    raise SystemExit(cli(main))
