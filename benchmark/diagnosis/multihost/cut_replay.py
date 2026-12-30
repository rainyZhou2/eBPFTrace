# SPDX-License-Identifier: Apache-2.0
"""Reconstruct conservative common coverage from already-normalized bounds."""

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import cli, config, identity, number, require, rows


def common_cut(spec, clocks):
    expected = {identity(row, "source", "epoch") for row in spec["sources"]}
    require(0 < len(expected) == len(spec["sources"]) <= 8192, "invalid source list")
    seen, gaps, incomplete = set(), [], []
    begin = number(spec["begin_ns"], "begin")
    end = number(spec["end_ns"], "end", begin + 1)
    for row in clocks:
        key = identity(row, "source", "epoch")
        require(
            key in expected
            and key not in seen
            and identity(row, "run_id", "attempt_id") == identity(spec, "run_id", "attempt_id"),
            "foreign source",
        )
        seen.add(key)
        age = number(row["sample_age_ns"], "sample age")
        if (
            age > 30000000000
            or row["synced"] is not True
            or row["watermark_closed"] is not True
            or row["continuous"] is not True
            or row["clock_domain"] != spec["clock_domain"]
        ):
            incomplete.append(key)
            continue
        number(row["durable_seq"], "durable sequence", number(row["last_seq"], "last sequence", 1))
        number(row["received_ns"], "receipt", 1, spec["cutoff_ns"])
        lower = number(row["start_latest_ns"], "start")
        upper = number(row["end_earliest_ns"], "end")
        begin, end = max(begin, lower), min(end, upper)
        for left, right in row["gaps"]:
            require(len(gaps) < 65536, "too many gaps")
            gaps.append((number(left, "gap start"), number(right, "gap end", left + 1)))
    incomplete.extend(sorted(expected - seen))
    cursor, windows = begin, []
    for left, right in sorted(gaps):
        if cursor < min(left, end):
            windows.append([cursor, min(left, end)])
        cursor = max(cursor, right)
    if cursor < end:
        windows.append([cursor, end])
    full = not incomplete and windows == [[spec["begin_ns"], spec["end_ns"]]]
    return dict(
        status="PASS" if full else "MISSING",
        intervals=[] if incomplete else windows,
        incomplete_sources=incomplete,
        release_eligible=False,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cut", type=Path)
    parser.add_argument("clock", type=Path)
    args = parser.parse_args()
    return common_cut(config(args.cut), rows(args.clock, count=8192))


if __name__ == "__main__":
    raise SystemExit(cli(main))
