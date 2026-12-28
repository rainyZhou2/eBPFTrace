# SPDX-License-Identifier: Apache-2.0
"""Run two local solver versions against exactly the same immutable input."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile

MAX_INPUT = 32 << 20
MAX_RESULT = 64 << 20
UNORDERED = frozenset(("edges", "aggregate_edges", "root_candidates", "evidence_refs", "claims",
                       "unknown_reasons", "boundaries", "coverage_assessments", "collectives"))


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(value).hexdigest()


def compare(left, right):
    for field in ("tenant", "job_id", "graph_revision", "target"):
        if left.get(field) != right.get(field):
            raise ValueError("inconsistent solver scope or revision")
    changes = {}
    for field in sorted(left.keys() | right.keys()):
        def encode(row):
            data = row.get(field)
            if field in UNORDERED and isinstance(data, list):
                data = sorted(data, key=canonical)
            return canonical(data).encode()
        before, after = encode(left), encode(right)
        if before != after:
            changes[field] = dict(before=digest(before), after=digest(after))
            if field in ("status", "truncated", "peer_gpu_impact_ns", "critical_path_delay_ns",
                         "peer_partition_impact_ns", "unknown_reasons"):
                changes[field].update(original=left.get(field), proposed=right.get(field))
    return changes


def solve(source, binary, as_json, timeout):
    binary = binary.resolve(strict=True)
    if not binary.is_file() or binary.stat().st_mode & 0o002:
        raise ValueError("invalid solver executable")
    cmd = [str(binary), "causality-replay"]
    if as_json:
        cmd.append("--json")
    with tempfile.TemporaryFile() as output:
        subprocess.run(cmd, input=source, stdout=output, stderr=subprocess.DEVNULL, check=True, timeout=timeout)
        if output.tell() > MAX_RESULT:
            raise ValueError("solver result exceeds budget")
        output.seek(0)
        report = json.load(output)
    if not isinstance(report, dict) or not report.get("status"):
        raise ValueError("invalid solver response")
    return report


def shadow(source, baseline, candidate, as_json=False, timeout=30):
    if not 0 < len(source) <= MAX_INPUT or not 0 < timeout <= 300:
        raise ValueError("invalid input or timeout")
    before = solve(source, baseline, as_json, timeout)
    after = solve(source, candidate, as_json, timeout)
    return dict(snapshot=digest(source), baseline=digest(canonical(before).encode()),
                candidate=digest(canonical(after).encode()), changes=compare(before, after))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate", "input"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--timeout", type=int, default=30)
    args = parser.parse_args()
    try:
        with args.input.open("rb") as stream:
            result = shadow(stream.read(MAX_INPUT + 1), args.baseline, args.candidate, args.json, args.timeout)
    except (OSError, ValueError, subprocess.SubprocessError, RecursionError) as exc:
        parser.error("shadow comparison unavailable (" + type(exc).__name__ + ")")
    print(canonical(result))
    return int(bool(result["changes"]))


if __name__ == "__main__":
    sys.exit(main())
