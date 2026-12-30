"""Compare evidence reports, preserving multiplicity, presence and protocol order."""

import argparse
import hashlib
import json
from pathlib import Path

UNORDERED = frozenset(("unknown_reasons", "missing_evidence", "evidence_refs", "edges",
                       "root_candidates", "reason_codes", "claims", "boundaries",
                       "critical_parents", "rule_versions", "counter_evidence"))


def canonical(value, name=""):
    if isinstance(value, dict):
        return {key: canonical(v, key) for key, v in value.items()}
    if isinstance(value, list):
        rows = [canonical(v) for v in value]
        if name in UNORDERED:
            rows.sort(key=lambda item: json.dumps(item, sort_keys=True))
        return rows
    return value


def difference(a, b, path="$"):
    if type(a) is not type(b):
        return path, a, b
    if isinstance(a, dict):
        for key in sorted(a.keys() | b.keys()):
            if key not in a or key not in b:
                return f"{path}.{key}", a.get(key, "<absent>"), b.get(key, "<absent>")
            diff = difference(a[key], b[key], f"{path}.{key}")
            if diff:
                return diff
    elif isinstance(a, list):
        if len(a) != len(b):
            return path + ".length", len(a), len(b)
        for i, (x, y) in enumerate(zip(a, b)):
            diff = difference(x, y, f"{path}[{i}]")
            if diff:
                return diff
    elif a != b:
        return path, a, b
    return None


def compare(left, right):
    return difference(canonical(left), canonical(right))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--baseline-build", required=True)
    parser.add_argument("--candidate-build", required=True)
    parser.add_argument("--input", type=Path, required=True)
    args = parser.parse_args()
    diff = compare(json.loads(args.before.read_bytes()), json.loads(args.after.read_bytes()))
    print(json.dumps(dict(input=hashlib.sha256(args.input.read_bytes()).hexdigest(),
                          baseline=args.baseline_build, candidate=args.candidate_build, difference=diff)))
    return int(diff is not None)


if __name__ == "__main__":
    raise SystemExit(main())
