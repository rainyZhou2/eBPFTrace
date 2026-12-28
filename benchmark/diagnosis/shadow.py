# SPDX-License-Identifier: Apache-2.0
"""Run two local solver versions against exactly the same immutable input."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import time

if __package__:
    from .bounded import execute
else:
    from bounded import execute

MAX_INPUT = 32 << 20
MAX_RESULT = 64 << 20
MAX_ARCHIVE = 1 << 30
UNORDERED = frozenset(("edges", "aggregate_edges", "root_candidates", "evidence_refs", "claims",
                       "unknown_reasons", "boundaries", "coverage_assessments", "collectives"))
ERRORS = (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError, RecursionError)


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


def strong_edges(left, right):
    """Group parallel evidence for the same directed relation, independent of rule version."""
    groups = {}
    for side, report in (("before", left), ("after", right)):
        for field in ("edges", "aggregate_edges"):
            for edge in report.get(field, []):
                if not isinstance(edge, dict) or not all(edge.get(k) for k in
                                                       ("prerequisite", "dependent", "grade", "relation")):
                    raise ValueError("incomplete dependency")
                identity = canonical([field, edge["prerequisite"], edge["dependent"], edge["relation"]])
                groups.setdefault(identity, {"before": [], "after": []})[side].append(edge)
    result = {key: [] for key in ("added", "upgraded", "removed", "evidence_changed")}
    gates = set()
    for identity in sorted(groups):
        group = groups[identity]
        strong = {}
        for side, rows in group.items():
            rows.sort(key=canonical)
            strong[side] = [e for e in rows if e["grade"] == "SEMANTIC"]
        if strong["before"] == strong["after"]:
            continue
        if not strong["before"]:
            kind = "upgraded" if group["before"] else "added"
        else:
            kind = "evidence_changed" if strong["after"] else "removed"
        field, source, target, _ = json.loads(identity)
        for ref in (source, target):
            if not isinstance(ref, dict):
                raise ValueError("invalid dependency endpoint")
            if "aggregate_id" in ref:
                gates.add(ref["aggregate_id"])
        result[kind].append(dict(type=field, **group))
    result["gates"] = {side: {node["aggregate_id"]: node for node in report.get("aggregate_nodes", [])
                              if node["aggregate_id"] in gates}
                       for side, report in (("before", left), ("after", right))}
    result["truncated"] = bool(left.get("truncated") or right.get("truncated"))
    return result


def executable(binary):
    binary = binary.resolve(strict=True)
    if not binary.is_file() or binary.stat().st_mode & 0o002 or not os.access(binary, os.X_OK):
        raise ValueError("invalid solver executable")
    return binary


def solve(source, binary, as_json, timeout, impact=False):
    cmd = [str(executable(binary)), "causality-replay"]
    if as_json:
        cmd.append("--json")
    if impact:
        cmd.append("--impact")
    code, output = execute(cmd, source, timeout, MAX_RESULT)
    if code:
        raise subprocess.CalledProcessError(code, cmd)
    report = json.loads(output)
    if not isinstance(report, dict) or not report.get("status") or report["status"] == "FAILED":
        raise ValueError("invalid solver response")
    if impact:
        summary = report.get("impact_summary")
        if not isinstance(summary, dict) or not isinstance(summary.get("filter"), dict) or not summary["filter"].get("resource"):
            raise ValueError("missing impact filter")
    return report


def _cutoff(window, before, after):
    cutoffs, seals = set(), set()
    for row in (window, before, after):
        if not isinstance(row, dict) or not isinstance(row.get("manifest", {}), dict):
            raise ValueError("invalid window")
        for value, target in ((row.get("input_cutoff_ns", row.get("inputCutoffNs")), cutoffs),
                              (row.get("manifest", {}).get("cutoff_ns", row.get("manifest", {}).get("cutoffNs")), seals)):
            if value is not None:
                if not str(value).isdecimal() or not 0 <= int(value) < 1 << 63:
                    raise ValueError("invalid cutoff")
                target.add(int(value))
    if len(cutoffs) > 1 or len(seals) > 1 or (seals and cutoffs and min(seals) < max(cutoffs)):
        raise ValueError("inconsistent solver cutoff")
    return str(next(iter(cutoffs))) if cutoffs else None


def _pair(source, baseline, candidate, as_json, timeout, deadline, impact=False):
    if not 0 < len(source) <= MAX_INPUT or not 0 < timeout <= 300:
        raise ValueError("invalid input or timeout")
    window = json.loads(source) if as_json else {}
    if impact and as_json:
        if not isinstance(window, dict) or not isinstance(window.get("window"), dict):
            raise ValueError("missing impact window")
        window = window["window"]
    before = solve(source, baseline, as_json, min(timeout, deadline - time.monotonic()), impact)
    after = solve(source, candidate, as_json, min(timeout, deadline - time.monotonic()), impact)
    if impact and before["impact_summary"]["filter"] != after["impact_summary"]["filter"]:
        raise ValueError("inconsistent impact filter")
    cutoff = _cutoff(window, before, after)
    for name, field in (("tenant", "tenant"), ("job_id", "job_id"), ("revision", "graph_revision")):
        if name in window and str(window[name]) != str(before.get(field)):
            raise ValueError("solver returned another window")
    reports = {"baseline": canonical(before).encode(), "candidate": canonical(after).encode()}
    result = dict(snapshot=digest(source), input_cutoff_ns=cutoff, changes=compare(before, after),
                  strong_edges=strong_edges(before, after), **{k: digest(v) for k, v in reports.items()})
    return result, reports


def shadow(source, baseline, candidate, as_json=False, timeout=30, impact=False):
    return _pair(source, baseline, candidate, as_json, timeout, time.monotonic() + 2 * timeout, impact)[0]


def _read(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        attrs = os.fstat(stream.fileno())
        if not stat.S_ISREG(attrs.st_mode) or not 0 < attrs.st_size <= MAX_INPUT:
            raise ValueError("invalid snapshot")
        data = stream.read(MAX_INPUT + 1)
        if len(data) != attrs.st_size or os.fstat(stream.fileno()).st_mtime_ns != attrs.st_mtime_ns:
            raise ValueError("snapshot changed during read")
        return data


def _sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def watch(inbox, output, baseline, candidate, *, as_json=False, limit=100, seconds=60, timeout=30, consume=False):
    if (not inbox.is_dir() or not 1 <= limit <= 10000 or not 1 <= seconds <= 86400
            or not 1 <= timeout <= 300):
        raise ValueError("invalid watch settings")
    if consume:
        attrs = inbox.lstat()
        if (not stat.S_ISDIR(attrs.st_mode) or attrs.st_uid != os.geteuid() or
                stat.S_IMODE(attrs.st_mode) != 0o700 or as_json):
            raise ValueError("consumption requires a private binary inbox")
    versions = [executable(path) for path in (baseline, candidate)]
    initial = [p.stat() for p in versions]
    output.mkdir(mode=0o700)
    for name in ("baseline", "candidate", "diff"):
        (output / name).mkdir(mode=0o700)
    seen, snapshots = set(), set()
    report = dict(compared=0, changed=0, failed=0, duplicates=0)
    deadline = time.monotonic() + seconds
    remaining = MAX_ARCHIVE
    with (output / "journal.jsonl").open("x") as log:
        while len(seen) < limit and time.monotonic() < deadline:
            paths = []
            for index, path in enumerate(inbox.iterdir()):
                if index >= 10000:
                    raise ValueError("inbox exceeds scan limit")
                if path.suffix == (".json" if as_json else ".pb") and path.name not in seen:
                    paths.append(path)
            if not paths:
                time.sleep(max(0, min(.25, deadline - time.monotonic())))
                continue
            for path in sorted(paths):
                if len(seen) >= limit or time.monotonic() >= deadline:
                    break
                seen.add(path.name)
                entry = dict(input_name_digest=digest(os.fsencode(path.name)))
                try:
                    original = path.lstat()
                    data = _read(path)
                    snapshot = digest(data)
                    impact = path.name.endswith((".impact.pb", ".impact.json"))
                    if consume and path.name != snapshot + (".impact.pb" if impact else ".pb"):
                        raise ValueError("content address mismatch")
                    entry["snapshot"] = snapshot
                    if (snapshot, impact) in snapshots:
                        report["duplicates"] += 1
                        entry["status"] = "duplicate"
                    else:
                        if any((p.stat().st_ino, p.stat().st_mtime_ns) != (v.st_ino, v.st_mtime_ns)
                               for p, v in zip(versions, initial)):
                            raise ValueError("solver version changed")
                        diff, rows = _pair(data, *versions, as_json, timeout, deadline, impact)
                        rows["diff"] = canonical(diff).encode()
                        remaining -= sum(map(len, rows.values()))
                        if remaining < 0:
                            raise ValueError("archive budget exhausted")
                        for side, raw in rows.items():
                            with (output / side / (snapshot + ".json")).open("xb") as stream:
                                stream.write(raw)
                                if consume:
                                    stream.flush()
                                    os.fsync(stream.fileno())
                            if consume:
                                _sync_dir(output / side)
                        snapshots.add((snapshot, impact))
                        report["compared"] += 1
                        report["changed"] += int(bool(diff["changes"]))
                        entry["status"] = "changed" if diff["changes"] else "equal"
                except ERRORS as error:
                    report["failed"] += 1
                    entry.update(status="failed", reason=type(error).__name__)
                print(canonical(entry), file=log, flush=True)
                if consume and entry["status"] != "failed":
                    os.fsync(log.fileno())
                    _sync_dir(output)
                    _sync_dir(output.parent)
                    if os.path.samestat(original, path.lstat()):
                        path.unlink()
                        _sync_dir(inbox)
                if remaining < 0:
                    break
            if remaining < 0:
                break
    (output / "summary.json").write_text(canonical(report) + "\n")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate"):
        parser.add_argument("--" + name, required=True, type=Path)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--input", type=Path)
    source.add_argument("--watch", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--consume", action="store_true",
                        help="acknowledge content-addressed worker inputs after durable comparison")
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--timeout", type=int, default=30)
    args = parser.parse_args()
    if args.consume and (not args.watch or args.json):
        parser.error("--consume requires binary --watch")
    if bool(args.watch) != bool(args.output):
        parser.error("--watch and --output must be used together")
    try:
        if args.watch:
            report = watch(args.watch, args.output, args.baseline, args.candidate, as_json=args.json,
                           timeout=args.timeout, limit=args.limit, seconds=args.seconds, consume=args.consume)
            print(canonical(report))
            return 2 if report["failed"] or not report["compared"] else int(bool(report["changed"]))
        result = shadow(_read(args.input), args.baseline, args.candidate, args.json, args.timeout,
                        args.input.name.endswith((".impact.pb", ".impact.json")))
    except ERRORS as exc:
        parser.error("shadow comparison unavailable (" + type(exc).__name__ + ")")
    print(canonical(result))
    return int(bool(result["changes"]))


if __name__ == "__main__":
    sys.exit(main())
