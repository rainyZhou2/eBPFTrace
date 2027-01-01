# SPDX-License-Identifier: Apache-2.0
"""Shared offline evidence checks for the GPU test archives."""

import hashlib
import math
import statistics
import tarfile
from collections import Counter, defaultdict


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def distribution(values):
    xs = sorted(x for x in values if x is not None)
    if not xs:
        return None
    return dict(
        n=len(xs),
        p50=statistics.median(xs),
        p95=xs[math.ceil(len(xs) * 0.95) - 1],
        p99=xs[math.ceil(len(xs) * 0.99) - 1],
        minimum=xs[0],
        maximum=xs[-1],
    )


def archive(root, job, host):
    stem = root / f"{job}-{host}"
    expected = {}
    for line in stem.with_suffix(".sha256").read_text().splitlines():
        sha, name = line.split("  ", 1)
        require(name.startswith(job + "/") and name not in expected, "conflicting digest manifest")
        expected[name] = sha
    result = {}
    with tarfile.open(stem.with_suffix(".tgz"), "r|gz") as stream:
        budget = 256 << 20
        for f in stream:
            if f.isdir():
                continue
            require(f.isfile() and f.name in expected and f.size <= min(64 << 20, budget), "unsafe archive")
            budget -= f.size
            data = stream.extractfile(f).read()
            require(hashlib.sha256(data).hexdigest() == expected.pop(f.name), "archive digest mismatch")
            result[f.name[len(job) + 1 :]] = data
    require(not expected, "incomplete archive")
    return result


def eid(value):
    return value["source_instance"], int(value["sequence"])


def receipt_audit(events, receipts):
    ids, closed = defaultdict(list), {}
    for e in events:
        name, n = eid(e["id"])
        ids[name].append(n)
    for r in receipts:
        if r["closed"]:
            require(r["source"] not in closed, "duplicate terminal receipt")
            closed[r["source"]] = r
    missing = len(set(ids) ^ set(closed))
    lost = sum(int(r["dropped"]) for r in closed.values())
    bad = sum(
        r["sent"] != len(ids[name])
        or r["last"] != len(ids[name])
        or any(i != n for i, n in enumerate(sorted(ids[name]), 1))
        for name, r in closed.items()
    )
    return Counter(
        events=len(events),
        streams=len(closed),
        receipt_drops=lost,
        receipt_mismatches=missing + bad,
        gap_events=sum("gap" in e for e in events),
    )
