# SPDX-License-Identifier: Apache-2.0
"""Maximum cardinality, then minimum absolute endpoint error on frozen buckets."""

from collections import defaultdict
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from compare.common_schema import KEY, events
from assurance import require
from score import percentile, ratio


def assignment(cost):
    n, m = len(cost), len(cost[0])
    u, v, p = [0] * (n + 1), [0] * (m + 1), [0] * (m + 1)
    for i in range(1, n + 1):
        p[0], j = i, 0
        distance, visited, via = [float("inf")] * (m + 1), set(), [0] * (m + 1)
        while p[j]:
            visited.add(j)
            row = p[j]
            best = None
            for k in range(1, m + 1):
                if k in visited:
                    continue
                reduced = cost[row - 1][k - 1] - u[row] - v[k]
                if reduced < distance[k]:
                    distance[k], via[k] = reduced, j
                if best is None or distance[k] < distance[best]:
                    best = k
            delta = distance[best]
            for k in range(m + 1):
                if k in visited:
                    u[p[k]] += delta
                    v[k] -= delta
                else:
                    distance[k] -= delta
            j = best
        while j:
            prev = via[j]
            p[j] = p[prev]
            j = prev
    return [(p[k] - 1, k - 1) for k in range(1, m + 1) if p[k]]


def match(reference, observed, tolerance):
    require(max(len(reference), len(observed)) <= 96, "split operation bucket before scoring")
    if not reference or not observed:
        return [], []
    unmatched = (2 * tolerance + 1) * (len(reference) + 1)
    costs, ambiguous = [], []
    for item in reference:
        row = []
        for candidate in observed:
            a, b = [abs(item[field] - candidate[field]) for field in ("begin_ns", "end_ns")]
            row.append(
                a + b if max(a, b) + item["error_ns"] + candidate["error_ns"] <= tolerance else 2 * unmatched
            )
        if min(row) < unmatched and row.count(min(row)) > 1:
            ambiguous.append(item["event_id"])
        costs.append(row + [unmatched] * len(reference))
    return [
        (reference[i], observed[j], costs[i][j]) for i, j in assignment(costs) if costs[i][j] < unmatched
    ], ambiguous


def union(intervals):
    merged = []
    for left, right in sorted(intervals):
        if not merged or merged[-1][1] < left:
            merged.append([left, right])
        else:
            merged[-1][1] = max(merged[-1][1], right)
    return sum(end - start for start, end in merged)


def score(reference, observed, bounds):
    def group(items):
        by_key = defaultdict(list)
        for item in sorted(events(items, bounds), key=lambda v: v["event_id"]):
            by_key[tuple(item.get(key) for key in KEY)].append(item)
        return by_key

    expected, actual = group(reference), group(observed)
    matched, ambiguous, errors = [], [], []
    overlap = total = 0
    for key in sorted(expected.keys() | actual.keys(), key=str):
        a, b = expected[key], actual[key]
        pairs, ties = match(a, b, bounds["tolerance_ns"])
        ambiguous.extend(ties)
        matched.extend((x["event_id"], y["event_id"]) for x, y, _ in pairs)
        errors.extend(error for _, _, error in pairs)
        left, right = ([(row["begin_ns"], row["end_ns"]) for row in items] for items in (a, b))
        combined = union(left + right)
        total += combined
        overlap += union(left) + union(right) - combined
    tp = len(matched)
    truth_ids = {x["event_id"] for x in reference}
    observed_ids = {x["event_id"] for x in observed}
    return dict(
        tp=tp,
        fp=len(observed) - tp,
        fn=len(reference) - tp,
        correct_empty=not (reference or observed),
        precision=ratio(tp, len(observed)),
        recall=ratio(tp, len(reference)),
        f1=ratio(2 * tp, len(reference) + len(observed)),
        interval_iou=ratio(overlap, total),
        boundary_error_p95_ns=percentile(errors, 0.95),
        matched=matched,
        ambiguous=sorted(ambiguous),
        unmatched_reference=sorted(truth_ids - {a for a, _ in matched}),
        unmatched_observed=sorted(observed_ids - {b for _, b in matched}),
    )
