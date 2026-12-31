# SPDX-License-Identifier: Apache-2.0
"""Maximum cardinality, then minimum absolute endpoint error on frozen buckets."""

from collections import defaultdict
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from compare.common_schema import KEY, events
from assurance import require, token
from score import percentile, ratio, upper_bound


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
    ref_order = {idx: rank for rank, idx in enumerate(sorted(range(len(reference)), key=lambda k: reference[k].get("event_id", "")))}
    obs_order = {idx: rank for rank, idx in enumerate(sorted(range(len(observed)), key=lambda k: observed[k].get("event_id", "")))}
    tie_scale = len(reference) * len(observed) + 1
    max_scaled = (2 * tolerance) * tie_scale + tie_scale
    unmatched = (max_scaled + 1) * (len(reference) + 1)
    costs, raw_costs, ambiguous = [], [], []
    for i, item in enumerate(reference):
        row, raw_row = [], []
        for j, candidate in enumerate(observed):
            a, b = [abs(item[field] - candidate[field]) for field in ("begin_ns", "end_ns")]
            if max(a, b) + item["error_ns"] + candidate["error_ns"] <= tolerance:
                raw_err = a + b
                tie_rank = ref_order[i] * len(observed) + obs_order[j]
                row.append(raw_err * tie_scale + tie_rank)
                raw_row.append(raw_err)
            else:
                row.append(2 * unmatched)
                raw_row.append(2 * unmatched)
        best_raw = min(raw_row)
        if best_raw < unmatched and raw_row.count(best_raw) > 1:
            ambiguous.append(item["event_id"])
        costs.append(row + [unmatched] * len(reference))
        raw_costs.append(raw_row)
    return [
        (reference[i], observed[j], raw_costs[i][j])
        for i, j in assignment(costs)
        if j < len(observed) and costs[i][j] < unmatched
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


def score_cause_sets(expected_causes, predicted_causes):
    require(isinstance(expected_causes, list) and isinstance(predicted_causes, list), "cause lists required")
    expected_set = {token(c, "expected cause") for c in expected_causes}
    predicted_set = {token(c, "predicted cause") for c in predicted_causes}
    tp = len(expected_set & predicted_set)
    union_len = len(expected_set | predicted_set)
    return dict(
        exact_match=(expected_set == predicted_set),
        any_hit=(tp > 0),
        jaccard=1.0 if union_len == 0 else tp / union_len,
        precision=ratio(tp, len(predicted_set)),
        recall=ratio(tp, len(expected_set)),
        f1=ratio(2 * tp, len(expected_set) + len(predicted_set)),
        missing_causes=sorted(expected_set - predicted_set),
        spurious_causes=sorted(predicted_set - expected_set),
    )


def score_negative_controls(outcomes):
    require(isinstance(outcomes, list) and len(outcomes) <= 100000, "invalid negative control list")
    valid_states = {"CLEAN_NEGATIVE", "FALSE_CONFIRMATION", "MISSING", "UNEXECUTED"}
    clean = false_confirmations = unexecuted = 0
    for item in outcomes:
        require(item in valid_states, "unrecognized negative control outcome")
        if item == "CLEAN_NEGATIVE":
            clean += 1
        elif item == "FALSE_CONFIRMATION":
            false_confirmations += 1
        else:
            unexecuted += 1
    completed = clean + false_confirmations
    registered = len(outcomes)
    upper_95 = upper_bound(false_confirmations, completed)
    worst_case_upper_95 = upper_bound(false_confirmations + unexecuted, registered)
    if false_confirmations > 0:
        gate = "FAIL"
    elif completed >= 299 and upper_95 is not None and upper_95 <= 0.01:
        gate = "PASS"
    else:
        gate = "INSUFFICIENT"
    return dict(
        registered=registered,
        completed_negatives=completed,
        clean_negatives=clean,
        false_confirmations=false_confirmations,
        unexecuted=unexecuted,
        upper_95=upper_95,
        worst_case_upper_95=worst_case_upper_95,
        gate=gate,
    )
