# SPDX-License-Identifier: Apache-2.0
"""Joint evidence coverage, relative non-inferiority, negative confirmation and cost gates."""

from dataclasses import dataclass
from decimal import Decimal
import math
import random
from statistics import fmean

from score import upper_bound as _score_upper_bound


def clopper_pearson_upper(errors, total, alpha=0.05):
    if not (0.0 < alpha < 1.0):
        raise ValueError("alpha must lie in (0, 1)")
    if alpha == 0.05:
        return _score_upper_bound(errors, total)
    if not total:
        return None
    if errors == total:
        return 1.0
    if not errors:
        return -math.expm1(math.log(alpha) / total)
    lo, hi = errors / total, 1.0
    for _ in range(54):
        p = (lo + hi) / 2
        log_p, log_q = math.log(p), math.log1p(-p)
        logpmf = (
            math.lgamma(total + 1)
            - math.lgamma(errors + 1)
            - math.lgamma(total - errors + 1)
            + errors * log_p
            + (total - errors) * log_q
        )
        term = math.exp(logpmf)
        cdf = term
        for k in range(errors, 0, -1):
            term *= k / (total - k + 1) * (1 - p) / p
            cdf += term
            if cdf >= alpha or not term:
                break
        if cdf >= alpha:
            lo = p
        else:
            hi = p
    return hi


def covers(begin, end, intervals):
    if begin >= end:
        raise ValueError("invalid target interval")
    cursor = begin
    for a, b in sorted(intervals):
        if a >= b:
            raise ValueError("invalid source interval")
        if a > cursor:
            return False
        cursor = max(cursor, b)
        if cursor >= end:
            return True
    return False


@dataclass(frozen=True)
class Proof:
    role: str
    key: str
    spans: tuple
    gaps: tuple = ()
    closed: bool = True
    sampled: bool = False
    unlocated_loss: bool = False


def check_roles(expected, receipts, start, end):
    if not expected or start >= end:
        return "INVALID"
    seen, incomplete = set(), False
    for r in receipts:
        if r.role in seen or r.role not in expected or expected[r.role] != r.key:
            return "INVALID"
        seen.add(r.role)
        if any(a >= b for a, b in r.spans + r.gaps):
            return "INVALID"
        if not r.closed or r.sampled or r.unlocated_loss:
            incomplete = True
        if not covers(start, end, r.spans):
            incomplete = True
        if any(a < end and start < b for a, b in r.gaps):
            incomplete = True
    return "PARTIAL" if incomplete or seen != set(expected) else "COVERED"


@dataclass(frozen=True)
class Trial:
    launch: str
    truth: frozenset
    old: frozenset
    new: frozenset
    old_closed: bool
    new_closed: bool


def evaluate_noninferiority(planned, pairs, alpha=0.05, max_degradation=0.01):
    if not planned or len(set(planned)) != len(planned):
        raise ValueError("invalid pre-registration")
    expected, seen = set(planned), set()
    regressions = 0
    for t in pairs:
        if t.launch not in expected or t.launch in seen or not t.truth:
            raise ValueError("unmatched launch or empty truth")
        if type(t.old_closed) is not bool or type(t.new_closed) is not bool:
            raise ValueError("invalid closure")
        if (t.old_closed and not t.truth <= t.old) or (t.new_closed and not t.truth <= t.new):
            raise ValueError("closure contradicts missing required edge")
        seen.add(t.launch)
        lost_edge = bool((t.truth & t.old) - t.new)
        regressions += int(lost_edge or (t.old_closed and not t.new_closed))
    if seen != expected:
        return "MISSING", None
    upper = clopper_pearson_upper(regressions, len(expected), alpha=alpha)
    if upper <= max_degradation:
        return "WITHIN_RELATIVE_BOUND", upper
    return ("INSUFFICIENT" if regressions == 0 else "NOT_PROVEN"), upper


def evaluate_negative_gate(errors, n, alpha=0.05, max_rate=0.01):
    if not 0 <= errors <= n:
        raise ValueError("invalid denominator")
    if errors:
        return "FAIL"
    min_n = math.ceil(math.log(alpha) / math.log1p(-max_rate))
    return (
        "WITHIN_NEGATIVE_BOUND"
        if n >= min_n and clopper_pearson_upper(0, n, alpha=alpha) <= max_rate
        else "INSUFFICIENT"
    )


def evaluate_steady_overhead(pairs, limit="0.01", latency=False, seed=71, resamples=5000):
    if len(pairs) < 30:
        return "MISSING", None
    if len(pairs) > 1024:
        raise ValueError("too many pairs")
    diff = []
    threshold = Decimal(limit)
    for base, trial in pairs:
        if not all(type(v) in (int, float) and math.isfinite(v) and v > 0 for v in (base, trial)):
            return "INVALID", None
        b, t = Decimal(str(base)), Decimal(str(trial))
        loss = (t - b if latency else b - t) / b
        diff.append(float(loss - threshold))
    rng = random.Random(seed)
    rank_idx = math.ceil(resamples * 0.95) - 1
    upper = sorted(fmean(rng.choices(diff, k=len(diff))) for _ in range(resamples))[rank_idx]
    return ("FAIL" if upper > 0 else "WITHIN_METRIC"), upper + float(threshold)


def evaluate_r1_latency(
    scheduled,
    records,
    p95_limit_ns=1_400_000_000,
    p99_limit_ns=3_000_000_000,
    min_windows=1000,
):
    if not scheduled or len(set(scheduled)) != len(scheduled):
        return "INVALID", None
    expected, seen = set(scheduled), set()
    times = []
    for key, result, ns in records:
        if key not in expected or key in seen:
            return "INVALID", None
        seen.add(key)
        if result == "CORRECT_COMPLETE":
            if type(ns) is not int or ns < 0:
                return "INVALID", None
            times.append(ns)
        elif result not in ("TIMEOUT", "PARTIAL", "FAILED", "WRONG", "MISSING"):
            return "INVALID", None
    times.sort()
    n, ok = len(scheduled), len(times)

    def quantile(percent):
        k = (n * percent + 99) // 100
        return times[k - 1] if k <= ok else None

    p95, p99 = quantile(95), quantile(99)
    detail = dict(
        scheduled=n,
        correct=ok,
        p95_ns=p95,
        p99_ns=p99,
        p95_state="OK" if p95 is not None else "OVER_DEADLINE",
        p99_state="OK" if p99 is not None else "OVER_DEADLINE",
    )
    if n < min_windows:
        return "INSUFFICIENT", detail
    if 100 * ok < 99 * n or p95 is None or p99 is None or p95 > p95_limit_ns or p99 > p99_limit_ns:
        return "FAIL", detail
    return "WITHIN_METRIC", detail


def evaluate_joint_verdict(
    *,
    expected_roles,
    coverage_receipts,
    window,
    planned_launches,
    quality_pairs,
    false_confirmations,
    valid_negatives,
    throughput_pairs,
    tail_pairs,
    tail_limit="0.03",
    scheduled_windows=None,
    latency_records=None,
    alpha=0.05,
):
    vetoes = []
    gaps = []

    try:
        role_state = check_roles(expected_roles, coverage_receipts, window[0], window[1])
    except ValueError:
        role_state = "INVALID"
    if role_state == "INVALID":
        return dict(verdict="INVALID", vetoes=["role_coverage_invalid"], gaps=[], release_eligible=False)
    if role_state != "COVERED":
        gaps.append("role_coverage_partial")

    try:
        noninf_state, noninf_upper = evaluate_noninferiority(planned_launches, quality_pairs, alpha=alpha)
    except ValueError:
        return dict(verdict="INVALID", vetoes=["quality_pairs_invalid"], gaps=[], release_eligible=False)
    if noninf_state == "NOT_PROVEN":
        vetoes.append("relative_quality_degradation")
    elif noninf_state in ("MISSING", "INSUFFICIENT"):
        gaps.append(f"noninferiority:{noninf_state}")

    try:
        neg_state = evaluate_negative_gate(false_confirmations, valid_negatives, alpha=alpha)
    except ValueError:
        return dict(verdict="INVALID", vetoes=["negative_denominator_invalid"], gaps=[], release_eligible=False)
    if neg_state == "FAIL":
        vetoes.append("negative_gate")
    elif neg_state != "WITHIN_NEGATIVE_BOUND":
        gaps.append(f"negative_gate:{neg_state}")

    tp_state, tp_upper = evaluate_steady_overhead(throughput_pairs, limit="0.01", latency=False)
    tail_state, tail_upper = evaluate_steady_overhead(tail_pairs, limit=tail_limit, latency=True)
    if "INVALID" in (tp_state, tail_state):
        return dict(verdict="INVALID", vetoes=["overhead_pairs_invalid"], gaps=[], release_eligible=False)
    if tp_state == "FAIL":
        vetoes.append("throughput_overhead")
    elif tp_state != "WITHIN_METRIC":
        gaps.append(f"throughput:{tp_state}")
    if tail_state == "FAIL":
        vetoes.append("tail_latency_overhead")
    elif tail_state != "WITHIN_METRIC":
        gaps.append(f"tail:{tail_state}")

    lat_detail = None
    if scheduled_windows is not None and latency_records is not None:
        lat_state, lat_detail = evaluate_r1_latency(scheduled_windows, latency_records)
        if lat_state == "INVALID":
            return dict(verdict="INVALID", vetoes=["r1_latency_invalid"], gaps=[], release_eligible=False)
        if lat_state == "FAIL":
            vetoes.append("r1_latency")
        elif lat_state != "WITHIN_METRIC":
            gaps.append(f"r1_latency:{lat_state}")

    if vetoes:
        verdict = "FAIL"
    elif gaps:
        verdict = "INSUFFICIENT" if any("INSUFFICIENT" in g for g in gaps) else "MISSING"
    else:
        verdict = "PASS_SCOPE"

    return dict(
        verdict=verdict,
        vetoes=vetoes,
        gaps=gaps,
        noninferiority_upper=noninf_upper,
        throughput_loss_upper=tp_upper,
        tail_growth_upper=tail_upper,
        latency=lat_detail,
        release_eligible=False,
    )
