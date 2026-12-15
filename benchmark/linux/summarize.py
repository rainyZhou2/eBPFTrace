"""Summarize only complete, like-for-like Linux pressure trials from stdin."""

import json
import math
import statistics
import sys

modes = ["control", "baseline", "single", "adaptive", "targeted"]
if "--legacy" in sys.argv:
    modes = ["control", "baseline", "targeted"]
rows = {mode: [] for mode in modes}
for line in sys.stdin:
    trial = json.loads(line)
    if trial["operations"] != 600 or not trial["checksum"]:
        raise SystemExit("invalid or incomplete workload")
    if any(not math.isfinite(trial[key]) or trial[key] <= 0 for key in ("ops_s", "p99_us")):
        raise SystemExit("invalid throughput or latency")
    if trial["gaps"]:
        raise SystemExit("source loss invalidates the comparison")
    if trial["mode"] != "control" and not trial["runnable"]:
        raise SystemExit("missing scheduler observations")
    rows[trial["mode"]].append(trial)

if not rows["control"] or len({len(group) for group in rows.values()}) != 1:
    raise SystemExit("missing or unequal trial counts")
if len({row["checksum"] for group in rows.values() for row in group}) != 1:
    raise SystemExit("workload checksum mismatch")

if "--gate" in sys.argv and ("adaptive" not in rows or len(rows["control"]) < 6):
    raise SystemExit("the CPU gate needs all five modes and at least six trials")

failed = []
for mode, group in rows.items():
    fields = ["ops_s", "p50_us", "p95_us", "p99_us", "target_cpu_ms", "collector_cpu_ms", "peak_rss_kib"]
    medians = {field: statistics.median(row[field] for row in group) for field in fields}
    result = {field: round(value, 2) for field, value in medians.items()}
    if mode == "control":
        control = medians["ops_s"]
        control_p99 = medians["p99_us"]
    result["throughput_change_pct"] = round(100 * (medians["ops_s"] / control - 1), 2)
    result["p99_change_pct"] = round(100 * (medians["p99_us"] / control_p99 - 1), 2)
    for key in ["events", "gaps", "runnable", "competitor", "cfs", "quota_matches", "throttles",
                "faults", "lock_handoffs", "bio", "requests", "irqs", "reclaim"]:
        result[key] = sum(row[key] for row in group)
    if "--legacy" not in sys.argv:
        for field in ("map_bytes", "ring_saturation"):
            result[field] = max(row[field] for row in group)
        runtime = [row["bpf_runtime_ns"] for row in group if row["bpf_runtime_ns"] is not None]
        result["bpf_measured_trials"] = len(runtime)
        result["bpf_runtime_ns"] = statistics.median(runtime) if len(runtime) == len(group) else None
        if mode == "baseline" and (medians["ops_s"] < .98 * control or medians["p99_us"] > 1.03 * control_p99):
            failed.append(mode)
        result["min_acquires"] = min(row["acquires"] for row in group)
        result["policy_checks"] = sum(row["policy_checks"] for row in group)
        if mode in ("single", "adaptive") and (
                medians["ops_s"] < .95 * control or result["min_acquires"] < 1200
                or (mode == "adaptive" and any(not row["policy_checks"] for row in group))):
            failed.append(mode)
    print(json.dumps({"mode": mode, "trials": len(group), **result}))

if "--gate" in sys.argv and failed:
    raise SystemExit("CPU gate failed for " + ", ".join(failed))
