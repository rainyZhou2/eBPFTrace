"""Summarize only complete, like-for-like Linux pressure trials from stdin."""

import json
import statistics
import sys

modes = ["control", "baseline", "targeted"]
rows = {mode: [] for mode in modes}
for line in sys.stdin:
    trial = json.loads(line)
    if trial["operations"] != 600 or not trial["checksum"]:
        raise SystemExit("invalid or incomplete workload")
    if trial["gaps"]:
        raise SystemExit("source loss invalidates the comparison")
    if trial["mode"] != "control" and not trial["runnable"]:
        raise SystemExit("missing scheduler observations")
    rows[trial["mode"]].append(trial)

if not rows["control"] or len({len(group) for group in rows.values()}) != 1:
    raise SystemExit("missing or unequal control/baseline/targeted trial counts")
if len({row["checksum"] for group in rows.values() for row in group}) != 1:
    raise SystemExit("workload checksum mismatch")

for mode, group in rows.items():
    fields = ["ops_s", "p50_us", "p95_us", "p99_us", "target_cpu_ms", "collector_cpu_ms", "peak_rss_kib"]
    result = {field: round(statistics.median(row[field] for row in group), 2) for field in fields}
    if mode == "control":
        control = result["ops_s"]
        control_p99 = result["p99_us"]
    result["throughput_change_pct"] = round(100 * (result["ops_s"] / control - 1), 2)
    result["p99_change_pct"] = round(100 * (result["p99_us"] / control_p99 - 1), 2)
    for key in ["events", "gaps", "runnable", "competitor", "cfs", "quota_matches", "throttles",
                "faults", "lock_handoffs", "bio", "requests", "irqs", "reclaim"]:
        result[key] = sum(row[key] for row in group)
    print(json.dumps({"mode": mode, "trials": len(group), **result}))
