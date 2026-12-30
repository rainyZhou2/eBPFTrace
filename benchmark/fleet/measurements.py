# SPDX-License-Identifier: Apache-2.0
"""Independent stationarity, overhead and end-to-end performance checks."""

from collections import Counter, defaultdict
from decimal import Decimal
import random
import statistics

from assurance import identity, number, require, scalar, sha, token
from score import bootstrap, percentile


def quantiles(values):
    return {name: percentile(values, p) for name, p in (("p50", 0.5), ("p95", 0.95), ("p99", 0.99), ("max", 1))}


def coverage(hosts, records, minutes, failures, missing):
    require(1 <= minutes <= 365 * 1440, "invalid observation interval")
    nodes = {item["node_uid"]: (item["cluster_uid"], item["rack"]) for item in hosts}
    transitions = Counter()
    deployed = live = queryable = total = collecting = 0
    worst_gap, gaps, seen = 0, Counter(), set()
    for row in records:
        node = row["node_uid"]
        require(node in nodes and node not in seen, "unregistered or repeated node")
        seen.add(node)
        deployed += row["deployed"] is True
        live += row["alive"] is True
        queryable += row["queryable"] is True
        if row["independent_health"] is not True:
            missing.append("independent_health")
            continue
        intervals = row["effective_minutes"]
        collecting += bool(intervals)
        last = effective = 0
        for start, end in intervals:
            number(start, "start", last, minutes - 1)
            number(end, "end", start + 1, minutes)
            transitions[start] += 1
            transitions[end] -= 1
            effective += end - start
            worst_gap = max(worst_gap, start - last)
            last = end
        total += effective
        gaps[nodes[node]] += minutes - effective
        worst_gap = max(worst_gap, minutes - last)
    active = common = 0
    for when in sorted(set(transitions) | {minutes}):
        active += transitions[when]
        if active == len(nodes) and when < minutes:
            common += 1
    expected = minutes * len(nodes)
    if len(seen) < len(nodes):
        missing.append("coverage")
    elif min(deployed, live, queryable, collecting) < len(nodes) or not common or total * 1000 < expected * 999:
        failures.append("steady_coverage")
    return dict(
        registered=len(nodes),
        deployed=deployed,
        alive=live,
        collecting=collecting,
        queryable=queryable,
        effective_minutes=total,
        registered_minutes=expected,
        effective_ratio=total / expected,
        simultaneous=bool(common),
        longest_gap_minutes=worst_gap,
        worst_rack=gaps.most_common(1),
    )


def costs(hosts, limits, records, minutes, failures, missing):
    expected = {row["node_uid"] for row in hosts}
    installed, costs = {}, {}
    for row in limits:
        node = row["node_uid"]
        require(node in expected and node not in installed, "unregistered or repeated limit")
        sha(row["config_digest"])
        installed[node] = (
            number(row["cpu_millicores"], "CPU", 1, 200),
            number(row["rss_bytes"], "RSS", 1, 256 << 20),
            number(row["map_bytes"], "Map", 1, 64 << 20),
        )
    if set(installed) != expected:
        missing.append("installed_limits")
    for row in records:
        uid = row["node_uid"]
        require(uid in expected and uid not in costs, "unregistered or repeated measurement")
        elapsed = number(row["elapsed_ns"], "elapsed", 1)
        if elapsed < minutes * 60 * 10**9 or number(row["hourly_samples"], "samples") < minutes // 60:
            missing.append("long_run")
        cpu = (
            sum(number(row[key], key) for key in ("agent_cpu_ns", "analysis_cpu_ns", "bpf_cpu_ns"))
            * 1000
            / elapsed
        )
        values = [cpu, number(row["rss_peak_bytes"], "RSS", 1), number(row["map_peak_bytes"], "Map", 1)]
        costs[uid] = values
        if uid in installed and any(v > cap for v, cap in zip(values, installed[uid])):
            failures.append("resource_limit")
        for name in ("sdk_cpu_ns", "disk_bytes", "network_bytes", "fd_peak", "threads_peak", "lost_marked"):
            number(row[name], name)
        if any(
            number(row[name], name)
            for name in (
                "lost_unmarked",
                "unreclaimed",
                "business_violations_2min",
                "hard_limit_hits",
                "unbounded_growth",
                "cross_tenant",
            )
        ):
            failures.append("stop_expansion")
    if set(costs) != expected:
        missing.append("node_costs")
    return {
        key: quantiles([v[i] for v in costs.values()])
        for i, key in enumerate(("cpu_millicores", "rss_bytes", "map_bytes"))
    }


def paired_costs(records, required, failures, missing):
    groups, seen, starts = defaultdict(list), set(), set()
    for row in records:
        group, pair, base, candidate = identity(row, "stratum", "pair_id", "baseline_id", "candidate_id")
        require(
            group in required
            and pair not in seen
            and base != candidate
            and base not in starts
            and candidate not in starts,
            "unmatched or reused launch",
        )
        seen.add(pair)
        starts.update((base, candidate))
        require(sha(row["baseline_workload"]) == sha(row["candidate_workload"]), "workload mismatch")
        if row["status"] != "COMPLETE":
            missing.append("incomplete_pair")
            continue
        groups[group].append(row)
    result = {}
    for group, rule in required.items():
        entries = groups[group]
        fields = {
            "training": ["step_p99_ns"],
            "inference": ["ttft_p99_ns", "tpot_p99_ns"],
            "service": ["p99_ns"],
        }[rule["workload"]]
        require(rule["capture"] in ("steady", "enhanced"), "unknown cost stage")
        enhanced = rule["capture"] == "enhanced"
        if len(entries) < 30 or sum(number(row["samples"], "observations", 1) for row in entries) < 1000:
            missing.append("insufficient_pairs:" + group)
        data = dict(pairs=len(entries))
        for name in ["throughput", *fields]:
            limit = (
                0.05
                if enhanced
                else (0.01 if name == "throughput" else 0.02 if rule["workload"] == "inference" else 0.03)
            )
            # Bootstrap distance to the limit so equality stays exactly zero even after resampling.
            threshold = Decimal(str(limit))
            margins = []
            for row in entries:
                if enhanced:
                    number(row["enhanced_seconds"], "enhancement", 1, 30)
                base = Decimal(str(scalar(row["baseline"][name], name, 1e-12)))
                trial = Decimal(str(scalar(row["candidate"][name], name, 1e-12)))
                delta = base - trial if name == "throughput" else trial - base
                margins.append(float(delta / base - threshold))
            bounds = bootstrap(margins, 71)
            data[name] = dict(
                mean=statistics.fmean(margins) + limit if margins else None,
                ci95=[v + limit for v in bounds] if bounds else None,
                limit=limit,
            )
            if len(entries) >= 30 and bounds[1] > 0:
                failures.append("overhead:" + group + "/" + name)
        result[group] = data
    return result


def p95_interval(sessions):
    rng = random.Random(71)
    values = list(sessions.values())
    if len(values) < 2:
        return None
    samples = []
    for _ in range(2000):
        draws = rng.choices(values, k=len(values))
        samples.append(percentile([v for launch in draws for v in launch], 0.95))
    return [percentile(samples, 0.025), percentile(samples, 0.975)]


def latency(records, workloads, job, failures, missing):
    limits_ms = {"local": 2000, "remote": 5000, "summary": 5000, "full": 60000, "update": 15000}
    starts = {"local": "local_durable", "remote": "required_inputs_ready"}
    ends = {"local": "first_result", "remote": "published", "summary": "first_result"}
    groups, ids = defaultdict(list), set()
    for row in records:
        kind, window, launch = identity(row, "kind", "window_id", "launch_id")
        key = kind, window
        require(kind in workloads and key not in ids, "unknown or duplicate registered window")
        ids.add(key)
        require(
            row["observer_verified"] is True and token(row["clock_domain"], "clock"), "untrusted timestamps"
        )
        if kind in ("local", "remote"):
            require(number(row["events"], "events") == 10000 and row["targets"] == 1, "small window shape")
        else:
            require(number(row["members"], "members") == job["expected_world_size"], "world size")
            if kind == "summary":
                number(row["input_bytes"], "summary", 1, 16 << 20)
            else:
                number(row["events"], "events", 1, 1000000)
                number(row["input_bytes"], "input", 1, 256 << 20)
        groups[kind].append(row)
    result = {}
    for kind in workloads:
        by_launch, statuses = defaultdict(list), Counter()
        elapsed, total = [], []
        for row in groups[kind]:
            state = row["status"]
            require(state in ("COMPLETE", "TIMEOUT", "PARTIAL", "UNKNOWN", "FAILED"), "unknown window state")
            statuses[state] += 1
            if state != "COMPLETE":
                continue
            last = 0
            for key in (
                "trigger_seen",
                "local_durable",
                "required_inputs_ready",
                "first_result",
                "verified_result",
                "published",
            ):
                last = number(row[key], key, last)
            require(row["correct"] is True, "incorrect diagnosis")
            dt = (row[ends.get(kind, "verified_result")] - row[starts.get(kind, "required_inputs_ready")]) / 1e6
            elapsed.append(dt)
            by_launch[row["launch_id"]].append(dt)
            total.append((last - row["trigger_seen"]) / 1e6)
        measured = len(groups[kind])
        require(measured <= 10000, "latency sample budget")
        data = dict(
            samples=measured,
            complete=len(elapsed),
            statuses=dict(statuses),
            elapsed_ms=quantiles(elapsed),
            trigger_to_publish_ms=quantiles(total),
            launches=len(by_launch),
            target_p95_ms=limits_ms[kind],
            worst_per_launch_ms={k: max(v) for k, v in by_launch.items()},
            p95_ci95_ms=p95_interval(by_launch),
        )
        if kind == "remote":
            data["target_1400ms"] = None if not elapsed else data["elapsed_ms"]["p95"] <= 1400
        result[kind] = data
        minimum = 200 if kind in ("local", "remote") else job["minimum_target_windows"]
        launches = minimum if kind in ("local", "remote") else job["minimum_independent_launches"]
        if measured < minimum or len(by_launch) < launches:
            missing.append("latency_samples:" + kind)
        if measured and len(elapsed) * 100 < measured * 99:
            failures.append("completion:" + kind)
        if elapsed and (
            data["elapsed_ms"]["p95"] > limits_ms[kind]
            or (kind == "local" and data["elapsed_ms"]["p99"] > 5000)
        ):
            failures.append("latency:" + kind)
    return result
