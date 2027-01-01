# SPDX-License-Identifier: Apache-2.0
"""Audit dual-host 16-GPU assignments, raw timing, and independent Query decisions offline."""

import argparse
import base64
import csv
import json
import re
import statistics
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

from evidence import archive, distribution, eid, receipt_audit, require

OPS = ("AllReduce", "AllGather", "ReduceScatter")
RANKS = set(range(16))
TARGETS = {(op, seq) for seq in range(1, 6) for op in OPS}


def ratio(n, d):
    return n / d if d else None


def ref(event):
    return "{}#{}".format(*eid(event["id"]))


def decode(resource):
    return base64.b64decode(resource["opaque_id"], validate=True).decode("ascii")


def token(event):
    refs = [r for r in event.get("resources", []) if r["kind"] == "cuda_external"]
    if len(refs) != 1:
        return None
    (r,) = refs
    if r.get("partial") or not r["generation"] or r["scope"] != event["host_id"] or not decode(r):
        return None
    return (r["scope"], r["generation"], r["opaque_id"])


def api_audit(events):
    errors = []
    first = min(e["stamp"]["raw_ns"] for e in events if "collective" in e)
    for e in events:
        a = e.get("activity", {})
        if a.get("activity_kind") == "cuda_api_error":
            result = [decode(r) for r in e.get("resources", []) if r["kind"] == "cuda_api_result"]
            errors.append(
                (
                    e["stamp"]["raw_ns"],
                    result[0] if len(result) == 1 else "Unknown",
                    e["actor"],
                    a["correlation_id"],
                )
            )
    errors.sort(key=lambda x: x[0])
    pairs = sum(
        a[1] == "runtime:15:209"
        and b[1] == "runtime:10:209"
        and a[2] == b[2]
        and a[3] + 1 == b[3]
        and b[0] < first
        for a, b in zip(errors, errors[1:])
    )
    return Counter(e[1] for e in errors), pairs, sum(e[0] < first for e in errors)


def gpu_id(event):
    return [
        decode(r)
        for r in event.get("resources", [])
        if r["kind"] == "gpu" and not r.get("partial") and r["scope"] == event["host_id"] and r["generation"]
    ]


def stamp(row, key, event):
    value = event["stamp"]
    row[key + "_ref"] = ref(event)
    row[key + "_ns"] = value["normalized_ns"]
    row[key + "_error_ns"] = value["uncertainty_ns"]


def kernel_fields(row, ready, bindings, gpu, source):
    key = token(ready)
    row.update(
        binding="Unknown",
        linked_activity_ref=None,
        kernel_ns=None,
        kernel_error_ns=None,
        kernel_end_ns=None,
        kernel_end_error_ns=None,
        duration_ns=None,
        ready_contains_kernel_start=None,
        complete_contains_kernel_end=None,
        kernel_separated_bounds=None,
    )
    if not key or len(bindings.get(key, [])) != 2:
        return
    other = [e for e in bindings[key] if e is not ready]
    if len(other) != 1:
        return
    (activity,) = other
    kind = activity.get("activity", {}).get("activity_kind")
    if (
        activity["provider"] != "etrace-cupti"
        or activity["id"]["source_instance"] != source
        or gpu_id(activity) != [gpu]
        or not kind
    ):
        return
    row.update(binding=kind, linked_activity_ref=ref(activity))
    if kind != "cuda_nccl_kernel":
        return
    begin, end = activity["stamp"], activity["activity"]["end"]
    require(
        begin["domain"] == end["domain"]
        and begin["calibration_epoch"] == end["calibration_epoch"]
        and end["raw_ns"] > begin["raw_ns"],
        "invalid local CUPTI time domain",
    )
    row.update(
        kernel_ns=begin["normalized_ns"],
        kernel_error_ns=begin["uncertainty_ns"],
        kernel_end_ns=end["normalized_ns"],
        kernel_end_error_ns=end["uncertainty_ns"],
        duration_ns=end["raw_ns"] - begin["raw_ns"],
        ready_contains_kernel_start=abs(begin["normalized_ns"] - row["ready_ns"]) + begin["uncertainty_ns"]
        <= row["ready_error_ns"],
        complete_contains_kernel_end=abs(end["normalized_ns"] - row["done_ns"]) + end["uncertainty_ns"]
        <= row["done_error_ns"],
        kernel_separated_bounds=begin["normalized_ns"] + begin["uncertainty_ns"]
        < end["normalized_ns"] - end["uncertainty_ns"],
    )


def collect_rank(files, job, host, rank, counters, errors, owners):
    def lines(name):
        return list(map(json.loads, files[f"{rank}/{name}.jsonl"].splitlines()))

    ident = json.loads(files[f"{rank}/identity.json"])
    stats = json.loads(files[f"{rank}/stats.json"])
    events = lines("events")
    counters.update(receipt_audit(events, lines("streams")))
    codes, pairs, before = api_audit(events)
    errors.update(codes)
    counters.update(
        cupti_drops=stats["cupti_dropped"],
        api_pairs_before_collective=pairs,
        api_errors_before_collective=before,
        api_errors=sum(codes.values()),
    )
    require(
        stats["events"] == len(events)
        and stats["closed"]
        and not stats["shutdown_error"]
        and not stats["errors"]
        and ident["rank"] == rank,
        "invalid rank closure",
    )
    phases, bindings = {}, defaultdict(list)
    for event in events:
        require(event["job_id"] == job and event["host_id"] == ident["host"], "source crossed job or host")
        c = event.get("collective")
        if c and c["phase"] != "TRANSFER":
            require(
                c["rank"] == rank and event["provider"] == "etrace-nccl" and set(c["members"]) == RANKS,
                "group membership mismatch",
            )
            idx = c["operation"]["name"], c["sequence"], c["phase"]
            require(idx not in phases, "ambiguous collective phase")
            phases[idx] = event
        for r in event.get("resources", []):
            if r["kind"] == "cuda_external":
                bindings[r["scope"], r["generation"], r["opaque_id"]].append(event)
    rows = []
    for raw in lines("operations"):
        require(
            raw["rank"] == rank
            and raw["pid"] == ident["pid"]
            and raw["host"] == ident["host"]
            and raw["boot"] == ident["boot"]
            and raw["gpu"][4:].replace("-", "") == ident["device"]
            and raw["verified"]
            and raw["output_sha256"] == raw["expected_sha256"],
            "unverified rank operation",
        )
        op, seq = raw["op"], raw["seq"]
        require(op in OPS and 0 <= seq <= 5 and raw["warmup"] == (seq == 0), "invalid operation")
        row = dict(
            job=job,
            op=op,
            seq=seq,
            host=host,
            rank=rank,
            gpu=rank % 8,
            scheduled_ns=raw["start_ns"],
            injected_ns=raw["injected_ns"],
            call_ns=raw["arrival_ns"],
            host_elapsed_ns=raw["host_elapsed_ns"],
        )
        for name, phase in [
            ("arrival", "HOST_ARRIVAL"),
            ("ready", "DEVICE_READY"),
            ("done", "DEVICE_COMPLETE"),
        ]:
            event = phases[op, seq, phase]
            require(decode(event["collective"]["device"]) == ident["device"], "GPU owner mismatch")
            stamp(row, name, event)
        ready = phases[op, seq, "DEVICE_READY"]
        key = token(ready)
        if key:
            require(key not in owners, "duplicate ready token across ranks or operations")
            owners.add(key)
        kernel_fields(row, ready, bindings, ident["device"], ident["source"])
        rows.append(row)
    return rows


def clock(text):
    delta, direction = re.search(r"System time\s*:\s*([0-9.]+) seconds (fast|slow)", text).groups()
    sign = 1 if direction == "fast" else -1
    return dict(
        offset_ns=sign * int(Decimal(delta) * 1_000_000_000),
        synchronized=bool(re.search(r"Leap status\s*:\s*Normal", text)),
    )


def collect(root, job):
    counters, errors, rows, clocks = Counter(), Counter(), [], []
    owners = set()
    for host in range(2):
        files = archive(root, job, host)
        clocks.append(clock(files["clock"].decode()))
        for rank in range(8 * host, 8 * host + 8):
            rows.extend(collect_rank(files, job, host, rank, counters, errors, owners))
    require(
        len(rows) == 288 and len({(r["op"], r["seq"], r["rank"]) for r in rows}) == 288,
        "incomplete trial matrix",
    )
    return rows, dict(
        sources=counters,
        api_results=errors,
        ntp=clocks,
        ntp_snapshot_difference_ns=abs(clocks[0]["offset_ns"] - clocks[1]["offset_ns"]),
    )


def detector(rows, key):
    """A descriptive timestamp comparator, independent from Query and injection labels."""
    if any(r[key + "_ns"] is None or r[key + "_error_ns"] is None for r in rows):
        return None
    upper = sorted(r[key + "_ns"] + r[key + "_error_ns"] for r in rows)
    reference = upper[len(upper) // 2]
    return sorted(r["rank"] for r in rows if r[key + "_ns"] - r[key + "_error_ns"] > reference)


def score(samples):
    confusion = Counter(tp=0, fp=0, tn=0, fn=0)
    exact = unknown = 0
    for truth, predicted in samples:
        if predicted is None:
            unknown += 1
            continue
        expected, called = set(truth), set(predicted)
        require(expected <= RANKS and called <= RANKS, "unknown rank")
        exact += int(expected == called)
        confusion.update(
            tp=len(expected & called),
            fp=len(called - expected),
            tn=len(RANKS - (expected | called)),
            fn=len(expected - called),
        )
    tp, fp, tn, fn = (confusion[k] for k in ("tp", "fp", "tn", "fn"))
    return dict(
        **confusion,
        cases=len(samples),
        exact_sets=exact,
        unknown_cases=unknown,
        precision=ratio(tp, tp + fp),
        recall=ratio(tp, tp + fn),
        f1=ratio(2 * tp, 2 * tp + fp + fn),
        false_positive_rate=ratio(fp, fp + tn),
        false_negative_rate=ratio(fn, fn + tp),
    )


def cases(rows):
    grouped = defaultdict(list)
    for r in rows:
        grouped[r["op"], r["seq"]].append(r)
    return grouped


def describe(rows, meta):
    measured = [r for r in rows if r["seq"]]
    linked = [r for r in rows if r["duration_ns"] is not None]
    detector_scores = {}
    groups = cases(measured)
    for phase in ("arrival", "ready", "kernel"):
        predictions = [(g, detector(g, phase)) for g in groups.values()]
        detector_scores[phase] = score(
            [([r["rank"] for r in g if r["injected_ns"]], pred) for g, pred in predictions]
        )
    periods = {}
    for name, steps in (("control", {1}), ("injected", {2, 3, 4}), ("recovery", {5})):
        peers = [r for r in measured if r["seq"] in steps and not r["injected_ns"]]
        periods[name] = dict(
            host_elapsed_ns=distribution(r["host_elapsed_ns"] for r in peers),
            local_kernel_ns=distribution(r["duration_ns"] for r in peers),
            by_op={op: distribution(r["duration_ns"] for r in peers if r["op"] == op) for op in OPS},
        )
    failed = Counter(f"{r['op']}/{r['binding']}" for r in rows if not r["seq"] and r["duration_ns"] is None)
    host_delta = []
    for group in groups.values():
        medians = [
            statistics.median(r["arrival_ns"] for r in group if r["host"] == h and not r["injected_ns"])
            for h in (0, 1)
        ]
        host_delta.append(abs(medians[0] - medians[1]))
    losses = sum(
        meta["sources"][k] for k in ("receipt_drops", "cupti_drops", "receipt_mismatches", "gap_events")
    )
    return dict(
        **meta,
        binding_status="PASS" if len(rows) == len(linked) and not losses else "FAIL",
        operations=len(rows),
        linked=len(linked),
        warmup_linked=sum(not r["seq"] for r in linked),
        warmup_mismatches=failed,
        measured_linked=sum(bool(r["seq"]) for r in linked),
        measured=len(measured),
        link_rate=ratio(len(linked), len(rows)),
        detector=detector_scores,
        ready_contains_kernel_start=sum(r["ready_contains_kernel_start"] for r in linked),
        complete_contains_kernel_end=sum(r["complete_contains_kernel_end"] for r in linked),
        kernel_bounds_separated=sum(r["kernel_separated_bounds"] for r in linked),
        device_complete_upper_before_kernel_end_lower=sum(
            r["done_ns"] + r["done_error_ns"] < r["kernel_end_ns"] - r["kernel_end_error_ns"] for r in linked
        ),
        periods=periods,
        host_arrival_delta_ns=distribution(r["arrival_ns"] - r["call_ns"] for r in measured),
        interhost_median_abs_delta_ns=distribution(host_delta),
        injection_overshoot_ns=distribution(
            r["call_ns"] - r["scheduled_ns"] - r["injected_ns"] for r in measured if r["injected_ns"]
        ),
    )


def window(group, target, begin, end):
    def outside(row):
        return not begin <= row["ready_ns"] < end

    def clipped(row):
        return (
            row["ready_ns"] - row["ready_error_ns"] < begin or row["ready_ns"] + row["ready_error_ns"] >= end
        )

    maximum = max(r["ready_ns"] - r["ready_error_ns"] for r in group)
    same_host = max(r["ready_ns"] for r in group if r["host"] == target["host"])
    return dict(
        ready_outside=[r["rank"] for r in group if outside(r)],
        ready_bounds_clipped=[r["rank"] for r in group if clipped(r)],
        bound_margin_ns=maximum - target["done_ns"] - target["done_error_ns"],
        same_host_proxy_midpoint_margin_ns=same_host - target["done_ns"],
        kernel_end_minus_done_ns=target["kernel_end_ns"] - target["done_ns"]
        if target["kernel_end_ns"] is not None
        else None,
    )


def prediction(report, group):
    owners = {
        item[k]: item["rank"]
        for item in group
        for k in ("ready_ref", "arrival_ref", "done_ref", "linked_activity_ref")
        if item[k]
    }
    roots = {eid(e) for e in report["root_candidates"]}
    result = []
    for cause in report["ranked_causes"]:
        event = eid(cause["event"])
        if event not in roots or cause["grade"] != "SEMANTIC":
            continue
        rank = owners.get("{}#{}".format(*event))
        if rank is None:
            return None
        if rank not in result:
            result.append(rank)
    return result or None


def query(root, name, rows):
    base = root / "replay" / name / "query"
    index = json.loads((base / "index.json").read_bytes())
    require(index["mode"] == "offline_reingest", "unrecognized replay mode")
    groups = cases(rows)
    results, seen = [], set()
    for entry in index["reports"]:
        op, seq = entry["operation"], entry["sequence"]
        require(
            (op, seq) in TARGETS and (op, seq) not in seen and entry["path"] == f"{op}-{seq}",
            "unexpected or duplicate query",
        )
        seen.add((op, seq))
        group = groups[op, seq]
        (target,) = [r for r in group if r["rank"] == entry["rank"]]
        trial = base / entry["path"]
        request = json.loads((trial / "request.json").read_bytes())
        report = json.loads((trial / "report.json").read_bytes())
        require(
            entry["rank"] == 2
            and request["job_id"] == report["job_id"] == "trace16"
            and eid(request["target"]) == eid(report["target"]) == eid(entry["target"])
            and "{}#{}".format(*eid(report["target"])) == target["done_ref"]
            and report["status"] == entry["status"],
            "query did not target the observed completion",
        )
        begin, end = int(request["begin_ns"]), int(request["end_ns"])
        require(begin <= target["done_ns"] < end, "target outside query")
        timing = window(group, target, begin, end)
        aggregates = [x for x in report["aggregate_nodes"] if x["complete"]]
        latest = sorted(aggregates[0]["latest_ranks"]) if len(aggregates) == 1 else None
        truth = sorted(r["rank"] for r in group if r["injected_ns"])
        predicted = prediction(report, group)
        results.append(
            dict(
                operation=op,
                sequence=seq,
                target_rank=target["rank"],
                target_ref=target["done_ref"],
                window_ns=[begin - target["done_ns"], end - target["done_ns"]],
                status=report["status"],
                reasons=report["unknown_reasons"],
                truth=truth,
                latest=latest,
                prediction=predicted or "Unknown",
                roots=len(report["root_candidates"]),
                ranked=len(report["ranked_causes"]),
                visible_ns=entry["request_to_visible_ns"],
                gpu_impact_ns=report["peer_gpu_impact_ns"],
                critical_ns=report["critical_path_delay_ns"],
                **timing,
            )
        )
    require(seen == TARGETS, "missing Query operation")
    positive = [x for x in results if x["truth"]]
    conflict = [x for x in results if "clock_order_conflict" in x["reasons"]]
    known = [x for x in positive if x["prediction"] != "Unknown"]
    unknown = sum(x["prediction"] == "Unknown" for x in results)
    hits = [sum(bool(set(x["prediction"][:k]) & set(x["truth"])) for x in known) for k in (1, 3)]
    comparison = score(
        [(x["truth"], None if x["prediction"] == "Unknown" else x["prediction"]) for x in results]
    )
    return dict(
        mode=index["mode"],
        status=Counter(x["status"] for x in results),
        reasons=Counter(reason for x in results for reason in x["reasons"]),
        outside=sum(len(x["ready_outside"]) for x in results),
        clipped=sum(len(x["ready_bounds_clipped"]) for x in results),
        positive_latest_sets=sum(x["latest"] == x["truth"] for x in positive),
        conflict_bounds=sum(x["bound_margin_ns"] > 0 for x in conflict),
        conflict_midpoint_only=sum(
            x["bound_margin_ns"] <= 0 < x["same_host_proxy_midpoint_margin_ns"] for x in conflict
        ),
        queries=len(results),
        injected=len(positive),
        unknown=unknown,
        unknown_rate=ratio(unknown, len(results)),
        top1=ratio(hits[0], len(known)),
        top3=ratio(hits[1], len(known)),
        detection_ns=None,
        localization_ns=None,
        gpu_wait_error_ns=None,
        gpu_loss_error=None,
        rank_scores=comparison,
        strict_top1_covered=hits[0],
        strict_top3_covered=hits[1],
        acceptance="INCONCLUSIVE",
        visible_ns=distribution(x["visible_ns"] for x in results),
        cases=results,
    )


def compare_windows(before, after):
    def indexed(report):
        return {(r["operation"], r["sequence"]): r for r in report["cases"]}

    baseline, current = indexed(before), indexed(after)
    require(baseline.keys() == current.keys(), "different replay targets")
    removed, remaining, added = [], [], []
    for key, row in baseline.items():
        other = current[key]
        require(
            all(row[k] == other[k] for k in ("target_ref", "window_ns", "target_rank", "truth", "latest")),
            "different replay target, window or latest candidate set",
        )
        old = "clock_order_conflict" in row["reasons"]
        new = "clock_order_conflict" in other["reasons"]
        item = f"{key[0]}-{key[1]}"
        if old and not new:
            require(
                row["bound_margin_ns"] <= 0 < row["same_host_proxy_midpoint_margin_ns"],
                "a real clock conflict disappeared",
            )
            removed.append(item)
        if new:
            (remaining if old else added).append(item)
    return dict(
        midpoint_only_removed=removed,
        remaining=remaining,
        additional=added,
        status="PASS"
        if removed and not added and len(removed) == before["conflict_midpoint_only"]
        else "FAIL",
    )


def recovery(root):
    logs = [archive(root, "retry16", h) for h in (0, 1)]
    status = {}
    for data in logs:
        status.update(json.loads(data["exit-observed.json"]))
    fault = json.loads(logs[1]["15/fault.json"])
    require(
        set(map(int, status)) == RANKS and status["15"] == 42 and fault["rank"] == 15 and fault["seq"] == 2,
        "interrupted workload owner not observed",
    )
    return dict(
        fault=fault,
        exit_code=status["15"],
        unresolved_at_snapshot=sum(v is None for v in status.values()),
        automatic_failover="BLOCKED",
        restart="manual_new_communicator",
    )


def accuracy(data):
    lines = [
        "# 双机 L20 原始事件与 Query 独立复核",
        "",
        "## 事件关联",
        "",
        "每个任务有 16 个 Rank、3 种集合操作、1 次预热和 5 次计时。原始档案逐文件与远端 SHA-256 比对。"
        "匹配要求同一归档进程、主机、GPU、活动来源流和作用域内唯一的 DEVICE_READY 与 CUPTI 内核令牌。"
        "这是绑定完整率，未测量独立设备通道级因果准确率。",
        "",
        "| 任务 | 状态 | 绑定 | 预热 | 计时 | READY 区间完整包含内核起始区间 | COMPLETE 上界早于内核结束下界 |",
        "|---|---|---:|---:|---:|---:|---:|",
    ]
    for job, v in data["jobs"].items():
        lines.append(
            f"| {job} | {v['binding_status']} | {v['linked']}/{v['operations']} | "
            f"{v['warmup_linked']}/48 | {v['measured_linked']}/{v['measured']} | "
            f"{v['ready_contains_kernel_start']}/{v['linked']} | "
            f"{v['device_complete_upper_before_kernel_end_lower']}/{v['linked']} |"
        )
    lines += ["", "预热错误按操作及误绑定类型拆分，详见 timeline.csv 的 binding 列。", ""]
    for job, v in data["jobs"].items():
        failure = "、".join(f"{k} {n}" for k, n in sorted(v["warmup_mismatches"].items()))
        sources = v["sources"]
        lines.append(
            f"- {job} 预热错配 {failure or '0'}。{sources['events']:,} 条事件，{sources['streams']} "
            f"条来源流关闭，CUPTI 报告丢弃 {sources['cupti_drops']}，回执丢弃 {sources['receipt_drops']}，"
            f"序列或回执异常 {sources['receipt_mismatches']}，缺口事件 {sources['gap_events']}。"
        )
    lines += [
        "",
        "## 到达信号辨别能力",
        "",
        "INCONCLUSIVE。以下是事后设计的离线比较，不参与 Query。每组取 16 个时间区间上界的第 9 小值，"
        "下界严格大于该值的 Rank 标记为晚到。先用三个来源分别产生标记，再读取 operations.jsonl 的注入字段评分。"
        "不完整组保留 Unknown。未标记只表示未观察到超阈值偏移。每轮只计 15 个非预热组，"
        "共 240 个 Rank 观察值，其中 12 个有计划延迟。组内相关，不能按 240 个独立试验外推。",
        "",
        "| 任务 | 信号 | TP | FP | TN | FN | 精确率 | 召回率 | F1 | FPR | FNR | 集合吻合 |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for job, v in data["jobs"].items():
        for phase, s in v["detector"].items():
            metrics = " | ".join(
                str(s[k]) if s[k] is not None else "Unknown"
                for k in (
                    "tp",
                    "fp",
                    "tn",
                    "fn",
                    "precision",
                    "recall",
                    "f1",
                    "false_positive_rate",
                    "false_negative_rate",
                )
            )
            lines.append(f"| {job} | {phase} | {metrics} | {s['exact_sets']}/{s['cases']} |")
    lines += [
        "",
        "## Query 归因验收",
        "",
        "每次对同一批 trace16 事件离线重放，目标均为 Rank 2 的 DEVICE_COMPLETE。不同窗口不能相加当作新样本。"
        "仅接受 ranked_causes 内属于 root_candidates 且能绑定当前操作 Rank 的 SEMANTIC 事件。"
        "latest_ranks 只说明潜在最晚到达者。缺少可核实根因记为 Unknown，控制组的 Unknown 不计 TN。",
        "",
        "| 回放 | 窗口 ms | COMPLETE | PARTIAL | READY 点出窗 | READY 区间裁切 | 注入组 latest 集合吻合 | 时钟冲突 | Unknown | 可见延迟 P50 ms |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for name, q in data["queries"].items():
        width = "/".join(f"{ns / 1e6:+g}" for ns in q["cases"][0]["window_ns"])
        lines.append(
            f"| {name} | {width} | {q['status'].get('COMPLETE', 0)} | {q['status'].get('PARTIAL', 0)} | "
            f"{q['outside']} | {q['clipped']} | {q['positive_latest_sets']}/{q['injected']} | "
            f"{q['reasons'].get('clock_order_conflict', 0)} | {q['unknown']}/{q['queries']} | "
            f"{q['visible_ns']['p50'] / 1e6:.3f} |"
        )
    lines += [
        "",
        "INCONCLUSIVE。以下覆盖命中率将未给结论的注入组计作未覆盖。条件精度仅对给出可信预测的样本定义。",
        "",
    ]
    for name, q in data["queries"].items():
        lines.append(
            f"- {name} 的 Top-1、Top-3 覆盖命中分别为 {q['strict_top1_covered']}/{q['injected']}、"
            f"{q['strict_top3_covered']}/{q['injected']}。Unknown 占比 {q['unknown_rate']:.1%}。"
        )
    lines += [
        "",
        "无可评分预测时，条件 Top-1、Top-3、Precision、Recall、F1、FPR 和 FNR 均为 Unknown。"
        "诊断请求至结果可见为本地重放服务时延，故障发现、根因定位时延、GPU 等待时间误差和算力损失误差均为 Unknown。"
        "逐条 Query 记录与完整时间统计在 [metrics.json](metrics.json)，逐 Rank 原始引用在 [timeline.csv](timeline.csv)。",
    ]
    return "\n".join(lines) + "\n"


def rca(data):
    change = data["replay_comparison"]
    lines = [
        "# 双机 L20 集合通信因果证据",
        "",
        "## 受控慢 Rank",
        "",
        "注入记录来自各 Rank 的 operations.jsonl。第 2、3、4 轮在主机调用前分别给 Rank 0、15、1 和 14"
        "（最后两者同轮）增加 120 ms 计划延迟。第 1 轮为对照，第 5 轮撤销延迟。"
        "每轮重复 AllReduce、AllGather、ReduceScatter。下表是非注入 Rank 的逐次中位数，"
        "主机区间覆盖 NCCL 调用及流同步，设备区间单独取同一 CUDA 时钟域内内核结束减起始。",
        "",
        "| 任务 | 阶段 | 非注入样本 | 主机耗时 ms | GPU 内核 ms |",
        "|---|---|---:|---:|---:|",
    ]
    for job, v in data["jobs"].items():
        for name, sample in v["periods"].items():
            lines.append(
                f"| {job} | {name} | {sample['host_elapsed_ns']['n']} | "
                f"{sample['host_elapsed_ns']['p50'] / 1e6:.3f} | {sample['local_kernel_ns']['p50'] / 1e6:.3f} |"
            )
    lines += [
        "",
        "比较受控延迟注入前、注入期间及撤销后的到达偏移和其余 Rank 的内核持续时间。"
        "两台机器均有参与者，每组涉及 16 个 Rank 和各自独占的一张卡。首机为 Rank 0–7，次机为 8–15。"
        "GPU 序号为本机分配序号，原始 UUID 可按作业、主机与 Rank 回查 identity.json。",
        "",
        "INCONCLUSIVE。设备全通道阻塞的独立见证、真实关键路径、各 GPU 可回收等待、算力损失与业务吞吐损失均为 Unknown。"
        "混杂因素包括 NCCL 连接初始化、代理线程调度、内核启动成本、Socket 传输及宿主时钟误差。"
        "没有将通信内核时长解释为可优化时间。",
        "",
        "## 跨机时序与查询窗口",
        "",
    ]
    for job, v in data["jobs"].items():
        h = v["interhost_median_abs_delta_ns"]
        lines.append(
            f"- {job} 两机 chrony 的单次 NTP 偏移读数相差 {v['ntp_snapshot_difference_ns'] / 1e6:.6f} ms。"
            f"去除注入 Rank 后，每组两机 HOST_ARRIVAL 中位数绝对差的 P50 为 {h['p50'] / 1e6:.3f} ms，"
            f"最大值 {h['maximum'] / 1e6:.3f} ms。后者同时包含调度和回调开销。"
        )
    lines += [
        "",
        "chrony 快照非同时采集，不替代各记录声明的误差。unix_proxy 的时间是任务提交到回调观察之间的中点，"
        "不能直接和另一回调的中点建立严格顺序。用全体 READY 下界的最大值减目标 COMPLETE 上界，"
        "正值才表示区间矛盾。另算同机 READY 中点最大值减完成中点，供定位旧版逻辑。",
        "",
    ]
    for name, q in data["queries"].items():
        lines.append(
            f"- {name} 的时钟告警中，{q['conflict_bounds']} 个存在区间矛盾，"
            f"{q['conflict_midpoint_only']} 个仅中点倒序。"
        )
    lines += [
        "",
        f"{change['status']}。两组宽窗查询使用相同的原始目标、起止时间、注入真值和最晚候选集合。"
        f"移除的中点倒序告警为 {'、'.join(change['midpoint_only_removed']) or '无'}。"
        f"保留的告警为 {'、'.join(change['remaining']) or '无'}。"
        f"新增的告警为 {'、'.join(change['additional']) or '无'}。",
        "",
        "所有窗口均保留负样本。缩窄窗口会遗漏晚到证据，扩大窗口也可能纳入相邻操作或额外不确定性。"
        "诊断完整状态不能代替设备因果证据。",
        "",
        "## CUDA 运行时返回码",
        "",
    ]
    for job, v in data["jobs"].items():
        c = v["sources"]
        lines.append(
            f"- {job} 的 {c['api_errors']} 条异常中，{c['api_errors_before_collective']} 条出现在首次集合通信前。"
            f"已识别同线程相邻 correlation ID 的 15→10、返回 209 的组合 {c['api_pairs_before_collective']} 对。"
            f"无可核实编号 {v['api_results'].get('Unknown', 0)} 条。"
        )
    lines += [
        "",
        "根据 [本机 CUDA 头文件与查询](../cbids1.log)，Runtime 15 为 cudaFuncGetAttributes，"
        "10 为 cudaGetLastError，209 为 cudaErrorNoKernelImageForDevice。[NCCL 2.29.3 源码摘录](../ncclsource.log)"
        "显示初始化阶段会检查内核属性并在失败后继续。仅凭返回码无法确定调用来源。",
        "",
        "## 中断和恢复",
        "",
        f"retry16 的 Rank {data['fault']['fault']['rank']} 在第 2 轮 AllReduce 前以 "
        f"{data['fault']['exit_code']} 退出。退出快照时另有 {data['fault']['unresolved_at_snapshot']} 个进程尚未结束。"
        "restart16 由控制端手动重建通信组。此测试不覆盖自动切换、跨可用区高可用或零丢失。",
        "",
        "## 复现",
        "",
        "```sh",
        "python3 -B test/ecs_gpu/attribution.py --root <本轮证据目录>",
        "```",
    ]
    return "\n".join(lines) + "\n"


def main(root):
    for fn, needles in (
        (
            "cbids1.log",
            ("15 cudaFuncGetAttributes", "10 cudaGetLastError", "209 cudaErrorNoKernelImageForDevice"),
        ),
        ("ncclsource.log", ("cudaFuncGetAttributes(&attr, fn)", "continue")),
    ):
        text = (root / fn).read_text()
        require(all(s in text for s in needles), "missing CUDA interpretation evidence")
    timeline, jobs, queries = [], {}, {}
    runs = ["old16", "trace16", "restart16"]
    if any(root.glob("recover16-*.tgz")):
        runs.append("recover16")
    for job in runs:
        rows, stats = collect(root, job)
        timeline.extend(rows)
        jobs[job] = describe(rows, stats)
        if job == "trace16":
            for name in ("trace16", "trace16-wide", "trace16-fixed"):
                queries[name] = query(root, name, rows)
    data = dict(
        jobs=jobs,
        queries=queries,
        fault=recovery(root),
        replay_comparison=compare_windows(queries["trace16-wide"], queries["trace16-fixed"]),
    )
    out = root / "attribution"
    out.mkdir(mode=0o700, exist_ok=True)
    for name, render in (("ACCURACY.md", accuracy), ("RCA_REPORT.md", rca)):
        (out / name).write_text(render(data))
    (out / "metrics.json").write_text(json.dumps(data, sort_keys=True, indent=2, allow_nan=False) + "\n")
    with (out / "timeline.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(timeline[0]))
        writer.writeheader()
        writer.writerows(timeline)
    return data


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True, type=Path)
    main(parser.parse_args().root)
