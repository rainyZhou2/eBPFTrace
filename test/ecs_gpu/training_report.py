# SPDX-License-Identifier: Apache-2.0
"""Cross-check two Torch training captures, preserving each session's timing protocol."""

import argparse
import csv
import hashlib
import json
import math
import os
import re
from pathlib import Path
from statistics import median

from evidence import archive, distribution, receipt_audit, require

CASES = (("single", 1), ("ddp", 8), ("ddp", 16), ("fsdp", 16))
DELAY = (25, 26, 27)
COMPUTE = (36, 37, 38)
PHASES = ("DATALOADER", "H2D", "FORWARD", "BACKWARD")
STEPS = 72
WARMUP = 12
EVENTS = STEPS * (2 * len(PHASES) + 3) + 2


def inventory(root):
    devices = []
    for host in range(2):
        text = (root / f"inventory{host}.log").read_text()
        cards = re.findall(r"^GPU ([A-Fa-f0-9:.]+)\n.*?GPU UUID\s+: (GPU-[a-f0-9-]{36})", text, re.S | re.M)
        require(len(cards) == 8, "incomplete inventory")
        for bus, uuid in cards:
            devices.append((uuid, int(re.sub(r"[:.]", "", bus), 16)))
    require(len({uuid for uuid, _ in devices}) == 16, "duplicate GPU UUID")
    return devices


def verify_nccl(files, name, ident, bus):
    log = files[f"{name}/{ident['pid']}.nccl.log"].decode()
    found = re.findall(
        r"(\S+):(\d+):\d+ \[\d+\] NCCL INFO ncclCommInitRank\w* comm \S+ rank (\d+) nranks (\d+) "
        r"cudaDev (\d+) nvmlDev (\d+) busId ([a-fA-F0-9]+) commId (0x[a-fA-F0-9]+) - Init COMPLETE",
        log,
    )
    require(len(found) == 1, "missing or ambiguous NCCL initialization")
    host, pid, rank, world, cuda, nvml, physical, comm = found[0]
    require(
        host == ident["host"]
        and int(pid) == ident["pid"]
        and int(rank) == ident["rank"]
        and int(world) == ident["world"]
        and int(cuda) == int(nvml) == ident["local"]
        and int(physical, 16) == bus,
        "NCCL device or rank mismatch",
    )
    return comm


def lines(data):
    return [json.loads(row) for row in data.splitlines()]


def digest(value):
    return hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()


def verify_sources(files, name, ident, seen):
    folder = f"{name}/rank{ident['rank']}"
    audit = json.loads(files[folder + "/audit.json"])
    events = lines(files[folder + "/events.jsonl"])
    receipts = lines(files[folder + "/receipts.jsonl"])
    observed = receipt_audit(events, receipts)
    require(
        observed == dict(events=EVENTS, streams=2, receipt_drops=0, receipt_mismatches=0, gap_events=0)
        and audit["result"]["complete"]
        and not any(audit["counts"].values()),
        "incomplete capture",
    )
    providers = {r["source"]: r["provider"] for r in receipts if r["closed"]}
    require(
        set(providers.values()) == {"etrace-workload", "etrace-pytorch"} and seen.isdisjoint(providers),
        "ambiguous stream",
    )
    seen.update(providers)
    require(
        all(r["host"] == ident["host"] and r["job"] == name and not r["dropped"] for r in receipts),
        "receipt mismatch",
    )
    ranks = digest(list(range(ident["world"])))
    phases = {}
    observations = []
    unit_keys = {digest([i, m, 0, "world", ident["rank"]]): (i, m) for i in range(STEPS) for m in range(2)}
    for event in events:
        provider = providers[event["id"]["source_instance"]]
        require(
            event["job_id"] == name and event["host_id"] == ident["host"] and event["provider"] == provider,
            "event scope mismatch",
        )
        begin = int(event["stamp"]["raw_ns"])
        if provider == "etrace-pytorch":
            observation = event["observation"]
            require(observation["kind"] == "STEP", "unexpected observation")
            observations.append((begin, int(observation["end"]["raw_ns"])))
            continue
        phase = event["workload_phase"]
        step, micro = unit_keys[phase["unit_key"]]
        if ident["world"] > 1:
            require(
                phase["rank"] == ident["rank"]
                and phase["world_size"] == ident["world"]
                and phase["step_contract"] == "ALL"
                and phase["rank_set_digest"] == ranks
                and phase["parallel_mode"] == ident["mode"].upper()
                and int(phase["global_step"]) == step
                and int(phase["microbatch"]) == micro,
                "invalid distributed step",
            )
        end = int(phase["end"]["raw_ns"])
        key = step, micro, phase["phase"]
        require(
            key not in phases
            and end >= begin
            and phase["result"] == "SATISFIED"
            and phase["run_key"] == name,
            "bad phase",
        )
        phases[key] = (begin, end)
    require(len(observations) == STEPS, "missing PyTorch observations")
    return phases, observations


def condition(step, rank, world):
    if step in DELAY and rank == world - 1:
        return "slow_input"
    if step in COMPUTE and rank == 0:
        return "additional_compute"
    return {46: "sync_checkpoint", 53: "async_submit"}.get(step, "normal")


def step_metrics(row, phases, observation, detailed):
    i = row["step"]
    start, end = row["start"], row["end"]
    cause = condition(i, row["rank"], row["world"])
    require(
        phases[i, 0, "STEP"] == observation == (start, end)
        and row["condition"] == cause
        and row["warmup"] == (i < WARMUP)
        and row["wall_ns"] > 0
        and math.isfinite(row["stream_ms"])
        and row["stream_ms"] > 0
        and math.isfinite(row["loss"])
        and row["examples"] == 128,
        "bad step",
    )
    expected_delay = 40 if cause == "slow_input" else 0
    extra = 18 if cause == "additional_compute" else 0
    require(
        row["delay_ms"] == expected_delay and row["extra"] == extra and bool(row["checkpoint"]) == (i == 46),
        "incorrect injection",
    )
    last = start
    waits = []
    for m in range(2):
        for phase in PHASES:
            a, b = phases[i, m, phase]
            require(last <= a <= b <= end, "microbatch ordering")
            if phase == "DATALOADER":
                waits.append(b - a)
            last = b
    a, b = phases[i, 0, "OPTIMIZER"]
    require(last <= a <= b <= end, "optimizer ordering")
    worker_ns = launch_ns = None
    if detailed:
        loads = row["loads"]
        require(
            len(loads) == 2 and len(row["extra_launches"]) == (2 if extra else 0), "missing host boundaries"
        )
        for m, load in enumerate(loads):
            delay = 0 if m else expected_delay
            worker = load["finished"] - load["entered"]
            require(
                load["delay_ms"] == delay
                and worker >= delay * 1_000_000
                and load["worker"] != row["pid"]
                and load["wait_ns"] == waits[m]
                and load["finished"] <= phases[i, m, "DATALOADER"][1],
                "loader evidence mismatch",
            )
            if delay:
                worker_ns = worker
        launch_ns = 0
        for m, (a, b) in enumerate(row["extra_launches"]):
            require(phases[i, m, "H2D"][1] <= a <= b <= phases[i, m, "FORWARD"][0], "extra launch interval")
            launch_ns += b - a
    return dict(
        step=i,
        condition=cause,
        warmup=i < WARMUP,
        wall_ns=row["wall_ns"],
        stream_ms=row["stream_ms"],
        loss=row["loss"],
        delay_ms=expected_delay,
        loader_wait_ns=sum(waits),
        delayed_worker_ns=worker_ns,
        extra_per_microbatch=extra,
        extra_submit_ns=launch_ns,
        checkpoint_ns=None,
        overlap_next_step_ns=None,
        async_residual_after_next_step_ns=None,
    )


def checkpoints(steps, receipt, phases, rows, detailed):
    require(receipt["step"] == 53, "unexpected checkpoint")
    for i, record in [(46, steps[46]["checkpoint"]), (53, receipt)]:
        start, end = record["begin"], record["end"]
        require(
            phases[i, 0, "CHECKPOINT_WRITE"] == (start, end)
            and steps[i]["start"] <= start < end
            and record["size"] > 0
            and re.fullmatch("[a-f0-9]{64}", record["sha256"]),
            "invalid checkpoint",
        )
        rows[i]["checkpoint_ns"] = end - start
    start, end = receipt["begin"], receipt["end"]
    require(steps[46]["checkpoint"]["end"] <= steps[46]["end"], "unjoined synchronous write")
    nxt = steps[54]
    require(end <= steps[55 if detailed else 54]["start"], "late asynchronous receipt")
    rows[53]["overlap_next_step_ns"] = max(0, min(end, nxt["end"]) - max(start, nxt["start"]))
    rows[53]["async_residual_after_next_step_ns"] = max(0, end - nxt["end"])


def rank_capture(files, run, mode, world, rank, devices, seen):
    name = f"{mode}{world}"
    log = lines(files[f"{name}/{rank}.jsonl"])
    ident = {k: log[0][k] for k in ("rank", "local", "mode", "world", "host", "boot", "gpu", "pid", "torch")}
    uuid, bus = devices[rank]
    require(
        ident["rank"] == rank
        and ident["world"] == world
        and ident["mode"] == mode
        and ident["local"] == rank % 8
        and ident["gpu"] == uuid
        and ident["pid"] > 0
        and all(row.items() >= ident.items() for row in log),
        "identity mismatch",
    )
    detailed = run == "trainproof"
    position = 55 if detailed else 54
    require(
        len(log) == STEPS + 2 and log[position]["kind"] == "async_checkpoint" and log[-1]["kind"] == "done",
        "incomplete training session",
    )
    receipt = log.pop(position)
    done = log.pop()
    require(
        done["checksum"] == world * (world + 1) // 2
        and math.isfinite(done["model_sum"])
        and done["max_allocated"] > 0,
        "bad end state",
    )
    require(
        all(
            row["kind"] == "step" and row["step"] == i and (not i or log[i - 1]["end"] <= row["start"])
            for i, row in enumerate(log)
        ),
        "incomplete step order",
    )
    phases, observations = verify_sources(files, name, ident, seen)
    rows = [
        dict(run=run, case=name, rank=rank, **step_metrics(row, phases, obs, detailed))
        for row, obs in zip(log, observations)
    ]
    checkpoints(log, receipt, phases, rows, detailed)
    comm = verify_nccl(files, name, ident, bus) if world > 1 else None
    return dict(
        **ident, communicator=comm, model_sum=done["model_sum"], max_allocated=done["max_allocated"]
    ), rows


def longest(group, key):
    maximum = max(row[key] for row in group)
    ranks = [row["rank"] for row in group if row[key] == maximum]
    return ranks[0] if len(ranks) == 1 else None


def summarize(job, members, steps):
    n = len(members)
    require(
        len({m["communicator"] for m in members}) == 1
        and len({m["gpu"] for m in members}) == n
        and len({(m["boot"], m["pid"]) for m in members}) == n,
        "nonunique assignment",
    )
    if job.startswith("ddp"):
        require(len({m["model_sum"] for m in members}) == 1, "DDP checksum disagreement")
    rows = []
    for group in zip(*steps):
        i = group[0]["step"]
        lag = group[-1]
        peak = max(group, key=lambda g: g["wall_ns"])
        label = (
            "warmup"
            if i < WARMUP
            else next((g["condition"] for g in group if g["condition"] != "normal"), "normal")
        )
        if i == 54:
            label = "after_async"
        rows.append(
            dict(
                run=peak["run"],
                case=job,
                step=i,
                condition=label,
                max_wall_ns=peak["wall_ns"],
                longest_rank=longest(group, "wall_ns"),
                longest_loader_rank=longest(group, "loader_wait_ns"),
                max_stream_ms=max(g["stream_ms"] for g in group),
                median_wall_ns=median(g["wall_ns"] for g in group),
                max_loader_wait_ns=max(g["loader_wait_ns"] for g in group),
                injected_loader_wait_ns=lag["loader_wait_ns"] if i in DELAY else None,
                worker_ns=lag["delayed_worker_ns"],
                extra_submit_ns=group[0]["extra_submit_ns"],
                max_checkpoint_ns=max(
                    (g["checkpoint_ns"] for g in group if g["checkpoint_ns"]), default=None
                ),
            )
        )
    labels = sorted({row["condition"] for row in rows if row["condition"] != "warmup"})
    latency = {
        label: distribution(row["max_wall_ns"] / 1e6 for row in rows if row["condition"] == label)
        for label in labels
    }
    overlap = [g[53]["overlap_next_step_ns"] for g in steps]
    result = dict(
        case=job,
        ranks=n,
        rank_sessions=members,
        events=n * EVENTS,
        measured_steps=STEPS - WARMUP,
        max_rank_wall_ms=latency,
        delayed_rank=n - 1,
        delayed_rank_longest_loader=sum(rows[i]["longest_loader_rank"] == n - 1 for i in DELAY),
        control_loader_over_20ms=sum(
            row["max_loader_wait_ns"] >= 20_000_000 for row in rows[WARMUP:] if row["step"] not in DELAY
        ),
        delayed_loader_over_20ms=sum(rows[i]["injected_loader_wait_ns"] >= 20_000_000 for i in DELAY),
        delayed_rank_longest=sum(rows[i]["longest_rank"] == n - 1 for i in DELAY),
        injected_loader_wait_ms=distribution(rows[i]["injected_loader_wait_ns"] / 1e6 for i in DELAY),
        delayed_worker_ms=distribution(rows[i]["worker_ns"] / 1e6 for i in DELAY if rows[i]["worker_ns"]),
        extra_submit_ms=distribution(
            rows[i]["extra_submit_ns"] / 1e6 for i in COMPUTE if rows[i]["extra_submit_ns"]
        ),
        sync_checkpoint_ms=distribution(g[46]["checkpoint_ns"] / 1e6 for g in steps),
        async_checkpoint_ms=distribution(g[53]["checkpoint_ns"] / 1e6 for g in steps),
        overlaps=sum(ns > 0 for ns in overlap),
        overlap_ms=distribution(ns / 1e6 for ns in overlap),
        async_residual_ms=distribution(g[53]["async_residual_after_next_step_ns"] / 1e6 for g in steps),
    )
    return result, rows


def analyze(root):
    devices = inventory(root)
    results = []
    ranks = []
    steps = []
    owners = {}
    seen = set()
    for run in ("training", "trainproof"):
        archives = [archive(root, run, h) for h in range(2)]
        for h in range(2):
            require((root / f"{run}{h}.rc").read_text().strip() == "0", "failed launcher")
            expected = {
                f"{mode}{world}/{r}.jsonl" for mode, world in CASES for r in range(world) if r // 8 == h
            }
            actual = {k for k in archives[h] if re.fullmatch(r"\w+/\d+\.jsonl", k)}
            require(expected == actual, "rank set mismatch")
        for mode, world in CASES:
            logs = []
            members = []
            for r in range(world):
                h = r // 8
                member, metrics = rank_capture(archives[h], run, mode, world, r, devices, seen)
                who = (member["host"], member["boot"])
                require(owners.setdefault(h, who) == who, "host changed")
                members.append(member)
                logs.append(metrics)
                ranks.extend(metrics)
            case, samples = summarize(f"{mode}{world}", members, logs)
            results.append(dict(run=run, **case))
            steps.extend(samples)
    require(all(len(set(values)) == 2 for values in zip(*owners.values())), "host alias")
    distributed = [case for case in results if case["ranks"] > 1]
    scoring = dict(
        delayed_steps=len(distributed) * len(DELAY),
        control_steps=len(distributed) * (STEPS - WARMUP - len(DELAY)),
    )
    for key in (
        "delayed_rank_longest",
        "delayed_rank_longest_loader",
        "control_loader_over_20ms",
        "delayed_loader_over_20ms",
    ):
        scoring[key] = sum(case[key] for case in distributed)
    report = dict(
        distributed_injections=scoring,
        status="PASS",
        physical_gpus=len(devices),
        sessions=sum(c["ranks"] for c in results),
        step_records=len(ranks),
        measured_step_records=sum(not r["warmup"] for r in ranks),
        events=sum(c["events"] for c in results),
        streams=len(seen),
        cases=results,
    )
    return report, steps, ranks


def markdown(report):
    score = report["distributed_injections"]
    n = score["delayed_steps"]
    out = [
        "# PyTorch 训练证据审核",
        "",
        f"双机实测 {report['physical_gpus']} 张 GPU，两个批次共 {report['sessions']} 个 rank 会话。"
        f"共核对 {report['step_records']:,} 条 rank 步时，排除首 {WARMUP} 步预热后为 {report['measured_step_records']:,} 条。"
        f"从 {report['streams']} 个已关闭流复核 {report['events']:,} 条事件，序号连续、无缺口、无丢弃。",
        "",
        "每个 rank 的 GPU UUID 对照 NVIDIA 清单，分布式会话额外核对 NCCL 的进程、rank、设备号、PCI 总线与通信组。"
        "每步核对训练行、工作负载 STEP 和 PyTorch 观测起止，训练结束检查 AllReduce 整数和、模型有限值及 DDP 副本参数和。"
        "这些检查仅覆盖短时合成输入的真实训练，不验证模型收敛。",
        "",
        "## 步时与注入",
        "",
        "单位均为毫秒。每步取该组各 rank 本地单调时钟测得的最长 wall，随后按条件汇总。"
        "正常步排除输入注入 25–27、额外计算 36–38、同步写 46、异步提交 53 和紧随其后的 54。"
        "每步两次微批、每 rank 128 个样本。表中输入等待取注入 rank 两次 DATALOADER 主机等待之和。",
        "",
        "| 批次 | 训练 | 正常 p50 | 正常 p95 | 输入慢 p50 | 输入等待 p50 | 额外计算 p50 | 同步写步 | 异步提交步 |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for c in report["cases"]:
        t = c["max_rank_wall_ms"]
        out.append(
            f"| {c['run']} | {c['case']} | {t['normal']['p50']:.3f} | {t['normal']['p95']:.3f} | "
            f"{t['slow_input']['p50']:.3f} | {c['injected_loader_wait_ms']['p50']:.3f} | "
            f"{t['additional_compute']['p50']:.3f} | {t['sync_checkpoint']['p50']:.3f} | {t['async_submit']['p50']:.3f} |"
        )
    out.extend(
        [
            "",
            f"分布式输入延迟共 {n} 次，均计划在末位 rank 首个微批等待 40 ms。按整步时长取最长者命中 {score['delayed_rank_longest']}/{n}，"
            f"仅用 DATALOADER 主机等待最长者命中 {score['delayed_rank_longest_loader']}/{n}，并列视作未命中。"
            f"事后按 20 ms 阈值检查，注入 rank 达线 {score['delayed_loader_over_20ms']}/{n}，"
            f"其余 {score['control_steps']} 步有 {score['control_loader_over_20ms']} 步至少一个 rank 达线。"
            "此处为同批数据上的描述性对照，不能用作独立盲测或 Query 根因预测准确率。",
            "",
            "首批仅保留注入配置和阶段计时。第二批额外用工作进程起止时间核实延迟，主线程等待会受预取影响。"
            "额外计算设在 rank 0，每微批 18 次正弦运算。第二批核对了提交时段，未单独计量这组 GPU kernel 的设备时长。",
            "",
            "## 检查点与重叠",
            "",
            "| 批次 | 训练 | 同步 p50 | 异步 p50 | 与下一步重叠的 rank | 重叠 p50 | 下一步后剩余 p50 |",
            "|---|---|---:|---:|---:|---:|---:|",
        ]
    )
    for c in report["cases"]:
        out.append(
            f"| {c['run']} | {c['case']} | {c['sync_checkpoint_ms']['p50']:.3f} | {c['async_checkpoint_ms']['p50']:.3f} | "
            f"{c['overlaps']}/{c['ranks']} | {c['overlap_ms']['p50']:.3f} | {c['async_residual_ms']['p50']:.3f} |"
        )
    out.extend(
        [
            "",
            "检查点时间包括本地文件写入、同步、读取与张量一致性验证，不等于单纯磁盘 I/O 时长。仅保存大小和摘要，未保留模型权重。"
            "第一批在第 54 步前等写入完成，第二批在第 55 步前回收。重叠取同一 rank 异步操作与第 54 步主机区间交集。"
            "剩余量为异步结束时间超过第 54 步结束的部分，不能直接解释为阻塞时长。"
            "未用跨主机时间戳相减，未将重叠等同于设备并发、训练提速或持久化系统收益。",
            "",
            "步时不含步前屏障、等待异步检查点和回调开销。两轮记录字段与同步机制不同，缺少等条件随机交替及独立保留集，不作收益比较。"
            "training.csv 按全局步汇总，training-ranks.csv 按 rank 展开，training-summary.json 保留核对结果和标识。",
        ]
    )
    return "\n".join(out) + "\n"


def write_csv(path, rows):
    with path.open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report, steps, ranks = analyze(args.root)
    out = args.output or args.root
    result = json.dumps(report, sort_keys=True, indent=2, allow_nan=False) + "\n"
    text = markdown(report)
    write_csv(out / "training.csv", steps)
    write_csv(out / "training-ranks.csv", ranks)
    with (out / "TRAINING.md").open("x") as stream:
        stream.write(text)
    with (out / "training-summary.json").open("x") as stream:
        stream.write(result)


if __name__ == "__main__":
    main()
