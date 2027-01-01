"""Offline paired estimates with one statistical unit per randomized block."""

from collections import defaultdict
import gzip
import io
import json
from pathlib import Path

from evidence import archive, require, receipt_audit
from metrics import interval, percentile, write_csv


def rows(raw):
    return [json.loads(line) for line in raw.splitlines()]


def verify_stream(files, prefix, events):
    audit = receipt_audit(
        rows(files[prefix + "events.jsonl"]), rows(files[prefix + "receipts.jsonl"])
    )
    require(
        audit["events"] == events
        and audit["streams"]
        and not any(
            audit[key] for key in ("receipt_drops", "receipt_mismatches", "gap_events")
        ),
        prefix,
    )


def difference(label, index, first, base, trial):
    return dict(
        case=label,
        pair=index,
        trial_first=first,
        baseline_ns=base[0],
        trial_ns=trial[0],
        loss=100 * (1 - base[0] / trial[0]),
        mean=100 * (trial[0] / base[0] - 1),
        p99=100 * (trial[1] / base[1] - 1),
    )


def summarize(data):
    result = {}
    for key in ("loss", "mean", "p99"):
        result[key] = interval([r[key] for r in data])
    if data[0]["case"] == "checkpoint":
        for value in result.values():
            value["status"] = (
                "PASS"
                if value["high"] < 0
                else "FAIL"
                if value["low"] >= 0
                else "INCONCLUSIVE"
            )
    return dict(pairs=len(data), **result)


def inference(files):
    weights = set()
    results = []
    for name in ("tp1", "paired", "tp2", "wide", "plain"):
        r = json.loads(files[name + "/result.json"])
        weights.add(r["weights_sha256"])
        require(r["status"] == "PASS" and len(r["runs"]) == 3, name)
        if r["mode"] == "etrace":
            verify_stream(files, name + "/", r["evidence"]["events"])
        for run in r["runs"]:
            results.append(
                dict(
                    run=name,
                    scenario=run["scenario"],
                    tp=r["tensor_parallel"],
                    blocks=r["max_kv_blocks"],
                    requests=len(run["requests"]),
                    peak_kv=run["peak_kv_fraction"],
                    peak_waiting=run["peak_waiting"],
                    tokens_per_s=run["tokens_per_s"],
                    **run["batches"],
                    **{
                        f"{k}_{p}": run[k][p]
                        for k in ("ttft_ns", "tpot_ns", "itl_ns")
                        for p in ("p50", "p95", "p99")
                    },
                )
            )
    require(len(weights) == 1, "weights mismatch")
    write_csv("inference.csv", results)
    return inference_pairs(files)


def inference_pairs(files):
    order = json.loads(files["paired/schedule.json"])
    require(
        len(order) == 16
        and sum(a and not b for a, b in order) == 8
        and all(a != b for a, b in order),
        "pair order",
    )
    ab = []
    for i, (first, _) in enumerate(order):
        arm = []
        for mode in ("plain", "traced"):
            prefix = f"paired/{i}-{mode}/"
            d = json.loads(files[prefix + "result.json"])
            if mode == "traced":
                verify_stream(files, prefix, d["evidence"]["events"])
            require(
                sum(row["output_tokens"] for row in d["requests"].values()) == 202, mode
            )
            arm.append((d["duration_ns"], d["itl_ns"]["p99"]))
        ab.append(difference("vLLM", i, first, *arm))
    return ab


def resident(files):
    pairs = json.loads(files["pairs.json"])
    require(len(pairs) == 16, "resident pairs")
    observed = []
    data = []
    for i, p in enumerate(pairs):
        monitor = json.loads(files[f"{i}-standard/monitor.json"])
        status = monitor[-1]["status"]
        require(
            int(status["samples"]) > 0
            and status["state"] == "BASELINE"
            and all(x["status"]["delivery_pressure"] == "normal" for x in monitor),
            "inactive resident collector",
        )
        observed.append(
            dict(
                pair=i,
                samples=status["samples"],
                map_bytes=status["map_bytes_estimate"],
                peak_rss=max(x["agent"]["peak_rss_bytes"] for x in monitor),
                cpu_cores=(monitor[-1]["agent"]["cpu_s"] - monitor[0]["agent"]["cpu_s"])
                * 1e9
                / (monitor[-1]["t"] - monitor[0]["t"]),
            )
        )
        arm = []
        for mode in ("off", "standard"):
            steps = json.loads(files[f"{i}-{mode}/steps.json"])[256:]
            require(len(steps) == 1024, "resident steps")
            arm.append(
                (
                    steps[-1][0] + steps[-1][1] - steps[0][0],
                    percentile([s[1] for s in steps], 0.99),
                )
            )
        row = difference("resident", i, next(iter(p["arms"])) == "standard", *arm)
        require(abs(row["loss"] - p["loss"]) < 1e-8, "resident mismatch")
        row["mean"] = p["mean"]
        data.append(row)
    write_csv("resident.csv", observed)
    return data


def overlap(raw):
    with gzip.open(io.BytesIO(raw)) as source:
        trace = json.loads(source.read(64 << 20))
    kernels = [
        e
        for e in trace["traceEvents"]
        if e.get("cat") == "kernel" and e.get("dur", 0) > 0
    ]
    nccl = [k for k in kernels if "nccl" in k["name"].lower()]
    require(nccl and len(nccl) < len(kernels), "invalid profiler control")
    spans = []
    for a in nccl:
        for b in kernels:
            if "nccl" in b["name"].lower():
                continue
            lo = max(a["ts"], b["ts"])
            hi = min(a["ts"] + a["dur"], b["ts"] + b["dur"])
            if lo < hi:
                spans.append((lo, hi))
    end, total = 0, 0
    for lo, hi in sorted(spans):
        total += max(0, hi - max(lo, end))
        end = max(hi, end)
    return dict(kernels=len(kernels), nccl=len(nccl), overlap_us=total)


def rank_groups(job, field):
    groups = defaultdict(list)
    orders = set()
    devices = set()
    profile = None
    for host in range(2):
        files = archive(Path("."), job, host)
        if job in ("ab16", "abfast") and host == 0:
            profile = overlap(files["0/torch.trace.json.gz"])
        for rank in range(host * 8, host * 8 + 8):
            records = rows(
                files[
                    f"{rank}/windows.jsonl"
                    if job in ("ab16", "abfast")
                    else f"{rank}.jsonl"
                ]
            )
            order = tuple((r["pair"], r[field]) for r in records)
            require(
                len(order) == 24
                and set(order) == {(i, arm) for i in range(12) for arm in (True, False)}
                and all(n == i // 2 for i, (n, _) in enumerate(order)),
                "bad paired order",
            )
            require(len({r["uuid"] for r in records}) == 1, "GPU reassignment")
            devices.add(records[0]["uuid"])
            orders.add(order)
            for r in records:
                require(rank == r["rank"], "bad rank")
                pair = r["pair"]
                groups[pair, r[field]].append(r)
                if job in ("ab16", "abfast") and r[field]:
                    require(not any(r["delivery"].values()), "delivery failure")
                    verify_stream(files, f"{rank}/arm-{pair}/", r["evidence"]["events"])
    require(len(devices) == 16 and len(orders) == 1, "mismatched worker schedules")
    first = [arm for _, arm in next(iter(orders))[::2]]
    require(sum(first) == 6, "unbalanced")
    return groups, first, profile


def distributed(job="ab16"):
    groups, first, profile = rank_groups(job, "traced")
    data = []
    for i in range(12):
        for name in ("ddp", "reduce"):
            arm = []
            checks = []
            for traced in (False, True):
                runs = [r[name] for r in groups[i, traced]]
                require(all(len(r["steps"]) == 100 for r in runs), "missing steps")
                checks.append([r["checksum"] for r in runs])
                arm.append(
                    (
                        max(r["elapsed"] for r in runs),
                        percentile(
                            [max(step) for step in zip(*(r["steps"] for r in runs))],
                            0.99,
                        ),
                    )
                )
            require(checks[0] == checks[1], "result changed")
            data.append(difference(name, i, first[i], *arm))
    return data, profile


def checkpoints():
    groups, first, _ = rank_groups("abcheckpoint", "async_write")
    data = []
    for i in range(12):
        values = []
        for arm in (False, True):
            ranks = groups[i, arm]
            require(
                all(
                    len(r["steps"]) == 48
                    and r["receipt"]["size"] > 0
                    and r["end"] >= r["receipt"]["end"]
                    for r in ranks
                ),
                "snapshot incomplete",
            )
            values.append(
                (
                    max(r["elapsed"] for r in ranks),
                    percentile(
                        [
                            max(t - s for s, t in step)
                            for step in zip(*(r["steps"] for r in ranks))
                        ],
                        0.99,
                    ),
                )
            )
        for key in ("saved", "final"):
            require(
                len({r[key] for v in (False, True) for r in groups[i, v]}) == 1,
                "model state mismatch",
            )
        data.append(difference("checkpoint", i, first[i], *values))
    return data


def main():
    if Path("abfast-0.tgz").exists() and Path("inferfast-0.tgz").exists():
        fast, kineto = distributed("abfast")
        fast += inference_pairs(archive(Path("."), "inferfast", 0))
        write_csv("candidate.csv", fast)
        outcomes = {
            k: summarize([x for x in fast if x["case"] == k])
            for k in ("ddp", "reduce", "vLLM")
        }
        outcomes.update(profiler=kineto)
        Path("candidate.json").write_text(
            json.dumps(outcomes, indent=2, allow_nan=False) + "\n"
        )
    data, profile = distributed()
    data += inference(archive(Path("."), "infer", 0))
    data += resident(archive(Path("."), "resident", 1))
    data += checkpoints()
    write_csv("paired.csv", data)
    result = {
        name: summarize([x for x in data if x["case"] == name])
        for name in sorted({r["case"] for r in data})
    }
    result["profiler"] = profile
    Path("paired.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
