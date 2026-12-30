# SPDX-License-Identifier: Apache-2.0
"""Paired throughput, end-to-end step latency and optional dense FP32 MFU."""

import argparse
import json
from pathlib import Path
import random
import secrets
import statistics

from score import bootstrap, canonical_digest, integer, percentile


def validate(count, seed, world_size, steps, warmup, tokens, width, strategy):
    if (not 1 <= integer(count) <= 256 or not 2 <= integer(world_size) <= 8 or not 1 <= integer(steps) <= 10000
            or not 1 <= integer(warmup) <= 1000 or not 1 <= integer(tokens) <= 8192
            or not 2 <= integer(width) <= 4096 or strategy not in ("DDP", "FSDP", "TP")
            or (strategy == "TP" and width % world_size) or integer(seed) >= 1 << 31
            or count * world_size * steps > 100000):
        raise ValueError("invalid paired measurement dimensions")


def plan(count, *, seed, world_size, steps, warmup, tokens, width, strategy):
    validate(count, seed, world_size, steps, warmup, tokens, width, strategy)
    rng = random.Random(seed)
    orders = [i % 2 for i in range(count)]
    if rng.randrange(2):
        orders = [1 - x for x in orders]
    rng.shuffle(orders)
    runs = []
    for order in orders:
        pair_id = secrets.token_hex(16)
        data_seed = rng.randrange(1 << 31)
        for mode in (("baseline", "framework") if order == 0 else ("framework", "baseline")):
            runs.append(dict(pair_id=pair_id, run_id=secrets.token_hex(16), mode=mode, data_seed=data_seed))
    return dict(version=1, runs=runs, world_size=world_size, steps=steps, warmup=warmup, tokens=tokens,
                width=width, strategy=strategy, seed=seed, model="dense_linear_relu_linear_v1", precision="fp32",
                flops_estimate="12 * width^2 per effective token, dense GEMMs including input gradients",
                peak_flops_s=None, peak_source=None)


def summarize_run(spec, rows):
    if len(rows) != spec["world_size"]:
        raise ValueError("missing rank")
    for row in rows:
        if row["status"] != "OK":
            raise ValueError("skipped or failed attempt")
        if integer(row["dropped"]):
            raise ValueError("capture loss")
        if (not isinstance(row["environment"], dict) or not row["environment"].get("device")
                or not row["environment"].get("torch")):
            raise ValueError("missing environment identity")
        durations = row["step_ns"]
        if not isinstance(durations, list) or len(durations) != spec["steps"]:
            raise ValueError("missing steps")
        if sum(integer(n, 1) for n in durations) > integer(row["wall_ns"], 1):
            raise ValueError("inconsistent wall time")
    # The per-rank measurement includes the same final barrier, without subtracting cross-host timestamps.
    wall = max(integer(row["wall_ns"], 1) for row in rows)
    steps = [max(map(integer, values)) for values in zip(*(row["step_ns"] for row in rows))]
    tokens = spec["tokens"] * spec["steps"] * (1 if spec["strategy"] == "TP" else spec["world_size"])
    flops = tokens * 12 * spec["width"]**2
    peaks = spec.get("peak_flops_s")
    mfu = None
    if peaks is not None:
        if not spec.get("peak_source") or not isinstance(peaks, list) or len(peaks) != spec["world_size"]:
            raise ValueError("missing peak provenance")
        mfu = flops * 1e9 / (wall * sum(integer(n, 1) for n in peaks))
        if not 0 < mfu <= 1:
            raise ValueError("inconsistent MFU inputs")
    return dict(wall_ns=wall, tokens_per_second=tokens * 1e9 / wall, step_p99_ns=percentile(steps, .99),
                effective_tokens=tokens, model_flops=flops, mfu=mfu)


def compare(spec, rows):
    validate(len(spec["runs"]) // 2, spec["seed"], spec["world_size"], spec["steps"], spec["warmup"],
             spec["tokens"], spec["width"], spec["strategy"])
    attempts, pairs = {}, {}
    for run in spec["runs"]:
        rid, pair, mode = run["run_id"], run["pair_id"], run["mode"]
        if not pair or not rid or rid in attempts or mode in pairs.setdefault(pair, {}):
            raise ValueError("duplicate or missing attempt")
        attempts[rid] = run
        pairs[pair][mode] = rid
    if not pairs or len(pairs) > 256:
        raise ValueError("invalid pair count")
    ranks = {rid: {} for rid in attempts}
    for row in rows:
        rid = row["run_id"]
        if rid not in attempts or any(row.get(k) != v for k, v in attempts[rid].items()):
            raise ValueError("unregistered attempt")
        rank = integer(row["rank"])
        if rank >= spec["world_size"] or rank in ranks[rid]:
            raise ValueError("duplicate or foreign rank")
        ranks[rid][rank] = row
    results, failures = [], []
    reference = None
    for pair, modes in pairs.items():
        try:
            if set(modes) != {"baseline", "framework"} or len({attempts[r]["data_seed"] for r in modes.values()}) != 1:
                raise ValueError("unpaired workload")
            measurements = {}
            for mode, rid in modes.items():
                measurements[mode] = summarize_run(spec, list(ranks[rid].values()))
            environments = [tuple(canonical_digest(ranks[rid][rank]["environment"]) for rank in range(spec["world_size"]))
                            for rid in modes.values()]
            if environments[0] != environments[1] or (reference is not None and reference != environments[0]):
                raise ValueError("environment drift")
            reference = environments[0]
            base, observed = measurements["baseline"], measurements["framework"]
            results.append(dict(pair_id=pair, **measurements,
                           throughput_loss=1-observed["tokens_per_second"]/base["tokens_per_second"],
                           step_p99_growth=observed["step_p99_ns"]/base["step_p99_ns"]-1))
        except (KeyError, ValueError, TypeError, OverflowError, ZeroDivisionError) as error:
            failures.append(dict(pair_id=pair, reason=str(error)))

    def summary(name):
        samples = [entry[name] for entry in results]
        return dict(pairs=len(samples), mean=statistics.fmean(samples) if samples else None,
                    ci95=bootstrap(samples, spec["seed"]) if len(samples) >= 2 else None)

    loss, growth = summary("throughput_loss"), summary("step_p99_growth")
    status = "INSUFFICIENT"
    if len(results) >= 30 and not failures:
        status = "PASS" if loss["ci95"][1] <= .02 and growth["ci95"][1] <= .03 else "FAIL"
    return dict(registered=len(pairs), matched=len(results), pairs=results, failures=failures,
                throughput_loss=loss, step_p99_growth=growth, release_eligible=False,
                thresholds=dict(status=status, throughput_loss=.02, step_p99_growth=.03, min_pairs=30))


def facts_per_step(spec):
    count = integer(spec.get("microbatches", 1), 1)
    if (count > 64 or spec["tokens"] % count
            or len(spec["runs"]) * spec["world_size"] * spec["steps"] * count > 200000):
        raise ValueError("invalid microbatch dimensions or capture capacity")
    return 2 * count + 3 + int(count > 1)


def audit_capture(directory, spec, rows):
    def records(name, size):
        path = directory / (name + ".jsonl")
        if not path.is_file() or path.is_symlink() or path.stat().st_size > size:
            raise ValueError("missing or oversized capture")
        with path.open("rb") as stream:
            maximum = (1 << 20) if name == "truth" else 65536
            while line := stream.readline(maximum + 1):
                if len(line) > maximum:
                    raise ValueError("oversized capture record")
                yield json.loads(line)

    def registration(name):
        result = {}
        for item in records(name, 64 << 20):
            key = item["run_id"], integer(item["rank"])
            if key in result:
                raise ValueError("duplicate rank " + name)
            result[key] = item
        return result

    counts = {}
    coverage, truth = registration("coverage"), registration("truth")
    stride = facts_per_step(spec)
    microbatches = spec.get("microbatches", 1)
    steps = ("FORWARD", "BACKWARD") * microbatches
    if microbatches > 1:
        steps += ("GRADIENT_ACCUMULATION",)
    steps += ("OPTIMIZER", "STEP")
    expected = {(r["run_id"], r["rank"]): r for r in rows}
    for raw in records("events", 1 << 30):
        key = raw["run_id"], integer(raw["rank"])
        row = expected.get(key)
        if not row or row["mode"] != "framework":
            raise ValueError("unregistered capture")
        n = counts.get(key, 0)
        step, stage = divmod(n, stride)
        fact = raw["event"]
        if fact["job_id"] != key[0]:
            raise ValueError("foreign capture")
        if row["status"] == "OK" and not row["dropped"]:
            if stage == stride - 1:
                if fact.get("observation", {}).get("kind") != "STEP":
                    raise ValueError("missing step interval")
            else:
                phase = fact["workload_phase"]
                if "microbatches" in spec:
                    number = min(stage // 2, microbatches - 1)
                    prefix = f"r{key[1]}.s{step}."
                    if integer(phase["microbatch"]) != number or not phase["operation_id"].startswith(prefix):
                        raise ValueError("misbound microbatch")
                    if phase["phase"] == "GRADIENT_ACCUMULATION" and phase["required_operations"] != [
                            prefix + f"b{i}" for i in range(microbatches)]:
                        raise ValueError("missing gradient contributor")
                if (phase["rank"] != key[1] or phase["world_size"] != spec["world_size"]
                        or phase["parallel_mode"] != spec["strategy"] or phase["run_key"] != key[0]
                        or integer(phase["global_step"]) != step or phase["phase"] != steps[stage]
                        or phase["result"] != "SATISFIED"):
                    raise ValueError("misbound capture")
        counts[key] = n + 1
    for key, row in expected.items():
        if row["status"] != "OK":
            continue
        if (key not in coverage or key not in truth or not truth[key]["restored"]
                or counts.get(key, 0) != row["facts"] or coverage[key]["facts"] != row["facts"]
                or coverage[key]["dropped"] != row["dropped"] or coverage[key]["status"] != "OK"):
            raise ValueError("incomplete capture")
        if not row["dropped"] and row["facts"] != (spec["steps"] * stride if row["mode"] == "framework" else 0):
            raise ValueError("missing capture tail")
        expected_steps = (list(range(1, spec["steps"], 2))
                          if spec["delay_ms"] and key[1] in spec["delay_ranks"] else [])
        if ([entry["step"] for entry in truth[key]["injected"]] != expected_steps
                or truth[key]["requested_ms"] != spec["delay_ms"]
                or any(item["begin_ns"] >= item["end_ns"] for item in truth[key]["injected"])):
            raise ValueError("injection record mismatch")


def read_measurements(directory):
    def bounded(name, size):
        path = directory / name
        if not path.is_file() or path.is_symlink() or path.stat().st_size > size:
            raise ValueError("invalid paired artifact")
        return path.read_text(encoding="utf-8")

    spec = json.loads(bounded("manifest.json", 1 << 20))
    if spec["version"] != 1 or spec["precision"] != "fp32" or spec["model"] != "dense_linear_relu_linear_v1":
        raise ValueError("unsupported training contract")
    data = [json.loads(line) for line in bounded("timings.jsonl", 64 << 20).splitlines()]
    if any(item["plan_digest"] != canonical_digest(spec) for item in data):
        raise ValueError("modified training manifest")
    metrics = compare(spec, data)
    audit_capture(directory, spec, data)
    return spec, metrics


def report(directory):
    _, metrics = read_measurements(directory)
    for name in ("metrics.json", "report.md"):
        if (directory / name).is_symlink():
            raise ValueError("refusing report symlink")
    (directory / "metrics.json").write_text(json.dumps(metrics, indent=2, allow_nan=False) + "\n")
    lines = ["# Paired workload", "", f"Matched {metrics['matched']} of {metrics['registered']} independent pairs.",
             "Each duration uses rank-local monotonic time. MFU is omitted without a declared per-device peak.",
             "", "| Pair | Mode | Effective tokens/s | Step P99 (ms) | MFU |", "| --- | --- | ---: | ---: | ---: |"]
    for pair in metrics["pairs"]:
        for mode in ("baseline", "framework"):
            values = pair[mode]
            mfu = "unavailable" if values["mfu"] is None else f"{values['mfu']:.2%}"
            lines.append(f"| {pair['pair_id']} | {mode} | {values['tokens_per_second']:.1f} | "
                         f"{values['step_p99_ns']/1e6:.3f} | {mfu} |")
    lines += ["", "## Assessment", "", "```json", json.dumps({k: v for k, v in metrics.items() if k != "pairs"},
                                                                  indent=2), "```", ""]
    (directory / "report.md").write_text("\n".join(lines), encoding="utf-8")
    return metrics


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    try:
        outcome = report(args.output)
    except (OSError, TypeError, KeyError, ValueError) as error:
        parser.error(str(error))
    print(json.dumps(outcome["thresholds"]))
    raise SystemExit(int(bool(outcome["failures"]) or outcome["thresholds"]["status"] == "FAIL"))
