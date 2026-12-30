"""Generate a blind CPU replay matrix and run the production solver on individual windows."""
import argparse
import base64
import json
import os
from pathlib import Path
import platform
import random
import subprocess
import time

from bounded import execute
import score

MS = 1_000_000
MATRIX = {
    "scheduler": ("delayed", "unrelated", "reused"),
    "mutex": ("handoff", "reused", "missing", "control"),
    "quota": ("throttled", "unrelated"),
    "service": ("parallel", "tied", "missing", "control"),
}


def stamp(ms):
    return dict(domain="monotonic", raw_ns=ms * MS, normalized_ns=ms * MS,
                calibration_epoch=1, uncertainty_ns=0)


def resource(kind, key, generation=1):
    return dict(kind=kind, opaque_id=base64.b64encode(key.encode()).decode('ascii'), generation=generation, scope="host")


def event(source, start, **fields):
    return dict(id=dict(source_instance=source, sequence=1), schema_version=1, job_id="cpu",
                host_id="host", provider="benchmark", stamp=stamp(start),
                point_predecessors_complete=True, **fields)


def service(source, start, end, kind="RESOURCE_SERVICE", **fields):
    return event(source, start, execution=dict(kind=kind, end=stamp(end), predecessors_complete=True), **fields)


def fixture(family, variant, rng):
    labels, roots, events = [], [], []
    level = "SEMANTIC"
    if family == "scheduler":
        events.append(service("a", 10, 40, "CPU_RUNNABLE", actor=resource("thread", "t")))
        actor = resource("thread", "other" if variant == "unrelated" else "t", 2 if variant == "reused" else 1)
        target = service("b", 40, 60, "CPU_EXECUTION", actor=actor)
        if variant == "delayed":
            labels, roots = ["a#1>b#1:THREAD_ORDER"], ["a#1"]
    elif family == "mutex":
        def action(name, t, operation, generation):
            sync = dict(action=operation, outcome="SATISFIED")
            if variant != "control":
                sync["matched_operation"] = "operation"
            return event(name, t, actor=resource("thread", name),
                         resources=[resource("lock", "mutex", generation)], synchronization=sync)
        if variant in ("handoff", "reused"):
            events.append(action("a", 30, "RELEASE", 2 if variant == "reused" else 1))
        target = action("b", 40, "ACQUIRE", 1)
        if variant == "handoff":
            labels = ["a#1>b#1:LOCK_RELEASE"]
    elif family == "quota":
        def pool(group):
            return [resource("cpu", "2"), resource("cgroup_cpu", group),
                    resource("cfs_rq_throttle", group + ":2", 30 * MS)]
        events.append(service("a", 30, 50, resources=pool("12")))
        target = service("b", 20, 60, "CPU_RUNNABLE", actor=resource("thread", "worker"),
                         resources=pool("12" if variant == "throttled" else "13"))
        if variant == "throttled":
            labels = ["a#1>b#1:verified_cfs_rq_overlap"]
            level = "OBSERVED"
    else:
        fence = resource("execution_fence", "barrier")
        target = service("b", 60, 80, resources=[fence], dependencies=[])
        if variant != "control":
            for name, end in (("a", 60), ("c", 60 if variant == "tied" else 45)):
                parent = service(name, 1, end, resources=[fence])
                target["dependencies"].append(dict(relation="EXECUTION_ORDER", resource=fence,
                                                    prerequisite=parent["id"]))
                if variant == "missing" and name == "a":
                    continue
                events.append(parent)
                labels.append(name + "#1>b#1:EXECUTION_ORDER")
                if end == 60:
                    roots.append(name + "#1")
    events.extend([target, service("d", 1, 90, "CPU_EXECUTION", actor=resource("thread", "noise"))])
    rng.shuffle(events)
    window = dict(tenant="benchmark", job_id="cpu", revision=1, begin_ns=1, end_ns=100 * MS,
                  target=target["id"], events=events)
    truth = dict(family=family, variant=variant, labels=labels, roots=roots, level=level,
                 negative=not labels, identifiable=variant != "missing" and (family, variant) != ("mutex", "reused"),
                 affected_ranks=None, measured_delta_ns=None, noise_ns=0, transport="local", revision=1,
                 time_ns=target["stamp"]["raw_ns"], duration_ns=target["stamp"]["raw_ns"] - MS,
                 injection="fixture", restored=True)
    return truth, window


def write_rows(path, rows):
    with path.open("x", encoding="utf-8") as stream:
        for row in rows:
            print(json.dumps(row, sort_keys=True, allow_nan=False), file=stream)


def prepare(output, seed):
    rng = random.Random(seed)
    output.mkdir(mode=0o700)
    matrix = [(family, variant) for family, variants in MATRIX.items() for variant in variants]
    rng.shuffle(matrix)
    truths, inputs, coverage = [], [], []
    for family, variant in matrix:
        truth, window = fixture(family, variant, rng)
        key = dict(run_id="%032x" % rng.getrandbits(128), operation_id="%032x" % rng.getrandbits(128))
        truths.append(dict(**key, **truth))
        inputs.append(dict(**key, window=window))
        coverage.append(dict(**key, transport="local", uncertainty_ns=0,
                             dropped=int(variant == "missing"), sampling="full", trigger="manual",
                             rollback="fixture_only", count=len(window["events"])))
    write_rows(output / "truth.jsonl", truths)
    write_rows(output / "events.jsonl", inputs)
    write_rows(output / "coverage.jsonl", coverage)
    revision = subprocess.run(["git", "rev-parse", "HEAD"], cwd=Path(__file__).resolve().parent,
                              capture_output=True, timeout=5, text=True)
    manifest = dict(version=1, source="cpu_fixture", seed=seed, git_sha=revision.stdout.strip() or None,
                    image_digest=os.environ.get("ETRACE_IMAGE_DIGEST"), hardware=platform.machine(),
                    topology="local", libraries=dict(python=platform.python_version()),
                    run_ids=[row["run_id"] for row in truths], sampling="full", clock="monotonic",
                    match=["run_id", "operation_id", "revision"], time_tolerance_ns=0,
                    threshold_ns=30 * MS, exclusions=[], hardware_validation="SKIPPED",
                    config=dict(matrix="cpu-v1", repetitions=1, isolated_subprocess=True),
                    inputs={name: score.digest(output / (name + ".jsonl")) for name in ("truth", "events", "coverage")})
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


def replay(output, binary, partition_shards=0):
    binary = binary.resolve(strict=True)
    command = [str(binary), "causality-replay", "--json"]
    if partition_shards:
        if not 1 <= partition_shards <= 512:
            raise ValueError("invalid partition count")
        command.extend(["--partition-shadow", str(partition_shards)])
    results, simulations = [], []
    for row in score.read_rows(output / "events.jsonl"):
        window = row["window"]
        target = next(event for event in window["events"] if event["id"] == window["target"])
        key = dict(run_id=row["run_id"], operation_id=row["operation_id"], revision=window["revision"],
                   time_ns=target["stamp"]["raw_ns"])
        result = dict(**key)
        start = time.monotonic_ns()
        try:
            diagnostics = bytearray()
            code, output_bytes = execute(command, json.dumps(window).encode(), 10, 8 << 20,
                                         env={"PATH": os.defpath}, diagnostics=diagnostics)
            marker = f"partition_shadow=equivalent shards={partition_shards} ".encode()
            if code:
                result["error"] = "solver_exit_%d" % code
            elif partition_shards and not any(line.startswith(marker) for line in diagnostics.splitlines()):
                result["error"] = "partition_check_missing"
            else:
                result["report"] = json.loads(output_bytes)
        except (subprocess.TimeoutExpired, OSError, ValueError, RecursionError) as error:
            result["error"] = type(error).__name__
        result["elapsed_ns"] = time.monotonic_ns() - start
        results.append(result)
        simulations.append(dict(**key, status="not_requested"))
    write_rows(output / "diagnoses.jsonl", results)
    write_rows(output / "simulations.jsonl", simulations)
    execution = dict(solver_sha256=score.digest(binary), events_digest=score.digest(output / "events.jsonl"),
                     solver_failures=[row["run_id"] for row in results if "error" in row])
    if partition_shards:
        execution["partition_shards"] = partition_shards
    with (output / "execution.json").open("x", encoding="utf-8") as stream:
        print(json.dumps(execution, indent=2), file=stream)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--solver", type=Path)
    parser.add_argument("--phase", choices=["prepare", "replay", "all"], default="all")
    parser.add_argument("--partition-shards", type=int, default=0)
    parser.add_argument("--seed", type=int, default=20261227)
    args = parser.parse_args()
    if args.phase != "prepare" and not args.solver:
        parser.error("--solver required for replay")
    try:
        if args.phase != "replay":
            prepare(args.output, args.seed)
        if args.phase == "prepare":
            return 0
        replay(args.output, args.solver, args.partition_shards)
        if args.phase == "replay":
            return 0
        metrics = score.evaluate(args.output)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        parser.error(str(error))
    print(json.dumps(metrics["overall"], sort_keys=True))
    return int(bool(metrics["failures"]))


if __name__ == "__main__":
    raise SystemExit(main())
