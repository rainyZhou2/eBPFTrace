# SPDX-License-Identifier: Apache-2.0
"""Run preregistered, isolated application faults with independent restoration checks."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import random
import signal
import subprocess
import sys
import tempfile
import time


CASES = {
    "training": ("control", "dataloader", "compute", "checkpoint_sync", "checkpoint_async", "tied", "multi"),
    "inference": ("control", "queue", "prefill", "decode", "kv_transfer", "preempt", "speculative"),
    "storage": ("control", "slow_target", "bypass", "metadata", "ec_quorum", "retry"),
}
MODES = ("off", "host", "baseline", "targeted", "framework")
MAX_RESULT = 1 << 20


def plan(*, seed, repetitions, families, modes, delay_ms):
    if (type(seed) is not int or not 0 <= seed < 1 << 32 or type(repetitions) is not int
            or not 1 <= repetitions <= 100 or type(delay_ms) is not int or not 1 <= delay_ms <= 2000
            or not families or not modes or len(set(families)) != len(families) or len(set(modes)) != len(modes)
            or not set(families) <= CASES.keys() or not set(modes) <= set(MODES)):
        raise ValueError("invalid fault matrix dimensions")
    rng = random.Random(seed)
    rows = []
    for repeat in range(repetitions):
        for family in families:
            for case in CASES[family]:
                workload_seed = rng.randrange(1 << 31)
                for mode in modes:
                    rows.append(dict(id="%032x" % rng.getrandbits(128), family=family, case=case, mode=mode,
                                     repeat=repeat, workload_seed=workload_seed, seed=seed,
                                     delay_ms=0 if case == "control" else delay_ms))
    rng.shuffle(rows)
    return rows


def verify(trial, result):
    json.dumps(result, allow_nan=False)
    if (result["id"] != trial["id"] or result["restored"] is not True or result["mode"] != trial["mode"]
            or not isinstance(result["before"], dict) or not result["before"] or result["before"] != result["after"]
            or result["case"] != trial["case"] or result["family"] != trial["family"]):
        raise ValueError("mismatched trial or missing restoration proof")
    points = [result[name] for name in ("start_ns", "completion_ns", "restored_ns")]
    if (any(type(v) is not int or not 0 < v < (1 << 63) for v in points)
            or not points[0] < points[1] <= points[2]):
        raise ValueError("invalid trial timing")
    spans = result["injected"]
    expected = 2 if trial["case"] in ("multi", "tied") else int(bool(trial["delay_ms"]))
    if not isinstance(spans, list) or len(spans) != expected:
        raise ValueError("missing or unexpected injection")
    stages = {"tied": {"worker-0", "worker-1"}, "multi": {"dataloader", "compute"}, "control": set()}
    if {item["stage"] for item in spans} != stages.get(trial["case"], {trial["case"]}):
        raise ValueError("unregistered injection stage")
    for item in spans:
        start, end = item["begin_ns"], item["end_ns"]
        if (type(start) is not int or type(end) is not int or not points[0] <= start < end <= points[2]
                or end - start < trial["delay_ms"] * 1_000_000 or not item["stage"]):
            raise ValueError("invalid measured injection")
    if not isinstance(result["observations"], dict) or not result["observations"]:
        raise ValueError("missing independent observations")


def _sync_file(path, payload):
    with path.open("xb") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    if path.read_bytes() != payload:
        raise OSError("temporary data mismatch")


def _local(trial):
    family, case = trial["family"], trial["case"]
    if (family not in CASES or case not in CASES[family] or trial["mode"] != "off"
            or type(trial["delay_ms"]) is not int or not 0 <= trial["delay_ms"] <= 2000
            or (case == "control") != (trial["delay_ms"] == 0)):
        raise ValueError("invalid local trial")
    injected, observations = [], {}
    work = Path.cwd()
    before = dict(files=sorted(x.name for x in work.iterdir()), delay_ms=0)
    if family != "storage":
        import torch
        torch.set_num_threads(1)
        torch.manual_seed(trial["workload_seed"])
        x = torch.randn(2, 32, 16)
        model = torch.nn.Linear(16, 16)
        observations["torch"] = str(torch.__version__)

    def delay(stage):
        begin = time.monotonic_ns()
        time.sleep(trial["delay_ms"] / 1000)
        return dict(stage=stage, begin_ns=begin, end_ns=time.monotonic_ns())

    def cause(stage):
        if case == stage or (case == "multi" and stage in ("compute", "dataloader")):
            injected.append(delay(stage))

    with tempfile.TemporaryDirectory(dir=work) as private, ThreadPoolExecutor(max_workers=2) as workers:
        root = Path(private)
        pending = []
        start = time.monotonic_ns()
        if family == "storage":
            payload = random.Random(trial["workload_seed"]).randbytes(8192)
            cause("metadata")
            if case in ("bypass", "ec_quorum"):
                def delayed_replica():
                    entry = delay(case)
                    replica = (bytes(a ^ b for a, b in zip(payload[:4096], payload[4096:]))
                               if case == "ec_quorum" else payload)
                    _sync_file(root / "late", replica)
                    return entry
                pending.append(workers.submit(delayed_replica))
            if case == "retry":
                try:
                    (root / "unavailable").read_bytes()
                except FileNotFoundError:
                    cause("retry")
            cause("slow_target")
            if case == "ec_quorum":
                # Independent data stripes suffice for the 2-of-3 completion, parity may lag.
                for i in range(2):
                    _sync_file(root / str(i), payload[i * 4096:(i + 1) * 4096])
            else:
                _sync_file(root / "replica", payload)
            observations.update(bytes=len(payload), payload_digest=hashlib.sha256(payload).hexdigest())
        elif family == "training":
            cause("dataloader")
            inputs = x.clone()
            if case == "tied":
                futures = [workers.submit(delay, f"worker-{i}") for i in range(2)]
                injected.extend(f.result() for f in futures)
            cause("compute")
            loss = model(inputs).square().mean()
            loss.backward()
            with torch.no_grad():
                for param in model.parameters():
                    param.add_(param.grad, alpha=-.01)
            if case.startswith("checkpoint_"):
                snapshot = model.state_dict()
                def checkpoint():
                    entry = delay(case)
                    torch.save(snapshot, root / "checkpoint.pt")
                    return entry
                if case == "checkpoint_async":
                    pending.append(workers.submit(checkpoint))
                else:
                    injected.append(checkpoint())
            observations["loss"] = float(loss.detach())
        else:
            with torch.inference_mode():
                cause("queue")
                cause("prefill")
                keys = model(x)
                first = time.monotonic_ns()
                cause("kv_transfer")
                cache = keys.clone()
                cause("preempt")
                cause("decode")
                first_query = keys[:, -1:, :]
                cause("speculative")
                output = torch.nn.functional.scaled_dot_product_attention(first_query, cache, cache)
                observations.update(first_output_ns=first, output_elements=output.numel(),
                                    last_output_ns=time.monotonic_ns())
        completion = time.monotonic_ns()
        injected.extend(f.result() for f in pending)
    after = dict(files=sorted(x.name for x in work.iterdir()), delay_ms=0)
    return dict(**trial, start_ns=start, completion_ns=completion, restored_ns=time.monotonic_ns(),
                before=before, after=after, restored=before == after, injected=injected, observations=observations)


def _execute(trial, command, timeout):
    with tempfile.TemporaryDirectory() as work, tempfile.TemporaryFile() as output:
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=output, stderr=subprocess.DEVNULL,
                              cwd=work, start_new_session=True) as child:
            try:
                child.communicate(json.dumps(trial).encode(), timeout=timeout)
            except BaseException:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                child.wait(timeout=5)
                raise
        if child.returncode == 77:
            return dict(status="SKIPPED", reason="runner_unavailable")
        if child.returncode:
            return dict(status="FAILED", reason=f"runner_exit_{child.returncode}")
        output.seek(0)
        raw = output.read(MAX_RESULT + 1)
        if len(raw) > MAX_RESULT:
            raise ValueError("oversized evidence")
        result = json.loads(raw)
        verify(trial, result)
        return dict(status="OK", result=result)


def run(output, trials, *, timeout, local=False, runner=None):
    if (type(timeout) is not int or not 1 <= timeout <= 3600 or (local and runner)
            or not trials or len(trials) > 10000 or len({t["id"] for t in trials}) != len(trials)):
        raise ValueError("invalid execution contract")
    command = [sys.executable, str(Path(__file__).resolve()), "--child"] if local else None
    if runner:
        runner = Path(runner).resolve(strict=True)
        if not runner.is_file() or not os.access(runner, os.X_OK):
            raise ValueError("invalid isolated runner")
        command = [str(runner)]
    output.mkdir(mode=0o700)
    manifest = dict(version=1, trials=trials, timeout_s=timeout, backend="cpu_local" if local else "isolated_runner")
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    report = dict(registered=len(trials), ok=0, failed=0, skipped=0, release_eligible=False)
    recovery_required = False
    with (output / "results.jsonl").open("x", encoding="utf-8") as stream:
        for trial in trials:
            if recovery_required:
                row = dict(status="SKIPPED", reason="prior_restoration_unverified")
            elif not command or (local and trial["mode"] != "off"):
                row = dict(status="SKIPPED", reason="isolated_runner_required")
            else:
                try:
                    row = _execute(trial, command, timeout)
                except (OSError, ValueError, KeyError, TypeError, RecursionError, subprocess.SubprocessError) as error:
                    row = dict(status="FAILED", reason=type(error).__name__, restored=False)
            if row["status"] == "FAILED" and runner:
                recovery_required = True
            report[row["status"].lower()] += 1
            print(json.dumps(dict(id=trial["id"], **row), allow_nan=False), file=stream, flush=True)
    (output / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


def main():
    if sys.argv[1:] == ["--child"]:
        trial = json.loads(sys.stdin.buffer.read(4096))
        try:
            print(json.dumps(_local(trial), allow_nan=False))
        except ImportError:
            return 77
        return 0
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--families", choices=tuple(CASES), nargs="+", default=tuple(CASES))
    cli.add_argument("--modes", choices=MODES, nargs="+", default=MODES)
    cli.add_argument("--seed", type=int, default=71)
    cli.add_argument("--repetitions", type=int, default=1)
    cli.add_argument("--timeout", type=int, default=60)
    cli.add_argument("--delay-ms", type=int, default=10)
    target = cli.add_mutually_exclusive_group()
    target.add_argument("--local", action="store_true")
    target.add_argument("--isolated-runner", type=Path)
    args = cli.parse_args()
    trials = plan(seed=args.seed, repetitions=args.repetitions, families=args.families, modes=args.modes,
                  delay_ms=args.delay_ms)
    result = run(args.output, trials, timeout=args.timeout, local=args.local, runner=args.isolated_runner)
    print(json.dumps(result))
    return 1 if result["failed"] else 77 if result["skipped"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
