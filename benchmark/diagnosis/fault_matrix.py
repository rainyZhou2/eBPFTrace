# SPDX-License-Identifier: Apache-2.0
"""Run preregistered, isolated application faults with independent restoration checks."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import random
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time

if __package__:
    from .bounded import execute
    from .fault_reference import CASES as TIER_CASES, PROFILES, verdict
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from bounded import execute
    from fault_reference import CASES as TIER_CASES, PROFILES, verdict

LEGACY = {
    "training": ("control", "dataloader", "compute", "checkpoint_sync", "checkpoint_async", "tied", "multi"),
    "inference": ("control", "queue", "prefill", "decode", "kv_transfer", "preempt", "speculative"),
    "storage": ("control", "slow_target", "bypass", "metadata", "ec_quorum", "retry"),
}
CASES = {**LEGACY, **TIER_CASES}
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
            for profile in PROFILES.get(family, (None,)):
                for case in CASES[family]:
                    workload_seed = rng.randrange(1 << 31)
                    for mode in modes:
                        row = dict(id="%032x" % rng.getrandbits(128), family=family, case=case, mode=mode,
                                   repeat=repeat, workload_seed=workload_seed, seed=seed,
                                   delay_ms=0 if case == "control" else delay_ms)
                        if profile:
                            row.update(profile=profile, warmup=1, measure=1)
                        rows.append(row)
    rng.shuffle(rows)
    return rows


def verify(trial, result):
    json.dumps(result, allow_nan=False)
    if (result["id"] != trial["id"] or result["restored"] is not True or result["mode"] != trial["mode"]
            or not isinstance(result["before"], dict) or not result["before"] or result["before"] != result["after"]
            or result["case"] != trial["case"] or result["family"] != trial["family"]):
        raise ValueError("mismatched trial or missing restoration proof")
    if trial["family"] in PROFILES and any(result.get(key) != val for key, val in trial.items()):
        raise ValueError("mismatched registered workload")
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
        if trial["case"] not in ("checkpoint_async", "bypass", "ec_quorum") and end > points[1]:
            raise ValueError("injection after operation completion")
    if not isinstance(result["observations"], dict) or not result["observations"]:
        raise ValueError("missing independent observations")


def _sync_file(path, payload):
    with path.open("xb") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    if path.read_bytes() != payload:
        raise OSError("temporary data mismatch")


def _parallel(trial, workers, delay, injected):
    case = trial["case"]
    ranks = int(trial["profile"][-1]) if trial["family"] == "T0" else 2
    barrier = threading.Barrier(ranks, timeout=8)

    def rank_work(rank):
        start = time.monotonic_ns()
        spans = []
        barrier.wait()
        if case == "tied":
            spans.append(delay(f"worker-{rank}"))
        elif rank == ranks - 1 and case != "control":
            spans.extend(delay(name) for name in (("dataloader", "compute") if case == "multi" else (case,)))
        width = 12
        matrix = [[(rank + i + j) % 7 for j in range(width)] for i in range(width)]
        columns = list(zip(*matrix))
        def product():
            return sum(sum(a * b for a, b in zip(row, col)) for row in matrix for col in columns)
        repetitions = 2 if case == "graph_replay" or (case == "data_skew" and rank == 0) else 1
        checksum = sum(product() for _ in range(repetitions))
        return dict(rank=rank, begin_ns=start, end_ns=time.monotonic_ns(), checksum=checksum), spans

    operations = []
    for row, spans in workers.map(rank_work, range(ranks)):
        injected.extend(spans)
        operations.append(row)
    return dict(operations=operations, participants=ranks, reduction=sum(row["checksum"] for row in operations))


def _transfer(trial, workers, delay, injected):
    case = trial["case"]
    payload = random.Random(trial["workload_seed"]).randbytes(512)
    sender, receiver = socket.socketpair()
    with sender, receiver:
        sender.settimeout(5)
        receiver.settimeout(5)

        def send():
            if case in ("slow_sender", "one_way"):
                injected.append(delay(case))
            stamp = time.monotonic_ns()
            sender.sendall(payload)
            sender.shutdown(socket.SHUT_WR)
            return stamp

        sent = workers.submit(send)
        received = bytearray()
        while len(received) < len(payload):
            part = receiver.recv(len(payload) - len(received))
            if not part:
                raise OSError("short local transfer")
            received.extend(part)
        delivered = time.monotonic_ns()
        if case == "slow_consumer":
            injected.append(delay(case))
        if received != payload:
            raise OSError("local transfer corruption")
        consumed = time.monotonic_ns()
        if case == "recovery":
            injected.append(delay(case))
            receiver.sendall(b"1")
            if sender.recv(1) != b"1":
                raise OSError("lost acknowledgement")
        return dict(transport="socketpair", operations=[dict(send_ns=sent.result(), delivered_ns=delivered,
                                                            consumed_ns=consumed, size=len(payload))])


def _local(trial):
    family, case = trial["family"], trial["case"]
    if (family not in CASES or case not in CASES[family] or trial["mode"] != "off"
            or type(trial["delay_ms"]) is not int or not 0 <= trial["delay_ms"] <= 2000
            or (case == "control") != (trial["delay_ms"] == 0)):
        raise ValueError("invalid local trial")
    injected, observations = [], dict(operation_id=trial["id"])
    family = {"T2": "training", "T4": "inference", "T5": "storage"}.get(family, family)
    work = Path.cwd()
    before = dict(files=sorted(x.name for x in work.iterdir()), delay_ms=0)
    if family in ("training", "inference"):
        import torch
        torch.set_num_threads(1)
        torch.manual_seed(trial["workload_seed"])
        length = {"long_input": 128, "short_input": 4}.get(case, 32)
        x = torch.randn(2, length, 16)
        model = torch.nn.Linear(16, 16)
        observations["torch"] = str(torch.__version__)

    def delay(stage):
        begin = time.monotonic_ns()
        time.sleep(trial["delay_ms"] / 1000)
        return dict(stage=stage, begin_ns=begin, end_ns=time.monotonic_ns())

    def cause(stage):
        if case == stage or (case == "multi" and stage in ("compute", "dataloader")):
            injected.append(delay(stage))

    capacity = int(trial["profile"][-1]) if family == "T0" else 2
    with tempfile.TemporaryDirectory(dir=work) as private, ThreadPoolExecutor(max_workers=capacity) as workers:
        root = Path(private)
        pending = []
        start = time.monotonic_ns()
        if family in ("T0", "T3"):
            observations.update(_parallel(trial, workers, delay, injected))
        elif family == "T1":
            observations.update(_transfer(trial, workers, delay, injected))
        elif family == "storage":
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
            cause("cpu_quota")
            cause("memory_reclaim")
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
                if case in ("long_input", "short_input", "prefix_hit", "prefix_miss", "mixed_batch"):
                    cause(case)
                if case == "prefix_hit":
                    x[1, :length // 2] = x[0, :length // 2]
                cause("prefill")
                keys = model(x) if case != "mixed_batch" else torch.cat((model(x[0, :4]), model(x[1]))).unsqueeze(0)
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
        observations.setdefault("operations", [dict(begin_ns=start, end_ns=completion, workload=family)])
        injected.extend(f.result() for f in pending)
    after = dict(files=sorted(x.name for x in work.iterdir()), delay_ms=0)
    return dict(**trial, start_ns=start, completion_ns=completion, restored_ns=time.monotonic_ns(),
                before=before, after=after, restored=before == after, injected=injected, observations=observations)


def _execute(trial, command, timeout, local, observer):
    deadline = time.monotonic() + timeout
    runner_env = {k: v for k, v in os.environ.items() if not k.startswith("ETRACE_REFERENCE_")}
    code, raw = execute(command, json.dumps(trial).encode(), timeout, MAX_RESULT, env=runner_env)
    if code == 77:
        return dict(status="SKIPPED", reason="runner_unavailable")
    if code:
        return dict(status="FAILED", reason=f"runner_exit_{code}")
    result = json.loads(raw)
    verify(trial, result)
    row = dict(status="OK", result=result, verdict="LOCAL_ONLY" if local else "UNVERIFIED")
    if not local and trial["family"] in PROFILES:
        try:
            query = {k: trial[k] for k in ("id", "attempt")}
            code, raw = execute([str(observer)], json.dumps(query).encode(), deadline - time.monotonic(), MAX_RESULT)
            if code:
                raise ValueError("reference reader unavailable")
            evidence = json.loads(raw)
            json.dumps(evidence, allow_nan=False)
            row["evidence"] = evidence
            row["verdict"] = verdict(trial, result, evidence)
        except (OSError, ValueError, KeyError, TypeError, RecursionError, subprocess.SubprocessError) as error:
            row.update(status="FAILED", reason=type(error).__name__, verdict="REFERENCE_REJECTED")
    return row


def run(output, trials, *, timeout, local=False, runner=None, observer=None, builtin=False, fixture=None, allocation=None):
    if (type(timeout) is not int or not 1 <= timeout <= 3600 or sum(map(bool, (local, runner, builtin))) > 1
            or (fixture and allocation) or ((fixture or allocation) and not builtin)
            or (builtin and any(t["family"] not in PROFILES for t in trials))
            or not trials or len(trials) > 10000 or len({t["id"] for t in trials}) != len(trials)):
        raise ValueError("invalid execution contract")
    command = [sys.executable, str(Path(__file__).resolve()), "--child"] if local else None
    if builtin:
        command = [sys.executable, str(Path(__file__).resolve().with_name("isolated.py"))]
        if fixture:
            command.extend(["--fixture", str(Path(fixture).absolute())])
        if allocation:
            command.extend(["--allocation", str(Path(allocation).absolute()), "--timeout", str(timeout)])
    if observer:
        observer = Path(observer).resolve(strict=True)
        if (not observer.is_file() or not os.access(observer, os.X_OK) or not (runner or builtin)
                or observer.samefile(runner or command[1])):
            raise ValueError("invalid independent observer")
    if runner:
        runner = Path(runner).resolve(strict=True)
        if not runner.is_file() or not os.access(runner, os.X_OK):
            raise ValueError("invalid isolated runner")
        command = [str(runner)]
    output.mkdir(mode=0o700)
    trials = [dict(t, attempt=secrets.token_hex(16)) if t["family"] in PROFILES else t for t in trials]
    backend = "cpu_local" if local else "builtin" if builtin else "isolated_runner"
    manifest = dict(version=2, trials=trials, timeout_s=timeout, backend=backend)
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    report = dict(registered=len(trials), ok=0, failed=0, skipped=0, reference_matches=0,
                  by_profile={}, release_eligible=False)
    recovery_required = False
    with (output / "results.jsonl").open("x", encoding="utf-8") as stream:
        for trial in trials:
            if recovery_required:
                row = dict(status="SKIPPED", reason="prior_restoration_unverified")
            elif not command or (local and trial["mode"] != "off"):
                row = dict(status="SKIPPED", reason="isolated_runner_required")
            elif not local and trial["family"] in PROFILES and not observer:
                row = dict(status="SKIPPED", reason="independent_observer_required")
            else:
                try:
                    row = _execute(trial, command, timeout, local, observer)
                except (OSError, ValueError, KeyError, TypeError, RecursionError, subprocess.SubprocessError) as error:
                    row = dict(status="FAILED", reason=type(error).__name__, restored=False)
            if row["status"] == "FAILED" and not local:
                recovery_required = True
            report[row["status"].lower()] += 1
            row.setdefault("verdict", "UNVERIFIED")
            report["reference_matches"] += int(row["verdict"] == "REFERENCE_MATCH")
            key = "/".join((trial["family"], trial.get("profile", "cpu"), trial["mode"]))
            stats = report["by_profile"].setdefault(key, dict(ok=0, failed=0, skipped=0))
            stats[row["status"].lower()] += 1
            print(json.dumps(dict(id=trial["id"], **row), allow_nan=False), file=stream, flush=True)
    (output / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


def main():
    if sys.argv[1:] == ["--child"]:
        trial = json.loads(sys.stdin.buffer.read(4096))
        try:
            if trial["family"] in PROFILES:
                warmup = _local(dict(trial, case="control", delay_ms=0))
                if not warmup["restored"]:
                    raise RuntimeError("warmup restoration failed")
            print(json.dumps(_local(trial), allow_nan=False))
        except ImportError:
            return 77
        return 0
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--families", "--tiers", choices=tuple(CASES), nargs="+")
    cli.add_argument("--observer", type=Path)
    resources = cli.add_mutually_exclusive_group()
    resources.add_argument("--fixture", type=Path)
    resources.add_argument("--allocation", type=Path)
    cli.add_argument("--modes", choices=MODES, nargs="+", default=MODES)
    cli.add_argument("--seed", type=int, default=71)
    cli.add_argument("--repetitions", type=int, default=1)
    cli.add_argument("--timeout", type=int, default=60)
    cli.add_argument("--delay-ms", type=int, default=10)
    target = cli.add_mutually_exclusive_group()
    target.add_argument("--local", action="store_true")
    target.add_argument("--builtin", action="store_true")
    target.add_argument("--isolated-runner", type=Path)
    args = cli.parse_args()
    families = args.families or tuple(PROFILES if args.builtin else LEGACY)
    trials = plan(seed=args.seed, repetitions=args.repetitions, families=families, modes=args.modes,
                  delay_ms=args.delay_ms)
    result = run(args.output, trials, timeout=args.timeout, local=args.local, runner=args.isolated_runner,
                 observer=args.observer, builtin=args.builtin, fixture=args.fixture, allocation=args.allocation)
    print(json.dumps(result))
    return 1 if result["failed"] else 77 if result["skipped"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
