"""Paired GPU overhead and isolated adversarial runs, outside profiler sessions."""

import argparse
import contextlib
import json
import os
import random
import statistics
import subprocess as sp
import time
from pathlib import Path

ROOT = Path.cwd()


def command(device, mode, core, folder, *, reference=None):
    rt = ROOT / "rt"
    runner = [
        str(rt / "ld-linux-x86-64.so.2"),
        "--library-path",
        str(rt) + ":" + os.environ["LD_LIBRARY_PATH"],
        "/usr/bin/python3",
    ]
    env = dict(
        os.environ, CUDA_VISIBLE_DEVICES=device, TEST_JOB="gpuab", PYTHONPATH=str(ROOT / "sdk/framework")
    )
    program = [str(ROOT / "gpu.py"), mode]
    if mode == "stress":
        program.append("--until-eof")
    if reference is not None:
        program = [str(ROOT / "reference.py"), reference, mode]
    folder.mkdir(mode=0o700)
    with (folder / "steps.jsonl").open("xb") as rows, (folder / "session.log").open("xb") as log:
        return sp.Popen(
            ["taskset", "-c", str(core), *runner, "-B", *program],
            env=env,
            stdin=sp.PIPE if mode == "stress" else None,
            cwd=folder,
            stdout=rows,
            stderr=log,
        )


@contextlib.contextmanager
def perturbation(kind, uuids, path):
    start = time.time_ns()
    tasks = []
    try:
        if kind == "runqueue":
            for _ in range(4):
                tasks.append(
                    sp.Popen(["taskset", "-c", "4", "python3", "-c", "for i in range(30000000): v=i*i"])
                )
        elif kind in ("shared", "peer", "distant"):
            card = {"shared": 0, "peer": 1, "distant": 4}[kind]
            tasks.append(command(uuids[card], "stress", 36 if card == 4 else 5, path / "background"))
            for _ in range(300):
                if (path / "background" / "steps.jsonl").stat().st_size > 0:
                    break
                time.sleep(0.01)
            else:
                raise TimeoutError("background startup")
        if tasks:
            time.sleep(0.03)
            if any(p.poll() is not None for p in tasks):
                raise RuntimeError("early completion")
        yield start
    finally:
        observation = time.time_ns()
        active = [p.poll() is None for p in tasks]
        for p in tasks:
            if p.stdin is not None:
                p.stdin.close()
            if kind == "runqueue" and p.poll() is None:
                p.terminate()
            try:
                rc = p.wait(timeout=8)
            except sp.TimeoutExpired:
                p.kill()
                p.wait(timeout=4)
                raise
            if rc and kind != "runqueue":
                raise RuntimeError("background failure")
        (path / "inject.json").write_text(
            json.dumps(
                dict(
                    kind=kind,
                    start=start,
                    observed=observation,
                    end=time.time_ns(),
                    active_at_end=active,
                    pids=[p.pid for p in tasks],
                )
            )
        )


def run(reference=None, *, timing_only=False):
    instrumented = "timing" if timing_only else "trace"
    root = ROOT / ("timing" if timing_only else "trials" if reference is None else f"ref{reference}")
    root.mkdir(mode=0o700)

    def smi(q):
        return sp.check_output(
            ["nvidia-smi", "--query-" + q, "--format=csv,noheader"], text=True, timeout=5
        ).splitlines()

    if smi("compute-apps=pid"):
        raise RuntimeError("occupied")
    ids = smi("gpu=uuid")
    pairs = [["control", instrumented], [instrumented, "control"]] * 6
    random.Random(3701).shuffle(pairs)
    (root / "schedule.json").write_text(json.dumps(pairs))
    extra = [["control", "runqueue", "shared", "peer", "distant", "control"]] if reference is None else []
    for i, modes in enumerate(pairs + extra):
        for j, mode in enumerate(modes):
            path = root / f"{i}-{j}-{mode}"
            path.mkdir()
            with perturbation(mode, ids, path):
                trial = command(
                    ids[0], instrumented if mode == instrumented or i == len(pairs) else "control", 4, path / "trial",
                    reference=reference,
                )
                try:
                    rc = trial.wait(timeout=20)
                except sp.TimeoutExpired:
                    trial.kill()
                    trial.wait(timeout=5)
                    raise
                if rc:
                    raise RuntimeError(path.name, rc)
            rows = [json.loads(s) for s in (path / "trial/steps.jsonl").read_bytes().splitlines()]
            if len(rows) != 38:
                raise ValueError("incomplete trial")
            steps = [e["host_elapsed_ns"] for e in rows if not e["warmup"]]
            print(i, j, mode, statistics.median(steps), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--reference", choices=("device", "activities"))
    group.add_argument("--timing-only", action="store_true")
    args = parser.parse_args()
    run(args.reference, timing_only=args.timing_only)
