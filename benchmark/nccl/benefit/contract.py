# SPDX-License-Identifier: Apache-2.0
"""Preregister a counterbalanced, independently repeated DDP intervention."""

import argparse
from pathlib import Path
import secrets
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "diagnosis"))
from assurance import cli, digest, encoded, file_digest, number, parse, read, require, save, sha
from intervention_review import assignment

HERE = Path(__file__).resolve().parent
DIAGNOSIS = HERE.parents[1] / "diagnosis"
SPLITS = ("training", "holdout")
MIN_PAIRS = 30
MAX_PAIRS = 64
MAX_RANKS = 8
TIMEOUT_S = 180


def implementation():
    files = [HERE / name for name in ("contract.py", "audit.py", "communicator.py", "observe.py", "worker.py")]
    files += [DIAGNOSIS / name for name in (
        "assurance.py", "intervention_review.py", "score.py", "multihost/layout_spec.py",
        "multihost/training.py", "multihost/training_effect.py",
    )]
    return digest(encoded([file_digest(path, 1 << 20) for path in files]))


def plan(experiment, backend, world, pairs, steps, warmup, noise_ns):
    require(backend in ("gloo", "nccl"), "invalid backend")
    number(world, "world", 2, MAX_RANKS)
    number(pairs, "pairs", 1, MAX_PAIRS)
    number(steps, "steps", 1, 1024)
    number(warmup, "warmup", 1, 256)
    number(noise_ns, "noise floor", 1, 10**9)
    seed = int(sha(experiment)[:7], 16)
    return dict(schema="etrace.ddp-benefit/v1", experiment=experiment, implementation=implementation(),
                backend=backend, world=world, pairs=pairs, seed=seed, steps=steps, warmup=warmup,
                noise_ns=noise_ns, intervention="gradient_as_bucket_view",
                orders={split: assignment(seed + i, pairs) for i, split in enumerate(SPLITS, 1)})


def load_plan(path, pin):
    data = read(path, 16384)
    require(sha(pin) == digest(data), "plan digest changed")
    registered = parse(data)
    expected = plan(*(registered[k] for k in (
        "experiment", "backend", "world", "pairs", "steps", "warmup", "noise_ns")))
    require(encoded(expected) == data, "plan or implementation drift")
    return registered


def launches(registered, split, training_pin):
    require(split in SPLITS and (training_pin is None) == (split == "training"), "invalid training binding")
    if training_pin is not None:
        sha(training_pin)
    pin = digest(encoded(registered))
    for pair, order in enumerate(registered["orders"][split]):
        for arm in order + "R":
            binding = dict(plan_sha256=pin, training_sha256=training_pin, split=split, pair=pair, arm=arm)
            workload = dict(strategy="DDP", synchronized_steps=True, gradient_as_bucket_view=arm == "B",
                            steps=registered["steps"], warmup=registered["warmup"],
                            workload_seed=registered["seed"] + SPLITS.index(split) * MAX_PAIRS + pair,
                            job=dict(expected_world_size=registered["world"]), injection="none",
                            delay_ms=0, target_ranks=[])
            yield dict(**binding, run_id=digest(encoded(binding)), workload=workload, backend=registered["backend"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--backend", choices=("nccl", "gloo"), default="nccl")
    parser.add_argument("--world", type=int, default=2)
    parser.add_argument("--pairs", type=int, default=MIN_PAIRS)
    parser.add_argument("--steps", type=int, default=100)
    parser.add_argument("--warmup", type=int, default=12)
    parser.add_argument("--noise-ns", type=int, required=True, help="premeasured per-step noise floor")
    args = parser.parse_args()
    registered = plan(secrets.token_hex(32), args.backend, args.world, args.pairs, args.steps, args.warmup,
                      args.noise_ns)
    return dict(plan_sha256=save(args.out, registered))


if __name__ == "__main__":
    raise SystemExit(cli(main))
