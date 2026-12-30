# SPDX-License-Identifier: Apache-2.0
"""Randomized, paired launches with a private registration and label-free worker requests."""

import argparse
from pathlib import Path
from random import Random
import secrets
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from compare.catalog import ABLATIONS, validate
from assurance import cli, config, digest, encoded, number, publish, require, save, token


def schedule(spec, catalog, output):
    require(
        spec["schema"] == "etrace.comparison/v1"
        and spec["status"] == "PLANNED"
        and spec["release_eligible"] is False
        and spec["instrumentation"] == "separate_launches"
        and spec["truth_visibility"] == "scorer_only"
        and spec["unit"] == "job_launch",
        "invalid comparison protocol",
    )
    variants, faults = spec["variants"], spec["faults"]
    require(
        1 < len(variants) == len(set(variants)) and 0 < len(faults) == len(set(faults)) <= 64,
        "duplicate or empty blocks",
    )
    validate(catalog, variants)
    ablation = spec.get("ablation")
    levels = ABLATIONS[ablation] if ablation else (None,)
    runs = number(spec["paired_runs_per_stratum"], "pairs", 1, 1024)
    require(len(faults) * len(variants) * len(levels) * runs <= 100000, "schedule budget")
    rng = Random(number(spec["seed"], "seed"))
    private, public = [], []
    for block in range(runs):
        order = list(faults)
        rng.shuffle(order)
        for fault in order:
            token(fault, "fault")
            key = secrets.token_hex(16)
            seed = rng.randrange(1 << 31)
            arms = [
                (name, level)
                for name in variants
                for level in (levels if name == "etrace_candidate" else (None,))
            ]
            rng.shuffle(arms)
            for name, level in arms:
                attempt = dict(
                    trial_id=secrets.token_hex(16),
                    attempt_id=secrets.token_hex(16),
                    tool_id=name,
                    ablation=level,
                    config_digest=catalog["tools"][name].get("config_digest"),
                )
                public.append(attempt)
                private.append(dict(**attempt, fault=fault, pair_id=key, time_block=block, workload_seed=seed))
    output.mkdir(mode=0o700)
    save(
        output / "registration.json", dict(spec=spec, catalog_digest=digest(encoded(catalog)), attempts=private)
    )
    publish(output / "requests.jsonl", b"".join(map(encoded, public)))
    return dict(status="PLANNED", attempts=len(private), release_eligible=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("catalog", type=Path)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    return schedule(config(args.plan), config(args.catalog), args.directory)


if __name__ == "__main__":
    raise SystemExit(cli(main))
