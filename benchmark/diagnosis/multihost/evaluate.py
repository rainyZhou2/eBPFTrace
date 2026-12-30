# SPDX-License-Identifier: Apache-2.0
"""Judge actual downstream consumption and independent recovery for one launch."""

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import cli, identity, number, parse, publish, read, require, save, encoded
from score import sets


def evaluate(spec, collection, observations, restored):
    key = identity(spec, "run_id", "attempt_id")
    require(
        identity(collection, "run_id", "attempt_id") == identity(observations, "run_id", "attempt_id") == key
        and spec["trial_id"] == observations["trial_id"],
        "different attempt",
    )
    world = spec["workload"]["job"]["expected_world_size"]

    def impacts(data, is_reference):
        results, seen = set(), set()
        for row in data:
            rank = number(row["rank"], "rank", 0, world - 1)
            require(rank not in seen, "duplicate affected rank")
            seen.add(rank)
            if is_reference:
                require(row["consumed"] is True and row["measured"] is True, "missing independent reference")
                if number(row["effect_ns"], "effect") <= max(
                    number(row["noise_ns"], "noise"), 2 * observations["clock_error_ns"]
                ):
                    continue
            elif row["level"] not in ("L2", "L3"):
                continue
            results.add(rank)
        require(not is_reference or len(seen) == world, "missing independent rank")
        return results

    actual = impacts(observations["reference"], True)
    reported = impacts(observations["claims"], False)
    failures = []
    if restored["restored"] is not True or observations["recovered"] is not True:
        failures.append("unverified_recovery")
    if reported - actual:
        failures.append("false_confirmation")
    if collection["status"] != "COLLECTED" and reported:
        failures.append("unverified_membership")
    status = "FAIL" if failures else "MISSING" if collection["status"] != "COLLECTED" else "EVALUATED"
    return dict(
        status=status,
        run_id=key[0],
        attempt_id=key[1],
        failures=failures,
        expected=sorted(actual),
        reported=sorted(reported),
        exact=reported == actual,
        impact=sets([({"r": actual}, {"r": reported})], "r"),
        release_eligible=False,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("observations", type=Path)
    args = parser.parse_args()
    observations = parse(read(args.observations))
    root = args.directory
    result = evaluate(
        parse(read(root / "manifest.json")),
        parse(read(root / "collection.json")),
        observations,
        parse(read(root / "restore.json")),
    )
    publish(root / "diagnoses.jsonl", b"".join(map(encoded, observations["claims"])))
    save(root / "metrics.json", result)
    return result


if __name__ == "__main__":
    raise SystemExit(cli(main))
