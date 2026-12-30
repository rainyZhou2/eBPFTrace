# SPDX-License-Identifier: Apache-2.0
"""Read separate monitor, workload and diagnosis feeds without consulting solver inputs."""

import argparse
import os
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from allocation import private
from assurance import cli, identity, parse, read, require, save
from reference_reader import monitor, read_stream


def observe(root, spec):
    query = dict(id=spec["trial_id"], attempt=spec["attempt_id"])
    require(all(re.fullmatch("[a-f0-9]{32}", v) for v in query.values()), "invalid attempt")
    fd = os.open(private(root), os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY)
    try:
        feeds = [read_stream(fd, query, role) for role in ("monitor", "workload", "diagnosis")]
    finally:
        os.close(fd)
    sensor, workload, diagnosis = feeds
    require(
        len({f["source"] for f in feeds}) == 3
        and all(
            f["replay_digest"] == spec["config_digest"]
            and f["family"] == spec["workload"]["stage"]
            and f["mode"] == spec["workload"]["mode"]
            and identity(f, "profile", "operation_id") == identity(sensor, "profile", "operation_id")
            for f in feeds
        ),
        "observer source or identity conflict",
    )
    result = dict(
        run_id=spec["run_id"],
        attempt_id=spec["attempt_id"],
        trial_id=spec["trial_id"],
        clock_error_ns=max(f["clock_error_ns"] for f in feeds),
    )
    monitor(sensor["records"], result)
    require(
        all(row["kind"] == "reference" for row in workload["records"]) and workload["records"],
        "missing reference",
    )
    require(all(row["kind"] == "claim" for row in diagnosis["records"]), "invalid diagnosis")
    result["reference"] = workload["records"]
    result["claims"] = diagnosis["records"]
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", type=Path)
    parser.add_argument("manifest", type=Path)
    args = parser.parse_args()
    result = observe(args.reference, parse(read(args.manifest)))
    return dict(status="OBSERVED", digest=save(args.reference / "observations.json", result))


if __name__ == "__main__":
    raise SystemExit(cli(main))
