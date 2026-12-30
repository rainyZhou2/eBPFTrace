# SPDX-License-Identifier: Apache-2.0
"""Run one label-free attempt in an isolated allocation supplied by the operator."""

import argparse
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from allocation import read_json
from assurance import cli, config, digest, encoded, require, save
from compare.adapters.isolated import Adapter
from compare.catalog import validate


def run(catalog, lease, binary):
    request = lease["request"]
    require(
        request.keys() == {"trial_id", "attempt_id", "tool_id", "ablation", "config_digest"}, "label leakage"
    )
    tool = request["tool_id"]
    validate(catalog, [tool])
    lock = catalog["tools"][tool]
    require(lock.get("config_digest") == request["config_digest"], "catalog drift")
    result = dict(
        **request, support=lock["support"], catalog_digest=digest(encoded(catalog)), release_eligible=False
    )
    if lock["support"] == "NOT_APPLICABLE":
        return dict(result, status="NOT_APPLICABLE")
    if not binary:
        return dict(result, status="MISSING")
    adapter = Adapter(binary, lock, request, lease)
    result["calls"] = adapter.calls
    try:
        result["preflight"] = adapter.preflight()
        try:
            result["capture"] = adapter.start()
        finally:
            result["cleanup"] = adapter.stop()
        result["output"] = adapter.normalize(adapter.collect(), lease["window"])
    except (OSError, ValueError, TypeError, KeyError, subprocess.TimeoutExpired) as error:
        return dict(result, status="FAIL", reason=type(error).__name__)
    return dict(result, status="SEALED")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("catalog", type=Path)
    parser.add_argument("allocation", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--adapter", type=Path)
    args = parser.parse_args()
    result = run(config(args.catalog), read_json(args.allocation), args.adapter)
    return dict(status=result["status"], digest=save(args.out, result))


if __name__ == "__main__":
    raise SystemExit(cli(main))
