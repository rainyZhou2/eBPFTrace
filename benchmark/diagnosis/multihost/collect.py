# SPDX-License-Identifier: Apache-2.0
"""Check every registered node against its capture receipt and archived evidence."""

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from allocation import private
from assurance import cli, file_digest, identity, parse, read, require, rows, save, sha
from multihost.membership_check import membership
from multihost.cut_replay import common_cut


def collect(root):
    private(root)
    spec = parse(read(root / "manifest.json"))
    peers = parse(read(root / "inventory.json"))
    require(spec["host_inventory_digest"] == file_digest(root / "inventory.json"), "inventory drift")
    expected = sorted({item["node_uid"] for item in peers["ranks"]})
    key = identity(spec, "run_id", "attempt_id")
    require(identity(peers, "run_id", "attempt_id") == key, "foreign allocation")
    accepted, missing = {}, []
    for item in rows(root / "capture_receipts.jsonl", count=6 * len(expected)):
        require(identity(item, "run_id", "attempt_id") == key and item["accepted"] is True, "foreign receipt")
        node = item["node_uid"]
        require(node in expected and (node, item["phase"]) not in accepted, "duplicate receipt")
        accepted[node, item["phase"]] = item
    raw = {}
    for index, node in enumerate(expected):
        path = root / f"node-{index}.etrace"
        if not path.exists() or any(
            (node, phase) not in accepted for phase in ("Prepare", "Arm", "Capture", "Seal", "Collect", "Close")
        ):
            missing.append(node)
            continue
        sealed, copied = accepted[node, "Seal"], accepted[node, "Collect"]
        value = file_digest(path)
        require(
            value == sha(sealed["bundle_digest"]) == sha(copied["bundle_digest"])
            and path.stat().st_size == sealed["size_bytes"] == copied["size_bytes"],
            "bundle changed",
        )
        require(accepted[node, "Close"]["restored"] is True, "failed cleanup")
        raw[node] = dict(name=path.name, digest=value)
    members = membership(peers, spec["workload"]["job"], rows(root / "group_membership.jsonl", count=1024))
    cut = parse(read(root / "cut.json"))
    require(identity(cut, "run_id", "attempt_id") == key, "cut for different attempt")
    clock = common_cut(cut, rows(root / "clock.jsonl", count=8192))
    complete = not missing and members["status"] == clock["status"] == "PASS"
    result = dict(
        status="COLLECTED" if complete else "MISSING",
        run_id=key[0],
        attempt_id=key[1],
        missing=missing,
        node_files=raw,
        membership=members,
        clock=clock,
        release_eligible=False,
    )
    save(root / "collection.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    return collect(parser.parse_args().directory)


if __name__ == "__main__":
    raise SystemExit(cli(main))
