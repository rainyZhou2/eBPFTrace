# SPDX-License-Identifier: Apache-2.0
"""Produce the same registration format read by the native and Python adapters."""
import base64
import json
from pathlib import Path
import sys

from etrace_membership import registrations


def identity(kind, value):
    return dict(kind=kind, scope="node", generation="4", opaque_id=base64.b64encode(value.encode()).decode())


def main(directory):
    mappings = [dict(local_rank=i, global_rank=i+1, process=identity("process", f"p{i}"),
                     device=identity("gpu", f"{i+1:032x}"), valid_from_ns="1", valid_until_ns=str(2**63-1))
                for i in range(4097)]
    registry = next(registrations("nccl-000000000000004d", 9, "RANK_LOCAL", mappings))
    (directory / "membership.json").write_text(json.dumps(dict(job_id="job", groups=[registry])))
    (directory / "test.sock.capabilities").write_text('{"contract_revision":1,"payload_tags":[32,33]}')


def verify_receipt(directory):
    from etrace_device_coverage import attest
    device = identity("gpu_partition", "2"*32) | dict(generation=3)
    card = identity("gpu", "1"*32) | dict(generation=9)
    policy = dict(device=device, physical_device=card, job_id="job", host_id="node",
                  epoch=4, source="dedicated", attestor="trusted", contexts=[22], exclusive=True)
    registration, = json.loads((directory / "test.sock.receipt").read_text())["receipts"]
    captured = json.loads((directory / "test.sock.captured").read_text())
    evidence = attest(policy, registration, captured, [])
    if len(evidence) != 2 or evidence[-1]["coverage_manifest"]["event_count"] != 2:
        raise RuntimeError("independent coverage check failed")


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[2] == "--coverage":
        verify_receipt(Path(sys.argv[1]))
    else:
        main(Path(sys.argv[1]))
