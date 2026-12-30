# SPDX-License-Identifier: Apache-2.0
"""Lock tool scope and measurable capabilities before scheduling independent launches."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import identity, number, require, sha, token

TOOLS = {
    "no_capture",
    "etrace_pinned",
    "etrace_candidate",
    "offwaketime",
    "perfetto",
    "nsys",
    "torch_flight_recorder",
    "hta",
    "dpro",
}
ABLATIONS = {
    "A1": ("stack", "first_hop", "kernel_chain", "cross_layer"),
    "A2": ("overlap", "identity", "counterevidence"),
    "A3": ("raw_wait", "critical_bound", "competition", "resource_replay", "calibrated"),
    "A4": ("short_full", "fixed", "greedy", "conservative"),
    "A5": ("worker", "archive", "uncached", "missing_evidence", "cross_version"),
}


def validate(catalog, variants):
    require(catalog["schema"] == "etrace.tools/v1" and set(variants) <= TOOLS, "unknown variant")
    for name in variants:
        item = catalog["tools"][name]
        require(item["support"] in ("SUPPORTED", "NOT_APPLICABLE", "METHOD_ONLY"), "unregistered support")
        if item["support"] == "NOT_APPLICABLE":
            token(item["reason"], "reason")
            continue
        identity(item, "version", "build_source")
        for field in ("adapter_digest", "image_digest", "config_digest"):
            sha(item[field])
        require(
            isinstance(item["dependencies"], dict)
            and isinstance(item["features"], list)
            and isinstance(item["recommended"], dict)
            and isinstance(item["same_budget"], dict),
            "incomplete tool lock",
        )
        number(item["max_bytes"], "artifact bytes", 1, 4 << 30)
        number(item["timeout_s"], "timeout", 1, 3600)
