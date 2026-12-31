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
DEFAULT_EXCLUSIVITY_GROUPS = {
    "no_capture": (),
    "etrace_pinned": ("kernel_sched", "cupti", "nccl_profiler"),
    "etrace_candidate": ("kernel_sched", "cupti", "nccl_profiler"),
    "offwaketime": ("kernel_sched",),
    "perfetto": ("kernel_ftrace",),
    "nsys": ("cupti", "nccl_profiler"),
    "torch_flight_recorder": ("nccl_profiler",),
    "hta": ("cupti",),
    "dpro": ("cupti",),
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


def verify_coexistence(catalog, active_variants):
    require(isinstance(active_variants, list) and len(active_variants) == len(set(active_variants)), "invalid active list")
    validate(catalog, active_variants)
    live = [v for v in active_variants if v != "no_capture"]
    if len(live) <= 1:
        return True
    for i, left in enumerate(live):
        left_item = catalog["tools"][left]
        require(left_item["support"] != "NOT_APPLICABLE", "inapplicable active tool")
        left_coexist = set(left_item.get("verified_coexistence", ()))
        left_hooks = set(left_item.get("exclusivity_groups", DEFAULT_EXCLUSIVITY_GROUPS.get(left, ())))
        for right in live[i + 1 :]:
            right_item = catalog["tools"][right]
            require(right_item["support"] != "NOT_APPLICABLE", "inapplicable active tool")
            right_coexist = set(right_item.get("verified_coexistence", ()))
            right_hooks = set(right_item.get("exclusivity_groups", DEFAULT_EXCLUSIVITY_GROUPS.get(right, ())))
            mutually_verified = right in left_coexist and left in right_coexist
            require(mutually_verified and not (left_hooks & right_hooks), "unverified concurrent profiler coexistence")
    return True


def validate_release_lock(spec, catalog, *, hardware_inventory=None, independent_truth_digest=None):
    require(
        isinstance(spec, dict)
        and spec.get("schema") == "etrace.comparison/v1"
        and spec.get("release_eligible") is False
        and spec.get("instrumentation") == "separate_launches"
        and spec.get("truth_visibility") == "scorer_only"
        and spec.get("unit") == "job_launch"
        and spec.get("status") in ("PLANNED", "RUNNING", "COMPLETED"),
        "invalid comparison specification",
    )
    variants = spec.get("variants", [])
    require(isinstance(variants, list) and 1 < len(variants) == len(set(variants)), "invalid comparison variants")
    validate(catalog, variants)
    if spec["status"] == "COMPLETED":
        require(
            isinstance(hardware_inventory, dict)
            and number(hardware_inventory.get("hosts"), "hosts", 1, 10000) >= 1
            and sha(hardware_inventory.get("inventory_digest", ""))
            and independent_truth_digest is not None
            and sha(independent_truth_digest),
            "completed comparison requires verified hardware inventory and independent truth lock",
        )
    return True
