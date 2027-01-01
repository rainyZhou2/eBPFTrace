# SPDX-License-Identifier: Apache-2.0
"""Normalizer for BCC/bpftrace offwaketime aggregate stack histograms."""

from assurance import require
from compare.adapters._base import normalize_envelope

TOOL_ID = "offwaketime"
DEFAULT_SUPPORT = "SUPPORTED"
SUPPORTED_FIELDS = ("window", "actor", "operation", "relation", "peer")
NOT_APPLICABLE_TASKS = ("per_event_causal_ordering", "gpu_exposed_stall", "nccl_slow_rank")
DEFAULT_LOSSES = (
    "aggregate_histogram_loses_per_event_ordering",
    "no_device_or_collective_group_context",
)


def normalize(payload, bounds):
    require(isinstance(payload, dict), "offwaketime payload must be a mapping")
    task_mode = payload.get("task_mode", "aggregate_window")
    require(
        task_mode not in NOT_APPLICABLE_TASKS and task_mode == "aggregate_window",
        "offwaketime cannot fabricate per-event causal timestamps from aggregate histograms",
    )
    return normalize_envelope(
        payload,
        bounds,
        tool_id=TOOL_ID,
        supported_fields=SUPPORTED_FIELDS,
        default_losses=DEFAULT_LOSSES,
        support_mode=DEFAULT_SUPPORT,
    )
