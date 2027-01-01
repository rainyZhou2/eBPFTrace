# SPDX-License-Identifier: Apache-2.0
"""Normalizer for PyTorch NCCL FlightRecorder ring buffer dumps."""

from compare.adapters._base import normalize_envelope

TOOL_ID = "torch_flight_recorder"
DEFAULT_SUPPORT = "SUPPORTED"
SUPPORTED_FIELDS = (
    "window",
    "actor",
    "group",
    "device",
    "generation",
    "operation",
    "relation",
    "peer",
)
DEFAULT_LOSSES = (
    "ring_buffer_snapshot_no_host_scheduler_split",
    "no_storage_or_kernel_lock_handoff",
)


def normalize(payload, bounds):
    return normalize_envelope(
        payload,
        bounds,
        tool_id=TOOL_ID,
        supported_fields=SUPPORTED_FIELDS,
        default_losses=DEFAULT_LOSSES,
        support_mode=DEFAULT_SUPPORT,
    )
