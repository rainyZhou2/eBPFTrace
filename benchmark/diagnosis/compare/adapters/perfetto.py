# SPDX-License-Identifier: Apache-2.0
"""Normalizer for Perfetto / ftrace scheduler and track slice exports."""

from compare.adapters._base import normalize_envelope

TOOL_ID = "perfetto"
DEFAULT_SUPPORT = "SUPPORTED"
SUPPORTED_FIELDS = ("window", "actor", "device", "operation", "relation", "peer")
DEFAULT_LOSSES = (
    "no_collective_membership_epoch",
    "no_resource_fencing_generation",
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
