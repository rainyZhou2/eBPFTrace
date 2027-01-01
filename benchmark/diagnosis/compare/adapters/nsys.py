# SPDX-License-Identifier: Apache-2.0
"""Normalizer for NVIDIA Nsight Systems CUPTI/NVTX/NCCL activity exports."""

from compare.adapters._base import normalize_envelope

TOOL_ID = "nsys"
DEFAULT_SUPPORT = "SUPPORTED"
SUPPORTED_FIELDS = ("window", "actor", "group", "device", "operation", "relation")
DEFAULT_LOSSES = (
    "no_cross_rank_attested_peer_witness",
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
