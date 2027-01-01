# SPDX-License-Identifier: Apache-2.0
"""Normalizer for Holistic Trace Analysis (HTA) Kineto trace summaries."""

from compare.adapters._base import normalize_envelope

TOOL_ID = "hta"
DEFAULT_SUPPORT = "SUPPORTED"
SUPPORTED_FIELDS = ("window", "actor", "group", "device", "operation", "relation")
DEFAULT_LOSSES = (
    "kineto_trace_posthoc_queue_heuristics",
    "no_cross_host_peer_witness_or_generation",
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
