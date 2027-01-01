# SPDX-License-Identifier: Apache-2.0
"""Normalizer for dPRO distributed training dependency graph outputs."""

import re

from assurance import require, sha
from compare.adapters._base import normalize_envelope

TOOL_ID = "dpro"
DEFAULT_SUPPORT = "METHOD_ONLY"
SUPPORTED_FIELDS = ("window", "actor", "group", "device", "operation", "relation", "peer")
DEFAULT_LOSSES = (
    "offline_day_trace_reconstruction_no_fencing_generation",
    "method_reproduction_unless_upstream_locked",
)


def resolve_support(tool_entry):
    require(isinstance(tool_entry, dict), "dpro catalog entry must be a mapping")
    requested = tool_entry.get("support", DEFAULT_SUPPORT)
    if requested == "NOT_APPLICABLE":
        return "NOT_APPLICABLE"
    if requested == "METHOD_ONLY":
        return "METHOD_ONLY"
    require(requested == "SUPPORTED", "invalid support mode for dpro")
    commit = tool_entry.get("upstream_commit")
    require(
        tool_entry.get("build_source") == "upstream_locked"
        and isinstance(commit, str)
        and re.fullmatch(r"[0-9a-f]{40}", commit) is not None
        and bool(sha(tool_entry.get("image_digest", ""))),
        "dpro SUPPORTED status requires upstream_locked build_source, 40-hex upstream_commit, and 64-hex image_digest",
    )
    return "SUPPORTED"


def normalize(payload, bounds, *, tool_entry=None):
    mode = resolve_support(tool_entry) if tool_entry is not None else DEFAULT_SUPPORT
    return normalize_envelope(
        payload,
        bounds,
        tool_id=TOOL_ID,
        supported_fields=SUPPORTED_FIELDS,
        default_losses=DEFAULT_LOSSES,
        support_mode=mode,
    )
