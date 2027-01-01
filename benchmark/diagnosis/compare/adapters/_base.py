# SPDX-License-Identifier: Apache-2.0
"""Shared truth-free envelope checks for external tool output normalizers."""

from assurance import number, require, sha, token
from compare.common_schema import FORBIDDEN_TRUTH_KEYS, normalize_record


def normalize_envelope(
    payload,
    bounds,
    *,
    tool_id,
    supported_fields,
    default_losses,
    support_mode="SUPPORTED",
):
    require(isinstance(payload, dict), "tool output payload must be a mapping")
    require(not (payload.keys() & FORBIDDEN_TRUTH_KEYS), "truth leakage in adapter envelope")
    raw_digest = sha(payload["raw_digest"])
    raw_bytes = number(payload["raw_bytes"], "raw_bytes", 0, 1 << 34)
    records = payload.get("records")
    require(isinstance(records, list) and len(records) <= 4096, "invalid adapter record list")

    extra_losses = payload.get("conversion_losses") or []
    require(isinstance(extra_losses, list), "conversion_losses must be a list")
    losses = list(default_losses)
    for item in extra_losses:
        tok = token(item, "conversion_loss")
        if tok not in losses:
            losses.append(tok)

    events = [normalize_record(rec, supported_fields, bounds) for rec in records]
    return dict(
        tool_id=tool_id,
        origin="tool",
        support_mode=support_mode,
        raw_digest=raw_digest,
        raw_bytes=raw_bytes,
        normalized_count=len(events),
        events=events,
        conversion_losses=losses,
    )
