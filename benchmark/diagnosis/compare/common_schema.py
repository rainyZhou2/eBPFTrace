# SPDX-License-Identifier: Apache-2.0
"""Shared comparison fields, with explicit limits on normalized time precision."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import identity, number, require, token

KEY = ("window", "actor", "group", "device", "generation", "operation", "relation", "peer")
FIELDS = {"event_id", *KEY, "begin_ns", "end_ns", "error_ns", "rank_set", "grade", "prediction", "missing"}
FORBIDDEN_TRUTH_KEYS = {"truth", "ground_truth", "injected_fault", "expected_root", "oracle", "label"}


def events(rows, bounds):
    first = number(bounds["begin_ns"], "window start")
    last = number(bounds["end_ns"], "window end", first + 1)
    tolerance = number(bounds["tolerance_ns"], "tolerance")
    require(isinstance(rows, list) and len(rows) <= 4096, "event limit")
    ids = set()
    for row in rows:
        require(row.keys() <= FIELDS, "unregistered or leaked field")
        (key,) = identity(row, "event_id")
        require(key not in ids, "duplicate event")
        ids.add(key)
        begin = number(row["begin_ns"], "begin", first, last)
        number(row["end_ns"], "end", begin, last)
        number(row["error_ns"], "error bound", 0, tolerance)
        missing = row["missing"]
        require(isinstance(missing, dict), "missing field reasons")
        for field in KEY:
            if row.get(field) is None:
                token(missing[field], "absence reason")
            else:
                token(row[field], field)
                require(field not in missing, "ambiguous field")
        ranks = row.get("rank_set")
        if ranks is not None:
            require(
                isinstance(ranks, list)
                and len(ranks) <= 1024
                and len({number(r, "rank", 0, 1023) for r in ranks}) == len(ranks),
                "invalid rank set",
            )
    return rows


def normalize_record(raw_row, supported_fields, bounds):
    require(isinstance(raw_row, dict), "raw record must be a mapping")
    require(not (raw_row.keys() & FORBIDDEN_TRUTH_KEYS), "truth leakage in normalized input")
    require(raw_row.keys() <= FIELDS, "unregistered field in raw record")
    supported = set(supported_fields)
    require(supported <= set(KEY), "unsupported schema capability declaration")

    missing = dict(raw_row.get("missing") or {})
    out = dict(
        event_id=raw_row["event_id"],
        begin_ns=raw_row["begin_ns"],
        end_ns=raw_row["end_ns"],
        error_ns=raw_row.get("error_ns", 0),
        missing=missing,
    )
    for optional in ("rank_set", "grade", "prediction"):
        if optional in raw_row:
            out[optional] = raw_row[optional]

    for field in KEY:
        if field in supported:
            val = raw_row.get(field)
            out[field] = val
            if val is None and field not in missing:
                missing[field] = "not_emitted_by_tool"
        else:
            require(raw_row.get(field) is None, "unsupported field imputed outside tool capability")
            out[field] = None
            missing.setdefault(field, "unsupported_by_tool")

    events([out], bounds)
    return out
