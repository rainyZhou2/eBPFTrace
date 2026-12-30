# SPDX-License-Identifier: Apache-2.0
"""Shared comparison fields, with explicit limits on normalized time precision."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import identity, number, require, token

KEY = ("window", "actor", "group", "device", "generation", "operation", "relation", "peer")
FIELDS = {"event_id", *KEY, "begin_ns", "end_ns", "error_ns", "rank_set", "grade", "prediction", "missing"}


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
