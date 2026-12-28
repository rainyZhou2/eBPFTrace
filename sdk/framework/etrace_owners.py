# SPDX-License-Identifier: Apache-2.0
"""Reconstruct half-open ownership intervals from an independent allocator journal."""

_MAX_OWNERS = 256
_MAX_CHANGES = 256


def _integer(value, minimum=1, maximum=(1 << 63) - 1):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError("invalid allocator field")
    return value


def _identity(owner):
    return _integer(owner["host_tgid"], maximum=(1 << 32) - 1), _integer(owner["process_generation"])


def _bounded(rows):
    if not isinstance(rows, list) or len(rows) > _MAX_OWNERS:
        raise ValueError("owner transition over budget")
    return rows


def owner_frames(inventory):
    if inventory["version"] == 1 and "changes" not in inventory:
        return inventory["frames"]
    if inventory["version"] != 2 or "frames" in inventory:
        raise ValueError("ambiguous owner inventory")
    changes = inventory["changes"]
    first = _integer(inventory["first_seq"])
    if (not isinstance(changes, list) or not 1 <= len(changes) <= _MAX_CHANGES
            or _integer(inventory["last_seq"]) != first + len(changes) - 1):
        raise ValueError("allocator sequence incomplete")
    watermark = _integer(inventory["watermark_ns"])
    owners, retired, frames = {}, {}, []
    for sequence, change in enumerate(changes, first):
        at = _integer(change["at_ns"])
        if (_integer(change["sequence"]) != sequence or change["complete"] is not True
                or change.get("dropped") or change.get("gap") or change.get("gaps") or change.get("sampled")
                or at >= watermark or frames and at <= frames[-1]["begin_ns"]):
            raise ValueError("allocator time or sequence discontinuity")
        if sequence == first:
            if "attach" in change or "detach" in change:
                raise ValueError("expected authoritative initial owner set")
            arrivals = _bounded(change["snapshot"])
        else:
            if "snapshot" in change:
                raise ValueError("unexpected allocator reset")
            frames[-1]["end_ns"] = at
            arrivals = _bounded(change["attach"])
            departures = _bounded(change["detach"])
            if not arrivals and not departures:
                raise ValueError("empty allocator transition")
            for owner in departures:
                pid, generation = _identity(owner)
                if pid not in owners or _identity(owners[pid]) != (pid, generation):
                    raise ValueError("stale owner release")
                del owners[pid]
                retired[pid] = generation
        for owner in arrivals:
            pid, generation = _identity(owner)
            if pid in owners or generation <= retired.get(pid, 0):
                raise ValueError("overlapping or reused owner generation")
            owners[pid] = owner
        count = _integer(change["owner_count"], 0, _MAX_OWNERS)
        if len(owners) != count:
            raise ValueError("allocator membership disagreement")
        frames.append(dict(sequence=sequence, begin_ns=at, end_ns=watermark, complete=True,
                           owner_count=count, owners=[owners[pid] for pid in sorted(owners)]))
    return frames
