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


def owner_lifetimes(inventory, start, stop, job):
    """Return each intersecting source's continuous lifetime and conservative demand interval."""
    frames = owner_frames(inventory)
    first = _integer(inventory["first_seq"])
    error = _integer(inventory["clock_error_ns"], 0)
    if (not isinstance(frames, list) or not 1 <= len(frames) <= _MAX_CHANGES
            or _integer(inventory["last_seq"]) != first + len(frames) - 1):
        raise ValueError("invalid inventory range")
    lifetimes, previous, active, retired = {}, None, {}, {}
    for index, frame in enumerate(frames, first):
        begin = _integer(frame["begin_ns"])
        end = _integer(frame["end_ns"], begin + 1)
        rows = _bounded(frame["owners"])
        if (_integer(frame["sequence"]) != index or frame["complete"] is not True or frame.get("gaps")
                or frame.get("gap") or frame.get("sampled") or frame.get("dropped")
                or len(rows) != _integer(frame["owner_count"], 0, _MAX_OWNERS)
                or previous is not None and previous != begin):
            raise ValueError("inventory sequence or membership gap")
        previous = end
        current = dict(_identity(row) for row in rows)
        if len(current) != len(rows):
            raise ValueError("ambiguous process identity")
        for pid, generation in active.items():
            if current.get(pid) != generation:
                retired[pid] = generation
        if any(generation <= retired.get(pid, 0) for pid, generation in current.items()):
            raise ValueError("stale process generation")
        active = current
        if begin - error < stop and start < end + error:
            if (sum(r["role"] == "server" for r in rows) != int(inventory["sharing"] == "mps")
                    or not any(r["role"] == "client" and r["job_id"] == job for r in rows)):
                raise ValueError("missing local owner or MPS server")
        for row in rows:
            source = row["source"]
            if source in lifetimes:
                old = lifetimes[source]
                if old[2] != begin or old[0] != row:
                    raise ValueError("changed identity or discontinuous owner source")
                old[2] = end
            else:
                lifetimes[source] = [row, begin, end]
    if (len(lifetimes) > _MAX_OWNERS or _integer(inventory["watermark_ns"]) < previous
            or frames[0]["begin_ns"] + error > start or previous - error < stop):
        raise ValueError("unsealed owner interval")
    result = []
    for row, begin, end in lifetimes.values():
        lower, upper = max(start, begin - error), min(stop, end + error)
        if lower < upper:
            result.append(dict(row, owner_begin_ns=lower, owner_end_ns=upper,
                               earliest_open=begin + error, latest_close=end - error))
    return result
