"""Cross-check closed waits in a verified archive separately from the windows chosen for diagnosis."""

import argparse
from collections import Counter
from pathlib import Path
import struct
import sys

from host_session import ROOT, save
from review import match_intervals, read

sys.path.insert(0, str(ROOT / "benchmark/diagnosis"))
from multihost.evidence_binding import _decode_proto_fields, inspect_archive_bytes


def messages(body, field):
    for number, wire, value in _decode_proto_fields(body):
        if number == field:
            if wire != 2:
                raise ValueError(f"non-message wire type for field {field}")
            yield value


def fields(body, numbers):
    values = {}
    for number, wire, value in _decode_proto_fields(body):
        if number in numbers:
            if number in values or wire != numbers[number]:
                raise ValueError(f"ambiguous field {number}")
            values[number] = value
    return values


def closed_wait(event):
    # Field numbers come from etrace.v1.OffCPUEvent and etrace.v1.Task.
    values = fields(event, {1: 2, 4: 0, 5: 0, 6: 0, 10: 2})
    task = fields(values[1], {1: 0, 2: 0})
    if values[5] < values[4]:
        raise ValueError("negative interval")
    return dict(
        pid=task[1],
        tid=task[2],
        start_ns=values[4],
        end_ns=values[5],
        reason=values[6],
        evidence_id=values[10].decode("ascii"),
    )


def summarize_fact(body, stats):
    # Counts describe emitted facts. Capability announcements do not establish event coverage.
    event = fields(body, {13: 2, 20: 2, 24: 2, 42: 2})
    stats["providers"][event.get(13, b"").decode()] += 1
    stats["sources"][event.get(42, b"").decode()] += 1
    for field, name in ((20, "transitions"), (24, "gaps")):
        if field in event:
            stats[name][fields(event[field], {3: 2}).get(3, b"").decode()] += 1


def observed_in(phase, waits):
    begin, end = phase["wall_start_ns"], phase["wall_end_ns"]
    intervals = sorted(
        (max(begin, w["start_ns"]), min(end, w["end_ns"]))
        for w in waits
        if (w["pid"], w["tid"]) == (phase["pid"], phase["native_tid"])
        and w["reason"] == 2
        and w["start_ns"] < end
        and w["end_ns"] > begin
    )
    cursor, duration = begin, 0
    for left, right in intervals:
        duration += max(0, right - max(left, cursor))
        cursor = max(cursor, right)
    return dict(
        phase=phase["name"],
        schedstat_ns=phase["process_delta"]["main_runqueue_ns"],
        preempted_ns=duration,
        preemptions=len(intervals),
    )


def review(path):
    file = path / "snapshot.etrace"
    receipt = read(path / "snapshot.inspect.json")
    if not receipt["verified"] or file.stat().st_size > 128 << 20:
        raise ValueError("expected a checked small host snapshot")
    raw = file.read_bytes()
    archive = inspect_archive_bytes(raw)
    timeline = read(path / "timeline.json")
    if (
        archive["archive_id"] != receipt["archive_id"]
        or not timeline
        or any(p["pid"] != receipt["metadata"]["target_pid"] for p in timeline)
    ):
        raise ValueError("archive, receipt and reference workload disagree")
    stats = {name: Counter() for name in ("sources", "providers", "transitions", "gaps")}
    waits = []
    pos = 32
    for _ in range(archive["frames"]):
        kind, length = struct.unpack_from("<H14xQ", raw, pos)
        start = pos + 64
        pos = start + length
        if kind == 2:
            waits.extend(closed_wait(event) for event in messages(raw[start:pos], 6))
        elif kind == 3:
            for event in messages(raw[start:pos], 2):
                summarize_fact(event, stats)
    profile = read(path / "snapshot.analysis.json")["profile"]
    if int(profile["closed_waits"]) != len(waits) or int(profile["observed_wait_sum_ns"]) != sum(
        w["end_ns"] - w["start_ns"] for w in waits
    ):
        raise ValueError("raw profile disagrees with CLI totals")
    return dict(
        archive_id=archive["archive_id"],
        closed_waits=len(waits),
        facts=stats,
        lock_matches=match_intervals(timeline, (w for w in waits if w["reason"] == 1)),
        runqueue=[observed_in(p, waits) for p in timeline if p["name"].startswith("runqueue_")],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    root = parser.parse_args().root
    save(root / "raw-review.json", review(root))
