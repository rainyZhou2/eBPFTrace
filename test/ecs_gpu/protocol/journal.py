# SPDX-License-Identifier: Apache-2.0
"""Validate per-lane Ring/Simple wait records in each GPU's local clock domain."""

from dataclasses import dataclass
from enum import IntEnum

from evidence import require
import ring

ELEMENTS = 1 << 20
NCCL_STEPS = 8
STEPS_PER_SLICE = 2


class Kind(IntEnum):
    RECEIVE = 0
    SEND_CREDIT = 1
    DIRECT_WRITE = 2
    EMPTY_RECEIVE = 3
    EMPTY_SEND_CREDIT = 4


def uint(value, minimum=0):
    require(type(value) is int and minimum <= value < 1 << 64, "invalid unsigned integer")
    return value


def union(spans):
    result = []
    for start, stop in sorted(spans):
        if result and start <= result[-1][1]:
            result[-1] = result[-1][0], max(result[-1][1], stop)
        else:
            result.append((start, stop))
    return result


def intersection(left, right):
    i = j = 0
    result = []
    while i < len(left) and j < len(right):
        begin, end = max(left[i][0], right[j][0]), min(left[i][1], right[j][1])
        if begin < end:
            result.append((begin, end))
        if left[i][1] <= right[j][1]:
            i += 1
        else:
            j += 1
    return result


def coverage(spans):
    merged = {key: union(value) for key, value in spans.items()}
    common = intersection(*merged.values())
    return dict(
        channel_wait_ns={str(k): sum(b - a for a, b in intervals) for k, intervals in merged.items()},
        intersection_globaltimer=common,
        all_channel_lower_ns=sum(b - a for a, b in common),
    )


def single_peer_intervals(by_peer, common):
    # Receive and send-credit lanes can be blocked on different neighbors at once.
    # Keep only portions of the all-channel intersection with one active peer.
    edges = []
    for peer, observations in by_peer.items():
        for start, stop in union(observations):
            edges.extend(((start, True, peer), (stop, False, peer)))
    active, exclusive = set(), {}
    previous = 0
    for at, entering, peer in sorted(edges):
        if previous < at and len(active) == 1:
            owner = next(iter(active))
            exclusive.setdefault(owner, []).append((previous, at))
        if entering:
            active.add(peer)
        else:
            active.remove(peer)
        previous = at
    result = {}
    for peer, spans in sorted(exclusive.items()):
        matching = intersection(spans, common)
        if matching:
            result[str(peer)] = matching
    return result


@dataclass
class Lane:
    last_poll: int
    peer: int = -1
    first_step: int = 0
    step: int = 0
    slices: int = 0
    elements: int = 0
    direct: bool = False

    def advance(self, version, kind, peer, expected, success, nelts):
        require(self.peer in (-1, peer), "inconsistent ring peer within a lane")
        self.peer = peer
        if kind == Kind.DIRECT_WRITE:
            require(
                not self.direct and not self.slices and expected == success == 1 and nelts == 0,
                "invalid or repeated direct write slot",
            )
            self.direct = True
            return
        empty = kind in (Kind.EMPTY_RECEIVE, Kind.EMPTY_SEND_CREDIT)
        require(nelts == 0 if empty else 0 < nelts <= ELEMENTS, "invalid element count for wait kind")
        require(self.step < expected <= success, "invalid channel step")
        if version == 2:
            require(
                expected % STEPS_PER_SLICE == 0
                and (not self.slices or expected == self.step + STEPS_PER_SLICE),
                "missing Simple protocol step",
            )
            if kind in (Kind.SEND_CREDIT, Kind.EMPTY_SEND_CREDIT):
                require(success >= NCCL_STEPS, "invalid send credit")
        self.first_step = self.first_step or expected
        self.step = expected
        self.slices += 1
        self.elements += nelts

    def check_poll(self, kind, expected, initial, final_failure, polls, begin, end, last):
        if not polls:
            require(initial == final_failure == begin == end == 0, "unexpected failed poll")
            return
        if kind in (Kind.SEND_CREDIT, Kind.EMPTY_SEND_CREDIT):
            require(initial >= NCCL_STEPS, "invalid send credit failure")
        require(
            initial <= final_failure < expected and self.last_poll <= begin <= last, "invalid failed poll"
        )
        self.last_poll = begin
        if polls == 1:
            require(end == 0 and initial == final_failure, "unconfirmed poll interval")
            return
        require(begin <= end <= last, "wait interval outside local calibration")
        self.last_poll = end


def read_lanes(records, version, channels, nonce, rank, world, first, last):
    directions = ("receive", "send") if version == 2 else ("receive",)
    lanes = {d: {ch: Lane(first) for ch in channels} for d in directions}
    kinds = tuple(Kind) if version == 2 else (Kind.RECEIVE,)
    spans = {k: {c: [] for c in channels} for k in kinds}
    by_peer = {}
    counts = {k: dict(rows=0, failed_polls=0) for k in kinds}
    for record in records:
        require(isinstance(record, list) and len(record) == 12, "invalid wait row")
        tag, encoded, local, peer, expected, initial, failure, success, polls, begin, end, nelts = map(
            uint, record
        )
        label, channel = divmod(encoded, 256)
        kind = Kind(label)
        require(
            tag == nonce
            and kind in spans
            and channel in channels
            and local == rank
            and peer < world
            and peer != rank,
            "invalid wait kind, channel, rank or peer",
        )
        direction = "receive" if kind in (Kind.RECEIVE, Kind.EMPTY_RECEIVE) else "send"
        lane = lanes[direction][channel]
        lane.advance(version, kind, peer, expected, success, nelts)
        lane.check_poll(kind, expected, initial, failure, polls, begin, end, last)
        counts[kind]["rows"] += 1
        counts[kind]["failed_polls"] += polls
        # The first timestamp follows a failed load, the last precedes one.
        # A single failure or two reads on the same timer tick prove no duration.
        if polls >= 2 and begin < end:
            spans[kind][channel].append((begin, end))
            by_peer.setdefault(peer, []).append((begin, end))
    elements = ring.receive_elements(ELEMENTS, world)
    for direction, tracks in lanes.items():
        require(
            all(t.elements * len(channels) == elements for t in tracks.values()),
            f"incomplete per-channel {direction} element count",
        )
    if version == 2:
        # Each full ring loop has two phases and two slices per phase step.
        for ch in channels:
            rx, tx = lanes["receive"][ch], lanes["send"][ch]
            require(
                rx.slices == tx.slices and rx.slices % (4 * (world - 1)) == 0, "incomplete Ring slice count"
            )
    return lanes, spans, counts, by_peer


def check_sequence(previous, current):
    require(
        previous["version"] == current["version"] and previous["mask"] == current["mask"],
        "journal version or channel mask changed",
    )
    for direction, tracks in current["steps"].items():
        for ch, (first, _) in tracks.items():
            prior = previous["steps"][direction][ch][1]
            require(first > prior, f"reused {direction} step across operations")
            if current["version"] == 2:
                require(first == prior + STEPS_PER_SLICE, "missing step across operations")


def probe_summary(probe, nonce, rank, nranks=2):
    header, records = probe["header"], probe["records"]
    require(isinstance(header, list) and len(header) == 16, "invalid journal header")
    require(isinstance(records, list) and 2 <= len(records) <= 4096, "invalid journal size")
    (
        version,
        token,
        rows,
        dropped,
        invalid,
        entered,
        completed,
        blocks,
        lo,
        first,
        hi,
        lo2,
        last,
        hi2,
        owner,
        world,
    ) = map(uint, header)
    require(
        version in (1, 2)
        and token == nonce
        and rows == len(records)
        and dropped == invalid == 0
        and owner == rank
        and world == nranks
        and world in (2, 16)
        and entered == completed
        and blocks == bin(entered).count("1") == 2,
        "incomplete or misbound wait journal",
    )
    require(0 < lo <= hi <= lo2 <= hi2 and 0 < first < last, "invalid calibration bounds")
    channels = [c for c in range(64) if entered & (1 << c)]
    lanes, spans, counts, by_peer = read_lanes(records, version, channels, nonce, rank, world, first, last)
    rx = lanes["receive"]
    # Distinct lanes can be stalled simultaneously. Combining durations would
    # double count, and intersecting kinds separately would miss mixed stalls.
    merged = {c: [span for kind_spans in spans.values() for span in kind_spans[c]] for c in channels}
    combined = coverage(merged)
    single = single_peer_intervals(by_peer, combined["intersection_globaltimer"])
    assigned = sum(stop - start for ranges in single.values() for start, stop in ranges)
    # Endpoint brackets bound local clock disagreement, not network skew.
    delta_min = lo2 - hi - (last - first)
    delta_max = hi2 - lo - (last - first)
    result = dict(
        version=version,
        mask=f"{entered:016x}",
        rows=rows,
        failed_polls=sum(x["failed_polls"] for x in counts.values()),
        received_elements=sum(t.elements for t in rx.values()),
        channel_received_elements={str(c): t.elements for c, t in rx.items()},
        predecessors={str(c): t.peer for c, t in rx.items()},
        steps={d: {str(c): [t.first_step, t.step] for c, t in tracks.items()} for d, tracks in lanes.items()},
        **combined,
        single_peer_globaltimer=single,
        mixed_peer_wait_ns=combined["all_channel_lower_ns"] - assigned,
        calibration_span_ns=last - first,
        unix_minus_global_elapsed_bounds_ns=[delta_min, delta_max],
        minimum_calibration_disagreement_ns=max(0, delta_min, -delta_max),
    )
    if version == 2:
        tx = lanes["send"]
        result.update(
            sent_elements=sum(t.elements for t in tx.values()),
            channel_sent_elements={str(c): t.elements for c, t in tx.items()},
            successors={str(c): t.peer for c, t in tx.items()},
            by_kind={k.name.lower(): dict(**counts[k], **coverage(spans[k])) for k in spans},
        )
    return result
