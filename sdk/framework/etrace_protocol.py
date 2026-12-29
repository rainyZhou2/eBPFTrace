# SPDX-License-Identifier: Apache-2.0
import os
import re
import threading
from collections import OrderedDict

from etrace_capabilities import read_document
from etrace_membership import rank_digest


def _segments(job, host):
    path = os.environ.get("ETRACE_TRANSPORT_MAP_FILE")
    if not path:
        return {}
    doc = read_document(path, 2 << 20)
    rows = doc.get("segments")
    if (not host or doc.get("job_id") != job or doc.get("host_id") != host
            or not isinstance(rows, list) or len(rows) > 4096):
        raise ValueError("invalid transport map")
    index, seen = {}, set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("invalid transport row")

        def number(name, minimum=0, bits=32):
            n = row.get(name)
            if type(n) is not int or not minimum <= n < 1 << bits:
                raise ValueError("invalid transport number")
            return n

        group, namespace, token = (row.get(name) for name in ("group_uuid", "sequence_namespace", "transfer_id"))
        if (not all(isinstance(s, str) and 0 < len(s.encode()) <= 128 for s in (group, namespace, token))
                or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", token)):
            raise ValueError("invalid transport label")
        key = (group, number("epoch", 1, 64), namespace, number("sequence", 0, 64), number("rank"),
               number("peer_rank"), number("channel"), number("segment"), number("attempt"))
        binding = (token, number("connection_epoch", 1, 64))
        unique = (*binding, number("channel"), number("segment"))
        if key in index or unique in seen:
            raise ValueError("ambiguous transport segment")
        index[key] = (number("bytes", 1), binding)
        seen.add(unique)
    return index


def _key(op):
    return (op.group_uuid, op.membership_epoch, op.sequence_namespace, op.sequence, op.rank,
            op.channel, op.segment, op.attempt, op.device_uuid, op.bridge_id, op.nbytes, op.name, op.direction,
            op.count, op.dtype, op.root, rank_digest(op.members))


def _transport_key(op):
    if op.segment is not None and op.name == "point_to_point" and len(op.members) == 2:
        peer = op.members[0] if op.members[1] == op.rank else op.members[1]
        if op.direction == f"{peer}->{op.rank}":
            return (op.group_uuid, op.membership_epoch, op.sequence_namespace, op.sequence, op.rank,
                    peer, op.channel, op.segment, op.attempt)
    return None


def _uint(value):
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,20}", value):
        value = int(value)
    if type(value) is not int or not 0 <= value < 1 << 64:
        raise ValueError("invalid transport integer")
    return value


def _remember(index, key, value):
    index[key] = value
    index.move_to_end(key)
    if len(index) > 4096:
        index.popitem(last=False)


class ProtocolEvidence:
    def __init__(self, job, host):
        self._job, self._host = job, host
        self._segments = _segments(job, host)
        self._pending = {}
        self._markers = {}
        self._generations = OrderedDict()
        self._live = {}
        self._receipts = OrderedDict()
        self._lock = threading.Lock()

    def record(self, op, begin, end):
        key = _key(op)
        with self._lock:
            previous = self._pending.get(key)
            if previous and previous[2] is None and previous[0][-1][1] <= begin:
                if len(previous[0]) >= 64:
                    self._pending[key] = None
                    raise BufferError("progress interval limit")
                previous[0].append((begin, end))
                return
            if key in self._pending or key in self._markers:
                self._markers.pop(key, None)
                self._pending[key] = None
                raise ValueError("ambiguous progress service")
            if len(self._pending) + len(self._markers) >= 4096:
                raise BufferError("progress observation limit")
            self._pending[key] = ([(begin, end)], None, None)

    def marker(self, op, phase, at, generation, completed):
        key = _key(op)
        with self._lock:
            if phase == "BEGIN":
                if generation <= self._generations.get(key, 0) or key in self._markers:
                    raise ValueError("duplicate progress start")
                if key in self._pending:
                    previous = self._pending[key]
                    if (not previous or previous[2] != completed or at < previous[0][-1][1]):
                        raise ValueError("discontinuous progress counter")
                    if len(previous[0]) >= 64:
                        raise BufferError("progress interval limit")
                elif len(self._markers) + len(self._pending) >= 4096:
                    raise BufferError("progress marker limit")
                self._markers[key] = generation, at, completed
                _remember(self._generations, key, generation)
                return
            start = self._markers.get(key)
            if phase != "END" or not start or start[0] != generation:
                raise ValueError("unmatched progress marker")
            del self._markers[key]
            moved = completed - start[2]
            intervals, initial, _ = self._pending.get(key, ([], start[2], None))
            if at <= start[1] or moved <= 0 or completed - initial > op.nbytes:
                self._pending[key] = None
                raise ValueError("invalid progress interval or byte delta")
            intervals.append((start[1], at))
            self._pending[key] = intervals, initial, completed

    def delivered(self, op, event):
        key = _transport_key(op)
        row = event.get("transfer_segment") if isinstance(event, dict) else None
        if (not key or not isinstance(row, dict) or event.get("job_id") != self._job
                or not self._host or event.get("host_id") != self._host or event.get("provider") != "etrace-transport"
                or row.get("transport") != "RDMA" or row.get("stage") != "REMOTE_CONSUME"
                or row.get("proof") != "consumed" or row.get("outcome") != "SATISFIED"
                or row.get("exclusive_cq") is not True or row.get("signaled") is not True
                or _uint(row.get("channel")) != op.channel or _uint(row.get("segment")) != op.segment
                or not _uint(row.get("wr_generation"))):
            raise ValueError("unverified receiver observation")
        _uint(row.get("wr_id"))
        token = row.get("transfer_id")
        epoch, size = _uint(row.get("connection_epoch")), _uint(row.get("bytes"))
        if (not isinstance(token, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", token)
                or not epoch or not 0 < size <= op.nbytes):
            raise ValueError("invalid receive segment")
        receipt = token, epoch, op.channel, op.segment
        with self._lock:
            if key in self._segments or key in self._live or receipt in self._receipts:
                raise ValueError("ambiguous or reused receiver evidence")
            if len(self._live) >= 4096:
                raise BufferError("receiver observation limit")
            self._live[key] = _key(op), (size, (token, epoch))
            _remember(self._receipts, receipt, True)

    def consume(self, op, segment_bytes=None):
        segment_key = _transport_key(op)
        transport = None
        with self._lock:
            service = None
            if self._pending or self._markers:
                key = _key(op)
                service = self._pending.pop(key, None)
                if self._markers.pop(key, None):
                    service = None
            live = self._live.pop(segment_key, None)
            if live and live[0] != _key(op):
                raise ValueError("transport operation conflict")
            segment = live[1] if live else self._segments.pop(segment_key, None)
            expected = segment_bytes or op.nbytes
            if segment:
                if segment[0] != expected:
                    raise ValueError("transport length conflict")
                transport = segment[1]
            if service and service[2] is not None and service[2] - service[1] != expected:
                raise ValueError("progress length conflict")
        return service[0] if service else None, transport
