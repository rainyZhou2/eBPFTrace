# SPDX-License-Identifier: Apache-2.0
import os
import re
import threading

from etrace_capabilities import read_document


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
            op.channel, op.segment, op.attempt, op.device_uuid, op.bridge_id, op.nbytes, op.name, op.direction)


class ProtocolEvidence:
    def __init__(self, job, host):
        self._segments = _segments(job, host)
        self._pending = {}
        self._lock = threading.Lock()

    def record(self, op, begin, end):
        key = _key(op)
        with self._lock:
            if key in self._pending:
                self._pending[key] = None
                raise ValueError("ambiguous progress service")
            if len(self._pending) >= 4096:
                raise BufferError("progress observation limit")
            self._pending[key] = (begin, end)

    def consume(self, op):
        key = _key(op)
        transport = None
        with self._lock:
            service = self._pending.pop(key, None)
            if op.segment is not None and op.name == "point_to_point" and len(op.members) == 2:
                peer = op.members[0] if op.members[1] == op.rank else op.members[1]
                if op.direction == f"{peer}->{op.rank}":
                    segment = self._segments.pop((*key[:5], peer, op.channel, op.segment, op.attempt), None)
                    if segment:
                        if segment[0] != op.nbytes:
                            raise ValueError("transport length conflict")
                        transport = segment[1]
        return service, transport
