"""Bounded asynchronous STEP, TTFT and TPOT delivery over the SDK datagram protocol."""

from dataclasses import dataclass
import errno
import os
import random
import struct
import threading
import time

from etrace_flight_recorder import EventSender, LATENCY_KINDS, validate_latency


_RECORD = struct.Struct("<QBQQQ")


_HEADER = struct.Struct("<4sHHHH16sQQ")
_INTERVAL = struct.Struct("<BQQ")
_MAX_FRAME = 64


class _LatencyStream(EventSender):
    def __init__(self, *args, **kwargs):
        self.cancel = threading.Event()
        self.frames = 0
        self._deadline = 0
        super().__init__(*args, **kwargs)
        version = self._capabilities.get("latency_frame")
        namespace = self._capabilities.get("latency_pidns")
        self.latency_frame = False
        if self._heartbeat and type(version) is int and version == 1 and type(namespace) is int:
            try:
                if namespace == os.stat("/proc/self/ns/pid").st_ino:
                    self._peer = os.stat(self.path)
                    self._socket.connect(self.path)
                    self.latency_frame = True
            except OSError:
                self.latency_frame = False

    def frame_available(self):
        if self.latency_frame:
            try:
                self.latency_frame = os.path.samestat(self._peer, os.stat(self.path))
            except OSError:
                self.latency_frame = False
        return self.latency_frame

    def _write_datagram(self, payload):
        limit = time.monotonic() + .75
        if self._deadline and not payload.startswith(b"ETRACE/1 "):
            limit = min(limit, self._deadline / 1e9)
        for attempt in range(26):
            try:
                if payload.startswith(b"ETL1"):
                    return self._socket.send(payload)
                return super()._write_datagram(payload)
            except OSError as error:
                if attempt == 25 or error.errno not in (errno.EAGAIN, errno.EWOULDBLOCK, errno.ENOBUFS):
                    raise
                delay = min(.0001 * (1 << attempt), .06, limit - time.monotonic())
                if delay <= 0 or self.cancel.wait(random.uniform(delay / 2, delay)) or time.monotonic() >= limit:
                    raise
                self.delivery_retries += 1

    def send_intervals(self, records):
        ticket, code, begin, end, self._deadline = records[0]
        if ticket > self.sequence + 1:
            self._skip_latency(ticket - self.sequence - 1)
        if not self.latency_frame:
            return self.emit_latency(LATENCY_KINDS[code], begin, end)
        provider = "etrace-pytorch"
        job, host = self.job.encode(), self.host.encode()
        with self._lock:
            opening = provider not in self._sources
            failures = self.receipt_errors
            source, _ = self._advance(provider, len(records))
            if opening and failures != self.receipt_errors:
                self.latency_frame = False
                self.dropped += len(records)
                return False
            header = _HEADER.pack(b"ETL1", len(records), len(job), len(host), 0,
                                  bytes.fromhex(source), ticket, self.error)
            payload = header + job + host + b"".join(_INTERVAL.pack(*row[1:4]) for row in records)
            try:
                sent = self._write_datagram(payload) == len(payload)
            except OSError:
                sent = False
            if sent:
                self.frames += 1
                self._sent[provider] = self._sent.get(provider, 0) + len(records)
            else:
                self.dropped += len(records)
            return sent


@dataclass(frozen=True)
class LatencyStats:
    submitted: int
    sent: int
    queue_full: int
    expired: int
    failed: int
    cancelled: int
    peak_queued: int
    retries: int
    receipt_errors: int
    frames: int = 0

    @property
    def dropped(self):
        return self.queue_full + self.expired + self.failed + self.cancelled

    @property
    def pending(self):
        return self.submitted - self.sent - self.dropped


class BufferedLatencySender:
    """A single ordered source. Submit reports local admission. Close drains the source."""

    def __init__(self, socket_path, *, job_id, clock_error_ns, host_id="", capacity=4096, max_age_ms=None):
        if type(capacity) is not int or not 1 <= capacity <= 65536:
            raise ValueError("invalid latency queue capacity")
        if max_age_ms is not None and (type(max_age_ms) is not int or not 1 <= max_age_ms <= 1000):
            raise ValueError("invalid latency age budget")
        self._owner = os.getpid()
        self._capacity = capacity
        self._age_ns = (max_age_ms or 0) * 1_000_000
        self._records = bytearray(capacity * _RECORD.size)
        self._head = self._size = self._peak = 0
        self._submitted = self._sent = self._full = self._expired = self._failed = self._cancelled = 0
        self._ready = threading.Condition()
        self._closing = self._abort = False
        self._fault = None
        self._worker = threading.Thread(target=self._deliver, name="etrace-latency", daemon=True)
        self._sender = _LatencyStream(socket_path, job_id=job_id, host_id=host_id, clock_error_ns=clock_error_ns)
        try:
            self._worker.start()
        except BaseException:
            self._sender.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def _check_owner(self):
        if os.getpid() != self._owner:
            raise RuntimeError("create a new latency sender after fork")

    def submit(self, kind, begin_ns, end_ns):
        self._check_owner()
        validate_latency(kind, begin_ns, end_ns, self._sender.error)
        code = LATENCY_KINDS.index(kind)
        with self._ready:
            if self._closing:
                return False
            self._submitted += 1
            if self._size == self._capacity:
                self._full += 1
                return False
            slot = (self._head + self._size) % self._capacity
            _RECORD.pack_into(self._records, slot * _RECORD.size, self._submitted, code, begin_ns, end_ns,
                              time.monotonic_ns() + self._age_ns if self._age_ns else 0)
            self._size += 1
            self._peak = max(self._peak, self._size)
            if self._size == 1:
                self._ready.notify()
            return True

    def stats(self):
        self._check_owner()
        with self._ready:
            return LatencyStats(self._submitted, self._sent, self._full, self._expired, self._failed,
                                self._cancelled, self._peak, self._sender.delivery_retries, self._sender.receipt_errors,
                                self._sender.frames)

    def close(self, timeout=2.0):
        self._check_owner()
        if type(timeout) not in (int, float) or not 0 < timeout <= 30:
            raise ValueError("invalid shutdown timeout")
        with self._ready:
            self._closing = True
            self._ready.notify()
        self._worker.join(timeout)
        if self._worker.is_alive():
            with self._ready:
                self._abort = True
                self._sender.cancel.set()
            raise TimeoutError("latency sender did not quiesce")
        if self._fault is not None:
            raise RuntimeError("latency delivery worker failed") from self._fault

    def _deliver(self):
        try:
            try:
                self._drain()
            finally:
                self._finish()
        except Exception as error:
            with self._ready:
                self._fault = error
                self._failed = self._submitted - self._sent - self._full - self._expired - self._cancelled

    def _finish(self):
        with self._ready:
            self._closing = True
            tail = self._submitted - self._sender.sequence
        try:
            # Retain ticket holes, including an overflow after the last delivered event.
            if tail:
                self._sender._skip_latency(tail)
        finally:
            self._sender.close()

    def _drain(self):
        while True:
            with self._ready:
                self._ready.wait_for(lambda: self._size or self._closing)
                if self._abort:
                    self._cancelled += self._size
                    return
                if not self._size:
                    return
                records = []
                for _ in range(min(self._size, _MAX_FRAME if self._sender.latency_frame else 1)):
                    item = _RECORD.unpack_from(self._records, self._head * _RECORD.size)
                    if records and item[0] != records[-1][0] + 1:
                        break
                    records.append(item)
                    self._head = (self._head + 1) % self._capacity
                    self._size -= 1
            if self._age_ns:
                now = time.monotonic_ns()
                stale = sum(row[4] <= now for row in records)
                if stale:
                    with self._ready:
                        self._expired += stale
                    records = records[stale:]
                    if not records:
                        continue
            if self._sender.frame_available():
                sent = len(records) if self._sender.send_intervals(records) else 0
            else:
                sent = sum(self._sender.send_intervals([row]) for row in records)
            with self._ready:
                self._sent += sent
                self._failed += len(records) - sent
