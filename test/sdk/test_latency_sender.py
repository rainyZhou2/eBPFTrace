import errno
import json
import os
from pathlib import Path
import socket
import struct
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import etrace_flight_recorder as sdk
from etrace_latency import BufferedLatencySender


class BufferedLatencyTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(tmp.cleanup)
        self.path = tmp.name + "/latency"
        self.receiver = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.addCleanup(self.receiver.close)
        self.receiver.bind(self.path)
        self.receiver.settimeout(1)
        Path(self.path + ".capabilities").write_text('{"stream_receipts":1}')

    def sender(self, **settings):
        stream = BufferedLatencySender(self.path, job_id="job", clock_error_ns=1, **settings)
        self.addCleanup(stream.close)
        return stream

    def receipt(self):
        data = self.receiver.recv(2048)
        self.assertTrue(data.startswith(b"ETRACE/1 "))
        return json.loads(data[9:])

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux datagram pressure")
    def test_admitted_burst_survives_receiver_pause(self):
        for binary in (0, 1):
            Path(self.path + ".capabilities").write_text(json.dumps(dict(
                stream_receipts=1, latency_frame=binary, latency_pidns=os.stat("/proc/self/ns/pid").st_ino)))
            count = 2048
            stream = self.sender(capacity=count)
            with stream:
                for i in range(count):
                    self.assertTrue(stream.submit("TPOT", i + 1, i + 2))
                time.sleep(.32)
                source = self.receipt()["source"]
                sequences = []
                frames = 0
                while len(sequences) < count:
                    try:
                        data = self.receiver.recv(4096)
                    except TimeoutError:
                        break
                    if binary:
                        magic, size, job, host, flags, uid, first, error = struct.unpack_from("<4sHHHH16sQQ", data)
                        self.assertEqual((magic, job, host, flags, uid.hex(), error), (b"ETL1", 3, 0, 0, source, 1))
                        self.assertEqual(data[44:47], b"job")
                        self.assertTrue(1 <= size <= 64)
                        self.assertEqual(len(data), 47 + 17 * size)
                        for offset, item in enumerate(struct.iter_unpack("<BQQ", data[47:])):
                            self.assertEqual(item, (2, first + offset, first + offset + 1))
                        sequences.extend(range(first, first + size))
                        frames += 1
                    else:
                        sequences.append(json.loads(data)["id"]["sequence"])
            self.assertEqual(stream.stats().dropped, 0, stream.stats())
            self.assertEqual(sequences, list(range(1, count + 1)))
            self.assertEqual(self.receipt()["sent"], count)
            if binary:
                self.assertLess(frames, count // 2)

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux PID namespaces")
    def test_replaced_agent_does_not_receive_unnegotiated_frames(self):
        Path(self.path + ".capabilities").write_text(json.dumps(dict(
            stream_receipts=1, latency_frame=1, latency_pidns=os.stat("/proc/self/ns/pid").st_ino)))
        with self.sender() as stream:
            self.assertTrue(stream.submit("STEP", 1, 2))
            self.receipt()
            self.assertTrue(self.receiver.recv(4096).startswith(b"ETL1"))
            os.unlink(self.path)
            next_agent = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
            self.addCleanup(next_agent.close)
            next_agent.bind(self.path)
            next_agent.settimeout(1)
            self.assertTrue(stream.submit("STEP", 3, 4))
            self.assertEqual(json.loads(next_agent.recv(4096))["id"]["sequence"], 2)
        self.assertEqual((stream.stats().sent, stream.stats().frames), (2, 1))

    def test_unrelated_pid_namespace_uses_the_single_event_protocol(self):
        Path(self.path + ".capabilities").write_text('{"stream_receipts":1,"latency_frame":1,"latency_pidns":1}')
        with self.sender() as stream:
            self.assertTrue(stream.submit("STEP", 1, 2))
        self.receipt()
        self.assertEqual(json.loads(self.receiver.recv(4096))["id"]["sequence"], 1)
        self.assertEqual(self.receipt()["sent"], 1)
        self.assertEqual(stream.stats().frames, 0)

    def test_ordered_sends_with_a_bounded_transient_retry(self):
        stream = self.sender(capacity=4)
        original = socket.socket.sendto
        attempts = []

        def busy_once(sock, data, path):
            if data.startswith(b"{"):
                attempts.append(data)
                if len(attempts) == 1:
                    raise BlockingIOError(errno.EAGAIN, "busy")
            return original(sock, data, path)

        with patch.object(socket.socket, "sendto", busy_once), stream:
            for i, kind in enumerate(("STEP", "TTFT", "TPOT")):
                self.assertTrue(stream.submit(kind, 10 + i, 11 + i))
        self.assertEqual(attempts[0], attempts[1])
        opened = self.receipt()
        events = [json.loads(self.receiver.recv(4096)) for _ in range(3)]
        self.assertEqual([e["id"]["sequence"] for e in events], [1, 2, 3])
        self.assertEqual({e["id"]["source_instance"] for e in events}, {opened["source"]})
        self.assertEqual([e["observation"]["kind"] for e in events], ["STEP", "TTFT", "TPOT"])
        self.assertEqual(self.receipt()["sent"], 3)
        stats = stream.stats()
        self.assertEqual((stats.sent, stats.retries, stats.pending, stats.dropped), (3, 1, 0, 0))
        self.assertFalse(stream.submit("TTFT", 20, 21))
        stream.close()

    def overflow(self, recover):
        stream = self.sender(capacity=1)
        entered, release = threading.Event(), threading.Event()
        original = sdk.EventSender.emit_latency

        def slow(sender, *args, **kwargs):
            entered.set()
            if not release.wait(2):
                raise TimeoutError("test transport timeout")
            return original(sender, *args, **kwargs)

        with patch.object(sdk.EventSender, "emit_latency", slow), stream:
            try:
                self.assertTrue(stream.submit("STEP", 1, 2))
                self.assertTrue(entered.wait(1))
                self.assertTrue(stream.submit("TTFT", 2, 3))
                self.assertFalse(stream.submit("TTFT", 3, 4))
                self.assertEqual(stream.stats().queue_full, 1)
            finally:
                release.set()
            self.receipt()
            for expected in (1, 2):
                self.assertEqual(json.loads(self.receiver.recv(4096))["id"]["sequence"], expected)
            if recover:
                self.assertTrue(stream.submit("TPOT", 4, 5))
                self.assertEqual(json.loads(self.receiver.recv(4096))["id"]["sequence"], 4)
        final = self.receipt()
        self.assertTrue(final["closed"])
        self.assertEqual(stream.stats().dropped, 1)
        return final["last"], final["sent"], final["dropped"]

    def test_overflow_keeps_the_final_gap_in_the_receipt(self):
        self.assertEqual(self.overflow(recover=False), (3, 2, 1))

    def test_recovery_after_overflow_preserves_the_interior_gap(self):
        self.assertEqual(self.overflow(recover=True), (4, 3, 1))

    def test_exhausting_transient_retries_does_not_block_the_next_event(self):
        stream = self.sender(capacity=2, max_age_ms=1000)
        original = socket.socket.sendto
        attempts = []

        def backpressure(sock, data, path):
            if data.startswith(b"{") and json.loads(data)["id"]["sequence"] == 1:
                attempts.append(data)
                raise BlockingIOError(errno.ENOBUFS, "full")
            return original(sock, data, path)

        with patch.object(socket.socket, "sendto", backpressure), stream:
            self.assertTrue(stream.submit("TTFT", 1, 2))
            self.assertTrue(stream.submit("TPOT", 2, 3))
        self.assertEqual(len(set(attempts)), 1)
        self.assertLessEqual(len(attempts), 26)
        self.receipt()
        self.assertEqual(json.loads(self.receiver.recv(4096))["id"]["sequence"], 2)
        final = self.receipt()
        self.assertEqual((final["last"], final["sent"], final["dropped"]), (2, 1, 1))
        stats = stream.stats()
        self.assertEqual((stats.retries, stats.failed, stats.sent, stats.pending), (len(attempts) - 1, 1, 1, 0))

    def test_expiry_and_shutdown_do_not_claim_delivery(self):
        stream = self.sender(capacity=4, max_age_ms=40)
        entered, release = threading.Event(), threading.Event()
        original = sdk.EventSender.emit_latency

        def slow(sender, *args, **kwargs):
            entered.set()
            if not release.wait(2):
                raise TimeoutError("test transport timeout")
            return original(sender, *args, **kwargs)

        with patch.object(sdk.EventSender, "emit_latency", slow), stream:
            try:
                self.assertTrue(stream.submit("TTFT", 1, 2))
                self.assertTrue(entered.wait(1))
                self.assertTrue(stream.submit("TTFT", 2, 3))
                time.sleep(.06)
            finally:
                release.set()
        stats = stream.stats()
        self.assertEqual((stats.expired, stats.sent, stats.pending), (1, 1, 0))
        self.receipt()
        self.receiver.recv(4096)
        self.assertEqual(self.receipt()["dropped"], 1)

    def test_validation_and_permanent_error(self):
        for invalid in ({"capacity": 0}, {"capacity": 65537}, {"capacity": True}, {"max_age_ms": 0}):
            with self.assertRaises(ValueError):
                self.sender(**invalid)
        with self.sender() as stream:
            with self.assertRaises(ValueError):
                stream.submit("TTFT", 2, 1)
            self.receiver.close()
            self.assertTrue(stream.submit("TPOT", 2, 3))
        stats = stream.stats()
        self.assertEqual((stats.submitted, stats.failed, stats.sent, stats.retries), (1, 1, 0, 0))
        self.assertGreater(stats.receipt_errors, 0)

    def test_close_propagates_worker_cleanup_failure(self):
        stream = BufferedLatencySender(self.path, job_id="job", clock_error_ns=1)
        original = sdk.EventSender.close

        def close_and_fail(sender):
            original(sender)
            raise TimeoutError("receipt cleanup")

        with patch.object(sdk.EventSender, "close", close_and_fail):
            with self.assertRaisesRegex(RuntimeError, "worker failed") as failure:
                stream.close()
        self.assertIsInstance(failure.exception.__cause__, TimeoutError)

    def test_concurrent_overload_and_timeout_close_cancel_queued_work(self):
        stream = self.sender(capacity=4)
        entered, release = threading.Event(), threading.Event()
        original = sdk.EventSender.emit_latency

        def pause(sender, *args, **kwargs):
            entered.set()
            if not release.wait(2):
                raise TimeoutError("test transport timeout")
            return original(sender, *args, **kwargs)

        with patch.object(sdk.EventSender, "emit_latency", pause):
            try:
                self.assertTrue(stream.submit("TTFT", 1, 2))
                self.assertTrue(entered.wait(1))
                workers = [threading.Thread(target=stream.submit, args=("TPOT", 2, 3)) for _ in range(8)]
                for worker in workers:
                    worker.start()
                for worker in workers:
                    worker.join(1)
                    self.assertFalse(worker.is_alive())
                with self.assertRaises(TimeoutError):
                    stream.close(timeout=.001)
                self.assertFalse(stream.submit("STEP", 3, 4))
            finally:
                release.set()
            stream.close()
        stats = stream.stats()
        self.assertEqual((stats.queue_full, stats.cancelled, stats.sent, stats.pending), (4, 4, 1, 0))
        self.receipt()
        self.receiver.recv(4096)
        final = self.receipt()
        self.assertEqual((final["last"], final["dropped"]), (9, 8))
