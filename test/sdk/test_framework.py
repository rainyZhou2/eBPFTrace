import base64
import dataclasses
import errno
import json
import os
import socket
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

import etrace_flight_recorder as sdk


class FrameworkTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(directory.cleanup)
        self.path = directory.name + "/facts.sock"
        self.server = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.addCleanup(self.server.close)
        self.server.bind(self.path)
        self.server.settimeout(1)
        self.op = sdk.Collective("dp", 3, 1, 4, (0, 4), "all_reduce", 2, "float32", 8)
        self.sender = sdk.EventSender(self.path, host_id="h", job_id="j", clock_error_ns=7)
        self.addCleanup(self.sender.close)

    def read(self):
        data = self.server.recv(65536)
        if os.environ.get("ETRACE_PROTO_TEST"):
            from causality.v1.events_pb2 import Event
            from google.protobuf.json_format import Parse
            Parse(data, Event())
        return json.loads(data)

    def test_negotiated_stream_reports_last_datagram_loss_once(self):
        with open(self.path + ".capabilities", "w") as metadata:
            json.dump(dict(stream_receipts=1), metadata)
        sender = sdk.EventSender(self.path, host_id="h", job_id="j", clock_error_ns=7)
        with sender:
            self.assertTrue(sender.emit(self.op, "HOST_ARRIVAL", 101))
            start = self.server.recv(2048)
            self.assertTrue(start.startswith(b"ETRACE/1 "))
            opened = json.loads(start[9:])
            self.assertEqual(opened["last"], 0)
            self.assertFalse(opened["closed"])
            first = self.read()
            self.assertEqual(opened["source"], first["id"]["source_instance"])
            self.assertFalse(sender._send(dict(provider="etrace-pytorch", excess="x"*65536)))
        sender.close()
        final = json.loads(self.server.recv(2048)[9:])
        self.assertTrue(final["closed"])
        self.assertEqual((final["first"], final["last"], final["watermark"]), (1, 2, 2))
        self.assertEqual((final["sent"], final["dropped"]), (1, 1))
        self.assertGreater(final["pulse"], opened["pulse"])
        self.assertFalse(sender._heartbeat.is_alive())

    def test_terminal_receipt_uses_one_frozen_snapshot_and_bounded_retry(self):
        with open(self.path + ".capabilities", "w") as metadata:
            json.dump(dict(stream_receipts=1), metadata)
        for transient, limit, expected in ((errno.EAGAIN, 1, 0), (errno.ENOBUFS, 100, 1), (errno.EACCES, 1, 1)):
            sender = sdk.EventSender(self.path, job_id="j", clock_error_ns=7)
            sent = []

            def write(payload):
                if payload.startswith(b"ETRACE/1 ") and json.loads(payload[9:])["closed"]:
                    sent.append(payload)
                    if len(sent) <= limit:
                        raise OSError(transient, "simulated socket pressure")
                return len(payload)

            with patch.object(sender, "_write_datagram", side_effect=write), sender:
                self.assertTrue(sender.emit_latency("TTFT", 10, 20))
            self.assertEqual(len(set(sent)), 1)
            self.assertEqual(sender.receipt_errors, expected)
            self.assertEqual(sender.delivery_retries, len(sent) - 1)
            self.assertLessEqual(len(sent), 26)
            if transient == errno.EACCES:
                self.assertEqual(len(sent), 1)
            self.assertFalse(sender._heartbeat.is_alive())

    def test_opening_receipt_and_first_fact_share_budget_and_sequence(self):
        with open(self.path + ".capabilities", "w") as metadata:
            json.dump(dict(stream_receipts=1), metadata)
        with sdk.EventSender(self.path, job_id="j", clock_error_ns=7) as sender:
            payloads = []

            def write(payload):
                payloads.append(payload)
                if len(payloads) in (1, 3):
                    raise BlockingIOError(errno.EAGAIN, "busy")
                return len(payload)

            with patch.object(sender, "_write_datagram", side_effect=write):
                self.assertTrue(sender.emit_latency("TTFT", 10, 20, allow_yield=True, retry_budget_ms=100))
            self.assertEqual((sender.receipt_errors, sender.delivery_retries), (0, 2))
            self.assertEqual(payloads[::2], payloads[1::2])
            self.assertEqual(json.loads(payloads[0][9:])["last"], 0)
            self.assertEqual(json.loads(payloads[-1])["id"]["sequence"], 1)

    def test_wire_identity_phase_and_sequence(self):
        self.assertTrue(self.sender.emit(self.op, "HOST_ARRIVAL", 101))
        self.assertTrue(self.sender.emit(self.op, "ENQUEUED", 103))
        first, second = self.read(), self.read()
        self.assertEqual(first["schema_version"], 1)
        self.assertEqual(first["provider"], "etrace-pytorch")
        self.assertEqual(first["actor"]["kind"], "thread")
        self.assertEqual(first["stamp"]["uncertainty_ns"], 7)
        self.assertEqual(first["stamp"]["normalized_ns"], 101)
        self.assertEqual(first["resources"][0]["generation"], 3)
        self.assertEqual(first["resources"][0]["scope"], "j")
        self.assertEqual(base64.b64decode(first["resources"][0]["opaque_id"]), b"dp")
        self.assertEqual(first["collective"]["members"], [0, 4])
        self.assertEqual(first["id"]["source_instance"], second["id"]["source_instance"])
        self.assertEqual([first["id"]["sequence"], second["id"]["sequence"]], [1, 2])
        self.assertNotIn("outcome", second["collective"])
        self.assertNotIn("dependencies", second)
        with sdk.EventSender(self.path, job_id="j", clock_error_ns=7) as new:
            self.assertTrue(new.emit(self.op, "HOST_ARRIVAL"))
        self.assertNotEqual(first["id"]["source_instance"], self.read()["id"]["source_instance"])

    def test_latency_backpressure_is_bounded_and_keeps_wire_identity(self):
        with patch.object(self.sender, "_socket", Mock()) as channel, patch.object(sdk.time, "sleep"):
            blocked = BlockingIOError(errno.EAGAIN, "queue busy")
            channel.sendto.side_effect = blocked
            self.assertFalse(self.sender.emit_latency("TTFT", 10, 11))
            self.assertEqual(channel.sendto.call_count, 1)
            channel.sendto.reset_mock()
            self.assertFalse(self.sender.emit_latency("TTFT", 12, 13, allow_yield=True))
            self.assertEqual(channel.sendto.call_count, 26)
            self.assertEqual(len({c.args[0] for c in channel.sendto.call_args_list}), 1)
            self.assertEqual(self.sender.delivery_retries, 25)
            self.assertEqual(self.sender.dropped, 2)
            self.assertEqual(self.sender.sequence, 2)
        self.assertTrue(self.sender.emit_latency("TTFT", 14, 15, allow_yield=True))
        self.assertEqual(self.read()["id"]["sequence"], 3)

    def test_explicit_latency_budget_requires_yield_and_respects_deadline(self):
        for enabled, budget in [(False, 100), (True, -1), (True, 251), (True, True)]:
            with self.assertRaises(ValueError):
                self.sender.emit_latency("TTFT", 10, 11, allow_yield=enabled, retry_budget_ms=budget)
        with patch.object(self.sender, "_socket", Mock()) as channel, patch.object(
                sdk.time, "monotonic_ns", side_effect=[0, 6_000_000]):
            channel.sendto.side_effect = BlockingIOError(errno.EAGAIN, "queue busy")
            self.assertFalse(self.sender.emit_latency("TTFT", 12, 13, allow_yield=True, retry_budget_ms=5))
            self.assertEqual(channel.sendto.call_count, 1)
            self.assertEqual(self.sender.delivery_retries, 0)

    def test_bulk_backoff_reuses_payload_and_close_cancels(self):
        started = threading.Event()
        def backpressure(payload, path):
            started.set()
            raise BlockingIOError(errno.EAGAIN, "queue busy")

        self.addCleanup(self.sender._socket.close)
        with patch.object(self.sender, "_socket", Mock()) as channel:
            def recover(payload, path):
                channel.sendto.side_effect = lambda data, dest: len(data)
                raise BlockingIOError(errno.ENOBUFS, "busy")
            channel.sendto.side_effect = recover
            self.assertTrue(self.sender.emit_latency("TTFT", 10, 11, allow_yield=True, retry_budget_ms=200))
            self.assertEqual(channel.sendto.call_count, 2)
            self.assertEqual(channel.sendto.call_args_list[0], channel.sendto.call_args_list[1])
            channel.sendto.side_effect = backpressure
            results = []
            thread = threading.Thread(target=lambda: results.append(
                self.sender.emit_latency("TTFT", 12, 13, allow_yield=True, retry_budget_ms=250)))
            thread.start()
            self.assertTrue(started.wait(1))
            self.sender.close()
            thread.join(1)
            self.assertEqual(results, [False])
            self.assertLess(channel.sendto.call_count, 28)
            self.assertFalse(self.sender.emit_latency("TTFT", 14, 15))
            self.assertEqual(self.sender.dropped, 2)

    def test_application_latency_is_an_observation_with_no_invented_dependency(self):
        for kind in ("STEP", "TTFT", "TPOT"):
            self.assertTrue(self.sender.emit_latency(kind, 100, 140))
            event = self.read()
            self.assertEqual(event["observation"]["kind"], kind)
            self.assertEqual(event["observation"]["end"]["normalized_ns"], 140)
            self.assertEqual(event["stamp"]["raw_ns"], 100)
            self.assertNotIn("dependencies", event)
        for args in (("GPU_HOST_WAIT", 100, 120), ("TTFT", 100, 99), ("TPOT", 1, 2**63)):
            with self.assertRaises(ValueError):
                self.sender.emit_latency(*args)

    def test_live_arrival_preserves_kernel_clock(self):
        with sdk.EventSender(self.path, job_id="j", clock_error_ns=1000000, host_monotonic=True) as sender:
            self.assertTrue(sender.emit(self.op, "HOST_ARRIVAL"))
            stamp = self.read()["stamp"]
            self.assertEqual(stamp["domain"], "monotonic")
            self.assertGreater(stamp["raw_ns"], 0)
            self.assertGreaterEqual(stamp["uncertainty_ns"], 1000000)
            self.assertTrue(sender.emit(self.op, "HOST_ARRIVAL", 100))
            self.assertEqual(self.read()["stamp"]["domain"], "unix")

    def test_reject_mismatch_and_nonblocking_loss(self):
        for fields in [dict(rank=3), dict(members=(4, 4)), dict(membership_epoch=0),
                       dict(nbytes=1 << 64), dict(sequence=-1), dict(root=1)]:
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                dataclasses.replace(self.op, **fields)
        with self.assertRaises(ValueError):
            self.sender.emit(self.op, "made_up")
        with self.assertRaises(ValueError):
            self.sender.emit(self.op, "HOST_ARRIVAL", 0)
        self.server.close()
        self.assertFalse(self.sender.emit(self.op, "HOST_ARRIVAL"))
        self.assertEqual(self.sender.dropped, 1)

    def test_flight_recorder_real_shape_and_redaction(self):
        row = dict(collective_seq_id=8, process_group=["2", "dp"], profiling_name="nccl:all_reduce",
                   input_sizes=[[2, 3]], input_dtypes=["Float"], state="completed",
                   time_created_ns=100, time_discovered_started_ns=140,
                   time_discovered_completed_ns=180, frames=["private"])
        dump = {"entries": [row], "pg_config": {"2": {"ranks": "[0, 4]"}}}
        self.assertEqual(self.sender.emit_dump(dump, rank=4, membership_epoch=7), 3)
        events = [self.read() for _ in range(3)]
        self.assertEqual([e["collective"]["phase"] for e in events],
                         ["ENQUEUED", "DEVICE_READY", "DEVICE_COMPLETE"])
        self.assertEqual(events[-1]["stamp"]["normalized_ns"], 140)
        self.assertGreaterEqual(events[-1]["stamp"]["uncertainty_ns"], 47)
        self.assertNotIn("private", repr(events))
        self.assertNotIn("actor", events[0])
        self.assertEqual(events[0]["collective"]["bytes"], 24)
        self.assertEqual(events[0]["collective"]["rank"], 4)
        self.assertEqual(events[0]["collective"]["sequence"], 8)
        self.assertEqual(self.sender.emit_dump(dump, rank=4, membership_epoch=7), 0)
        row.update(state="retired", time_discovered_started_ns=None, time_discovered_completed_ns=None)
        self.assertEqual(self.sender.emit_dump(dump, rank=4, membership_epoch=8), 1)
        self.assertEqual(self.read()["collective"]["phase"], "ENQUEUED")

    def test_live_and_flight_recorder_have_independent_source_sequences(self):
        row = dict(collective_seq_id=8, process_group=["2", "dp"], profiling_name="nccl:all_reduce",
                   numel=2, dtype="float32", state="completed", time_created_ns=102,
                   time_discovered_completed_ns=110)
        dump = {"entries": [row], "pg_config": {"2": {"ranks": [0, 4]}}}
        self.assertTrue(self.sender.emit(self.op, "HOST_ARRIVAL", 101))
        self.assertEqual(self.sender.emit_dump(dump, rank=4, membership_epoch=7), 2)
        self.assertTrue(self.sender.emit(self.op, "ENQUEUED", 104))
        first, start, end, last = [self.read()["id"] for _ in range(4)]
        self.assertNotEqual(first["source_instance"], start["source_instance"])
        for a, b in ((first, last), (start, end)):
            self.assertEqual(a["source_instance"], b["source_instance"])
            self.assertEqual([a["sequence"], b["sequence"]], [1, 2])
        self.assertEqual(self.sender.sequence, 4)

    def test_json_capture_uses_supported_two_argument_entrypoint(self):
        import sys
        from types import SimpleNamespace
        from unittest.mock import patch
        data = {"entries": [], "pg_config": {}}
        api = SimpleNamespace(_dump_nccl_trace_json=lambda include, active: json.dumps(data))
        dist = SimpleNamespace(get_rank=lambda: 0)
        torch = SimpleNamespace(_C=SimpleNamespace(_distributed_c10d=api), distributed=dist)
        with patch.dict(sys.modules, {"torch": torch, "torch.distributed": dist}):
            self.assertEqual(self.sender.capture(membership_epoch=1), 0)

    def test_no_invented_timestamp_or_membership(self):
        row = dict(collective_seq_id=1, rank=0, process_group=["a", "train"],
                   state="completed", profiling_name="nccl:all_reduce", numel=1, dtype="float32")
        params = dict(job_id="j", host_id="h", job_attempt="a", membership_epoch=2)
        for change in ({}, dict(members=[1, 0]), dict(members=[1], time_created_ns=2),
                       dict(members=[0], time_created_ns=5, time_discovered_completed_ns=2)):
            self.assertIsNone(sdk.translate_flight_recorder_entry(row | change, **params))


if __name__ == "__main__":
    unittest.main()
