# SPDX-License-Identifier: Apache-2.0
"""End-to-end distributed training boundary delivery over a real datagram socket."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from etrace_flight_recorder import EventSender
from inference import DistributedTraining, TrainingUnit


class TrainingBoundaries(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = os.path.join(folder.name, "training.socket")
        caps = self.path + ".capabilities"
        Path(caps).write_text(json.dumps(dict(contract_revision=1, payload_tags=[35], stream_receipts=1)))
        os.chmod(caps, 0o600)
        config = patch.dict(os.environ, ETRACE_CAPABILITIES_FILE=caps)
        config.start()
        self.addCleanup(config.stop)
        self.receiver = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.addCleanup(self.receiver.close)
        self.receiver.bind(self.path)
        self.receiver.settimeout(0.1)
        self.sender = EventSender(self.path, job_id="train", host_id="host", clock_error_ns=1000)
        self.addCleanup(self.sender.close)

    def callback(self, library=None, **options):
        cb = DistributedTraining(self.sender, rank=2, world_size=4, parallel_mode="DDP", step_contract="ALL",
                                 engine_version="torch2", engine_epoch=10, run_key="attempt", native_library=library,
                                 **options)
        self.addCleanup(cb.close)
        return cb

    def receive(self, *, paused=False):
        events, receipts = [], []
        pause, stopped = threading.Event(), threading.Event()
        if not paused:
            pause.set()

        def loop():
            if not pause.wait(5):
                return
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                try:
                    row = self.receiver.recv(65536)
                except socket.timeout:
                    if stopped.is_set():
                        return
                else:
                    if row.startswith(b"ETRACE/1 "):
                        receipts.append(json.loads(row[9:]))
                    else:
                        events.append(json.loads(row))
            raise TimeoutError("training test receiver timed out")

        pool = ThreadPoolExecutor(max_workers=1)
        self.addCleanup(pool.shutdown)
        self.addCleanup(stopped.set)
        self.addCleanup(pause.set)
        result = pool.submit(loop)

        def drain():
            stopped.set()
            result.result(timeout=5)
            return events, receipts

        return pause, drain

    def test_default_bound_step_preserves_token_and_latency(self):
        _, drain = self.receive()
        with self.callback() as cb:
            step = cb.bind_phase("STEP", parallel_group="S:1")
            step(123, 1000, 2000)
        self.sender.close()
        events, _ = drain()
        self.assertEqual(len(events), 2)
        self.assertEqual(events[0]["workload_phase"]["unit_key"], TrainingUnit(123, 0, 0, "S:1", 2).token())
        self.assertEqual(events[1]["observation"]["kind"], "STEP")
        with self.assertRaises(RuntimeError):
            step(124, 1000, 2000)

    def test_contract_downgrade_retains_only_positive_observations(self):
        _, drain = self.receive()
        with self.callback("/no/plugin.so", contract_revision=0) as cb:
            cb.bind_phase("COLLECTIVE", parallel_group="x")(1, 1, 2)
            cb.bind_phase("STEP", parallel_group="x")(2, 1, 2)
        self.sender.close()
        events, _ = drain()
        self.assertEqual(cb.unsupported_contract, 2)
        self.assertEqual([e["provider"] for e in events], ["etrace-pytorch"])

    def test_bound_phase_rejects_unsupported_fields_and_unsafe_files(self):
        with self.callback("relative.so") as cb:
            for phase, group in (("unknown", "x"), ("STEP", "bad group"), ("STEP", "world")):
                with self.assertRaises(ValueError):
                    cb.bind_phase(phase, parallel_group=group)
        path = Path(self.path + ".so")
        path.touch()
        path.chmod(0o666)
        with self.callback(str(path)) as cb, self.assertRaises(ValueError):
            cb.bind_phase("STEP", parallel_group="world")

    @unittest.skipUnless(os.environ.get("ETRACE_TRAINING_LIBRARY"), "requires the native training extension")
    def test_native_equivalence_and_receipts(self):
        _, drain = self.receive()
        data = [(0, 1, 4), (1, 5, 5), (2**64 - 1, 8, 10)]
        group = "id+/.:_-9"
        with self.callback() as ordinary:
            for i, a, b in data:
                for phase in ("STEP", "COLLECTIVE"):
                    ordinary.phase(TrainingUnit(i, 0, 0, group, 2), phase, a, b)
        with self.callback(os.environ["ETRACE_TRAINING_LIBRARY"]) as cb:
            step = cb.bind_phase("STEP", parallel_group=group)
            collective = cb.bind_phase("COLLECTIVE", parallel_group=group)
            with self.assertRaises(ValueError):
                cb.bind_phase("STEP", parallel_group="other")
            for i, a, b in data:
                step(i, a, b)
                collective(i, a, b)
            for invalid in ((True, 1, 2), (-1, 1, 2), (2**64, 1, 2), (1, 0, 1), (2, 3, 1),
                            (1, 1, 2**63-1000), (1, 1, True), (1, 1.5, 3)):
                with self.assertRaises(ValueError):
                    step(*invalid)
        cb.close()
        with self.assertRaises(RuntimeError):
            step(1, 1, 2)
        self.sender.close()
        events, receipts = drain()
        self.assertEqual(len(events), 16)
        self.assertEqual(self.sender.sequence, len(events))
        self.assertEqual((cb.dropped, cb.delivery_errors, self.sender.receipt_errors), (0, 0, 0))
        closed = [r for r in receipts if r["closed"]]
        self.assertEqual(len(closed), 4)
        for item in closed:
            ids = [e["id"]["sequence"] for e in events if e["id"]["source_instance"] == item["source"]]
            self.assertEqual(ids, list(range(1, item["sent"] + 1)))
            self.assertEqual(item["last"], item["sent"])
        for event in events:
            event.pop("id")
        self.assertEqual(events[:8], events[8:])

    @unittest.skipUnless(os.environ.get("ETRACE_TRAINING_LIBRARY"), "requires the native training extension")
    def test_reused_envelopes_refresh_timestamps_and_sequence_without_receipts(self):
        Path(self.path + ".capabilities").write_text(json.dumps(dict(contract_revision=1, payload_tags=[35])))
        self.receiver.settimeout(2)
        with EventSender(self.path, job_id="job", host_id="node", clock_error_ns=37) as sender:
            with DistributedTraining(sender, rank=1, world_size=2, parallel_mode="DDP", step_contract="ALL",
                                     engine_version="torch2", engine_epoch=10, run_key="attempt",
                                     native_library=os.environ["ETRACE_TRAINING_LIBRARY"]) as cb:
                step = cb.bind_phase("STEP", parallel_group="world")
                collective = cb.bind_phase("COLLECTIVE", parallel_group="world")
                lib, handle = cb._native._lib, cb._native._handle
                with self.assertRaises(TypeError):
                    lib.push(handle, True, 1, 2)
                sources = {}
                counts = {"etrace-workload": 0, "etrace-pytorch": 0}
                for i, begin in enumerate((1, 2**63 - 100, 42)):
                    for callback in (step, collective):
                        callback(i, begin, begin + 3)
                        providers = ("etrace-workload", "etrace-pytorch") if callback is step else ("etrace-workload",)
                        for provider in providers:
                            event = json.loads(self.receiver.recv(65536))
                            self.assertEqual(event["provider"], provider)
                            counts[provider] += 1
                            source = sources.setdefault(provider, event["id"]["source_instance"])
                            self.assertEqual(event["id"], dict(sequence=counts[provider], source_instance=source))
                            payload = event.get("workload_phase") or event["observation"]
                            for stamp, value in ((event["stamp"], begin), (payload["end"], begin + 3)):
                                self.assertEqual(int(stamp["raw_ns"]), value)
                                self.assertEqual(int(stamp["normalized_ns"]), value)
                                self.assertEqual(int(stamp["uncertainty_ns"]), 37)
            self.assertEqual(len(set(sources.values())), 2)
            self.assertEqual((sender.sequence, cb.delivery_errors, cb.dropped), (9, 0, 0))
            with self.assertRaises(RuntimeError):
                lib.push(handle, True, 99, 20, 21)
            with self.assertRaises(RuntimeError):
                lib.close(handle, 0)

    @unittest.skipUnless(os.environ.get("ETRACE_TRAINING_LIBRARY"), "requires the native training extension")
    def test_native_replaces_stale_identity_and_clock_fields_in_template(self):
        from inference._training_native import _library

        lib = _library(os.environ["ETRACE_TRAINING_LIBRARY"])
        _, drain = self.receive()
        unit = TrainingUnit(0, 0, 0, "world", 2)
        stale = dict(host_id="other", job_id=88, provider=[], schema_version=42,
                     id=dict(source_instance="other", sequence=4, extra=True))
        stamp = dict(domain="unix", raw_ns=99, normalized_ns="incorrect", calibration_epoch="1",
                     uncertainty_ns="1000")
        template = dict(stale, stamp=stamp, workload_phase=dict(
            end=stamp, unit_key=unit.token(), parallel_group="world", rank=2, global_step=4, phase=False))
        observation = dict(stale, id=dict(source_instance=4, sequence="old"),
                           observation=dict(kind="STEP", end={}))
        config = dict(host="host", job="train", path=self.path, clock_error_ns=1000, capacity=10,
                      receipts=True, phase=template, observation=observation)
        handle = lib.open(json.dumps(config).encode())
        records = [(2**64 - 1, 2**62), (0, 1)]
        try:
            for step, begin in records:
                self.assertTrue(lib.push(handle, True, step, begin, begin + 2))
        finally:
            counters = lib.close(handle, 2000)
        self.assertEqual(counters, (0, 0, 0, 4, 0))
        events, receipts = drain()
        sources = {row["provider"]: row["source"] for row in receipts if row["closed"]}
        self.assertEqual(len(events), 4)
        for index, (step, begin) in enumerate(records):
            phase, latency = events[2 * index:2 * index + 2]
            for provider, event in (("etrace-workload", phase), ("etrace-pytorch", latency)):
                self.assertEqual(event["id"], dict(source_instance=sources[provider], sequence=index + 1))
                self.assertEqual((event["provider"], event["host_id"], event["job_id"], event["schema_version"]),
                                 (provider, "host", "train", 1))
            payload = phase["workload_phase"]
            self.assertEqual((payload["global_step"], payload["phase"]), (str(step), "STEP"))
            self.assertEqual(payload["unit_key"], TrainingUnit(step, 0, 0, "world", 2).token())
            for field, value in ((phase["stamp"], begin), (payload["end"], begin + 2)):
                self.assertEqual(field, dict(stamp, raw_ns=str(value), normalized_ns=str(value)))

    @unittest.skipUnless(os.environ.get("ETRACE_TRAINING_LIBRARY"), "requires the native training extension")
    def test_collective_only_and_noop_do_not_invent_streams(self):
        _, drain = self.receive()
        for count in (0, 1):
            with self.callback(os.environ["ETRACE_TRAINING_LIBRARY"]) as cb:
                record = cb.bind_phase("COLLECTIVE", parallel_group="world")
                if count:
                    record(45, 1, 2)
        events, receipts = drain()
        self.assertEqual(len(events), 1)
        self.assertEqual([r["provider"] for r in receipts if r["closed"]], ["etrace-workload"])

    @unittest.skipUnless(os.environ.get("ETRACE_TRAINING_LIBRARY"), "requires the native training extension")
    def test_cuda_scope_uses_original_resource_binding(self):
        _, drain = self.receive()
        uuid = "a" * 32
        inventory = Path(self.path + ".gpu")
        inventory.write_text(json.dumps(dict(job_id="train", host_id="host",
                                             devices=[dict(uuid=uuid, generation=8)])))
        inventory.chmod(0o600)
        with patch.dict(os.environ, ETRACE_DEVICE_MAP_FILE=str(inventory)), EventSender(
                self.path, job_id="train", host_id="host", clock_error_ns=1) as sender:
            with DistributedTraining(sender, rank=2, world_size=4, parallel_mode="DDP", step_contract="ALL",
                                     engine_version="torch2", engine_epoch=10, run_key="attempt",
                                     native_library=os.environ["ETRACE_TRAINING_LIBRARY"]) as cb:
                record = cb.bind_phase("COLLECTIVE", parallel_group="world")
                with cb.cuda_scope(device_uuid=uuid, session="session", context=2, stream=1, generation=3,
                                   valid_from_ns=1, valid_until_ns=1000):
                    record(7, 20, 21)
                record(8, 30, 31)
        events, _ = drain()
        by_step = {e["workload_phase"]["global_step"]: e for e in events}
        self.assertEqual([r["kind"] for r in by_step["7"]["resources"]], ["gpu", "cuda_context", "cuda_stream"])
        self.assertNotIn("resources", by_step["8"])

    @unittest.skipUnless(os.environ.get("ETRACE_TRAINING_LIBRARY"), "requires the native training extension")
    def test_timed_close_cancels_remaining_queue_and_invalidates_bound_callables(self):
        cb = self.callback(os.environ["ETRACE_TRAINING_LIBRARY"], queue_capacity=8192)
        record = cb.bind_phase("STEP", parallel_group="world")
        # Leave the bound receiver unread to exercise the in-flight retry budget.
        for i in range(8000):
            record(i, 1, 2)
        start = time.monotonic()
        with self.assertRaises(TimeoutError):
            cb.close(0.01)
        cb.close()
        self.assertLess(time.monotonic() - start, 2)
        self.assertGreater(cb.dropped, 0)
        with self.assertRaises(RuntimeError):
            record(1, 1, 2)

    @unittest.skipUnless(os.environ.get("ETRACE_TRAINING_LIBRARY"), "requires the native training extension")
    def test_bounded_queue_preserves_loss_evidence(self):
        resume, drain = self.receive(paused=True)
        with self.callback(os.environ["ETRACE_TRAINING_LIBRARY"], queue_capacity=2) as cb:
            record = cb.bind_phase("COLLECTIVE", parallel_group="world")
            for i in range(1000):
                record(i, 1, 2)
            resume.set()
        events, _ = drain()
        self.assertGreater(cb.dropped, 0)
        self.assertTrue(any("gap" in e for e in events) or cb.delivery_errors)

    @unittest.skipUnless(os.environ.get("ETRACE_TRAINING_LIBRARY"), "requires the native training extension")
    def test_overflow_follows_previously_admitted_boundaries(self):
        self.receiver.settimeout(2)
        with self.callback(os.environ["ETRACE_TRAINING_LIBRARY"], queue_capacity=2) as cb:
            emit = cb.bind_phase("COLLECTIVE", parallel_group="world")
            for step in range(1000):
                emit(step, 1, 2)
                if cb.dropped:
                    break
            self.assertEqual(cb.dropped, 1)
            opened = self.receiver.recv(65536)
            self.assertTrue(opened.startswith(b"ETRACE/1 "))
            events = [json.loads(self.receiver.recv(65536)) for _ in range(step + 1)]
            self.assertEqual(events[-1].get("gap"), dict(first_missing=step + 1, last_missing=step + 1,
                                                         reason="workload_queue_overflow"))
            self.assertEqual(events[-1]["id"]["sequence"], step + 2)
            self.assertEqual([(e["id"]["sequence"], int(e["workload_phase"]["global_step"])) for e in events[:-1]],
                             [(i + 1, i) for i in range(step)])
            # Cycle both slots and verify that no earlier gap is reported a second time.
            for i in range(step + 1, step + 4):
                emit(i, 3, 4)
                event = json.loads(self.receiver.recv(65536))
                self.assertEqual(event["workload_phase"]["global_step"], str(i))
                self.assertEqual(event["id"]["sequence"], i + 2)
        closed = self.receiver.recv(65536)
        self.assertTrue(closed.startswith(b"ETRACE/1 "))
        receipt = json.loads(closed[9:])
        self.assertTrue(receipt["closed"])
        self.assertEqual(receipt["source"], json.loads(opened[9:])["source"])
        self.assertEqual((receipt["last"], receipt["sent"], receipt["dropped"]), (step + 5, step + 4, 1))
        self.assertEqual((cb.dropped, cb.delivery_errors, self.sender.receipt_errors), (1, 0, 0))

    @unittest.skipUnless(os.environ.get("ETRACE_TRAINING_LIBRARY"), "requires the native training extension")
    def test_native_close_during_production(self):
        _, drain = self.receive()
        cb = self.callback(os.environ["ETRACE_TRAINING_LIBRARY"])
        record = cb.bind_phase("STEP", parallel_group="world")
        start = threading.Barrier(5)

        def produce():
            start.wait(2)
            for i in range(32):
                try:
                    record(i, 1, 2)
                except RuntimeError:
                    return

        record(100, 3, 4)
        with ThreadPoolExecutor(max_workers=4) as pool:
            tasks = [pool.submit(produce) for _ in range(4)]
            start.wait(2)
            cb.close()
            for task in tasks:
                task.result(2)
        with self.assertRaises(RuntimeError):
            record(500, 1, 2)
        events, receipts = drain()
        self.assertEqual(sum(r["sent"] for r in receipts if r["closed"]), len(events))
        self.assertEqual(self.sender.sequence, len(events))
        self.assertEqual((cb.dropped, cb.delivery_errors, self.sender.receipt_errors), (0, 0, 0))
