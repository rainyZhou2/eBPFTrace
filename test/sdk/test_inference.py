# SPDX-License-Identifier: Apache-2.0
import errno
import json
import os
from fractions import Fraction
import socket
import tempfile
import threading
import unittest

from etrace_flight_recorder import EventSender
from inference import InferenceCallbacks, TrainingCallbacks, TrainingUnit


class WorkloadTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(self.directory.cleanup)
        self.path = os.path.join(self.directory.name, "facts.sock")
        self.rx = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.addCleanup(self.rx.close)
        self.rx.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 128 * 1024)
        self.rx.bind(self.path)
        self.sender = EventSender(self.path, job_id="job", host_id="h", clock_error_ns=2)
        self.addCleanup(self.sender.close)

    def read(self):
        self.rx.setblocking(False)
        events = []
        while True:
            try:
                events.append(json.loads(self.rx.recv(65536)))
            except BlockingIOError:
                return events

    def callbacks(self, engine="sglang", **kwargs):
        return InferenceCallbacks(self.sender, engine, run_key="run", engine_epoch=7, engine_version="1.2.3",
                                  **kwargs)

    def test_both_engines_share_one_batch_and_measure_distinct_ttft(self):
        ms = 1_000_000
        for engine in ("sglang", "vllm"):
            with self.subTest(engine=engine), self.callbacks(engine, contract_revision=1) as cb:
                a = cb.request("a", 20 * ms)
                b = cb.request("b", 40 * ms)
                self.assertTrue(cb.batch([a, b], "PREFILL", 50 * ms, 80 * ms, batch_id="p", generation=1))
                self.assertFalse(cb.batch([b, a], "PREFILL", 50 * ms, 80 * ms, batch_id="p", generation=1))
                with self.assertRaises(ValueError):
                    cb.output(a, 80 * ms, token_index=0, batch_id="p", generation=2)
                self.assertEqual(cb.output(a, 80 * ms, token_index=0, batch_id="p", generation=1).ttft_ns, 60 * ms)
                self.assertEqual(cb.output(b, 80 * ms, token_index=0, batch_id="p", generation=1).ttft_ns, 40 * ms)
                self.assertIsNone(cb.finish(a, 90 * ms).tpot_ns)
                cb.finish(b, 90 * ms)
            events = self.read()
            self.assertEqual((cb.dropped, cb.delivery_errors), (0, 0))
            batches = [e for e in events if "batch_membership" in e]
            self.assertEqual(len(batches), 1)
            payload = batches[0]["batch_membership"]
            self.assertEqual(int(payload["end"]["raw_ns"]) - int(batches[0]["stamp"]["raw_ns"]), 30 * ms)
            self.assertEqual([m["unit_key"] for m in payload["members"]], ["a", "b"])
            outputs = [e["workload_phase"] for e in events if e.get("workload_phase", {}).get("phase") == "OUTPUT"]
            self.assertEqual([(w["batch_id"], w["batch_generation"]) for w in outputs], [("p", "1")] * 2)
            self.assertEqual([e["observation"]["kind"] for e in events if "observation" in e], ["TTFT", "TTFT"])
            for e in events:
                if "observation" not in e:
                    self.assertEqual((e["provider"], e["contract_revision"]), ("etrace-workload", 1))
                    self.assertNotIn("dependencies", e)

    def test_packed_tokens_cancel_retry_and_branch(self):
        with self.callbacks(contract_revision=1) as cb:
            first = cb.request("u", 2)
            cb.cancel(first, 3)
            with self.assertRaises(ValueError):
                cb.output(first, 4, token_index=0)
            with self.assertRaises(ValueError):
                cb.request("u", 5)
            retry = cb.request("u", 5, attempt=2)
            cb.output(retry, 10, token_index=0, tokens=2)
            with self.assertRaises(ValueError):
                cb.output(retry, 15, token_index=1)
            measured = cb.output(retry, 23, token_index=2, tokens=2)
            self.assertEqual((measured.ttft_ns, measured.itl_ns, measured.tokens), (5, 13, 4))
            self.assertEqual(cb.finish(retry, 25).tpot_ns, Fraction(13, 3))
        facts = self.read()
        phases = [e["workload_phase"] for e in facts if "workload_phase" in e]
        self.assertEqual([p["result"] for p in phases if p["phase"] == "CANCEL"], ["CANCELLED"])
        self.assertEqual([int(p["token_index"]) for p in phases if p["phase"] == "OUTPUT"], [0, 2])
        self.assertEqual([e["observation"]["kind"] for e in facts if "observation" in e], ["TTFT"])

    def test_kv_and_measurement_boundaries(self):
        with self.callbacks(contract_revision=1) as cb:
            key = cb.request("request1", 10, branch="beam2")
            kv = dict(model_version="weights1", cache_namespace="tenant42", shard=0, generation=3)
            with self.assertRaises(ValueError):
                cb.kv(key, "KV_VERIFIED_HIT", 11, 12, input_tokens=8, reused_tokens=9, **kv)
            with self.assertRaises(ValueError):
                cb.kv(key, "KV_RECOMPUTE", 11, 12, input_tokens=8, reused_tokens=1, **kv)
            cb.kv(key, "KV_RECOMPUTE", 11, 12, input_tokens=8, **kv)
            cb.output(key, 16, token_index=0)
            cb.output(key, 30, token_index=1)
            self.assertEqual(cb.finish(key, 31).tpot_ns, 14)
        events = self.read()
        kv = next(e["workload_phase"] for e in events if e.get("workload_phase", {}).get("phase") == "KV_RECOMPUTE")
        self.assertEqual((kv["branch"], kv["cache_namespace"], int(kv["kv_generation"])), ("beam2", "tenant42", 3))
        self.assertEqual([e["observation"]["kind"] for e in events if "observation" in e], ["TTFT", "TPOT"])

    def test_legacy_only_without_explicit_revision(self):
        with self.callbacks() as cb:
            a = cb.request("a", 10)
            cb.output(a, 20, token_index=0)
            cb.finish(a, 25)
        events = self.read()
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["observation"]["kind"], "TTFT")
        self.assertNotIn("workload_phase", events[0])

    def test_preemption_and_branch_isolate_membership(self):
        with self.callbacks(contract_revision=1) as cb:
            left = cb.request("u", 1, branch="left")
            right = cb.request("u", 1, branch="right")
            cb.batch([left], "DECODE", 2, 3, batch_id="b", generation=10)
            with self.assertRaises(ValueError):
                cb.output(right, 4, token_index=0, batch_id="b", generation=10)
            cb.stage(left, "PREEMPT", 4, 5)
            with self.assertRaises(ValueError):
                cb.output(left, 6, token_index=0, batch_id="b", generation=10)
            cb.stage(left, "REQUEUE", 6, 7)
            cb.batch([left], "DECODE", 8, 9, batch_id="b", generation=11)
            cb.output(left, 10, token_index=0, batch_id="b", generation=11, boundary_ref=("boundary", 1))
        outputs = [e["workload_phase"] for e in self.read() if e.get("workload_phase", {}).get("phase") == "OUTPUT"]
        self.assertEqual(len(outputs), 1)
        self.assertEqual(outputs[0]["boundary_ref"], {"source_instance": "boundary", "sequence": "1"})
        self.assertEqual(outputs[0]["batch_generation"], "11")

    def test_client_does_not_bind_server_observations(self):
        with self.callbacks(contract_revision=1) as server, self.callbacks(measurement_scope="client",
                                                                       contract_revision=1) as client:
            server_key = server.request("a", 10)
            client_key = client.request("a", 5)
            with self.assertRaises(ValueError):
                client.output(server_key, 11, token_index=0)
            with self.assertRaises(ValueError):
                client.batch([client_key], "DECODE", 8, 9, batch_id="b", generation=1)
            self.assertEqual(client.output(client_key, 12, token_index=0).ttft_ns, 7)
            self.assertEqual(client.manifest()["measurement_scope"], "client")

    def test_training_step_and_microbatch_keys(self):
        with TrainingCallbacks(self.sender, run_key="attempt", engine_epoch=2, engine_version="torch2",
                               contract_revision=1) as cb:
            a = TrainingUnit(1, 0, 2, "pp", 0)
            b = TrainingUnit(1, 1, 2, "pp", 0)
            cb.phase(a, "FORWARD", 10, 20)
            cb.phase(b, "FORWARD", 18, 22)
            cb.phase(a, "CHECKPOINT_START", 23, 25)
            cb.phase(a, "STEP", 5, 30)
        events = self.read()
        phases = [e["workload_phase"] for e in events if "workload_phase" in e]
        self.assertEqual({p["workload_kind"] for p in phases}, {"training"})
        self.assertNotEqual(phases[0]["unit_key"], phases[1]["unit_key"])
        self.assertEqual([e["observation"]["kind"] for e in events if "observation" in e], ["STEP"])

    def test_background_delivery_retries_identical_datagrams(self):
        write = self.sender._write_datagram
        attempts = []

        def congested(payload):
            attempts.append(payload)
            if len(attempts) % 2:
                raise BlockingIOError(errno.ENOBUFS, "busy")
            return write(payload)

        self.sender._write_datagram = congested
        with self.callbacks(contract_revision=1) as cb:
            request = cb.request("a", 1)
            cb.output(request, 2, token_index=0)
            cb.finish(request, 3)
        self.assertEqual(cb.delivery_errors, 0)
        self.assertEqual(self.sender.delivery_retries, 4)
        self.assertEqual(attempts[::2], attempts[1::2])
        self.assertEqual([e["id"]["sequence"] for e in self.read()], [1, 2, 1, 3])

    def test_persistent_backpressure_does_not_multiply_drain_timeout(self):
        attempts = []

        def saturated(payload):
            attempts.append(payload)
            raise BlockingIOError(errno.EAGAIN, "full")

        self.sender._write_datagram = saturated
        with self.callbacks(contract_revision=1) as cb:
            for i in range(64):
                cb.request(str(i), i + 1)
        self.assertEqual((cb.delivery_errors, self.sender.dropped), (64, 64))
        self.assertGreater(len(attempts), 64)
        self.assertLessEqual(len(attempts), 64 + 25)

    def test_bounded_nonblocking_overflow_and_shutdown(self):
        entered, release = threading.Event(), threading.Event()
        send = self.sender._send

        def blocked(fact, **options):
            entered.set()
            release.wait(2)
            return send(fact, **options)

        self.sender._send = blocked
        cb = self.callbacks(contract_revision=1, queue_capacity=1)
        try:
            cb.request("a", 1)
            self.assertTrue(entered.wait(1))
            cb.request("b", 1)
            cb.request("c", 1)
            self.assertGreater(cb.dropped, 0)
        finally:
            release.set()
            cb.close()
        self.assertTrue(any(e.get("gap", {}).get("reason") == "workload_queue_overflow" for e in self.read()))
        with self.assertRaises(RuntimeError):
            cb.request("d", 1)

    def test_reject_unknown_version_oversized_batches_and_invalid_identity(self):
        for bad in (True, 2, "1"):
            with self.assertRaises(ValueError):
                self.callbacks(contract_revision=bad)
        with self.callbacks(contract_revision=1) as cb:
            with self.assertRaises(ValueError):
                cb.request("raw prompt\n", 1)
            a = cb.request("a", 10)
            for invalid in ([], [a, a], [a] * 257):
                with self.assertRaises(ValueError):
                    cb.batch(invalid, "DECODE", 11, 12, batch_id="b", generation=1)
            with self.assertRaises(ValueError):
                cb.output(a, 9, token_index=0)
