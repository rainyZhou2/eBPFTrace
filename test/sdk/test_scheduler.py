# SPDX-License-Identifier: Apache-2.0
import hashlib
import json
import os
import socket
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import inference
from etrace_flight_recorder import EventSender


class SchedulerEvidence(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(directory.cleanup)
        self.path = os.path.join(directory.name, "facts.sock")
        self.rx = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.addCleanup(self.rx.close)
        self.rx.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 256 * 1024)
        self.rx.bind(self.path)
        self.rx.setblocking(False)
        self.sender = EventSender(self.path, job_id="job", host_id="node", clock_error_ns=1)
        self.addCleanup(self.sender.close)
        self.options = dict(engine_epoch=2, run_key="run", contract_revision=1)

    def events(self):
        items = []
        while True:
            try:
                items.append(json.loads(self.rx.recv(65536)))
            except BlockingIOError:
                return items

    def test_versioned_scheduler_snapshots_survive_in_place_mutation(self):
        for engine in ("sglang", "vllm"):
            with self.subTest(engine=engine):
                self.assertTrue(hasattr(inference, "SchedulerCallbacks"))
                version = {"sglang": "0.5.6", "vllm": "0.11.0"}[engine]
                with inference.SchedulerCallbacks(self.sender, engine, engine_version=version, **self.options) as cb:
                    keys = {rid: cb.request(key, begin) for rid, key, begin in
                            (("internal-1", "a", 20), ("internal-2", "b", 40))}
                    if engine == "sglang":
                        native = SimpleNamespace(forward_mode=SimpleNamespace(name="EXTEND"),
                                                 reqs=[SimpleNamespace(rid=rid) for rid in keys])
                        run = cb.scheduled(native, keys, 50, batch_id="b1", generation=8)
                        native.reqs.clear()
                    else:
                        native = SimpleNamespace(num_scheduled_tokens=dict.fromkeys(keys, 4),
                                                 total_num_scheduled_tokens=8)
                        run = cb.scheduled(native, keys, 50, batch_id="b1", generation=8, phase="PREFILL")
                        native.num_scheduled_tokens.clear()
                    self.assertTrue(cb.completed(run, 80, boundary_ref=("wait", 5)))
                    self.assertFalse(cb.completed(run, 80, boundary_ref=("wait", 5)))
                    self.assertEqual(cb.output(keys["internal-1"], 80, token_index=0,
                                               batch_id="b1", generation=8).ttft_ns, 60)
                    self.assertEqual(cb.output(keys["internal-2"], 80, token_index=0,
                                               batch_id="b1", generation=8).ttft_ns, 40)
                events = self.events()
                batches = [e["batch_membership"] for e in events if "batch_membership" in e]
                self.assertEqual(len(batches), 1)
                self.assertEqual(batches[0]["boundary_ref"]["sequence"], "5")
                self.assertNotIn("internal-1", json.dumps(events))

    def test_scheduler_rejects_guessing_or_reusing_preempted_attempt(self):
        self.assertTrue(hasattr(inference, "SchedulerCallbacks"))
        with self.assertRaises(ValueError):
            inference.SchedulerCallbacks(self.sender, "vllm", engine_version="0.11.1", **self.options)
        with inference.SchedulerCallbacks(self.sender, "vllm", engine_version="0.11.0", **self.options) as cb:
            keys = {"a": cb.request("a", 1)}
            batch = SimpleNamespace(num_scheduled_tokens={"a": 1}, total_num_scheduled_tokens=1)
            kwargs = dict(batch_id="b", generation=1)
            with self.assertRaises(ValueError):
                cb.scheduled(batch, keys, 2, **kwargs)
            with self.assertRaises(ValueError):
                cb.scheduled(batch, {}, 2, phase="DECODE", **kwargs)
            run = cb.scheduled(batch, keys, 2, phase="DECODE", **kwargs)
            cb.stage(keys["a"], "PREEMPT", 3, 3)
            cb.stage(keys["a"], "REQUEUE", 4, 4)
            with self.assertRaises(ValueError):
                cb.completed(run, 6)
            with self.assertRaises(ValueError):
                cb.output(keys["a"], 7, token_index=0, draft_tokens=1, accepted_tokens=2)
            cb.output(keys["a"], 7, token_index=0, tokens=2, draft_tokens=4, accepted_tokens=1)
        outputs = [e["workload_phase"] for e in self.events() if e.get("workload_phase", {}).get("phase") == "OUTPUT"]
        self.assertEqual((outputs[0]["draft_tokens"], outputs[0]["accepted_tokens"]), (4, 1))

    def test_kv_winner_requires_matching_transfer_availability_and_generation(self):
        self.assertTrue(hasattr(inference, "CacheBlock"))
        with inference.InferenceCallbacks(self.sender, "vllm", engine_version="0.11.0", **self.options) as cb:
            req = cb.request("a", 1)
            block = inference.CacheBlock("model", "weights", "cache", 0, "block", 2, "reuse")
            transfer = dict(transfer_id="t", producer="prefill", consumer="decode")
            cb.cache(req, block, "KV_TRANSFER_START", 2, 3, **transfer)
            cb.cache(req, block, "KV_TRANSFER_END", 4, 5, **transfer)
            with self.assertRaises(ValueError):
                cb.cache(req, block, "KV_CONSUME", 6, 6, winner="TRANSFER", **transfer)
            with self.assertRaises(ValueError):
                cb.cache(req, block, "KV_AVAILABLE", 6, 6, **dict(transfer, transfer_id="other"))
            cb.cache(req, block, "KV_AVAILABLE", 6, 6, **transfer)
            cb.cache(req, block, "KV_RECOMPUTE", 3, 7)
            cb.cache(req, block, "KV_CONSUME", 8, 8, winner="RECOMPUTE")
            with self.assertRaises(ValueError):
                cb.cache(req, block, "KV_CONSUME", 9, 9, winner="TRANSFER", **transfer)
        phases = [e["workload_phase"] for e in self.events()]
        self.assertEqual(phases[-1]["winner"], "RECOMPUTE")
        self.assertNotIn("transfer_id", phases[-1])
        self.assertEqual(phases[2]["transfer_id"], "t")
        self.assertEqual(phases[2]["kv_generation"], "2")
        self.assertEqual(phases[2]["reuse_token"], "reuse")

    def test_training_roles_local_scope_and_step_boundary(self):
        self.assertTrue(hasattr(inference, "DistributedTraining"))
        for mode in ("DDP", "FSDP", "TP", "PP", "MOE"):
            with self.subTest(mode=mode):
                with inference.DistributedTraining(self.sender, engine_version="2", parallel_mode=mode,
                                                   rank=0, world_size=2, step_contract="ALL", **self.options) as cb:
                    unit = inference.TrainingUnit(0, 0, 1, "group", 0)
                    with self.assertRaises(ValueError):
                        cb.phase(inference.TrainingUnit(0, 0, 1, "group", 1), "STEP", 1, 3)
                    cb.phase(unit, "STEP", 1, 3, boundary_ref=("sync", 7))
                steps = [e["workload_phase"] for e in self.events() if "workload_phase" in e]
                self.assertEqual(len(steps), 1)
                self.assertEqual(steps[0]["rank"], 0)
                self.assertEqual(steps[0]["global_step"], "0")
                self.assertEqual(steps[0]["parallel_mode"], mode)
                self.assertEqual(steps[0]["rank_set_digest"], hashlib.sha256(b"[0,1]").hexdigest())
                self.assertEqual(steps[0]["boundary_ref"]["sequence"], "7")

    def test_training_scope_keeps_failure_visible(self):
        self.assertTrue(hasattr(inference, "DistributedTraining"))
        with inference.DistributedTraining(self.sender, engine_version="2", parallel_mode="DDP",
                                           rank=0, world_size=1, step_contract="LOCAL", **self.options) as cb:
            with self.assertRaisesRegex(RuntimeError, "trainer failed"):
                with cb.span(inference.TrainingUnit(1, 2, 0, "dp", 0), "STEP"):
                    raise RuntimeError("trainer failed")
        events = self.events()
        self.assertEqual([e["workload_phase"]["result"] for e in events], ["ERROR"])

    def test_local_capability_negotiation(self):
        with open(self.path + ".json", "w", encoding="ascii") as config:
            json.dump({"contract_revision": 1, "payload_tags": [35, 37]}, config)
        os.chmod(self.path + ".json", 0o400)
        with patch.dict(os.environ, ETRACE_CAPABILITIES_FILE=self.path + ".json"):
            with inference.InferenceCallbacks(self.sender, "vllm", run_key="run", engine_epoch=2,
                                              engine_version="0.11.0") as cb:
                cb.request("r", 1)
            self.assertEqual(len(self.events()), 1)

    def test_transfer_consumption_cannot_leak_after_eviction_and_retry(self):
        with inference.InferenceCallbacks(self.sender, "sglang", engine_version="0.5.6", **self.options) as cb:
            req = cb.request("a", 1)
            block = inference.CacheBlock("model", "weights", "cache", 0, "block", 2, "reuse")
            transfer = dict(transfer_id="t", producer="prefill", consumer="decode")
            cb.cache(req, block, "KV_TRANSFER_START", 2, 2, **transfer)
            cb.cache(req, block, "KV_TRANSFER_END", 4, 4, **transfer)
            cb.cache(req, block, "KV_AVAILABLE", 6, 6, **transfer)
            cb.cache(req, block, "KV_CONSUME", 7, 7, winner="TRANSFER", boundary_ref=("confirmed", 3), **transfer)
            cb.cache(req, block, "KV_EVICT", 8, 8)
            with self.assertRaises(ValueError):
                cb.cache(req, block, "KV_RECOMPUTE", 9, 9)
            cb.cancel(req, 10)
            retry = cb.request("a", 11, attempt=2)
            with self.assertRaises(ValueError):
                cb.cache(retry, block, "KV_CONSUME", 12, 12, winner="TRANSFER", **transfer)
        consumed = [e["workload_phase"] for e in self.events() if e["workload_phase"]["phase"] == "KV_CONSUME"]
        self.assertEqual(len(consumed), 1)
        self.assertEqual(consumed[0]["boundary_ref"]["source_instance"], "confirmed")

    def test_unsupported_adapter_counts_rejected_facts_and_keeps_baseline(self):
        with patch.dict(os.environ, ETRACE_CAPABILITIES_FILE=self.path + ".missing"):
            with inference.InferenceCallbacks(self.sender, "vllm", run_key="run", engine_epoch=2,
                                              engine_version="0.11.0") as cb:
                key = cb.request("a", 1)
                cb.output(key, 10, token_index=0)
                self.assertEqual(getattr(cb, "unsupported_contract", -1), 2)
        self.assertEqual([e["observation"]["kind"] for e in self.events()], ["TTFT"])

    @unittest.skipUnless(os.environ.get("ETRACE_TORCH_TEST") == "1", "requires local PyTorch and Gloo")
    def test_torch_cpu_training(self):
        from datetime import timedelta
        from pathlib import Path
        import torch
        from torch import distributed as dist

        with self.assertRaises(RuntimeError):
            inference.DistributedTraining.from_torch(self.sender, parallel_mode="DDP", step_contract="ALL",
                                                       **self.options)
        dist.init_process_group("gloo", init_method=Path(self.path + ".store").as_uri(),
                                rank=0, world_size=1, timeout=timedelta(seconds=10))
        self.addCleanup(dist.destroy_process_group)
        model = torch.nn.parallel.DistributedDataParallel(torch.nn.Linear(2, 1))
        optimizer = torch.optim.SGD(model.parameters(), lr=0.01)
        with inference.DistributedTraining.from_torch(self.sender, parallel_mode="DDP", step_contract="ALL",
                                                       **self.options) as cb:
            unit = inference.TrainingUnit(0, 0, 0, "world", 0)
            with cb.span(unit, "STEP"):
                with cb.span(unit, "FORWARD"):
                    loss = model(torch.ones((4, 2))).sum()
                with cb.span(unit, "BACKWARD"):
                    loss.backward()
                with cb.span(unit, "OPTIMIZER"):
                    optimizer.step()
        phases = [e["workload_phase"] for e in self.events() if "workload_phase" in e]
        self.assertEqual([p["phase"] for p in phases], ["FORWARD", "BACKWARD", "OPTIMIZER", "STEP"])
        self.assertTrue(all(p["world_size"] == 1 and p["rank"] == 0 for p in phases))
