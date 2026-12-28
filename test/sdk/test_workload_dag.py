# SPDX-License-Identifier: Apache-2.0
import json
import os
from types import SimpleNamespace as Obj
import unittest
from unittest.mock import patch

import inference


class Capture:
    job = "job"
    host = "node"
    error = 2

    def __init__(self):
        self.events = []

    def _send(self, event):
        if os.environ.get("ETRACE_PROTO_TEST"):
            from causality.v1.events_pb2 import Event
            from google.protobuf.json_format import ParseDict
            ParseDict(event, Event())
        self.events.append(event)
        return True

    def emit_latency(self, *args):
        self.events.append(dict(latency=args))
        return True

    def phases(self, name):
        return [x["workload_phase"] for x in self.events if x.get("workload_phase", {}).get("phase") == name]


class WorkloadDagTest(unittest.TestCase):
    def setUp(self):
        self.capture = Capture()
        self.options = dict(run_key="run", engine_epoch=2, contract_revision=1)

    def test_multi_token_trigger_preserves_true_interval_and_denominator(self):
        with inference.InferenceCallbacks(self.capture, "sglang", engine_version="1", **self.options) as cb:
            req = cb.request("opaque", 2)
            cb.output(req, 7, tokens=2, token_index=0)
            cb.output(req, 20, tokens=2, token_index=2, boundary_ref=("stream", 5))
            cb.finish(req, 25)
        triggers = [e for e in self.capture.events if e.get("workload_phase", {}).get("phase") == "TPOT"]
        self.assertEqual(len(triggers), 1)
        self.assertEqual(triggers[0]["stamp"]["raw_ns"], "7")
        phase = triggers[0]["workload_phase"]
        self.assertEqual((phase["end"]["raw_ns"], phase["output_tokens"]), ("20", 4))
        self.assertEqual(phase["boundary_ref"]["sequence"], "5")

    def test_explicit_cross_rank_and_microbatch_contract(self):
        with inference.DistributedTraining(self.capture, engine_version="torch", parallel_mode="PP", rank=1,
                                            world_size=2, step_contract="LOCAL", **self.options) as cb:
            self.assertIn("PIPELINE_BUBBLE", cb.manifest()["phases"])
            unit = inference.TrainingUnit(0, 1, 1, "pp", 1)
            cb.phase(unit, "PIPELINE_BUBBLE", 5, 10, operation_id="bubble", requires=("upstream",))
            cb.phase(unit, "GRADIENT_ACCUMULATION", 20, 21, operation_id="grads", requires=("b0", "b1"))
            with self.assertRaises(ValueError):
                cb.phase(unit, "STEP", 5, 10, operation_id="id", requires=("id",))
            with self.assertRaises(ValueError):
                cb.phase(unit, "STEP", 5, 10, operation_id="id", requires=("a", "a"))
            cb.phase(unit, "CHECKPOINT_CONTENTION", 20, 21, operation_id="wait", requires=("write",),
                     checkpoint_id="ckpt", resource_id="disk")
        self.assertEqual(self.capture.phases("GRADIENT_ACCUMULATION")[0]["required_operations"], ["b0", "b1"])

    def test_remote_transfer_requires_endpoint_and_epoch(self):
        with inference.InferenceCallbacks(self.capture, "sglang", engine_version="1", **self.options) as cb:
            self.assertIn("producer_epoch", cb.manifest())
            req = cb.request("id", 1)
            block = inference.CacheBlock("model", "v1", "ns", 0, "block", 1, "token")
            opts = dict(producer_epoch=3, transfer_id="tid", producer="remote", consumer="node")
            cb.cache(req, block, "KV_TRANSFER_END", 3, 4, **opts)
            with self.assertRaises(ValueError):
                cb.cache(req, block, "KV_AVAILABLE", 5, 6, **dict(opts, producer_epoch=4))
            cb.cache(req, block, "KV_AVAILABLE", 5, 6, **opts)
            cb.cache(req, block, "KV_CONSUME", 7, 8, winner="TRANSFER", operation_id="consume", **opts)
            cb.output(req, 9, token_index=0, requires=("consume",))
        self.assertEqual(self.capture.phases("KV_CONSUME")[0]["producer_epoch"], "3")

    def test_sglang_overlap_result_identity_and_uninstall(self):
        req = Obj(rid="secret-request-id", output_ids=[], finished=lambda: True)
        native = Obj(reqs=[req], forward_mode=Obj(name="EXTEND"))

        class Scheduler:
            def _add_request_to_queue(self, req):
                pass

            def run_batch(self, batch):
                return Native()

            def process_batch_result(self, batch, result):
                batch.reqs[0].output_ids.append(42)

            def abort_request(self, recv_req):
                pass

        scheduler = Scheduler()
        with inference.SchedulerCallbacks(self.capture, "sglang", engine_version="0.5.6", **self.options) as cb:
            self.assertTrue(hasattr(cb, "attach"))
            with patch("importlib.metadata.version", return_value="0.5.6"), cb.attach(scheduler) as hooks:
                scheduler._add_request_to_queue(req)
                result = scheduler.run_batch(native)
                scheduler.process_batch_result(Obj(reqs=[req]), result)
                self.assertEqual(hooks.errors, 0)
        self.assertFalse(vars(scheduler))
        self.assertNotIn(req.rid, json.dumps(self.capture.events))
        self.assertEqual(len(self.capture.phases("FINISH")), 1)
        self.assertEqual(len(self.capture.phases("QUEUE")), 1)

    def test_vllm_actual_output_and_failure_isolation(self):
        req = Obj(request_id="private-id", num_computed_tokens=3, num_prompt_tokens=3)

        class Scheduler:
            requests = {req.request_id: req}

            def add_request(self, request):
                pass

            def schedule(self):
                resumed = Obj(req_ids=[req.request_id], resumed_from_preemption=[True])
                return Native(num_scheduled_tokens={req.request_id: 3}, total_num_scheduled_tokens=3,
                              scheduled_cached_reqs=resumed)

            def update_from_output(self, scheduler_output, model_runner_output):
                return {0: Obj(outputs=[Obj(request_id=req.request_id, new_token_ids=[1, 2], finish_reason=1)])}

            def finish_requests(self, request_ids, finished_status):
                raise RuntimeError("scheduler failed")

        scheduler = Scheduler()
        with inference.SchedulerCallbacks(self.capture, "vllm", engine_version="0.11.0", **self.options) as cb:
            self.assertTrue(hasattr(cb, "attach"))
            with patch("importlib.metadata.version", return_value="0.11.0"), cb.attach(scheduler) as hooks:
                scheduler.add_request(req)
                scheduled = scheduler.schedule()
                scheduler.update_from_output(scheduled, Obj())
                self.assertEqual(hooks.errors, 0)
                self.assertEqual(scheduler.schedule().total_num_scheduled_tokens, 3)
                self.assertGreater(hooks.errors, 0)
                with self.assertRaisesRegex(RuntimeError, "scheduler failed"):
                    scheduler.finish_requests(["a"], "failed")
        self.assertNotIn(req.request_id, json.dumps(self.capture.events))
        self.assertEqual(self.capture.phases("OUTPUT")[0]["output_tokens"], 2)
        self.assertEqual(len(self.capture.phases("PREEMPT")), 1)
        self.assertEqual(len(self.capture.phases("REQUEUE")), 1)
        self.assertEqual(len([x for x in self.capture.events if "batch_membership" in x]), 1)


class Native(Obj):
    pass
