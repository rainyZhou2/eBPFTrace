# SPDX-License-Identifier: Apache-2.0
import json
import os
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError
import threading
import time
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

    def _send(self, event, *, allow_yield=False, retry_budget_ms=None):
        if os.environ.get("ETRACE_PROTO_TEST"):
            from causality.v1.events_pb2 import Event
            from google.protobuf.json_format import ParseDict
            ParseDict(event, Event())
        self.events.append(event)
        return True

    def emit_latency(self, *args, allow_yield=False, retry_budget_ms=None):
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

    def trainer(self, rank=0, mode="PP"):
        return inference.DistributedTraining(self.capture, engine_version="torch", parallel_mode=mode, rank=rank,
                                             world_size=2, step_contract="LOCAL", **self.options)

    def test_iteration_extracts_pp_bubble_and_accumulation_without_manual_ids(self):
        with self.trainer(1) as sender, self.trainer() as receiver:
            self.assertTrue(hasattr(sender, "iteration"))
            config = dict(parallel_group="pipeline", microbatches=2, pipeline_ranks=(1, 0))
            first = sender.iteration(4, **config)
            last = receiver.iteration(4, **config)
            for i in range(2):
                first.phase("FORWARD", 2, 7, microbatch=i)
                last.phase("PIPELINE_BUBBLE", 3, 8, microbatch=i, direction="FORWARD")
                last.phase("FORWARD", 9, 11, microbatch=i)
                last.phase("BACKWARD", 12, 14, microbatch=i)
            last.phase("GRADIENT_ACCUMULATION", 15, 16)
            last.phase("OPTIMIZER", 17, 18)
            last.phase("STEP", 1, 20)
            with self.assertRaises(ValueError):
                receiver.iteration(5, **dict(config, pipeline_ranks=(0, 0)))
            with self.assertRaises(ValueError):
                receiver.iteration(6, **dict(config, microbatches=65))
        send = [r for r in self.capture.phases("FORWARD") if r["rank"] == 1]
        waits = self.capture.phases("PIPELINE_BUBBLE")
        self.assertEqual([r["required_operations"][0] for r in waits], [r["operation_id"] for r in send])
        grad = self.capture.phases("GRADIENT_ACCUMULATION")[0]
        self.assertEqual(grad["expected_contributors"], 2)
        self.assertEqual(grad["required_operations"], [r["operation_id"] for r in self.capture.phases("BACKWARD")])
        opt = self.capture.phases("OPTIMIZER")[0]
        self.assertEqual(opt["required_operations"], [grad["operation_id"]])
        self.assertEqual(self.capture.phases("STEP")[0]["required_operations"], [opt["operation_id"]])

    def test_expert_dispatch_and_combine_cover_actual_sparse_routes(self):
        with self.trainer(0, "MOE") as src, self.trainer(1, "MOE") as dst:
            self.assertTrue(hasattr(src, "iteration"))
            origin = src.iteration(2, parallel_group="ep", microbatches=1)
            worker = dst.iteration(2, parallel_group="ep", microbatches=1)
            origin.route(1, 3, experts={4: (1, 2), 19: (1, 37)})
            worker.expert(4, 6, source_rank=0, expert_id=4, routed_tokens=2)
            worker.expert(5, 7, source_rank=0, expert_id=19, routed_tokens=37)
            origin.phase("MOE_COMBINE", 8, 9)
            with self.assertRaises(ValueError):
                origin.route(10, 11, experts={1: (1, 2)})
            with self.assertRaises(ValueError):
                worker.route(1, 3, experts={1: (2, 4)})
        routes = self.capture.phases("MOE_ROUTE")
        experts = self.capture.phases("MOE_EXPERT")
        self.assertEqual([r["operation_id"] for r in routes], [r["required_operations"][0] for r in experts])
        combine = self.capture.phases("MOE_COMBINE")[0]
        self.assertEqual(combine["expected_contributors"], 2)
        self.assertEqual(combine["required_operations"], [e["operation_id"] for e in experts])

    def test_checkpoint_future_is_not_required_until_application_waits(self):
        with self.trainer(0, "DDP") as cb, ThreadPoolExecutor(max_workers=1) as pool:
            self.assertTrue(hasattr(cb, "iteration"))
            started = threading.Event()
            release = threading.Event()

            def write():
                started.set()
                return release.wait(2)

            step = cb.iteration(1, parallel_group="dp", microbatches=1)
            task = step.submit_checkpoint(pool, write, checkpoint_id="generation", resource_id="disk")
            self.assertTrue(started.wait(2))
            now = time.time_ns()
            step.phase("STEP", now, now)
            next_step = cb.iteration(2, parallel_group="dp", microbatches=1)
            with self.assertRaises(ValueError):
                next_step.wait_checkpoint(task, timeout=2, resource_id="other")
            releaser = threading.Timer(0.02, release.set)
            releaser.start()
            try:
                self.assertTrue(next_step.wait_checkpoint(task, timeout=2, resource_id="disk"))
            finally:
                release.set()
                releaser.join()
            next_step.phase("STEP", now, time.time_ns())
        first, second = self.capture.phases("STEP")
        self.assertNotIn("required_operations", first)
        write = self.capture.phases("CHECKPOINT_WRITE")[0]
        wait = self.capture.phases("CHECKPOINT_CONTENTION")[0]
        self.assertEqual(wait["required_operations"], [write["operation_id"]])
        self.assertEqual(second["required_operations"], [wait["operation_id"]])

    def test_failed_writer_and_timed_out_join_do_not_become_dependencies(self):
        with self.trainer(0, "DDP") as cb, ThreadPoolExecutor(max_workers=1) as pool:
            release = threading.Event()

            def fail():
                release.wait(3)
                raise RuntimeError("write failed")

            step = cb.iteration(4, parallel_group="dp", microbatches=1)
            task = step.submit_checkpoint(pool, fail, checkpoint_id="id", resource_id="disk")
            try:
                with self.assertRaises(TimeoutError):
                    step.wait_checkpoint(task, timeout=0.001)
            finally:
                release.set()
            with self.assertRaisesRegex(RuntimeError, "write failed"):
                step.wait_checkpoint(task, timeout=2)
            step.phase("STEP", 1, time.time_ns())
        self.assertEqual([p["result"] for p in self.capture.phases("CHECKPOINT_WAIT")], ["TIMED_OUT", "ERROR"])
        self.assertEqual(self.capture.phases("CHECKPOINT_WRITE")[0]["result"], "ERROR")
        self.assertNotIn("required_operations", self.capture.phases("STEP")[0])

    def test_accumulation_collective_and_optimizer_are_ordered(self):
        with self.trainer(0, "DDP") as cb:
            step = cb.iteration(3, parallel_group="dp", microbatches=2)
            step.phase("BACKWARD", 1, 2)
            step.phase("BACKWARD", 3, 4, microbatch=1)
            step.phase("GRADIENT_ACCUMULATION", 5, 6)
            step.phase("COLLECTIVE", 7, 9, microbatch=1)
            step.phase("OPTIMIZER", 10, 12)
        collective = self.capture.phases("COLLECTIVE")[0]
        grad = self.capture.phases("GRADIENT_ACCUMULATION")[0]
        self.assertEqual(collective.get("required_operations"), [grad["operation_id"]])
        self.assertEqual(self.capture.phases("OPTIMIZER")[0]["required_operations"], [collective["operation_id"]])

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
        req = Obj(rid="secret-request-id", output_ids=[], finished=lambda: True, finished_reason=Obj(is_error=False))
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

    def test_cancelled_overlap_cannot_consume_reused_request_or_drop_live_peer(self):
        cancelled = Obj(rid="old", output_ids=[1], finished=lambda: True, finished_reason=Obj(is_error=False))
        live = Obj(rid="live", output_ids=[2], finished=lambda: True, finished_reason=Obj(is_error=False))
        failed = Obj(rid="failed", output_ids=[], finished=lambda: True, finished_reason=Obj(is_error=True))
        scheduler = Obj(_add_request_to_queue=lambda req: None, run_batch=lambda batch: Native(),
                        abort_request=lambda req: None, process_batch_result=lambda batch, result: None)
        batch = Obj(reqs=[cancelled, live, failed], forward_mode=Obj(name="EXTEND"))
        with inference.SchedulerCallbacks(self.capture, "sglang", engine_version="0.5.6", **self.options) as cb:
            with patch("importlib.metadata.version", return_value="0.5.6"), cb.attach(scheduler) as hooks:
                for req in batch.reqs:
                    scheduler._add_request_to_queue(req)
                result = scheduler.run_batch(batch)
                scheduler.abort_request(Obj(abort_all=False, rid="old"))
                scheduler._add_request_to_queue(Obj(rid="old"))
                scheduler.process_batch_result(batch, result)
                self.assertEqual(hooks.errors, 1)
                scheduler.abort_request(Obj(abort_all=True))
        self.assertEqual(len(self.capture.phases("CANCEL")), 2)
        self.assertEqual([p["result"] for p in self.capture.phases("FINISH")], ["SATISFIED", "ERROR"])
        self.assertEqual(len(self.capture.phases("OUTPUT")), 1)
        self.assertNotIn("batch_id", self.capture.phases("OUTPUT")[0])
        self.assertEqual([e["gap"]["reason"] for e in self.capture.events if "gap" in e],
                         ["workload_unverified_batch"])
        self.assertFalse(any("batch_membership" in x for x in self.capture.events))

    def test_vllm_abort_and_unknown_finish_reason_cannot_become_success(self):
        requests = {rid: Obj(request_id=rid, num_computed_tokens=1, num_prompt_tokens=1) for rid in "abc"}
        batch = Native(num_scheduled_tokens=dict.fromkeys(requests, 1), total_num_scheduled_tokens=3,
                       scheduled_cached_reqs=Obj(req_ids=[], resumed_from_preemption=[]))
        result = {0: Obj(outputs=[Obj(request_id=rid, new_token_ids=[], finish_reason=reason)
                                  for rid, reason in zip(requests, (2, 7, 0))])}
        scheduler = Obj(requests=requests, add_request=lambda request: None, schedule=lambda: batch,
                        update_from_output=lambda batch, result: result, finish_requests=lambda *args: None)
        with inference.SchedulerCallbacks(self.capture, "vllm", engine_version="0.11.0", **self.options) as cb:
            with patch("importlib.metadata.version", return_value="0.11.0"), cb.attach(scheduler):
                for req in requests.values():
                    scheduler.add_request(req)
                self.assertIs(scheduler.update_from_output(scheduler.schedule(), result), result)
        self.assertEqual([p["result"] for p in self.capture.phases("CANCEL")], ["CANCELLED"])
        self.assertEqual([p["result"] for p in self.capture.phases("FINISH")], ["ERROR", "SATISFIED"])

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

    def test_vllm_native_speculation_counts_before_stop_trimming_and_mixed_stages(self):
        requests = {"p": Obj(request_id="p", num_computed_tokens=3, num_prompt_tokens=3),
                    "d": Obj(request_id="d", num_computed_tokens=8, num_prompt_tokens=2)}
        native = Native(num_scheduled_tokens={"p": 3, "d": 4}, total_num_scheduled_tokens=7,
                        scheduled_cached_reqs=Obj(req_ids=["d"], resumed_from_preemption=[False]),
                        scheduled_spec_decode_tokens={"d": [1, 2, 3]})
        actual = Obj(req_id_to_index={"d": 0}, sampled_token_ids=[[1, 2, 9]])

        def update(scheduler_output, model_runner_output):
            model_runner_output.sampled_token_ids[0].pop()
            return {0: Obj(outputs=[Obj(request_id="d", new_token_ids=[1, 2], finish_reason=1)])}

        scheduler = Obj(requests=requests, add_request=lambda request: None, schedule=lambda: native,
                        update_from_output=update, finish_requests=lambda *args: None)
        with inference.SchedulerCallbacks(self.capture, "vllm", engine_version="0.11.0", **self.options) as cb:
            with patch("importlib.metadata.version", return_value="0.11.0"), cb.attach(scheduler) as hooks:
                for req in requests.values():
                    scheduler.add_request(req)
                scheduler.update_from_output(scheduler.schedule(), actual)
                self.assertEqual(hooks.errors, 0)
        output = self.capture.phases("OUTPUT")[0]
        self.assertEqual((output.get("draft_tokens"), output.get("accepted_tokens")), (3, 2))
        self.assertEqual(len(self.capture.phases("ADMISSION")), 2)
        self.assertEqual(self.capture.phases("PREFILL")[0]["input_tokens"], 3)
        self.assertEqual(output["required_operations"], [self.capture.phases("DECODE")[0]["operation_id"]])

    def test_sglang_mixed_batch_and_eagle_verification_count(self):
        prefill = Obj(rid="p", output_ids=[], finished=lambda: False, extend_input_len=3, cached_tokens=2)
        decode = Obj(rid="d", output_ids=[], finished=lambda: False, spec_verify_ct=10, spec_accepted_tokens=29)
        batch = Obj(reqs=[prefill, decode], decoding_reqs=[decode], forward_mode=Obj(name="MIXED"))

        def process(batch, result):
            decode.output_ids.extend([7, 8, 9])
            decode.spec_verify_ct += 1
            decode.spec_accepted_tokens += 2

        scheduler = Obj(_add_request_to_queue=lambda req: None, run_batch=lambda batch: Native(),
                        abort_request=lambda req: None, process_batch_result=process,
                        draft_worker=Obj(speculative_num_draft_tokens=5), spec_algorithm=Obj(is_eagle=lambda: True))
        with inference.SchedulerCallbacks(self.capture, "sglang", engine_version="0.5.6", **self.options) as cb:
            with patch("importlib.metadata.version", return_value="0.5.6"), cb.attach(scheduler) as hooks:
                for req in batch.reqs:
                    scheduler._add_request_to_queue(req)
                scheduler.process_batch_result(batch, scheduler.run_batch(batch))
                self.assertEqual(hooks.errors, 0)
        output = self.capture.phases("OUTPUT")[0]
        self.assertEqual((output.get("draft_tokens"), output.get("accepted_tokens")), (4, 2))
        phase = self.capture.phases("PREFILL")[0]
        self.assertEqual((phase["input_tokens"], phase["reused_tokens"]), (5, 2))
        self.assertEqual(len(self.capture.phases("DECODE")), 1)

    def test_vllm_real_cache_method_boundaries_and_restoration(self):
        self.assertTrue(hasattr(inference, "CacheScope"))
        req = Obj(request_id="r", num_computed_tokens=5, num_prompt_tokens=5, num_tokens=5)
        blocks = Obj(get_block_ids=lambda: ([123],))
        pool = Obj(_maybe_evict_cached_block=lambda block: True)
        manager = Obj(block_pool=pool, get_computed_blocks=lambda request: (blocks, 4),
                      allocate_slots=lambda *args: Obj(get_block_ids=lambda: ([456],)))
        original = manager.get_computed_blocks

        def schedule():
            computed, count = manager.get_computed_blocks(req)
            manager.allocate_slots(req, 1, count, computed)
            return Native(num_scheduled_tokens={"r": 1}, total_num_scheduled_tokens=1,
                          scheduled_cached_reqs=Obj(req_ids=[], resumed_from_preemption=[]))

        scheduler = Obj(requests={"r": req}, kv_cache_manager=manager, add_request=lambda request: None,
                        schedule=schedule, finish_requests=lambda *args: None, update_from_output=lambda *args: {})
        with inference.SchedulerCallbacks(self.capture, "vllm", engine_version="0.11.0", **self.options) as cb:
            cache = inference.CacheScope("model", "version", "tenant", 0, 5)
            with patch("importlib.metadata.version", return_value="0.11.0"), cb.attach(scheduler, cache=cache) as hooks:
                scheduler.add_request(req)
                scheduler.update_from_output(scheduler.schedule(), Obj())
                pool._maybe_evict_cached_block(Obj(block_id=123))
                self.assertEqual(hooks.errors, 0)
        self.assertIs(manager.get_computed_blocks, original)
        self.assertEqual(len(self.capture.phases("KV_LOOKUP")), 1)
        self.assertEqual(len(self.capture.phases("KV_ALLOCATE")), 1)
        self.assertEqual(self.capture.phases("KV_VERIFIED_HIT")[0]["reused_tokens"], 4)
        self.assertEqual(self.capture.phases("KV_CONSUME")[0]["winner"], "VERIFIED_HIT")
        self.assertEqual(len(self.capture.phases("KV_EVICT")), 1)
        self.assertEqual(self.capture.phases("PREFILL")[0]["reused_tokens"], 4)

    def split_callbacks(self, scheduler, engine, host):
        capture = Capture()
        capture.host = host
        version = "0.5.6" if engine == "sglang" else "0.11.0"
        callbacks = inference.SchedulerCallbacks(capture, engine, engine_version=version,
                                                 **dict(self.options, engine_epoch=3 if host == "prefill" else 4))
        cache = inference.CacheScope("model", "weights", "cache", 1, 5)
        transfer = inference.SplitKV("prefill", "decode", 3)
        hooks = callbacks.attach(scheduler, request_identity=lambda rid: ("shared", 1, "main"),
                                 cache=cache, split=transfer)
        return capture, callbacks, hooks

    def assert_transfer(self, sent, received, phase="DECODE"):
        start = sent.phases("KV_TRANSFER_START")[0]
        self.assertEqual(start["producer_epoch"], "3")
        for name in ("KV_TRANSFER_END", "KV_AVAILABLE", "KV_CONSUME"):
            record = received.phases(name)[0]
            for field in ("unit_key", "block_id", "reuse_token", "transfer_id", "producer", "consumer",
                          "producer_epoch", "kv_generation"):
                self.assertEqual(record[field], start[field])
        use = received.phases("KV_CONSUME")[0]
        self.assertEqual(use["winner"], "TRANSFER")
        self.assertIn(use["operation_id"], received.phases(phase)[0]["required_operations"])

    @patch("importlib.metadata.version", return_value="0.11.0")
    def test_vllm_nixl_release_ready_and_first_consumption(self, version):
        self.assertTrue(hasattr(inference, "SplitKV"))
        params = dict(do_remote_prefill=True, remote_engine_id="secret-engine", remote_block_ids=[41, 42])
        req = Obj(request_id="r", num_computed_tokens=3, num_prompt_tokens=3)
        batch = Native(num_scheduled_tokens={"r": 3}, total_num_scheduled_tokens=3,
                       scheduled_cached_reqs=Obj(req_ids=[], resumed_from_preemption=[]))
        output = Obj(request_id="r", new_token_ids=[7], kv_transfer_params=params, finish_reason=1)
        scheduler = Obj(requests={"r": req}, add_request=lambda request: None, schedule=lambda: batch,
                        update_from_output=lambda *args: {0: Obj(outputs=[output])}, finish_requests=lambda *args: None)
        sent, cb, hooks = self.split_callbacks(scheduler, "vllm", "prefill")
        with cb, hooks:
            scheduler.add_request(req)
            scheduler.update_from_output(scheduler.schedule(), Obj())
            self.assertEqual(hooks.errors, 0)
        req.kv_transfer_params = params.copy()
        req.num_computed_tokens = 2
        batch.num_scheduled_tokens["r"] = batch.total_num_scheduled_tokens = 1
        scheduler._update_waiting_for_remote_kv = lambda request: True
        scheduler._update_from_kv_xfer_finished = lambda kv_connector_output: None
        scheduler.connector = Obj(update_state_after_alloc=lambda *args: None)
        scheduler.update_from_output = lambda *args: {0: Obj(outputs=[
            Obj(request_id="r", new_token_ids=[8], finish_reason=1)])}
        received, cb, hooks = self.split_callbacks(scheduler, "vllm", "decode")
        with cb, hooks:
            scheduler.add_request(req)
            scheduler.connector.update_state_after_alloc(req, Obj(), 3)
            scheduler._update_from_kv_xfer_finished(Obj(finished_recving={"r"}))
            scheduler._update_waiting_for_remote_kv(req)
            req.num_computed_tokens = 3
            scheduler.update_from_output(scheduler.schedule(), Obj())
            self.assertEqual(hooks.errors, 0)
        self.assert_transfer(sent, received, "PREFILL")
        self.assertEqual(received.phases("PREFILL")[0]["reused_tokens"], 2)
        self.assertNotIn("secret-engine", json.dumps(received.events))

    @patch("importlib.metadata.version", return_value="0.5.6")
    def test_sglang_disaggregated_chunk_and_decode_transfer_queue(self, version):
        self.assertTrue(hasattr(inference, "SplitKV"))
        req = Obj(rid="r", output_ids=[], finished=lambda: False, bootstrap_room=99, start_send_idx=0)

        def send(req, last_chunk):
            req.start_send_idx = 7

        scheduler = Obj(_add_request_to_queue=lambda req: None, run_batch=lambda batch: Native(),
                        abort_request=lambda req: None, process_batch_result=lambda batch, result: None,
                        send_kv_chunk=send, process_batch_result_disagg_prefill=lambda batch, result:
                        scheduler.send_kv_chunk(req, last_chunk=True))
        batch = Obj(reqs=[req], forward_mode=Obj(name="EXTEND"))
        sent, cb, hooks = self.split_callbacks(scheduler, "sglang", "prefill")
        with cb, hooks:
            scheduler._add_request_to_queue(req)
            scheduler.process_batch_result_disagg_prefill(batch, scheduler.run_batch(batch))
            self.assertEqual(hooks.errors, 0)
        queue = Obj(_commit_transfer_to_req=lambda decode_req: decode_req.req.output_ids.append(1))

        def pop_transferred():
            queue._commit_transfer_to_req(Obj(req=req))
            return [req]

        queue.pop_transferred = pop_transferred
        scheduler.disagg_decode_transfer_queue = queue
        scheduler.process_batch_result = lambda batch, result: req.output_ids.append(2)
        received, cb, hooks = self.split_callbacks(scheduler, "sglang", "decode")
        with cb, hooks:
            scheduler._add_request_to_queue(req)
            queue.pop_transferred()
            batch.forward_mode.name = "DECODE"
            scheduler.process_batch_result(batch, scheduler.run_batch(batch))
            self.assertEqual(hooks.errors, 0)
        self.assert_transfer(sent, received)
        self.assertEqual([p["output_tokens"] for p in received.phases("OUTPUT")], [1, 1])


class Native(Obj):
    pass
