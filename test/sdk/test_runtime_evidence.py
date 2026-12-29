# SPDX-License-Identifier: Apache-2.0
from concurrent.futures import ThreadPoolExecutor
import base64
import os
from types import SimpleNamespace as Obj
import unittest
from unittest.mock import patch

import inference
from etrace_flight_recorder import translate_flight_recorder_entry
from etrace_process_group import ProcessGroupTrace
from test_process_group import Boundary
from test_workload_dag import Capture, Native


class RuntimeEvidence(unittest.TestCase):
    def setUp(self):
        self.capture = Capture()
        self.options = dict(run_key="run", engine_epoch=2, contract_revision=1)
        self.cache = inference.CacheScope("model", "weights", "tenant", 0, 5)

    def test_recorder_extracts_only_declared_retry_and_shard(self):
        record = dict(rank=0, members=(0, 1), state="completed", group_name="pp", profiling_name="all_reduce",
                      collective_seq_id=0, numel=32, dtype="float32", time_created_ns=1,
                      time_discovered_completed_ns=3, retry_generation=2, channel=0, segment=3)
        options = dict(job_id="job", host_id="host", job_attempt="job", membership_epoch=1, clock_error_ns=0)
        first = translate_flight_recorder_entry(record, **options)["collective"]
        self.assertEqual((first["sequence"], first["attempt"], first["channel"], first["segment"]), (0, 2, 0, 3))
        other = translate_flight_recorder_entry(dict(record, segment=4), **options)["collective"]
        self.assertNotEqual(first["sequence_namespace"], other["sequence_namespace"])
        for field in (dict(attempt=1), dict(channel=True), dict(segment=-1), dict(retry_generation=2**32)):
            self.assertIsNone(translate_flight_recorder_entry(dict(record, **field), **options))

    def test_group_attempt_propagates_through_all_markers(self):
        torch = Boundary()
        torch.done = True
        tensor = Obj(is_cuda=True, device="cuda", numel=lambda: 1, element_size=lambda: 4, dtype="torch.float32")
        events = []
        sender = Obj(emit=lambda op, phase, *a, **kw: events.append((op, phase)))
        torch.distributed.all_gather_into_tensor = torch.distributed.reduce_scatter_tensor = lambda *a, **k: None

        def metadata(name, seq):
            return dict(retry_generation=2, channel=0, segment=seq)

        with patch.dict("sys.modules", {"torch": torch}):
            trace = ProcessGroupTrace(sender, object(), group_uuid="group", membership_epoch=1,
                                      invocation_metadata=metadata)
            for call, args, kw in ((trace.all_reduce, (tensor,), {}), (trace.broadcast, (tensor,), dict(src=0)),
                                   (trace.reduce, (tensor,), dict(dst=2)),
                                   (trace.all_gather_into_tensor, (tensor, tensor), {}),
                                   (trace.reduce_scatter_tensor, (tensor, tensor), {})):
                self.assertTrue(call(*args, sequence=0, **kw).poll())
                with self.assertRaises(ValueError):
                    call(*args, sequence=0, attempt=1, **kw)
        self.assertEqual(len(events), 20)
        self.assertTrue(all((op.attempt, op.channel, op.segment) == (2, 0, 0) for op, phase in events))

    def trainer(self, mode):
        return inference.DistributedTraining(self.capture, engine_version="torch", parallel_mode=mode,
                                             rank=0, world_size=2, step_contract="LOCAL", **self.options)

    def test_iteration_issues_its_own_schedule_and_exact_expert_set(self):
        with self.trainer("MOE") as cb:
            step = cb.iteration(4, parallel_group="ep", microbatches=2)
            step.route(2, 3, experts={7: (0, 2), 0: (0, 3)})
            step.expert(4, 6, expert_id=0, source_rank=0, routed_tokens=3)
            step.phase("MOE_COMBINE", 7, 8)
        plan, = self.capture.phases("TRAINING_SCHEDULE")
        self.assertEqual(plan["expected_contributors"], 2)
        self.assertEqual(self.capture.phases("MOE_DISPATCH")[0]["expected_experts"], [0, 7])
        for event in self.capture.events:
            self.assertEqual(event["workload_phase"]["schedule_id"], plan["operation_id"])

    @patch("importlib.metadata.version", return_value="0.5.6")
    def test_training_and_inference_freeze_actual_launch_incarnation(self, _version):
        from etrace_flight_recorder import _identity
        device = _identity("gpu", "a"*32, 7, "node")
        self.capture._devices = {device["opaque_id"]: device}
        snapshots = iter([("a"*32, "session", 3, 0, 2), None, ("a"*32, "session", 3, 9, 4)])
        provider = Obj(begin=lambda: 1, end=lambda token: next(snapshots))
        trainer = Obj(forward=lambda: 1, backward=lambda: 2)
        scheduler = Obj(_add_request_to_queue=lambda req: None, run_batch=lambda batch: Native(),
                        abort_request=lambda req: None, process_batch_result=lambda batch, result: None)
        req = Obj(rid="r", output_ids=[], finished=lambda: False)
        batch = Obj(reqs=[req], forward_mode=Obj(name="EXTEND"))
        with patch("inference._publisher.open_activity", return_value=provider):
            with self.trainer("DDP") as cb, cb.iteration(1, parallel_group="dp", microbatches=1).attach(trainer):
                self.assertEqual(trainer.forward(), 1)
                self.assertEqual(trainer.backward(), 2)
            with inference.SchedulerCallbacks(self.capture, "sglang", engine_version="0.5.6", **self.options) as cb:
                with cb.attach(scheduler):
                    scheduler._add_request_to_queue(req)
                    scheduler.process_batch_result(batch, scheduler.run_batch(batch))
        scopes = {row.get("workload_phase", {}).get("phase", "batch"): row.get("resources")
                  for row in self.capture.events}
        for phase, stream, generation in (("FORWARD", 0, 2), ("batch", 9, 4), ("PREFILL", 9, 4)):
            self.assertEqual(scopes[phase][0], device)
            self.assertEqual(base64.b64decode(scopes[phase][2]["opaque_id"]), f"session:3:{stream}".encode())
            self.assertEqual(scopes[phase][2]["generation"], generation)
        for phase in ("REQUEST", "QUEUE", "BACKWARD"):
            self.assertIsNone(scopes[phase])

    @patch("importlib.metadata.version", return_value="0.11.0")
    def test_same_process_runner_and_host_spans_observe_only_registered_devices(self, _version):
        from etrace_flight_recorder import _identity
        device = _identity("gpu_partition", "a"*32, 7, "node")
        self.capture._devices = {device["opaque_id"]: device}
        observed = iter(["a", "b", "a"])
        provider = Obj(begin=lambda: 1, end=lambda token: (next(observed)*32, "session", 3, 0, 2))
        req = Obj(request_id="r", num_computed_tokens=4, num_prompt_tokens=4)
        ticket = Native(num_scheduled_tokens={"r": 4}, total_num_scheduled_tokens=4,
                        scheduled_cached_reqs=Obj(req_ids=[], resumed_from_preemption=[]))
        runner = Obj(execute_model=lambda scheduler_output: 17)
        scheduler = Obj(add_request=lambda request: None, requests={"r": req}, schedule=lambda: ticket,
                        finish_requests=lambda *args: None, update_from_output=lambda *args: {})
        with patch("inference._publisher.open_activity", return_value=provider):
            with self.trainer("DDP") as cb:
                with cb.span(inference.TrainingUnit(1, 0, 0, "dp", 0), "FORWARD"):
                    pass
                with cb.iteration(2, parallel_group="dp", microbatches=1).span("BACKWARD"):
                    pass
            with inference.SchedulerCallbacks(self.capture, "vllm", engine_version="0.11.0", **self.options) as cb:
                with cb.attach(scheduler, model_runner=runner):
                    scheduler.add_request(req)
                    batch = scheduler.schedule()
                    self.assertEqual(runner.execute_model(batch), 17)
                    scheduler.update_from_output(batch, Obj())
        scoped = {event.get("workload_phase", {}).get("phase", "batch") for event in self.capture.events
                  if event.get("resources") and event["resources"][0] == device}
        self.assertEqual(scoped, {"FORWARD", "batch", "PREFILL"})
        self.assertIn("cuda_submission_unavailable", [e["gap"]["reason"] for e in self.capture.events if "gap" in e])

    def test_identical_failed_submission_retries_advance_attempts_only_after_failure(self):
        torch = Boundary()
        torch.done = True
        tensor = Obj(is_cuda=True, device="cuda", numel=lambda: 1, element_size=lambda: 4, dtype="torch.float32")
        events = []
        sender = Obj(emit=lambda op, phase, *a, **kw: events.append((op, phase, kw)))
        def fail(*args, **kwargs):
            raise RuntimeError("backend failed")
        with patch.dict("sys.modules", {"torch": torch}):
            trace = ProcessGroupTrace(sender, object(), group_uuid="group", membership_epoch=1)
            torch.distributed.all_reduce = fail
            for _ in range(2):
                with self.assertRaises(RuntimeError):
                    trace.all_reduce(tensor, sequence=42)
            torch.distributed.all_reduce = lambda *args, **kwargs: None
            trace.all_reduce(tensor, sequence=42).poll()
            trace.all_reduce(tensor, sequence=43).poll()
        self.assertEqual([op.attempt for op, phase, _ in events if phase == "HOST_ARRIVAL"], [0, 1, 2, 0])
        self.assertEqual([op.attempt for op, phase, _ in events if phase == "DEVICE_COMPLETE"], [2, 0])

    def test_auto_bridge_uses_only_loaded_registered_profiler(self):
        torch = Boundary()
        tensor = Obj(is_cuda=True, device="cuda", numel=lambda: 1, element_size=lambda: 4, dtype="torch.float32")
        events = []
        sender = Obj(emit=lambda op, *args, **kw: events.append(op), _groups={("group", 1, "RANK_GLOBAL"): {}})
        with patch.dict("sys.modules", {"torch": torch}), patch.dict(os.environ, NCCL_PROFILER_PLUGIN="/lib/etrace.so"), \
                patch("ctypes.CDLL") as library:
            profile = library.return_value
            profile.etrace_nccl_operation_begin.return_value = profile.etrace_nccl_operation_end.return_value = 0
            trace = ProcessGroupTrace(sender, object(), group_uuid="group", membership_epoch=1)
            trace.all_reduce(tensor, sequence=3)
            token = int(events[0].bridge_id)
            profile.etrace_nccl_operation_begin.assert_called_once_with(token, 0)
            profile.etrace_nccl_operation_end.assert_called_once_with(token)
            library.assert_called_once_with("/lib/etrace.so", mode=os.RTLD_NOLOAD)

    @patch("importlib.metadata.version", return_value="0.11.0")
    def test_loader_uses_explicit_native_request_ids_and_scheduler_sink(self, _version):
        req = Obj(request_id="r", num_computed_tokens=4, num_prompt_tokens=4)
        batch = Native(num_scheduled_tokens={"r": 4}, total_num_scheduled_tokens=4,
                       scheduled_cached_reqs=Obj(req_ids=[], resumed_from_preemption=[]))
        scheduler = Obj(add_request=lambda request: None, requests={"r": req}, schedule=lambda: batch,
                        finish_requests=lambda *args: None, update_from_output=lambda *args: {},
                        load_model=lambda request_ids: 5)
        phases = []
        with inference.SchedulerCallbacks(self.capture, "vllm", engine_version="0.11.0", **self.options) as cb:
            with cb.attach(scheduler, phase_sink=lambda rid, phase: phases.append((rid, phase))) as hooks:
                scheduler.add_request(req)
                self.assertEqual(scheduler.load_model(["r"]), 5)
                scheduler.update_from_output(scheduler.schedule(), Obj())
                self.assertEqual(hooks.errors, 0)
        self.assertIn(self.capture.phases("MODEL_LOAD")[0]["operation_id"],
                      self.capture.phases("PREFILL")[0]["required_operations"])
        self.assertTrue({("r", "queue"), ("r", "prefill"), ("r", "short_input")}.issubset(phases))

    @patch("importlib.metadata.version", return_value="0.11.0")
    def test_recomputed_prefix_is_selected_by_the_actual_subsequent_block_table(self, _version):
        for selected in (11, 12):
            capture = Capture()
            req = Obj(request_id="r", num_computed_tokens=4, num_prompt_tokens=4)
            scheduled = Native(num_scheduled_tokens={"r": 4}, total_num_scheduled_tokens=4,
                               scheduled_cached_reqs=Obj(req_ids=[], resumed_from_preemption=[]))
            blocks = [8]
            scheduler = Obj(add_request=lambda request: None, requests={"r": req}, schedule=lambda: scheduled,
                            finish_requests=lambda *args: None, update_from_output=lambda *args: {},
                            kv_cache_manager=Obj(get_block_ids=lambda rid: (list(blocks),)))
            with inference.SchedulerCallbacks(capture, "vllm", engine_version="0.11.0", **self.options) as cb:
                with cb.attach(scheduler, cache=self.cache) as hooks:
                    scheduler.add_request(req)
                    scheduler.update_from_output(scheduler.schedule(), Obj())
                    blocks[:] = [11]
                    scheduled.scheduled_cached_reqs = Obj(req_ids=["r"], resumed_from_preemption=[True])
                    scheduler.update_from_output(scheduler.schedule(), Obj())
                    scheduled.scheduled_cached_reqs = Obj(req_ids=[], resumed_from_preemption=[])
                    blocks[:] = [selected, 13]
                    scheduled.num_scheduled_tokens["r"] = scheduled.total_num_scheduled_tokens = 1
                    req.num_computed_tokens = 5
                    scheduler.update_from_output(scheduler.schedule(), Obj())
                    self.assertEqual(hooks.errors, 0)
            uses = capture.phases("KV_CONSUME")
            if selected == 12:
                self.assertEqual(uses, [])
                continue
            recomputed, = capture.phases("KV_RECOMPUTE")
            self.assertEqual(uses[0]["winner"], "RECOMPUTE")
            self.assertEqual(uses[0]["block_id"], recomputed["block_id"])
            self.assertEqual(capture.phases("DECODE")[0]["required_operations"], [uses[0]["operation_id"]])

    @patch("importlib.metadata.version", return_value="0.11.0")
    def test_racing_remote_and_recomputed_blocks_need_unique_consumption(self, _version):
        for remote, selected, winner in ((17, 17, "TRANSFER"), (17, 10, "RECOMPUTE"), (10, 10, None)):
            capture = Capture()
            req = Obj(request_id="r", num_computed_tokens=4, num_prompt_tokens=4,
                      kv_transfer_params=dict(remote_engine_id="engine", remote_block_ids=[6]))
            ticket = Native(num_scheduled_tokens={"r": 4}, total_num_scheduled_tokens=4,
                            scheduled_cached_reqs=Obj(req_ids=[], resumed_from_preemption=[]))
            table = [5]
            scheduler = Obj(add_request=lambda request: None, requests={"r": req}, schedule=lambda: ticket,
                            finish_requests=lambda *args: None, update_from_output=lambda *args: {},
                            kv_cache_manager=Obj(get_block_ids=lambda rid: (list(table),)),
                            connector=Obj(update_state_after_alloc=lambda *args: None),
                            _update_from_kv_xfer_finished=lambda kv_connector_output: None,
                            _update_waiting_for_remote_kv=lambda request: True)
            with inference.SchedulerCallbacks(capture, "vllm", engine_version="0.11.0", **self.options) as cb:
                with cb.attach(scheduler, cache=self.cache, split=inference.SplitKV("remote", "node", 3),
                               request_identity=lambda rid: ("opaque", 1, "main")) as hooks:
                    scheduler.add_request(req)
                    scheduler.update_from_output(scheduler.schedule(), Obj())
                    scheduler.connector.update_state_after_alloc(req, Obj(get_block_ids=lambda: ([remote],)), 4)
                    table[:] = [10]
                    scheduler.update_from_output(scheduler.schedule(), Obj())
                    scheduler._update_from_kv_xfer_finished(Obj(finished_recving={"r"}))
                    scheduler._update_waiting_for_remote_kv(req)
                    table[:] = [selected, 33]
                    ticket.num_scheduled_tokens["r"] = ticket.total_num_scheduled_tokens = 1
                    req.num_computed_tokens = 5
                    scheduler.update_from_output(scheduler.schedule(), Obj())
                    self.assertEqual(hooks.errors, int(winner is None))
            self.assertEqual([w["winner"] for w in capture.phases("KV_CONSUME")], [winner] if winner else [])

    @patch("importlib.metadata.version", return_value="0.11.0")
    def test_block_snapshot_limit_cannot_silently_drop_the_last_member(self, _version):
        requests = {rid: Obj(request_id=rid, num_computed_tokens=4, num_prompt_tokens=4) for rid in ("a", "b")}
        ticket = Native(num_scheduled_tokens={"a": 4, "b": 4}, total_num_scheduled_tokens=8,
                        scheduled_cached_reqs=Obj(req_ids=[], resumed_from_preemption=[]))
        scheduler = Obj(add_request=lambda request: None, requests=requests, schedule=lambda: ticket,
                        finish_requests=lambda *args: None, update_from_output=lambda *args: {},
                        kv_cache_manager=Obj(get_block_ids=lambda rid: (list(range(4096 if rid == "a" else 1)),)))
        with inference.SchedulerCallbacks(self.capture, "vllm", engine_version="0.11.0", **self.options) as cb:
            with cb.attach(scheduler, cache=self.cache) as hooks:
                for request in requests.values():
                    scheduler.add_request(request)
                self.assertIs(scheduler.schedule(), ticket)
                self.assertEqual(hooks.errors, 1)

    def test_observed_pipeline_accumulation_and_wait_without_manual_phases(self):
        with self.trainer("PP") as cb, ThreadPoolExecutor(max_workers=1) as pool:
            def train():
                for i in range(2):
                    trainer.recv_forward(i)
                    trainer.forward(i)
                    trainer.backward(i)
                trainer.accumulate_gradients()
                trainer.optimizer_step()
                return pool.submit(lambda: 17).result(timeout=1)
            trainer = Obj(step=train, forward=lambda microbatch: None, backward=lambda microbatch: None,
                          recv_forward=lambda microbatch: None, accumulate_gradients=lambda: None,
                          optimizer_step=lambda: None)
            step = cb.iteration(1, parallel_group="pp", pipeline_ranks=(1, 0), microbatches=2)
            with step.attach(trainer, checkpoint_executor=pool,
                             checkpoint_identity=lambda fn: ("generation", "volume")) as hooks:
                self.assertEqual(trainer.step(), 17)
                self.assertEqual(hooks.errors, 0)
            self.assertIs(trainer.step, train)
            self.assertNotIn("submit", vars(pool))
        phases = self.capture.phases
        self.assertEqual(phases("TRAINING_SCHEDULE")[0]["expected_contributors"], 2)
        self.assertEqual(len(phases("PIPELINE_BUBBLE")), 2)
        self.assertEqual(phases("GRADIENT_ACCUMULATION")[0]["required_operations"],
                         [p["operation_id"] for p in phases("BACKWARD")])
        self.assertEqual(phases("STEP")[0]["required_operations"],
                         [phases("OPTIMIZER")[0]["operation_id"], phases("CHECKPOINT_WAIT")[0]["operation_id"]])
        self.assertEqual(phases("CHECKPOINT_WAIT")[0]["required_operations"],
                         [phases("CHECKPOINT_WRITE")[0]["operation_id"]])

    def test_observed_sparse_routes_failure_and_uninstall(self):
        def fail():
            raise LookupError("trainer exception")
        trainer = Obj(route=lambda: {5: (0, 4), 7: (0, 19)},
                      expert=lambda source_rank, expert_id, routed_tokens: routed_tokens,
                      combine=lambda: None, forward=fail)
        with self.trainer("MOE") as cb:
            step = cb.iteration(1, parallel_group="ep", microbatches=1)
            with step.attach(trainer) as hooks:
                for expert, (rank, count) in trainer.route().items():
                    self.assertEqual(trainer.expert(rank, expert, count), count)
                trainer.combine()
                with self.assertRaisesRegex(LookupError, "trainer exception"):
                    trainer.forward()
                self.assertEqual(hooks.errors, 0)
        self.assertIs(trainer.forward, fail)
        self.assertEqual(self.capture.phases("FORWARD")[0]["result"], "ERROR")
        self.assertEqual(self.capture.phases("MOE_DISPATCH")[0]["expected_contributors"], 2)
        self.assertEqual(self.capture.phases("MOE_COMBINE")[0]["required_operations"],
                         [p["operation_id"] for p in self.capture.phases("MOE_EXPERT")])

    @unittest.skipUnless(os.environ.get("ETRACE_TORCH_TEST") == "1", "requires PyTorch")
    def test_real_pytorch_model_gradient_and_optimizer(self):
        import torch
        model = torch.nn.Linear(2, 1)
        optimizer = torch.optim.SGD(model.parameters(), lr=0.1)
        def train():
            loss = model(torch.ones((1, 2))).sum()
            trainer.backward(loss)
            optimizer.step()
        trainer = Obj(backward=lambda loss: loss.backward(), step=train)
        with self.trainer("DDP") as cb:
            step = cb.iteration(1, parallel_group="dp", microbatches=1)
            with step.attach(trainer, model=model, optimizer=optimizer) as hooks:
                trainer.step()
                self.assertEqual(hooks.errors, 0)
            self.assertNotIn("forward", vars(model))
        self.assertEqual(self.capture.phases("OPTIMIZER")[0]["required_operations"],
                         [self.capture.phases("BACKWARD")[0]["operation_id"]])

    @patch("importlib.metadata.version", return_value="0.11.0")
    def test_multigroup_reuse_eviction_after_finish_and_model_load(self, _version):
        req = Obj(request_id="r", num_computed_tokens=5, num_prompt_tokens=5)
        blocks = Obj(get_block_ids=lambda: ([5], [], [17, 5]))
        pool = Obj(_maybe_evict_cached_block=lambda block: True)
        manager = Obj(block_pool=pool, get_computed_blocks=lambda request: (blocks, 4),
                      allocate_slots=lambda *args: Obj(get_block_ids=lambda: ([31], [], [42])))
        def schedule():
            matched, count = manager.get_computed_blocks(req)
            manager.allocate_slots(req, 1, count, matched)
            return Native(num_scheduled_tokens={"r": 1}, total_num_scheduled_tokens=1,
                          scheduled_cached_reqs=Obj(req_ids=[], resumed_from_preemption=[]))
        scheduler = Obj(requests={"r": req}, kv_cache_manager=manager, add_request=lambda request: None,
                        schedule=schedule, finish_requests=lambda *args: None,
                        update_from_output=lambda *args: {0: Obj(outputs=[
                            Obj(request_id="r", new_token_ids=[1], finish_reason=1)])})
        loader = Obj(load_model=lambda rid: 3)
        with inference.SchedulerCallbacks(self.capture, "vllm", engine_version="0.11.0", **self.options) as cb:
            with cb.attach(scheduler, cache=self.cache, model_loader=loader, load_requests=lambda rid: [rid]) as hooks:
                for _ in range(2):
                    scheduler.add_request(req)
                    self.assertEqual(loader.load_model("r"), 3)
                    scheduler.update_from_output(scheduler.schedule(), Obj())
                    for block_id in (17, 5, 31):
                        pool._maybe_evict_cached_block(Obj(block_id=block_id))
                self.assertEqual(hooks.errors, 0)
        hits = self.capture.phases("KV_VERIFIED_HIT")
        self.assertEqual([h["reused_tokens"] for h in hits], [4, 4])
        self.assertGreater(int(hits[1]["kv_generation"]), int(hits[0]["kv_generation"]))
        self.assertEqual(len(self.capture.phases("KV_EVICT")), 4)
        self.assertEqual(self.capture.phases("KV_EVICT")[0]["block_id"], hits[0]["block_id"])
        self.assertIn(self.capture.phases("MODEL_LOAD")[0]["operation_id"],
                      self.capture.phases("PREFILL")[0]["required_operations"])

    @patch("importlib.metadata.version", return_value="0.5.6")
    def test_dynamic_transfer_routes_are_frozen_per_request(self, _version):
        scheduler = Obj(_add_request_to_queue=lambda req: None, run_batch=lambda batch: Native(),
                        abort_request=lambda req: None, process_batch_result=lambda batch, result: None,
                        send_kv_chunk=lambda req, last_chunk: setattr(req, "start_send_idx", 1))

        def route(key, req):
            return inference.SplitKV("node", "decode-" + key.unit_key, 2)

        with inference.SchedulerCallbacks(self.capture, "sglang", engine_version="0.5.6", **self.options) as cb:
            with cb.attach(scheduler, cache=self.cache, split=route, request_identity=lambda rid: (rid, 1, "main")) as hooks:
                for rid in ("one", "two"):
                    req = Obj(rid=rid, bootstrap_room=42, start_send_idx=0)
                    scheduler._add_request_to_queue(req)
                    scheduler.send_kv_chunk(req, last_chunk=True)
                self.assertEqual(hooks.errors, 0)
        starts = self.capture.phases("KV_TRANSFER_START")
        self.assertEqual([s["consumer"] for s in starts], ["decode-one", "decode-two"])
        self.assertNotEqual(starts[0]["transfer_id"], starts[1]["transfer_id"])
