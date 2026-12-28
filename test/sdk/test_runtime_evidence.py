# SPDX-License-Identifier: Apache-2.0
from concurrent.futures import ThreadPoolExecutor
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
