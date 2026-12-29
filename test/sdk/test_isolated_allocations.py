# SPDX-License-Identifier: Apache-2.0
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmark/diagnosis"))
import allocation
import engine_trial
import fault_matrix
import fault_reference
import isolated
import reference_observer
import reference_reader
import storage_trial
import training_limits


class Allocations(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.trials = fault_matrix.plan(seed=7, repetitions=1, families=("T1", "T2", "T4", "T5"),
                                        modes=("off",), delay_ms=3)

    def trial(self, profile, case):
        row = next(t for t in self.trials if t["case"] == case and t["profile"] == profile)
        return dict(row, attempt="a" * 32)

    def test_quota_lease_and_protected_delegation(self):
        trial = self.trial("ddp", "cpu_quota")
        config = self.root / "lease"
        body = dict(version=1, isolated=True, automatic_expiry=True, expires_ns=time.time_ns()+100_000_000_000,
                    modes=["off"], resources={"T2/ddp": dict(delegated_cgroup=str(self.root))})
        config.write_text(json.dumps(body))
        config.chmod(0o600)
        self.assertIsNone(allocation.lease(config, trial, 120))
        params = allocation.lease(config, trial, 1)
        with self.assertRaises(ValueError), training_limits.child(params, trial):
            self.fail("cannot operate outside delegated test cgroup")
        self.assertEqual(list(self.root.iterdir()), [config])
        config.chmod(0o644)
        with self.assertRaises(ValueError):
            allocation.lease(config, trial, 10)

    def test_isolated_storage_and_result_crosscheck(self):
        for case in fault_reference.CASES["T5"]:
            trial = self.trial("object", case)
            if case in ("ec_quorum", "bypass"):
                trial["delay_ms"] = 60
            params = dict(scratch=str(self.root), backend="disposable_object_proxy")
            row = storage_trial.run(trial, isolated._request(trial), params)
            fault_matrix.verify(trial, row)
            self.assertFalse(list(self.root.iterdir()))
            values = row["observations"]
            ref = dict(id=trial["id"], attempt=trial["attempt"], mode="off", profile="object", recovered=True,
                       clock_error_ns=0, confirmed_stages=[], observed_stages=row["injected"], capture_count=0,
                       required_acks=values["required_acks"], commit_ns=values["commit_ns"],
                       consumed_ns=values["consumed_ns"], restored_ns=row["restored_ns"],
                       target_logs=[dict(hit, io_id=trial["id"]) for hit in values["operations"]],
                       operation_id=trial["id"], replay_digest=values["replay_digest"])
            with self.subTest(case=case):
                self.assertEqual(fault_reference.verdict(trial, row, ref), "REFERENCE_MATCH")
                ref["target_logs"][0]["status"] = "TIMED_OUT"
                with self.assertRaises(ValueError):
                    fault_reference.verdict(trial, row, ref)

    def test_dedicated_runner_cannot_read_observer_configuration(self):
        trial = self.trial("object", "control")
        program = self.root / "run"
        program.write_text("#!/usr/bin/env python3\nimport os,sys\n"
                           "sys.exit(9 if any(k.startswith('ETRACE_REFERENCE_') for k in os.environ) else 77)\n")
        program.chmod(0o700)
        with patch.dict(os.environ, ETRACE_REFERENCE_QUERY="sensitive"):
            row = fault_matrix._execute(trial, [str(program)], 5, False, None)
            self.assertEqual(row["status"], "SKIPPED")

    def test_bound_engine_replay_and_stage_hook(self):
        for profile in ("vllm", "sglang"):
            for case in fault_reference.CASES["T4"]:
                requests = {}
                trial = self.trial(profile, case)
                def send(params, prompt, identifier, count):
                    start = time.time_ns()
                    requests[identifier] = prompt
                    self.assertFalse(engine_trial.inject(self.root, identifier, "foreign"))
                    engine_trial.inject(self.root, identifier, case)
                    self.assertFalse(engine_trial.inject(self.root, identifier, case))
                    return dict(request_id=identifier, input_tokens=len(prompt), tokens=count, arrival_ns=start,
                                first_ns=time.time_ns(), last_ns=time.time_ns())
                with self.subTest(profile=profile, case=case), patch.object(engine_trial, "_send", send):
                    params = dict(vocab_size=1000, engine=profile, plans=str(self.root), expires_ns=time.time_ns()+10**10,
                                  phases=fault_reference.CASES["T4"])
                    result = engine_trial.run(trial, isolated._request(trial), params)
                    fault_matrix.verify(trial, result)
                    self.assertEqual(sorted(map(len, requests.values())), [16, 16, 512, 512])
                    self.assertEqual(len(list(self.root.iterdir())), 0)
                    if case in ("prefix_hit", "prefix_miss"):
                        left, right = [p[:8] for p in requests.values() if len(p) == 512]
                        self.assertEqual(left == right, case == "prefix_hit")

    def test_observer_live_sealing_query_and_rejection(self):
        identity = dict(id="1"*32, attempt="2"*32, mode="baseline", profile="socket", family="T1",
                        operation_id="transfer")
        query = {k: identity[k] for k in ("id", "attempt")}
        feed = reference_observer.Feed(self.root, "monitor", "count", 1, identity=identity)
        samples = iter((1, 3))
        monitor = reference_observer.Monitor(feed, lambda: dict(control=0), lambda: next(samples))
        monitor.sample("before")
        monitor.sample("after")
        feed.seal(0)
        workload = reference_observer.Feed(self.root, "workload", "network", 1, identity=identity)
        for stage, node in (("send", "a"), ("delivered", "b"), ("consumed", "b")):
            workload.record(stage, node=node, at_ns=time.time_ns(), transport="socket")
        workload.seal(0)
        config = self.root / "observer"
        config.write_text(json.dumps(dict(source="query", tenant="tenant", stages={"send_delay": "slow_sender"})))
        config.chmod(0o600)
        pin = dict(identity, diagnosis_id="id", job_id="j", tenant="tenant", graph_revision="8",
                   snapshot_ref="snap", target=dict(source_instance="obs", sequence="1"))
        index = self.root / f"{identity['id']}.{identity['attempt']}.query.json"
        index.write_text(json.dumps(pin))
        index.chmod(0o600)
        claim = dict(claim_id="1", kind="send_delay", level="L2", state="VERIFIED", target=pin["target"],
                     evidence_refs=[pin["target"]], rule_versions=["R1"])
        diagnosis = dict(pin, status="COMPLETE", truncated=False, claims=[claim])
        with patch.dict(os.environ, ETRACE_REFERENCE_QUERY=str(config), ETRACE_REFERENCE_ROOT=str(self.root)):
            with patch.object(reference_observer, "_get", return_value=diagnosis):
                observed = reference_reader.observe(query)
                self.assertTrue(observed["observed_transport"])
                self.assertEqual(observed["confirmed_stages"], ["slow_sender"])
                self.assertEqual(observed["capture_count"], 2)
            for change in (dict(truncated=True), dict(graph_revision="9"), dict(tenant="other"),
                           dict(claims=[dict(claim, state="UNKNOWN")]), dict(claims=[claim, claim])):
                with patch.object(reference_observer, "_get", return_value=dict(diagnosis, **change)):
                    with self.assertRaises(ValueError):
                        reference_reader.observe(query)

    def test_missing_gpu_and_expired_request_are_unavailable(self):
        trial = self.trial("rdma", "control")
        with patch.dict(os.environ, CUDA_VISIBLE_DEVICES=""):
            self.assertIsNone(isolated._dedicated(trial, {}))
        self.assertEqual(isolated._request(trial)["transport"], "rdma")
        with self.assertRaises(ValueError):
            isolated.validate(dict(trial, attempt="../other"))

    def test_scheduler_sink_and_independent_gateway_telemetry(self):
        from types import SimpleNamespace
        from unittest.mock import Mock
        trial = self.trial("vllm", "prefill")
        request = isolated._request(trial)
        identity = dict(id=trial["id"], attempt=trial["attempt"], operation_id=trial["id"],
                        replay_digest=request["replay_digest"], family="T4", profile="vllm", mode="off")
        feed = reference_observer.Feed(self.root, "workload", "gateway", 1000, identity=identity)
        probe = reference_observer.EngineEvents(feed, "0.11.0")
        cb = SimpleNamespace(attach=Mock())
        scheduler = object()
        rid = "1"*32
        plan = dict(id=rid, case="prefill", delay_ms=2, expires_ns=time.time_ns()+1000000000)
        engine_trial._write(self.root / (rid+".plan"), plan)
        engine_trial.attach(cb, scheduler, self.root, ingress=lambda key: rid if key == "native" else None,
                            observed=probe.phase)
        sink = cb.attach.call_args.kwargs["phase_sink"]
        probe.start(rid)
        sink("foreign", "prefill")
        sink("native", "queue")
        self.assertFalse((self.root / (rid+".receipt")).exists())
        sink("native", "prefill")
        self.assertTrue((self.root / (rid+".receipt")).exists())
        probe.message(rid, dict(choices=[dict(index=0, text="secret")]))
        probe.message(rid, dict(choices=[], usage=dict(completion_tokens=8, prompt_tokens=512)))
        probe.finish(rid)
        feed.seal(0)
        data = json.loads(feed.path.read_bytes())
        self.assertNotIn("secret", str(data))
        measurements = dict(family="T4")
        reference_reader.measure(data["records"], measurements)
        self.assertEqual(measurements["requests"][0]["tokens"], 8)
        self.assertEqual([x["phase"] for x in measurements["engine_events"]], ["queue", "prefill"])
        observations = dict(injected_request_id=rid, operations=measurements["requests"])
        measurements["observed_stages"] = [allocation.read_json(self.root / (rid + ".receipt"))]
        fault_reference._check_measurements("T4", "prefill", observations, measurements, 1000)
        measurements["engine_events"][1]["request_id"] = "2"*32
        with self.assertRaises(ValueError):
            fault_reference._check_measurements("T4", "prefill", observations, measurements, 1000)

    def test_target_service_correlates_retry_and_separate_feeds(self):
        import storage_service
        trial = self.trial("object", "retry")
        trial["delay_ms"] = 20
        body = isolated._request(trial)
        scratch = self.root / "resources"
        scratch.mkdir(mode=0o700)
        params = dict(scratch=str(scratch), backend="disposable_object_proxy",
                      expires_ns=time.time_ns()+10**10)
        references = self.root / "feed"
        references.mkdir(mode=0o700)
        row = storage_service.execute(body, params, references, 2000000, lambda: dict(dedicated=True), lambda: 0)
        fault_matrix.verify(trial, row)
        identity = dict(id=trial["id"], attempt=trial["attempt"], operation_id=trial["id"],
                        replay_digest=body["replay_digest"], family="T5", profile="object", mode="off")
        reference_observer.Feed(references, "diagnosis", "diagnosis", 0, identity=identity).seal(0)
        with patch.dict(os.environ, ETRACE_REFERENCE_ROOT=str(references)):
            ref = reference_reader.observe({k: identity[k] for k in ("id", "attempt")})
        self.assertEqual(fault_reference.verdict(trial, row, ref), "REFERENCE_MATCH")
        self.assertFalse(list(scratch.iterdir()))
        with self.assertRaises(FileExistsError):
            storage_service.execute(body, params, references, 2000000, lambda: self.fail("replayed"), lambda: 0)
        with self.assertRaises(ValueError):
            storage_service.execute(dict(body, payload_bytes=1), params, references, 2000000,
                                    lambda: dict(dedicated=True), lambda: 0)

    def test_real_scheduler_hook_acquires_only_its_phase_and_restores_methods(self):
        from types import SimpleNamespace as Obj
        sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk/framework"))
        self.addCleanup(sys.path.pop, 0)
        from test_workload_dag import Capture, Native
        import inference
        rid = "1"*32
        req = Obj(request_id="internal", num_computed_tokens=4, num_prompt_tokens=4)
        batch = Native(num_scheduled_tokens={"internal": 4}, total_num_scheduled_tokens=4,
                       scheduled_cached_reqs=Obj(req_ids=[], resumed_from_preemption=[]))
        scheduler = Obj(add_request=lambda request: None, requests={"internal": req}, schedule=lambda: batch,
                        finish_requests=lambda *args: None, update_from_output=lambda *args: {})
        original = scheduler.schedule
        plan = dict(id=rid, case="prefill", delay_ms=2, expires_ns=time.time_ns()+1000000000)
        engine_trial._write(self.root / (rid+".plan"), plan)
        with patch("importlib.metadata.version", return_value="0.11.0"):
            with inference.SchedulerCallbacks(Capture(), "vllm", engine_version="0.11.0", run_key="run",
                                              engine_epoch=2, contract_revision=1) as cb:
                with engine_trial.attach(cb, scheduler, self.root, ingress=lambda name: rid) as hooks:
                    scheduler.add_request(req)
                    self.assertFalse((self.root / (rid + ".receipt")).exists())
                    scheduler.update_from_output(scheduler.schedule(), Obj())
                    self.assertEqual(hooks.errors, 0)
        self.assertIs(original, scheduler.schedule)
        self.assertEqual(allocation.read_json(self.root / (rid + ".receipt"))["stage"], "prefill")

    def test_private_storage_fixture_and_parity_target(self):
        from concurrent.futures import ThreadPoolExecutor
        import storage_service
        trial = self.trial("object", "ec_quorum")
        trial["delay_ms"] = 100
        roots = [self.root / str(i) for i in range(4)]
        for path in roots:
            path.mkdir(mode=0o700)
        resources = {"T5/object": dict(scratch=str(roots[0]), backend="disposable_object_proxy",
                                       target_roots=list(map(str, roots[1:])))}
        def protected(name, data):
            path = self.root / name
            engine_trial._write(path, data)
            return path
        config = protected("allocation", dict(version=1, isolated=True, automatic_expiry=True, modes=["off"],
                           expires_ns=time.time_ns()+10000000000, resources=resources))
        observer = protected("observer", dict(directory=str(self.root), clock_error_ns=2000000,
                             settings=str(protected("settings", dict(armed=False))),
                             counters=str(protected("counters", dict(captured=0)))))
        with TemporaryDirectory(dir="/tmp") as directory, ThreadPoolExecutor(max_workers=1) as pool:
            path = Path(directory).resolve() / "test.sock"
            server = pool.submit(storage_service.serve, path, config, observer, 3)
            for _ in range(200):
                if path.exists() and not path.stat().st_mode & 0o077:
                    break
                time.sleep(0.005)
            if server.done():
                server.result()
            row = isolated._fixture(trial, path)
            server.result(timeout=4)
            self.assertFalse(path.exists())
        fault_matrix.verify(trial, row)
        self.assertTrue(all(not list(path.iterdir()) for path in roots))
        self.assertEqual(row["observations"]["required_acks"], 2)
        self.assertGreater(row["observations"]["operations"][-1]["ack_ns"], row["observations"]["commit_ns"])
