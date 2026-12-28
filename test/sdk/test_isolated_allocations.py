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
