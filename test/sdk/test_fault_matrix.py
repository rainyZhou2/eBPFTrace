# SPDX-License-Identifier: Apache-2.0
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

MODULE = Path(__file__).resolve().parents[2] / "benchmark/diagnosis/fault_matrix.py"


class FaultMatrix(unittest.TestCase):
    def setUp(self):
        self.assertTrue(MODULE.is_file())
        spec = importlib.util.spec_from_file_location("fault_matrix", MODULE)
        self.matrix = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.matrix)

    def test_reproducible_paired_and_negative_cases(self):
        matrix = self.matrix
        plan = matrix.plan(seed=7, repetitions=2, families=("training", "inference", "storage"),
                           modes=("off", "framework"), delay_ms=1)
        self.assertEqual(plan, matrix.plan(seed=7, repetitions=2, families=("training", "inference", "storage"),
                                          modes=("off", "framework"), delay_ms=1))
        self.assertEqual(len({r["id"] for r in plan}), len(plan))
        for family in ("training", "inference", "storage"):
            self.assertTrue(any(row["family"] == family and row["case"] == "control" for row in plan))
        with self.assertRaises(ValueError):
            matrix.plan(seed=7, repetitions=1, families=("training",), modes=("off",), delay_ms=9999)

    def test_storage_exercises_real_io_and_rejects_bad_rollback(self):
        m = self.matrix
        with tempfile.TemporaryDirectory() as root:
            out = Path(root) / "trial"
            trials = m.plan(seed=7, repetitions=1, families=("storage",), modes=("off",), delay_ms=1)
            report = m.run(out, trials, timeout=10, local=True)
            self.assertEqual(report["ok"], len(trials))
            self.assertFalse(report["release_eligible"])
            rows = [json.loads(line) for line in (out / "results.jsonl").read_text().splitlines()]
            self.assertTrue(all(r["result"]["restored"] for r in rows))
            damaged = dict(rows[0]["result"], restored=False)
            with self.assertRaises(ValueError):
                m.verify(trials[0], damaged)
            row = next(x["result"] for x in rows if x["result"]["injected"])
            trial = next(x for x in trials if x["id"] == row["id"])
            row["injected"][0]["stage"] = "unrelated"
            with self.assertRaises(ValueError):
                m.verify(trial, row)
            with self.assertRaises(FileExistsError):
                m.run(out, trials, timeout=10, local=True)

    def test_unavailable_hardware_stays_in_denominator(self):
        m = self.matrix
        with tempfile.TemporaryDirectory() as root:
            trials = m.plan(seed=2, repetitions=1, families=("inference",), modes=("off",), delay_ms=1)
            report = m.run(Path(root) / "trial", trials, timeout=10)
            self.assertEqual(report["skipped"], len(trials))
            self.assertFalse(report["release_eligible"])

    def test_tiers_register_profiles_modes_and_negative_controls(self):
        m = self.matrix
        trials = m.plan(seed=71, repetitions=1, families=tuple(f"T{i}" for i in range(6)),
                        modes=m.MODES, delay_ms=3)
        by_profile = {}
        for row in trials:
            k = (row["family"], row["profile"], row["case"])
            by_profile.setdefault(k, []).append(row)
            self.assertEqual((row["warmup"], row["measure"]), (1, 1))
        for key, rows in by_profile.items():
            self.assertEqual({r["mode"] for r in rows}, set(m.MODES))
            self.assertEqual(len({r["workload_seed"] for r in rows}), 1)
            self.assertIn((key[0], key[1], "control"), by_profile)
        for key in [("T0", "cuda8", "event_rerecord"), ("T1", "rdma", "slow_consumer"),
                    ("T2", "fsdp", "memory_reclaim"), ("T3", "tp", "tied"),
                    ("T4", "vllm", "prefix_hit"), ("T4", "sglang", "mixed_batch"),
                    ("T5", "3fs", "ec_quorum"), ("T5", "object", "retry")]:
            self.assertIn(key, by_profile)

    def test_cpu_tier_runner_exercises_boundaries_without_claiming_hardware(self):
        m = self.matrix
        trials = m.plan(seed=82, repetitions=1, families=("T0", "T1", "T3", "T5"), modes=("off",), delay_ms=2)
        trials = [r for r in trials if r["profile"] in ("cuda2", "socket", "tp", "object")]
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "rows"
            report = m.run(output, trials, timeout=15, local=True)
            self.assertEqual(report["ok"], len(trials))
            self.assertEqual(report["reference_matches"], 0)
            rows = [json.loads(item) for item in (output / "results.jsonl").read_text().splitlines()]
            self.assertEqual({row["verdict"] for row in rows}, {"LOCAL_ONLY"})
            for row in rows:
                self.assertEqual(row["result"]["before"], row["result"]["after"])
                self.assertTrue(row["result"]["observations"]["operations"])
                self.assertNotIn("evidence", row)

    def test_reference_requires_independent_binding_transport_timing_and_recovery(self):
        m = self.matrix
        trial = next(row for row in m.plan(seed=5, repetitions=1, families=("T1",),
                     modes=("baseline",), delay_ms=1) if row["case"] == "slow_consumer" and row["profile"] == "rdma")
        trial["attempt"] = "a" * 32
        span = dict(stage="slow_consumer", begin_ns=100, end_ns=1000100)
        result = dict(**trial, restored=True, before=dict(delay=0), after=dict(delay=0),
                      start_ns=10, completion_ns=2000100, restored_ns=2100100, injected=[span],
                      observations=dict(operation_id=trial["id"], transport="rdma"))
        ref = dict(id=trial["id"], attempt=trial["attempt"], operation_id=trial["id"], profile="rdma",
                   mode=trial["mode"], observed_stages=[span], recovered=True, clock_error_ns=0,
                   transport="rdma", sender="one", receiver="two", send_ns=30, delivered_ns=90,
                   local_cqe_ns=70, consumed_ns=1200110, capture_count=1, confirmed_stages=["slow_consumer"])
        m.verify(trial, result)
        self.assertEqual(m.verdict(trial, result, ref), "REFERENCE_MATCH")
        for bad in [dict(transport="socket"), dict(recovered=False), dict(attempt="b" * 32),
                    dict(receiver="one"), dict(local_cqe_ns=None), dict(consumed_ns=44),
                    dict(confirmed_stages=[]), dict(capture_count=0), dict(observed_stages=[]),
                    dict(clock_error_ns=50000000), dict(operation_id="unrelated")]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                m.verdict(trial, result, dict(ref, **bad))

    def test_external_reference_gate_keeps_damaged_trials_and_blocks_further_injection(self):
        m = self.matrix
        trials = m.plan(seed=87, repetitions=1, families=("T5",), modes=("off",), delay_ms=1)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runner, observer = root / "run", root / "ref"
            runner.write_text("#!/usr/bin/env python3\nimport json,sys\nt=json.load(sys.stdin)\n"
                              "t.update(start_ns=10,completion_ns=2000100,restored_ns=2100100,restored=True,"
                              "before=dict(delay=0),after=dict(delay=0),observations=dict(operation_id=t['id']),"
                              "injected=[dict(stage=t['case'],begin_ns=100,end_ns=1000100)])\n"
                              "print(json.dumps(t))\n")
            observer.write_text("#!/usr/bin/env python3\nimport sys,json\n"
                                "t=json.load(sys.stdin)\nassert 'injected' not in t and 'case' not in t\n"
                                "print(json.dumps(dict(id=t['id'], recovered=False)))\n")
            runner.chmod(0o700)
            observer.chmod(0o700)
            report = m.run(root / "out", [row for row in trials if row["case"] == "metadata"],
                           timeout=5, runner=runner, observer=observer)
            self.assertEqual((report["failed"], report["skipped"], report["reference_matches"]), (1, 1, 0))
            record = json.loads((root / "out/results.jsonl").read_text().splitlines()[0])
            self.assertEqual(record["verdict"], "REFERENCE_REJECTED")
            self.assertFalse(record["evidence"]["recovered"])

    def test_builtin_rejects_missing_resources_and_requires_a_distinct_observer(self):
        m = self.matrix
        trials = m.plan(seed=7, repetitions=1, families=("T4", "T5"), modes=("off",), delay_ms=1)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = [t for t in trials if t["case"] == "control"]
            result = m.run(root / "out", rows, timeout=5, builtin=True, observer="/usr/bin/false")
            self.assertEqual(result["skipped"], len(rows))
            with self.assertRaises(ValueError):
                m.run(root / "bad", rows, timeout=5, builtin=True, local=True)
            with self.assertRaises(ValueError):
                m.run(root / "same", rows, timeout=5, runner="/usr/bin/false", observer="/usr/bin/false")

    def test_builtin_fixture_replays_fixed_engine_inputs_and_reference_reader_stays_blind(self):
        import os
        import socket
        import threading
        m = self.matrix
        row = next(t for t in m.plan(seed=7, repetitions=1, families=("T4",), modes=("off",), delay_ms=1)
                   if t["profile"] == "vllm" and t["case"] == "mixed_batch")
        requests = []
        with tempfile.TemporaryDirectory(dir="/tmp") as directory, socket.socket(socket.AF_UNIX) as server:
            root = Path(directory)
            endpoint = root / "fixture"
            server.bind(os.fspath(endpoint))
            endpoint.chmod(0o600)
            server.listen()
            server.settimeout(6)
            def fixture():
                with server.accept()[0] as client, client.makefile("rb") as stream:
                    client.settimeout(5)
                    req = json.loads(stream.readline())
                    requests.append(req)
                    payload = dict(id=row["id"], attempt=req["attempt"], profile="vllm",
                                   restored=True, before=dict(delay=0), after=dict(delay=0),
                                   start_ns=20, completion_ns=1200020, restored_ns=2000020,
                                   injected=[dict(stage="mixed_batch", begin_ns=25, end_ns=1000025)],
                                   observations=dict(operation_id=row["id"], replay_digest=req["replay_digest"]))
                    client.sendall(json.dumps(payload).encode() + b"\n")
            observer = root / "observer"
            observer.write_text("#!/usr/bin/env python3\nimport json,sys\nq=json.load(sys.stdin)\n"
                                "assert set(q)=={'id','attempt'}\nprint(json.dumps(dict(q,recovered=False)))\n")
            observer.chmod(0o700)
            worker = threading.Thread(target=fixture)
            worker.start()
            try:
                report = m.run(root / "out", [row], timeout=10, builtin=True, observer=observer, fixture=endpoint)
            finally:
                worker.join(7)
            self.assertFalse(worker.is_alive())
            self.assertEqual(len(requests), 1)
            self.assertLess(min(requests[0]["input_lengths"]), max(requests[0]["input_lengths"]))
            self.assertEqual(report["failed"], 1)
            result = json.loads((root / "out/results.jsonl").read_text())
            self.assertEqual(result["verdict"], "REFERENCE_REJECTED")
            self.assertEqual(result["evidence"]["attempt"], requests[0]["attempt"])

    def test_crosschecks_rank_receipts_and_disallows_false_controls(self):
        m = self.matrix
        for family in ("T0", "T2", "T3", "T4", "T5"):
            with self.subTest(family=family):
                plan = m.plan(seed=30, repetitions=1, families=(family,), modes=("framework",), delay_ms=1)
                trial = next(row for row in plan if row["case"] == "control" and
                             (family != "T0" or row["profile"] == "cuda2"))
                trial["attempt"] = "b" * 32
                observations = dict(operation_id=trial["id"], replay_digest="d" * 64)
                result = dict(**trial, observations=observations, restored=True, before=dict(armed=False),
                              after=dict(armed=False), start_ns=1, completion_ns=99, restored_ns=120, injected=[])
                timeline = [dict(rank=rank, begin_ns=4, end_ns=90) for rank in range(2)]
                ref = dict(id=trial["id"], attempt=trial["attempt"], operation_id=trial["id"],
                           profile=trial["profile"], mode="framework", confirmed_stages=[], capture_count=5,
                           recovered=True, observed_stages=[], clock_error_ns=0, replay_digest="d" * 64)
                if family == "T0":
                    ref.update(timeline=timeline, groups=["a", "b"], gemm_verified=True, framework_version="1")
                    invalid = dict(timeline=[timeline[0]] * 2)
                elif family in ("T2", "T3"):
                    ref.update(world_size=2, steps=timeline, hardware=["device0", "device1"], members=[0, 1],
                               model_digest="d" * 64, data_digest="a" * 64, effective_batch=64, schedule=["forward"])
                    invalid = dict(hardware=[])
                elif family == "T4":
                    ref.update(engine_version="1", requests=[dict(request_id="r", arrival_ns=10, first_ns=30,
                               last_ns=50, tokens=3, input_tokens=4)], engine_events=[dict(request_id="r", phase="output")])
                    invalid = dict(engine_events=[dict(request_id="other", phase="output")])
                else:
                    ref.update(target_logs=[dict(io_id=trial["id"], target="x", ack_ns=20)], commit_ns=30,
                               required_acks=1, consumed_ns=50, restored_ns=120)
                    invalid = dict(commit_ns=15)
                self.assertEqual(m.verdict(trial, result, ref), "REFERENCE_MATCH")
                for bad in (invalid, dict(confirmed_stages=["slow"]), dict(replay_digest="b" * 64)):
                    with self.assertRaises(ValueError):
                        m.verdict(trial, result, dict(ref, **bad))
