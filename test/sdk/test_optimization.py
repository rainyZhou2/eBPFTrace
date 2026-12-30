import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmark/diagnosis"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmark/fleet"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmark/nccl"))

import open_loop
import window_profile
import overlap
import report_v2
import run as controller
import score
from bounded import execute


class Clock:
    def __init__(self):
        self.now = 0

    def sleep(self, seconds):
        self.now += round(seconds * 1e9)


class OpenLoop(unittest.TestCase):
    def test_schedule_is_independent_of_sender_and_accounts_for_overload(self):
        for delay in (1_000_000, 50_000_000):
            clock = Clock()
            times = []

            def send(i):
                times.append(clock.now)
                clock.now += delay
                return i != 1

            result = open_loop.generate(20, 100, [send, send], clock=lambda: clock.now, sleep=clock.sleep)
            self.assertEqual(result["planned"], 40)
            self.assertEqual(result["attempted"], len(times))
            for job in result["jobs"]:
                self.assertEqual(job["sent"] + job["missed"] + job["dropped"], 20)
            if delay == 1_000_000:
                self.assertEqual(times, [10_000_000 * i for i in range(40)])
                self.assertEqual(result["sent"], 38)
                self.assertTrue(result["schedule_within_tolerance"])
            else:
                self.assertLess(len(times), 20)
                self.assertGreater(result["jobs"][0]["missed"], 0)

    def test_saturation_and_dimension_limits(self):
        data = open_loop.generate(5, 0, [lambda _: True])
        self.assertEqual(data["sent"], 5)
        self.assertIsNone(data["schedule_lag"]["p99_ns"])
        self.assertIsNone(data["schedule_within_tolerance"])
        for args in ((5, -1, 2), (5, 10, 0), (50000, 1, 2), (1 << 50, 0, 1)):
            with self.assertRaises(ValueError):
                open_loop.validate(*args)


class WindowProfile(unittest.TestCase):
    def setUp(self):
        self.rows = [dict(trial=i, rows=10000, windows=1, layout="shared", total_rows=10000,
                          begin_ns=1+i*20000000, end_ns=10000001+i*20000000, capability_rows=[0],
                          delivery_retries=0, retry_budget_ms=200, allow_yield=True, ingestion_ms=3000,
                          arrival_to_query_ms=[900], end_to_end_ms=[3900], submit_to_poll_ms=[300],
                          submission_lag_ms=20) for i in range(200)]

    def test_acceptance_requires_the_registered_population_and_clock(self):
        self.assertTrue(window_profile.measure(self.rows)["target_met"])
        self.assertRaises(ValueError, window_profile.measure, self.rows[:-1])
        self.assertRaises(ValueError, window_profile.measure, self.rows + [self.rows[0]])
        for delta in (dict(trial=1), dict(ingestion_ms=75), dict(retry_budget_ms=250), dict(receive_batch=8),
                      dict(worker_batch_limit=32), dict(worker_concurrency=4),
                      dict(submit_to_poll_ms=[float("nan")]), dict(end_ns=self.rows[1]["end_ns"])):
            with self.subTest(delta=delta), self.assertRaises(ValueError):
                window_profile.measure([dict(self.rows[0], **delta)] + self.rows[1:])

    def test_burst_requires_drain_and_a_separate_latency_gate(self):
        for row in self.rows:
            row.update(allow_yield=False, retry_budget_ms=None, buffered_burst=dict(
                admitted=10000, sent=10000, submitted=10000, peak_queued=5000, frames=158,
                dropped=0, pending=0, retries=0, queue_full=0, failed=0, expired=0, cancelled=0, receipt_errors=0))
        self.assertIsNone(window_profile.measure(self.rows)["target_met"])
        for row in self.rows[:11]:
            row.update(arrival_to_query_ms=[5100], end_to_end_ms=[8100])
        self.assertFalse(window_profile.measure(self.rows)["passed_5s_gate"])
        self.rows[1]["buffered_burst"]["expired"] = 1
        self.assertRaises(ValueError, window_profile.measure, self.rows)
        del self.rows[1]["buffered_burst"]
        self.assertRaises(ValueError, window_profile.measure, self.rows)


class ReportV2(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "candidate"
        controller.prepare(self.path, 71)
        self.manifest = json.loads((self.path / "manifest.json").read_text())

    def test_runner_bounds_both_streams_and_keeps_diagnostics_out_of_json(self):
        diagnostic = bytearray()
        code, data = execute([sys.executable, "-c", "import sys; sys.stderr.write('ok'); print('{}')"],
                             b"", 5, 3, diagnostics=diagnostic)
        self.assertEqual((code, data, diagnostic), (0, b"{}\n", b"ok"))
        for channel in ("stdout", "stderr"):
            command = [sys.executable, "-c", f"import sys; sys.{channel}.write('x'*65537)"]
            with self.assertRaisesRegex(ValueError, "exceeds budget"):
                execute(command, b"", 5, 65536, diagnostics=bytearray())

    def test_empty_and_missing_are_not_zero_error_samples(self):
        missing = report_v2.evaluate(self.path)
        self.assertEqual(missing["registered"], len(self.manifest["run_ids"]))
        self.assertEqual(missing["registered"], missing["missing"])
        self.assertIsNone(missing["false_confirmation_upper95"])
        self.assertEqual(missing["verdict"], "MISSING")
        self.manifest["run_ids"] = []
        for name in ("events", "truth", "coverage"):
            path = self.path / (name + ".jsonl")
            path.write_text("")
            self.manifest["inputs"][name] = score.digest(path)
        (self.path / "manifest.json").write_text(json.dumps(self.manifest))
        empty = report_v2.evaluate(self.path)
        self.assertEqual(empty["registered"], 0)
        self.assertIsNone(empty["arrival_to_query_p95_ms"])
        self.assertEqual(empty["verdict"], "MISSING")

    def test_skips_crashes_and_duplicate_runs(self):
        controller.replay(self.path, Path("/usr/bin/false"))
        outcome = report_v2.evaluate(self.path)
        self.assertEqual(outcome["verdict"], "FAIL")
        self.assertEqual(outcome["failed"], outcome["registered"])
        diagnoses = self.path / "diagnoses.jsonl"
        diagnoses.write_text(diagnoses.read_text().replace("solver_exit_1", "solver_exit_77"))
        outcome = report_v2.evaluate(self.path)
        self.assertEqual(outcome["skipped"], outcome["registered"])
        self.assertEqual(outcome["verdict"], "MISSING")
        diagnoses.write_text(diagnoses.read_text() * 2)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            report_v2.evaluate(self.path)

    def test_comparison_requires_identical_registration(self):
        other = self.root / "baseline"
        shutil.copytree(self.path, other)
        self.assertEqual(report_v2.compare(self.path, other)["comparison"]["matched"], 0)
        self.manifest["seed"] += 1
        (other / "manifest.json").write_text(json.dumps(self.manifest))
        with self.assertRaisesRegex(ValueError, "different registered"):
            report_v2.compare(self.path, other)

    def test_invalid_execution_metadata_cannot_be_treated_as_missing(self):
        path = self.path / "execution.json"
        path.write_text("{}")
        with self.assertRaisesRegex(ValueError, "solver input"):
            report_v2.evaluate(self.path)
        path.unlink()
        path.symlink_to(self.root / "missing")
        with self.assertRaisesRegex(ValueError, "artifact"):
            report_v2.evaluate(self.path)


class TimelineTest(unittest.TestCase):
    def test_two_streams_and_serial_control(self):
        def kernel(name, stream, start, duration):
            return dict(ph="X", cat="kernel", name=name, ts=start, dur=duration,
                        args=dict(stream=stream, device=0))

        a = kernel("ncclDevKernel_AllReduce", 1, 0, 10000)
        b = kernel("volta_sgemm", 2, 0, 100000)
        trace = dict(traceEvents=[b, a])
        result = overlap.replay(trace)
        self.assertEqual(result["observed"], "gemm_last")
        self.assertEqual(result["overlap_ns"], 10000000)
        self.assertIsNone(result["exposed_wait_ns"])
        self.assertIsNone(result["recoverable_ns"])
        a["dur"], b["dur"] = b["dur"], a["dur"]
        self.assertEqual(overlap.replay(trace)["observed"], "all_reduce_last")
        b["args"]["stream"] = 1
        with self.assertRaises(ValueError):
            overlap.replay(trace)
        b["ts"] = a["dur"]
        self.assertEqual(overlap.replay(trace)["observed"], "serial")
        b["args"]["device"] = 1
        with self.assertRaises(ValueError):
            overlap.replay(trace)
        with self.assertRaises(ValueError):
            overlap.replay(dict(traceEvents=[a]))
