import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmark/diagnosis"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmark/nccl"))

import overlap
import report_v2
import run as controller
import score
from bounded import execute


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
