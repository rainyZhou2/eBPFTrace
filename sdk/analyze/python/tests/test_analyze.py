# SPDX-License-Identifier: Apache-2.0
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import threading
import unittest

from etrace_analyze import Analyzer, Code, AnalysisError
from etrace_analyze.model import decode, request

IMPACT = Path(__file__).resolve().parents[4] / "test/sdk/abi/impact.json"


class ResultTests(unittest.TestCase):
    def test_presence_and_unsigned_bound(self):
        value = dict(
            schema="etrace.result/v1",
            status="PARTIAL",
            provenance_verified=False,
            missing_evidence=["owner"],
            claims=[{"grade": "OBSERVED", "evidence_refs": [{"sequence": "1"}]}],
            metrics={"a": None, "b": "0", "c": str((1 << 64) - 1)},
        )
        report = decode(json.dumps(value).encode())
        self.assertEqual(report.metrics, {"a": None, "b": 0, "c": (1 << 64) - 1})
        self.assertEqual(report.claims[0].grade, "OBSERVED")
        for invalid in (1.0, True, "-1", str(1 << 64), "1.2"):
            value["metrics"]["c"] = invalid
            with self.assertRaises(ValueError):
                decode(json.dumps(value).encode())

    def test_invalid_target_and_clock(self):
        for args in (
            ("exact", "archive", 1, None, {}),
            ("derive", "window_pb", 1, None, None),
            ("exact", "archive", False, None, None),
            ("exact", "archive", 1, 65536, None),
        ):
            with self.assertRaises(ValueError):
                request(*args)

    def test_invalid_impact(self):
        impact = json.loads(IMPACT.read_text())
        target = {"source_instance": "a-offcpu", "sequence": "1"}
        for mode, kind, window, event in (
            ("exact", "archive", None, None),
            ("derive", "window_pb", None, None),
            ("derive", "archive", 0, None),
            ("derive", "archive", None, target),
        ):
            with self.assertRaises(ValueError):
                request(mode, kind, 1000, window, event, impact=impact)
        for field in (
            {"generation": "0"},
            {"generation": "07"},
            {"generation": 7},
            {"opaque_id": "abc*"},
            {"partial": True},
            {"kind": "x" * 65},
            {"scope": ""},
            {"unknown": True},
        ):
            with self.assertRaises(ValueError):
                request(
                    "derive", "archive", 1000, None, None, impact={"resource": impact["resource"] | field}
                )
        for field in (
            {"input_cutoff_ns": str(1 << 63)},
            {"input_cutoff_ns": -1},
            {"include_exposures": 1},
            {"unexpected": False},
        ):
            with self.assertRaises(ValueError):
                request("derive", "archive", 1000, None, None, impact=impact | field)


@unittest.skipUnless(os.environ.get("ETRACE_TEST_ARCHIVE"), "installed analysis library and fixture required")
class NativeTests(unittest.TestCase):
    def setUp(self):
        self.path = Path(os.environ["ETRACE_TEST_ARCHIVE"])
        self.binary = self.path.read_bytes()

    def test_archive_bytes_fd_and_cli(self):
        with Analyzer(max_inflight=2) as analyzer:
            result = analyzer.analyze_file(self.path)
            self.assertEqual(result.status, "PARTIAL")
            self.assertFalse(result.provenance_verified)
            self.assertEqual(result.claims[0].grade, "OBSERVED")
            self.assertEqual(result.claims[0].evidence_refs, (result.raw["target"],))
            self.assertIn("incomplete_execution_model", result.missing_evidence)
            self.assertIsNone(result.metrics["thread_blocked_ns"])
            self.assertEqual(result.raw, analyzer.analyze_bytes(self.binary).raw)
            with self.path.open("rb") as f:
                f.seek(3)
                self.assertEqual(result.raw, analyzer.analyze_fd(f.fileno()).raw)
                self.assertEqual(f.tell(), 3)
            derived = analyzer.analyze_bytes(self.binary, mode="derive", target=result.raw["target"])
            self.assertTrue(derived.raw["derived"])
            if "ETRACE_TEST_CLI" in os.environ:
                output = subprocess.check_output(
                    [os.environ["ETRACE_TEST_CLI"], "analyze", "--input", str(self.path), "--format", "json"],
                    timeout=30,
                )
                self.assertEqual(json.loads(output), result.raw)
        analyzer.close()
        with self.assertRaises(RuntimeError):
            analyzer.analyze_bytes(self.binary)

    def test_corruption_limits_and_concurrent_requests(self):
        with Analyzer(max_input_bytes=4) as small:
            with self.assertRaises(AnalysisError) as error:
                small.analyze_file(self.path)
            self.assertEqual(error.exception.code, Code.LIMIT)
        with Analyzer(max_inflight=2) as analyzer:
            with self.assertRaises(AnalysisError):
                analyzer.analyze_bytes(self.binary[:-8])
            cancel = threading.Event()
            cancel.set()
            with self.assertRaises(AnalysisError) as error:
                analyzer.analyze_bytes(self.binary, cancel=cancel)
            self.assertEqual(error.exception.code, Code.CANCELLED)
            cancel.clear()

            def call(_):
                try:
                    return analyzer.analyze_bytes(self.binary, cancel=cancel).status
                except AnalysisError as error:
                    return error.code

            with ThreadPoolExecutor(max_workers=8) as pool:
                answers = list(pool.map(call, range(80)))
            self.assertIn("PARTIAL", answers)
            self.assertLessEqual(set(answers), {Code.BUSY, "PARTIAL"})

    def test_archive_impact(self):
        impact = json.loads(IMPACT.read_text())
        with Analyzer() as analyzer:
            result = analyzer.analyze_bytes(self.binary, mode="derive", impact=impact).raw
            self.assertEqual(result["kind"], "impact")
            self.assertEqual(result["filter"], impact)
            self.assertTrue(result["derived"])
            self.assertEqual(result, analyzer.analyze_file(self.path, mode="derive", impact=impact).raw)
            with self.assertRaises(AnalysisError) as error:
                analyzer.analyze_bytes(self.binary, mode="derive", impact=impact | {"input_cutoff_ns": "1"})
            self.assertEqual(error.exception.code, Code.INVALID)
        if "ETRACE_TEST_CLI" in os.environ:
            output = subprocess.check_output(
                [
                    os.environ["ETRACE_TEST_CLI"],
                    "analyze",
                    "--input",
                    self.path,
                    "--derive",
                    "--impact",
                    IMPACT,
                ],
                timeout=30,
            )
            self.assertEqual(json.loads(output), result)

    def test_fork_requires_fresh_context(self):
        with Analyzer() as analyzer:
            pid = os.fork()
            if pid == 0:
                try:
                    analyzer.analyze_bytes(self.binary)
                except RuntimeError:
                    os._exit(0)
                os._exit(1)
            self.assertEqual(os.waitpid(pid, 0)[1], 0)
