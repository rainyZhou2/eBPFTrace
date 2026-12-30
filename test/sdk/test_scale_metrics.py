from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "e2e/causality"))

from scale_metrics import ScaleRun


class ScaleMetrics(unittest.TestCase):
    def test_reference_requires_disjoint_full_windows(self):
        run = ScaleRun(10_000, 200, 1)
        for i in range(200):
            run.record(i, i + 1, [i + 1], [i + 20], 1)
        summary = run.summary()
        self.assertEqual(summary["delivery_retries"], 200)
        self.assertEqual(summary["p95_ms"], 190)
        self.assertEqual(summary["p99_ms"], 198)
        self.assertEqual(summary["end_to_end_p95_ms"], 209)
        self.assertTrue(summary["reference_profile"])

    def test_rejects_overlap_and_incomplete_runs(self):
        run = ScaleRun(10_000, 5, 1)
        run.record(1, 3, [2], [4], 0)
        with self.assertRaises(ValueError):
            run.record(2, 4, [2], [4], 0)
        with self.assertRaises(ValueError):
            run.record(3, 4, [2], [1], 0)
        with self.assertRaises(ValueError):
            run.summary()

    def test_shared_targets_count_once_and_use_worst_latency(self):
        run = ScaleRun(10_000, 100, 2)
        for i in range(100):
            run.record(i, i + 1, [4, 6], [8, 7], 0)
        result = run.summary()
        self.assertFalse(result["reference_profile"])
        self.assertEqual(result["samples"], 100)
        self.assertEqual(result["median_ms"], 6)
        self.assertEqual(result["end_to_end_median_ms"], 8)

    def test_burst_cannot_be_reported_as_the_paced_reference(self):
        run = ScaleRun(10_000, 200, 1, buffered_burst=True)
        for i in range(200):
            run.record(i, i + 1, [5], [6], 0)
        self.assertFalse(run.summary()["reference_profile"])
        for invalid in ((10000, 200, 2), (16385, 5, 1)):
            with self.assertRaises(ValueError):
                ScaleRun(*invalid, buffered_burst=True)

    def test_limits(self):
        for dims in [(10_000, 201, 1), (10_000, 5, 17), (1, 5, 1), (10_000, 4, 1)]:
            with self.assertRaises(ValueError):
                ScaleRun(*dims)
