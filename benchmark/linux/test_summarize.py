"""Boundary tests for the CPU pressure acceptance criteria."""
import json
from pathlib import Path
import subprocess
import sys
import unittest


class PressureGate(unittest.TestCase):
    def setUp(self):
        self.directory = Path(__file__).resolve().parent
        self.rows = [json.loads(line) for line in
                     (self.directory / "20261215-verified.jsonl").read_text().splitlines()]
        for row in self.rows:
            row["ops_s"] = {"baseline": 98, "single": 95, "adaptive": 95}.get(row["mode"], 100)
            row["p99_us"] = 103 if row["mode"] == "baseline" else 100

    def evaluate(self):
        return subprocess.run([sys.executable, str(self.directory / "summarize.py"), "--gate"],
                              input="".join(json.dumps(r) + "\n" for r in self.rows),
                              capture_output=True, text=True, timeout=10)

    def test_inclusive_thresholds(self):
        result = self.evaluate()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_rounding_cannot_authorize_a_regression(self):
        for mode, key, value in [("single", "ops_s", 94.999), ("baseline", "ops_s", 97.999),
                                 ("baseline", "p99_us", 103.001)]:
            with self.subTest(mode=mode, metric=key):
                group = [row for row in self.rows if row["mode"] == mode]
                before = [row[key] for row in group]
                for row in group:
                    row[key] = value
                self.assertIn("CPU gate failed for " + mode, self.evaluate().stderr)
                for row, previous in zip(group, before):
                    row[key] = previous

    def test_each_adaptive_trial_requires_evidence(self):
        sample = next(row for row in self.rows if row["mode"] == "adaptive")
        for key in ("policy_checks", "acquires"):
            with self.subTest(field=key):
                previous, sample[key] = sample[key], 0
                self.assertIn("CPU gate failed for adaptive", self.evaluate().stderr)
                sample[key] = previous
