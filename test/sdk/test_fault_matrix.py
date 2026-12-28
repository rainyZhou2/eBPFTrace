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
