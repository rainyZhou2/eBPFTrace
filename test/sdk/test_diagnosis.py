import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "benchmark/diagnosis"))

import run as controller
import score


class BlindScore(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.output = Path(self.temp.name) / "experiment"
        controller.prepare(self.output, seed=71)
        self.labels = self.load("truth")
        self.events = self.load("events")

    def load(self, name):
        return [json.loads(line) for line in (self.output / (name + ".jsonl")).read_text().splitlines()]

    def test_blind_inputs_have_no_labels_and_keys_are_unique(self):
        self.assertGreaterEqual(len(self.labels), 8)
        self.assertEqual(len({row["run_id"] for row in self.labels}), len(self.labels))
        self.assertEqual({row["run_id"] for row in self.labels}, {row["run_id"] for row in self.events})
        self.assertTrue(any(row["negative"] for row in self.labels))
        self.assertTrue(any(not row["identifiable"] for row in self.labels))
        for row in self.events:
            self.assertEqual(set(row), {"run_id", "operation_id", "window"})
            self.assertNotIn("expected", json.dumps(row))

    def test_exact_upper_bound_requires_299_independent_controls(self):
        self.assertGreater(score.upper_bound(0, 298), .01)
        self.assertLess(score.upper_bound(0, 299), .01)
        self.assertAlmostEqual(score.upper_bound(1, 10), .3941633, places=6)
        self.assertIsNone(score.upper_bound(0, 0))
        self.assertGreater(score.upper_bound(9000, 10000), .9)

    def test_replay_reads_only_unlabeled_events(self):
        blind = self.output / "solver"
        blind.mkdir()
        (blind / "events.jsonl").write_bytes((self.output / "events.jsonl").read_bytes())
        controller.replay(blind, Path("/usr/bin/false"))
        self.assertTrue((blind / "execution.json").exists())
        self.assertFalse((blind / "truth.jsonl").exists())

    def test_precommitted_inputs_are_verified(self):
        controller.replay(self.output, Path("/usr/bin/false"))
        with (self.output / "coverage.jsonl").open("a") as handle:
            handle.write("{}\n")
        with self.assertRaisesRegex(ValueError, "modified coverage"):
            score.evaluate(self.output)

    def test_missing_and_crashed_runs_remain_in_denominators(self):
        controller.replay(self.output, Path("/usr/bin/false"))
        metrics = score.evaluate(self.output)
        self.assertEqual(len(metrics["failures"]), len(self.labels))
        self.assertEqual(metrics["overall"]["all"]["total"], len(self.labels))
        self.assertEqual(metrics["overall"]["all"]["matched"], 0)
        self.assertGreater(metrics["overall"]["top1"]["total"], 0)
        self.assertEqual(metrics["overall"]["top1"]["hits"], 0)
        self.assertEqual(metrics["overall"]["unknown"]["rate"], 1)
        self.assertFalse(metrics["release_eligible"])
        self.assertTrue((self.output / "report.md").is_file())
        with (self.output / "diagnoses.jsonl").open("a") as handle:
            handle.write(json.dumps(self.load("diagnoses")[0]) + "\n")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            score.evaluate(self.output)

    def test_metrics_distinguish_sets_abstentions_and_signed_predictions(self):
        a = dict(self.labels[0], roots=["a"], labels=["wait"], affected_ranks=[0, 1],
                 negative=False, identifiable=True, measured_delta_ns=-100, noise_ns=1)
        b = dict(a, run_id="control", roots=[], negative=True, labels=[], affected_ranks=[],
                 measured_delta_ns=0)
        c = dict(a, run_id="missing")
        observed = dict(roots=["b", "a"], labels=["wait"], affected_ranks=[1, 2],
                        unknown=False, prediction=-95, elapsed_ns=22)
        metrics = score.summarize([(a, observed), (b, dict(observed, prediction=None)), (c, None)])
        self.assertEqual(metrics["top1"]["hits"], 0)
        self.assertEqual(metrics["top3"]["hits"], 1)
        self.assertEqual(metrics["top3"]["total"], 2)
        self.assertEqual(metrics["false_confirmations"]["hits"], 1)
        self.assertEqual(metrics["impact"]["precision"], .25)
        self.assertEqual(metrics["impact"]["recall"], .25)
        self.assertEqual(metrics["predictions"]["p90_absolute_relative_error"], .05)
        self.assertEqual(metrics["predictions"]["rejected"], 2)
        self.assertEqual(metrics["predictions"]["accepted"], 1)

    def test_generation_mismatch_and_timestamp_drift_cannot_match(self):
        controller.replay(self.output, Path("/usr/bin/false"))
        rows = self.load("diagnoses")
        rows[0]["revision"] += 1
        rows[1]["time_ns"] += 1000000000
        (self.output / "diagnoses.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))
        failures = score.evaluate(self.output)["failures"]
        self.assertTrue(any("revision" in row["reason"] for row in failures))
        self.assertTrue(any("timestamp" in row["reason"] for row in failures))

    @unittest.skipUnless(os.environ.get("ETRACE_REPLAY_BIN"), "requires Linux eTrace binary")
    def test_real_cli_is_blind_and_rejects_unknown_fields(self):
        binary = Path(os.environ["ETRACE_REPLAY_BIN"])
        bad = subprocess.run([str(binary), "causality-replay", "--json"], input=b'{"invalid":1}',
                             capture_output=True, timeout=10)
        self.assertEqual(bad.returncode, 1)
        self.assertIn(b"cannot decode JSON input", bad.stderr)
        controller.replay(self.output, binary)
        metrics = score.evaluate(self.output)
        self.assertEqual(metrics["failures"], [])
        self.assertEqual(metrics["overall"]["all"]["matched"], len(self.labels))
        self.assertEqual(metrics["overall"]["false_confirmations"]["hits"], 0)
        self.assertEqual(metrics["overall"]["top1"]["rate"], 1)
        self.assertFalse(metrics["release_eligible"])


if __name__ == "__main__":
    unittest.main()
