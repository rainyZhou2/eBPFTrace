import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmark/diagnosis"))

import run as controller
import score

ROOT = Path(__file__).resolve().parents[2]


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


class PerformanceAssessment(unittest.TestCase):
    def plan(self, count=1):
        self.assertTrue((ROOT / "benchmark/diagnosis/paired.py").exists())
        import paired
        return paired.plan(count, seed=42, world_size=2, steps=4, warmup=1, tokens=8, width=16, strategy="DDP")

    def rows(self, plan):
        return [dict(rank=rank, wall_ns=400, step_ns=[95, 100, 105, 100], dropped=0,
                     environment={"device": "fake", "torch": "fake"}, status="OK", **run)
                for run in plan["runs"] for rank in range(2)]

    def test_mfu_requires_explicit_per_device_peak_and_uses_one_window(self):
        plan = self.plan()
        import paired
        rows = self.rows(plan)
        result = paired.compare(plan, rows)
        self.assertEqual(result["pairs"][0]["baseline"]["tokens_per_second"], 160000000)
        self.assertIsNone(result["pairs"][0]["baseline"]["mfu"])
        self.assertEqual(result["pairs"][0]["baseline"]["step_p99_ns"], 105)
        self.assertFalse(result["release_eligible"])
        plan.update(peak_flops_s=[500000000000, 500000000000], peak_source="device-spec")
        self.assertAlmostEqual(paired.compare(plan, rows)["pairs"][0]["baseline"]["mfu"], .49152)

    def test_fresh_attempts_counterbalanced_order_and_failure_denominators(self):
        spec = self.plan(30)
        import paired
        self.assertEqual(len(set(run["run_id"] for run in spec["runs"])), 60)
        self.assertEqual(len(set(run["pair_id"] for run in spec["runs"])), 30)
        self.assertEqual({x["mode"] for x in spec["runs"][::2]}, {"baseline", "framework"})
        rows = self.rows(spec)
        self.assertEqual(paired.compare(spec, rows)["thresholds"]["status"], "PASS")
        rows[0]["dropped"] = 1
        bad = paired.compare(spec, rows[:-1])
        self.assertEqual((bad["registered"], bad["matched"]), (30, 28))
        self.assertEqual(len(bad["failures"]), 2)
        self.assertNotEqual(bad["thresholds"]["status"], "PASS")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            paired.compare(spec, rows + rows[:1])

    def test_stricter_v2_overhead_gate_keeps_the_original_threshold(self):
        import paired
        import report_v2
        spec = self.plan(30)
        rows = self.rows(spec)
        for row in rows:
            if row["mode"] == "framework":
                row["wall_ns"] = 406
        metrics = paired.compare(spec, rows)
        self.assertEqual(metrics["thresholds"]["status"], "PASS")
        checks = report_v2.paired_summary(spec, metrics)["checks"]
        self.assertEqual(checks, {"throughput_loss": "FAIL", "step_p99_growth": "PASS"})
        partial = paired.compare(spec, rows[:-1])
        self.assertEqual(set(report_v2.paired_summary(spec, partial)["checks"].values()), {"MISSING"})

    def test_paired_slowdown_and_hardware_drift(self):
        spec = self.plan(30)
        import paired
        rows = self.rows(spec)
        for row in rows:
            if row["mode"] == "framework":
                row.update(wall_ns=500, step_ns=[125]*4)
        result = paired.compare(spec, rows)
        self.assertEqual(result["thresholds"]["status"], "FAIL")
        self.assertAlmostEqual(result["throughput_loss"]["ci95"][0], .2)
        self.assertEqual(result["step_p99_growth"]["pairs"], 30)
        rows[0]["environment"]["device"] = "different"
        self.assertEqual(paired.compare(spec, rows)["matched"], 29)

    def test_holdout_rejects_reuse_and_small_noisy_effects(self):
        self.assertTrue(hasattr(score, "holdout_check"))
        def runs(group):
            return [dict(run_id=group+str(x), time_block=group, unmonitored_ns=98, control_ns=100,
                         scenario_ns=80, warmup=False, discard_reason="") for x in range(5)]
        record = dict(training=runs("fit"), holdout=runs("test"), clock_error_ns=1, resolution_ns=1, noise_ns=2)
        result = score.holdout_check(record, 100, 20, "evaluation")
        self.assertEqual(result["ci95_ns"], [20, 20])
        with self.assertRaisesRegex(ValueError, "independent"):
            score.holdout_check(record, 100, 20, "test1")
        with self.assertRaisesRegex(ValueError, "noise"):
            score.holdout_check(dict(record, noise_ns=20), 100, 20, "evaluation")
        with self.assertRaisesRegex(ValueError, "direction"):
            score.holdout_check(record, 100, -20, "evaluation")
        record["holdout"][0]["time_block"] = "fit"
        with self.assertRaisesRegex(ValueError, "independent"):
            score.holdout_check(record, 100, 20, "evaluation")

    def test_missing_metrics_and_insufficient_controls_cannot_pass(self):
        self.assertTrue(hasattr(score, "thresholds"))
        stats = score.summarize([])
        self.assertEqual(score.thresholds(stats)["false_confirmations"], "MISSING")
        stats["false_confirmations"]["one_sided_upper95"] = score.upper_bound(0, 298)
        self.assertEqual(score.thresholds(stats)["false_confirmations"], "FAIL")
        stats["false_confirmations"]["one_sided_upper95"] = score.upper_bound(0, 299)
        self.assertEqual(score.thresholds(stats)["false_confirmations"], "PASS")


    def test_verified_prediction_requires_precommitted_controller_runs(self):
        def runs(group):
            return [dict(run_id=group+str(x), time_block=group, unmonitored_ns=98, control_ns=100,
                         scenario_ns=80, warmup=False, discard_reason="") for x in range(5)]
        target = dict(source_instance="host", sequence=1)
        domain = {key: "fixed" for key in ("device", "topology", "driver", "runtime", "algorithm", "parallelism",
                                            "input", "concurrency", "scheduler", "cache", "workload",
                                            "rank_layout", "batch")}
        binding = dict(snapshot_digest="a"*64, expanded_targets_digest="b"*64, rule_version="v1", model="m")
        record = dict(training=runs("fit"), holdout=runs("test"), clock_error_ns=1, resolution_ns=1,
                      noise_ns=2, revoked=False, approved_by="lab", domain=domain, target_source="host",
                      target_sequence=1, expires_at_ns=1000, **binding)
        raw = dict(diagnosis_id="c"*64, model_version=2, revision=1, validation=record)
        cal = dict(record=raw, evaluated_at_ns=900, scenario_key="d"*64)
        stats = dict(training_digest=score.canonical_digest(record["training"]),
                     holdout_digest=score.canonical_digest(record["holdout"]),
                     training_runs=5, holdout_runs=5, expires_at_ns=1000, ci95_lower_ns=20, ci95_upper_ns=20,
                     noise_band_ns=2, baseline_relative_error=0, delta_relative_error=0, measured_delta_ns=20)
        row = dict(run_id="eval", diagnosis_id=raw["diagnosis_id"], revision=1)
        sim = dict(model_version=2, validation=stats, validation_ref=score.canonical_digest(raw),
                   predicted_baseline_ns="100", signed_delta_ns="20", applicability=domain, **binding,
                   graph_revision="1", status="fixed_dag_prediction", scenario_key=cal["scenario_key"])
        sim["model_digest"] = score.canonical_digest(["v1", "m", 2, domain, binding["snapshot_digest"],
                                                       stats["training_digest"]])
        self.assertEqual(score.verified_prediction(row, sim, cal, target), 20)
        for invalid in (dict(sim, graph_revision="2"), dict(sim, invalidated=True), dict(sim, model_digest="wrong"),
                        dict(sim, validation=dict(stats, ci95_lower_ns=-1)),
                        dict(sim, validation=dict(stats, measured_delta_ns=30))):
            with self.assertRaises(ValueError):
                score.verified_prediction(row, invalid, cal, target)
        with self.assertRaises(ValueError):
            score.verified_prediction(row, sim, None, target)

    def test_p95_uses_independent_query_visibility_not_solver_elapsed(self):
        truth = dict(roots=[], labels=[], identifiable=True, negative=True, duration_ns=1,
                     affected_ranks=None, measured_delta_ns=None)
        seen = dict(roots=[], labels=[], unknown=False, affected_ranks=None, elapsed_ns=10, prediction=None)
        stats = score.summarize([(truth, seen)]*200)
        self.assertEqual(score.thresholds(stats).get("diagnosis_p95"), "MISSING")
        stats = score.summarize([(truth, dict(seen, query_latency_ns=5_000_000_001))]*200)
        self.assertEqual(score.thresholds(stats)["diagnosis_p95"], "FAIL")
        self.assertEqual(stats["diagnosis"]["p95_ns"], 5_000_000_001)
        self.assertEqual(stats["replay"]["p95_ns"], 10)
        stats = score.summarize([(truth, dict(seen, query_latency_ns=5_000_000_000))]*199)
        self.assertEqual(score.thresholds(stats)["diagnosis_p95"], "MISSING")

    def test_training_harness_rejects_bad_dimensions_before_launch(self):
        script = ROOT / "benchmark/nccl/training.py"
        self.assertTrue(script.is_file())
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "run"
            run = subprocess.run([sys.executable, str(script), str(output), "--world-size", "1"],
                                 capture_output=True, text=True, timeout=10)
            self.assertEqual(run.returncode, 2)
            self.assertIn("invalid paired measurement", run.stderr)
            self.assertFalse(output.exists())

    @unittest.skipUnless(os.environ.get("ETRACE_TORCH_TEST") == "1", "requires PyTorch CPU Gloo")
    def test_paired_cpu_workload_has_independent_per_rank_timings(self):
        script = ROOT / "benchmark/nccl/training.py"
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "run"
            run = subprocess.run([sys.executable, str(script), str(output), "--backend", "gloo", "--pairs", "1",
                                  "--warmup", "1", "--steps", "4", "--width", "16", "--tokens", "8"],
                                 capture_output=True, text=True, timeout=120)
            self.assertEqual(run.returncode, 0, run.stderr)
            metrics = json.loads((output / "metrics.json").read_text())
            self.assertEqual(metrics["matched"], 1)
            self.assertEqual(metrics["thresholds"]["status"], "INSUFFICIENT")
            timings = [json.loads(line) for line in (output / "timings.jsonl").read_text().splitlines()]
            self.assertEqual({(row["rank"], row["mode"]) for row in timings},
                             {(r, m) for r in (0, 1) for m in ("baseline", "framework")})
            for row in timings:
                self.assertEqual(len(row["step_ns"]), 4)
                self.assertEqual(row["facts"], 0 if row["mode"] == "baseline" else 20)
            self.assertEqual(len((output / "events.jsonl").read_text().splitlines()), 40)
            import paired
            (output / "events.jsonl").write_text("")
            with self.assertRaisesRegex(ValueError, "capture"):
                paired.report(output)


if __name__ == "__main__":
    unittest.main()
