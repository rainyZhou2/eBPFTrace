# SPDX-License-Identifier: Apache-2.0

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from assurance import digest, encoded, parse
from intervention_review import assignment, launch, review, scope_digest


def fixture(delta=20):
    domain = {key: "fixed" for key in ("topology", "driver", "runtime", "algorithm", "parallelism", "input",
                                       "concurrency", "scheduler", "cache", "workload", "rank_layout", "batch")}
    validation = dict(experiment_id="cpu-pair", approved_by="evaluation", expires_at_ns=2**63 - 1,
                      tenant="t", job_id="j", target_source="source", target_sequence=2,
                      model="fixed_dag", rule_version="execution-v2", snapshot_digest="1"*64,
                      expanded_targets_digest="2"*64, revoked=False, domain=dict(domain, device="cpu"),
                      resolution_ns=1, clock_error_ns=2, noise_ns=3)
    record = dict(model_version=2, revision=1, validation=validation, diagnosis_id="3"*64,
                  observed_baseline_ns=0, observed_scenario_ns=0,
                  interventions=[dict(source_instance="source", sequence=1, capacity=0, reduction_ns=20)])
    development = dict(job_id="development", run_id="development", time_block="first",
                       machine_id="dev", incident_family="dev", parent_incident="dev")
    plan = dict(schema="etrace.intervention-plan/v1", seed=31, minimum_release_pairs=30,
                max_relative_error_ppm=100000, allowed_exclusions=["maintenance"], development=[development])
    for index, split in enumerate(("training", "holdout"), 1):
        validation[split] = []
        for i, order in enumerate(assignment(plan["seed"] + index, 30)):
            rid = f"{split}-{i}"
            proof = dict(machine_id="machine-" + split, incident_family="family-" + split,
                         parent_incident=rid, pair_order=order, rollback_verified=True)
            validation[split].append(dict(run_id=rid, time_block=split, job_id="job-" + rid, launch=proof,
                                          control_ns=100, scenario_ns=100-delta, unmonitored_ns=96,
                                          warmup=False, discard_reason=""))
        plan[split] = [launch(pair) for pair in validation[split]]
    plan["scope_digest"] = scope_digest(record)
    validation["plan_digest"] = digest(encoded(plan))
    predictions = dict(schema="etrace.blind-predictions/v1", plan_digest=validation["plan_digest"],
                       predicted_baseline_ns=100, signed_delta_ns=delta,
                       rows=[dict(run_id=row["run_id"], signed_delta_ns=delta) for row in validation["holdout"]])
    return plan, validation["plan_digest"], record, predictions


class InterventionReview(unittest.TestCase):
    def test_signed_effect_and_distinct_over_and_underprediction(self):
        for delta in (-20, 20):
            data = fixture(delta)
            data[3]["rows"][0]["signed_delta_ns"] -= 1
            data[3]["rows"][1]["signed_delta_ns"] += 1
            report = review(*data, now_ns=1)
            self.assertEqual(report["status"], "REVIEWED")
            self.assertFalse(report["release_eligible"])
            self.assertEqual(report["measured_delta_ns"], delta)
            self.assertEqual(report["paired_ci95_ns"], [delta, delta])
            self.assertEqual(report["blind"]["underestimated"], 1)
            self.assertEqual(report["blind"]["overestimated"], 1)
            self.assertEqual(report["monitoring_cost_ns"]["training"], 4)

    def test_missing_prediction_and_rollback_failure_survive_scoring(self):
        data = fixture()
        data[3]["rows"].pop()
        data[3]["rows"][0]["signed_delta_ns"] = -20
        data[2]["validation"]["training"][0]["launch"]["rollback_verified"] = False
        report = review(*data, now_ns=1)
        self.assertEqual(report["blind"]["missing"], 1)
        self.assertEqual(report["blind"]["total"], 30)
        self.assertIn("missing_blind_predictions", report["blockers"])
        self.assertIn("direction_mismatch", report["blockers"])
        self.assertIn("rollback_unverified", report["blockers"])

    def test_revocation_expiry_and_interval_crossing_zero(self):
        data = fixture()
        v = data[2]["validation"]
        v.update(revoked=True, expires_at_ns=20)
        for i, pair in enumerate(v["holdout"]):
            pair["scenario_ns"] = 140 if i % 2 else 20
        report = review(*data, now_ns=20)
        self.assertIn("calibration_expired", report["blockers"])
        self.assertIn("calibration_revoked", report["blockers"])
        self.assertIn("holdout interval crosses zero", report["blockers"])

    def test_registered_seed_interval_controls_review_decision(self):
        data = fixture()
        deltas = [-46] * 3 + [13] * 27
        for pair, prediction, delta in zip(data[2]["validation"]["holdout"], data[3]["rows"], deltas):
            pair["scenario_ns"] = pair["control_ns"] - delta
            prediction["signed_delta_ns"] = delta
        data[3]["signed_delta_ns"] = 7
        report = review(*data, now_ns=1)
        self.assertLess(report["paired_ci95_ns"][0], 0)
        self.assertGreater(report["paired_ci95_ns"][1], 0)
        self.assertEqual(report["status"], "REJECTED")
        self.assertIn("holdout interval crosses zero", report["blockers"])

    def test_noise_level_effects_do_not_report_relative_accuracy(self):
        data = fixture(delta=4)
        report = review(*data, now_ns=1)
        self.assertEqual(report["status"], "REJECTED")
        self.assertIsNone(report["blind"]["p90_absolute_relative_error"])
        self.assertEqual(report["blind"]["indistinguishable"], 30)
        self.assertEqual(report["blind"]["total"], 30)

    def test_presealed_exclusions_are_counted_and_cannot_reduce_the_minimum(self):
        data = fixture()
        excluded = data[2]["validation"]["holdout"][0]
        excluded["discard_reason"] = "maintenance"
        report = review(*data, now_ns=1)
        self.assertEqual(report["registered"]["holdout"]["discarded"], {"maintenance": 1})
        self.assertEqual(report["blind"]["total"], 29)
        self.assertIn("insufficient_release_pairs", report["blockers"])
        excluded["discard_reason"] = "slow"
        with self.assertRaisesRegex(ValueError, "unregistered exclusion"):
            review(*data, now_ns=1)

    def test_review_enforces_registered_baseline_tolerance_and_unmonitored_drift(self):
        plan, _, record, predictions = fixture()
        plan["max_relative_error_ppm"] = 10000
        predictions["predicted_baseline_ns"] = 102
        plan_digest = digest(encoded(plan))
        record["validation"]["plan_digest"] = predictions["plan_digest"] = plan_digest
        for row in record["validation"]["holdout"]:
            row["unmonitored_ns"] = 65
        report = review(plan, plan_digest, record, predictions, now_ns=1)
        for reason in ("baseline_error", "monitoring_cost_drift", "corrected_baseline_error"):
            self.assertIn(reason, report["blockers"])

    def test_incomplete_domain_fails_even_with_matching_scope_digest(self):
        data = fixture()
        data[2]["validation"]["domain"].pop("batch")
        data[0]["scope_digest"] = scope_digest(data[2])
        with self.assertRaisesRegex(ValueError, "calibration domain"):
            review(*data, now_ns=1)

    def test_leakage_reassigned_order_and_scope_drift_fail_closed(self):
        for key in ("time_block", "machine_id", "parent_incident", "incident_family", "job_id"):
            data = fixture()
            data[0]["holdout"][0][key] = data[0]["development"][0][key]
            with self.assertRaisesRegex(ValueError, "leakage"):
                review(*data, now_ns=1)
        data = fixture()
        data[2]["validation"]["holdout"][0]["launch"]["pair_order"] = "unknown"
        with self.assertRaisesRegex(ValueError, "order"):
            review(*data, now_ns=1)
        data = fixture()
        data[2]["validation"]["domain"]["device"] = "gpu"
        with self.assertRaisesRegex(ValueError, "scope drift"):
            review(*data, now_ns=1)

    def test_immutable_cli_pins_predictions_before_opening_measurements(self):
        with tempfile.TemporaryDirectory() as root:
            plan, plan_hash, record, predictions = fixture()
            files = [Path(root) / key for key in ("plan", "calibration", "predictions", "result")]
            for path, data in zip(files, (plan, record, predictions)):
                path.write_bytes(encoded(data))
            args = [sys.executable, Path(__file__).with_name("intervention_review.py"),
                    "--plan", files[0], "--calibration", files[1], "--predictions", files[2],
                    "--plan-sha256", plan_hash, "--predictions-sha256", digest(files[2].read_bytes()),
                    "--out", files[3]]
            subprocess.run(args, check=True, timeout=10)
            first = files[3].read_bytes()
            self.assertEqual(parse(first)["status"], "REVIEWED")
            files[2].write_bytes(encoded(dict(predictions, signed_delta_ns=200)))
            failed = subprocess.run(args, capture_output=True, timeout=10)
            self.assertNotEqual(failed.returncode, 0)
            self.assertIn(b"blind predictions changed", failed.stderr)
            self.assertEqual(first, files[3].read_bytes())


if __name__ == "__main__":
    unittest.main()
