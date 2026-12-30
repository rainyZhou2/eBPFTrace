# SPDX-License-Identifier: Apache-2.0
from pathlib import Path
import tempfile
import unittest

from assurance import digest, encoded, parse, read, rows
from probe_trials import allocations, evaluate, outcomes, summarize


def decision(index, **values):
    base = dict(
        kind="assignment",
        tenant="org",
        job_id="job",
        host="node",
        kernel="6.6",
        workload_shape="shape",
        sampling="all",
        profile="c" * 64,
        source="lock",
        version="1",
        gap="missing",
        diagnosis_id="a" * 64,
        revision=3,
        plan_id=f"{index:064x}",
        incident_id=f"incident-{index}",
        authorized=True,
        reason="eligible",
        assigned_ns=100 + index,
        fence=4,
        policy_epoch=8,
        estimated_cost={"user_cpu_ppm": 10},
    )
    return {**base, **values}


def outcome(grant, **values):
    result = {
        key: grant[key]
        for key in (
            "diagnosis_id",
            "revision",
            "tenant",
            "job_id",
            "host",
            "plan_id",
            "source",
            "version",
            "gap",
            "fence",
            "policy_epoch",
        )
    }
    result.update(
        state="EXPIRED",
        delivery_revision=1,
        activation_readback=True,
        reproduced=True,
        independent_evidence=True,
        closed=True,
        observation_digest="d" * 64,
        baseline_restored_ns=200,
        before_width_ns=20,
        after_width_ns=10,
        incremental_cost={"user_cpu_ppm": 20},
        pending=0,
    )
    return {**result, **values}


class ProbeTrialTest(unittest.TestCase):
    def test_denominators_include_failure_nonrepeat_and_missing(self):
        grants = [decision(i) for i in range(7)]
        grants[5]["incident_id"] = grants[1]["incident_id"]
        grants[6]["kind"] = "declined"
        attempts = allocations([{"kind": "shadow"}, *grants, grants[1]])
        receipts = outcomes(
            [
                outcome(grants[0], state="FAILED", closed=None, reproduced=None, activation_readback=False),
                outcome(grants[1], closed=False, reproduced=False),
                outcome(grants[2], closed=False),
                outcome(grants[3]),
                outcome(grants[5]),
            ],
            attempts,
        )
        audit, reports = summarize(attempts, receipts)
        self.assertEqual(len(audit), 7)
        self.assertEqual(len(reports), 1)
        cohort = reports[0]
        self.assertEqual(cohort["all_assignments"], dict(n=6, x=2))
        self.assertEqual(cohort["unique_incidents"], dict(n=5, x=1))
        self.assertEqual(cohort["adjudicated_reproductions"], dict(n=2, x=1))
        for state in ("NOT_REPRODUCED", "MISSING", "FAILED"):
            self.assertEqual(cohort["counts"]["incident_" + state], 1)
        self.assertTrue(cohort["cold"])
        self.assertFalse(audit[5]["counted"])
        self.assertTrue(audit[3]["narrowed"])
        self.assertEqual(audit[3]["recovery_ns"], 97)

    def test_idempotent_late_correction_bound_to_attempt_and_sealed_files(self):
        grant = decision(1)
        initial = outcome(grant, pending=1)
        correction = outcome(
            grant, delivery_revision=2, incremental_cost={"user_cpu_ppm": 20, "export_bytes_per_second": 100}
        )
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            seal = dict(schema="etrace.probe_trials/v1")
            for stream, records in (("allocations", [grant]), ("outcomes", [correction, initial, initial])):
                data = b"".join(map(encoded, records))
                (root / (stream + ".jsonl")).write_bytes(data)
                seal[stream] = digest(data)
            result = evaluate(root, seal, root / "result")
            self.assertEqual(result["status"], "EVALUATED")
            report = parse(read(root / "result/report.json"))
            self.assertEqual(report["cohorts"][0]["all_assignments"], dict(n=1, x=1))
            audit = list(rows(root / "result/attempts.jsonl"))
            self.assertEqual(audit[0]["receipt"]["delivery_revision"], 2)
            (root / "outcomes.jsonl").write_bytes(encoded(initial))
            with self.assertRaises(ValueError):
                evaluate(root, seal, root / "changed")

    def test_invalid_fence_correction_foreign_record_and_fake_success(self):
        grant = decision(1)
        attempts = allocations([grant])
        for receipt in [
            outcome(grant, fence=1),
            outcome(grant, version="2"),
            outcome(grant, revision=4),
            outcome(grant, reproduced=False),
            outcome(grant, state="REVOKED"),
            outcome(grant, independent_evidence=None),
            outcome(grant, delivery_revision=2),
        ]:
            with self.assertRaises(ValueError):
                outcomes([receipt], attempts)
        with self.assertRaises(ValueError):
            outcomes([outcome(grant, pending=1), outcome(grant, delivery_revision=2, closed=False)], attempts)
        with self.assertRaises(ValueError):
            allocations([grant, decision(1, assigned_ns=200)])

    def test_no_pooling_across_profiles_and_sampling(self):
        grants = [decision(i) for i in range(30)] + [
            decision(30, sampling="half"),
            decision(31, profile="e" * 64),
        ]
        attempts = allocations(grants)
        _, groups = summarize(attempts, outcomes(map(outcome, grants), attempts))
        self.assertEqual(len(groups), 3)
        self.assertEqual(sum(group["cold"] for group in groups), 2)
