# SPDX-License-Identifier: Apache-2.0
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from quality_gate import (
    Proof,
    Trial,
    check_roles,
    covers,
    evaluate_joint_verdict,
    evaluate_negative_gate,
    evaluate_noninferiority,
    evaluate_r1_latency,
    evaluate_steady_overhead,
)


class QualityGateTests(unittest.TestCase):
    def test_role_coverage_and_noninferiority_and_negative_gates(self):
        req = {"wait": "host-a@3", "release": "host-a@3"}
        w = Proof("wait", "host-a@3", ((0, 5), (5, 10)))

        def release(**kw):
            return Proof("release", "host-a@3", ((0, 10),), **kw)

        self.assertEqual(check_roles(req, (w, release(gaps=((10, 11),))), 0, 10), "COVERED")
        self.assertEqual(check_roles(req, (w, release(gaps=((9, 10),))), 0, 10), "PARTIAL")
        self.assertEqual(check_roles(req, (w, release(sampled=True)), 0, 10), "PARTIAL")
        self.assertEqual(check_roles(req, (w, release(unlocated_loss=True)), 0, 10), "PARTIAL")
        self.assertEqual(check_roles(req, (w, release(closed=False)), 0, 10), "PARTIAL")
        self.assertEqual(check_roles(req, (w,), 0, 10), "PARTIAL")
        self.assertEqual(check_roles(req, (w, w), 0, 10), "INVALID")
        self.assertEqual(check_roles(req, (w, Proof("release", "host-a@4", ((0, 10),))), 0, 10), "INVALID")
        self.assertFalse(covers(0, 10, ((0, 4), (5, 10))))

        truth = frozenset({"wait", "release"})
        ids = [str(i) for i in range(299)]
        good = [Trial(i, truth, truth, truth, True, True) for i in ids]
        verdict, upper = evaluate_noninferiority(ids, good)
        self.assertEqual(verdict, "WITHIN_RELATIVE_BOUND")
        self.assertEqual(round(upper, 8), 0.00996915)
        self.assertEqual(evaluate_noninferiority(ids[:-1], good[:-1])[0], "INSUFFICIENT")
        self.assertEqual(evaluate_noninferiority(ids, good[:-1])[0], "MISSING")
        bad = Trial(ids[0], truth, truth, frozenset({"wait"}), True, False)
        self.assertEqual(evaluate_noninferiority(ids, [bad] + good[1:])[0], "NOT_PROVEN")

        # Multi-claim Bonferroni alpha = 0.05 / 2 = 0.025 requires > 299 zero-regression pairs
        self.assertEqual(evaluate_noninferiority(ids, good, alpha=0.025)[0], "INSUFFICIENT")
        ids_368 = [str(i) for i in range(368)]
        good_368 = [Trial(i, truth, truth, truth, True, True) for i in ids_368]
        self.assertEqual(evaluate_noninferiority(ids_368, good_368, alpha=0.025)[0], "WITHIN_RELATIVE_BOUND")

        self.assertEqual(evaluate_negative_gate(0, 298), "INSUFFICIENT")
        self.assertEqual(evaluate_negative_gate(0, 299), "WITHIN_NEGATIVE_BOUND")
        self.assertEqual(evaluate_negative_gate(1, 1000), "FAIL")

    def test_steady_overhead_and_r1_latency_and_joint_verdict_priority(self):
        self.assertEqual(evaluate_steady_overhead([(100, 99)] * 29)[0], "MISSING")
        self.assertEqual(evaluate_steady_overhead([(100, 99)] * 30)[0], "WITHIN_METRIC")
        self.assertEqual(evaluate_steady_overhead([(100, 98.999)] * 30)[0], "FAIL")
        self.assertEqual(evaluate_steady_overhead([(100, 102)] * 30, "0.02", latency=True)[0], "WITHIN_METRIC")
        self.assertEqual(evaluate_steady_overhead([(100, 102.01)] * 30, "0.02", latency=True)[0], "FAIL")

        windows = list(range(1000))
        samples = [
            (i, "CORRECT_COMPLETE", 1_400_000_000 if i < 950 else 3_000_000_000) for i in range(990)
        ]
        self.assertEqual(evaluate_r1_latency(windows, samples)[0], "WITHIN_METRIC")
        self.assertIsNone(evaluate_r1_latency(windows, samples[:-1])[1]["p99_ns"])
        self.assertEqual(evaluate_r1_latency(windows, samples[:-1])[0], "FAIL")
        self.assertEqual(evaluate_r1_latency(windows, samples + [samples[0]])[0], "INVALID")

        truth = frozenset({"wait", "release"})
        ids = [str(i) for i in range(299)]
        good_pairs = [Trial(i, truth, truth, truth, True, True) for i in ids]
        req = {"wait": "host-a@3"}
        receipts = (Proof("wait", "host-a@3", ((0, 10),)),)

        passed = evaluate_joint_verdict(
            expected_roles=req,
            coverage_receipts=receipts,
            window=(0, 10),
            planned_launches=ids,
            quality_pairs=good_pairs,
            false_confirmations=0,
            valid_negatives=299,
            throughput_pairs=[(100, 99.2)] * 30,
            tail_pairs=[(100, 101.5)] * 30,
            tail_limit="0.03",
            scheduled_windows=windows,
            latency_records=samples,
        )
        self.assertEqual(passed["verdict"], "PASS_SCOPE")
        self.assertFalse(passed["release_eligible"])

        # Low overhead (0.1%) NEVER overrides 1 false confirmation -> FAIL
        failed_quality = evaluate_joint_verdict(
            expected_roles=req,
            coverage_receipts=receipts,
            window=(0, 10),
            planned_launches=ids,
            quality_pairs=good_pairs,
            false_confirmations=1,
            valid_negatives=500,
            throughput_pairs=[(100, 99.9)] * 30,
            tail_pairs=[(100, 100.1)] * 30,
            tail_limit="0.03",
            scheduled_windows=windows,
            latency_records=samples,
        )
        self.assertEqual(failed_quality["verdict"], "FAIL")
        self.assertIn("negative_gate", failed_quality["vetoes"])


if __name__ == "__main__":
    unittest.main()
