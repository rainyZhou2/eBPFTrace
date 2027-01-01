from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import r1_oracle


class R1OracleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.r1 = r1_oracle

    def test_generates_truth_free_complete_windows_across_r1_scenarios(self):
        for scenario in ("lock_handoff", "collective_slow_rank", "gpu_exposed_stall", "storage_commit_join"):
            window, truth = self.r1.generate_r1_window(f"w-{scenario}", base_ns=1_000_000_000, scenario=scenario)
            self.assertNotIn("expected_root_candidates", window)
            self.assertNotIn("oracle", window)
            self.assertTrue(window["coverage_complete"])
            self.assertEqual(truth["expected_status"], "COMPLETE")
            self.assertTrue(truth["expected_root_candidates"])
            self.assertTrue(truth["expected_critical_edges"])
            self.assertGreater(truth["expected_critical_path_ns"], 0)

    def test_single_variable_mutations_require_partial_and_catch_false_certainty(self):
        window, truth = self.r1.generate_r1_window(
            "w-mut", base_ns=2_000_000_000, scenario="collective_slow_rank"
        )
        for kind in (
            "remove_sole_release",
            "remove_member_rank",
            "break_coverage_closure",
            "degrade_clock_uncertainty",
        ):
            base_win, base_truth = self.r1.generate_r1_window(
                f"w-{kind}",
                base_ns=2_000_000_000,
                scenario="collective_slow_rank" if kind == "remove_member_rank" else "lock_handoff",
            )
            mut_win, mut_truth = self.r1.mutate_r1_missing_prerequisite(base_win, base_truth, kind)
            self.assertNotEqual(mut_win, base_win)
            self.assertEqual(mut_truth["expected_status"], "PARTIAL")

            honest_partial = dict(
                status="PARTIAL",
                root_candidates=[],
                confirmed_edges=[],
                critical_path_ns=None,
            )
            self.assertEqual(self.r1.classify_r1_trial(mut_truth, honest_partial), "NEGATIVE_HELD")

            false_complete = dict(
                status="COMPLETE",
                root_candidates=list(base_truth["expected_root_candidates"]),
                confirmed_edges=list(base_truth["expected_critical_edges"]),
                critical_path_ns=base_truth["expected_critical_path_ns"],
            )
            self.assertEqual(self.r1.classify_r1_trial(mut_truth, false_complete), "FALSE_CERTAINTY")

    def test_r1_suite_keeps_partial_and_timeout_in_full_scheduled_denominator(self):
        _, truth = self.r1.generate_r1_window("w-0", base_ns=1_000_000_000, scenario="lock_handoff")
        good_obs = dict(
            status="COMPLETE",
            root_candidates=list(truth["expected_root_candidates"]),
            confirmed_edges=list(truth["expected_critical_edges"]),
            critical_path_ns=truth["expected_critical_path_ns"],
        )
        scheduled = [f"w-{i}" for i in range(100)]
        trials = []
        for i, wid in enumerate(scheduled):
            t = dict(truth, window_id=wid)
            trials.append((wid, t, good_obs, 800_000_000 + i * 1_000_000))

        verdict = self.r1.evaluate_r1_suite(scheduled, trials, min_windows=100)
        self.assertEqual(verdict["status"], "WITHIN_METRIC")
        self.assertEqual(verdict["detail"]["correct"], 100)

        degraded = list(trials)
        for idx in range(94, 100):
            wid, t, _, _ = degraded[idx]
            degraded[idx] = (wid, t, dict(status="PARTIAL", root_candidates=[], confirmed_edges=[]), 500_000_000)
        failed = self.r1.evaluate_r1_suite(scheduled, degraded, min_windows=100)
        self.assertEqual(failed["status"], "FAIL")
        self.assertEqual(failed["detail"]["p95_state"], "OVER_DEADLINE")


if __name__ == "__main__":
    unittest.main()
