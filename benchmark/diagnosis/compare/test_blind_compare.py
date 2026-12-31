# SPDX-License-Identifier: Apache-2.0
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from compare.blind_score import score, score_cause_sets, score_negative_controls
from compare.catalog import validate_release_lock, verify_coexistence
from compare.common_schema import normalize_record

BOUNDS = dict(begin_ns=0, end_ns=500, tolerance_ns=20)


def locked_tool(support="SUPPORTED", hooks=None, coexist=None):
    if support == "NOT_APPLICABLE":
        return dict(support="NOT_APPLICABLE", reason="unsupported_scope")
    entry = dict(
        version="1.2.0",
        build_source="pinned_release",
        adapter_digest="a" * 64,
        image_digest="b" * 64,
        config_digest="c" * 64,
        support=support,
        dependencies={"kernel": "6.6"},
        features=["timeline"],
        recommended={"sample": 5},
        same_budget={"sample": 5},
        max_bytes=1024 * 1024,
        timeout_s=60,
    )
    if hooks is not None:
        entry["exclusivity_groups"] = hooks
    if coexist is not None:
        entry["verified_coexistence"] = coexist
    return entry


def make_event(event_id, begin_ns):
    return dict(
        event_id=event_id,
        window="win_1",
        actor="rank_0",
        group="world_all",
        device="gpu_0",
        generation="gen_1",
        operation="all_reduce",
        relation="collective_wait",
        peer="rank_1",
        begin_ns=begin_ns,
        end_ns=begin_ns + 10,
        error_ns=0,
        missing={},
    )


class BlindCompareExtensionsTest(unittest.TestCase):
    def test_catalog_coexistence_and_release_lock(self):
        catalog = dict(
            schema="etrace.tools/v1",
            tools=dict(
                no_capture=locked_tool(hooks=[]),
                etrace_candidate=locked_tool(hooks=["cupti", "kernel_sched"]),
                nsys=locked_tool(hooks=["cupti", "nvtx"]),
                offwaketime=locked_tool(hooks=["kernel_sched"]),
                dpro=locked_tool(support="METHOD_ONLY", hooks=[]),
            ),
        )
        verify_coexistence(catalog, ["etrace_candidate"])
        verify_coexistence(catalog, ["no_capture", "etrace_candidate"])

        with self.assertRaises(ValueError):
            verify_coexistence(catalog, ["etrace_candidate", "nsys"])
        with self.assertRaises(ValueError):
            verify_coexistence(catalog, ["etrace_candidate", "offwaketime"])

        catalog["tools"]["etrace_candidate"]["verified_coexistence"] = ["dpro"]
        catalog["tools"]["dpro"]["verified_coexistence"] = ["etrace_candidate"]
        verify_coexistence(catalog, ["etrace_candidate", "dpro"])

        spec = dict(
            schema="etrace.comparison/v1",
            experiment="h2-late-rank",
            status="PLANNED",
            release_eligible=False,
            instrumentation="separate_launches",
            truth_visibility="scorer_only",
            unit="job_launch",
            variants=["no_capture", "etrace_candidate", "nsys"],
            faults=["control", "late_rank"],
            paired_runs_per_stratum=30,
            seed=71,
        )
        validate_release_lock(spec, catalog)

        premature_complete = dict(spec, status="COMPLETED")
        with self.assertRaises(ValueError):
            validate_release_lock(premature_complete, catalog)

        validate_release_lock(
            premature_complete,
            catalog,
            hardware_inventory=dict(hosts=2, gpus_per_host=2, inventory_digest="d" * 64),
            independent_truth_digest="e" * 64,
        )

        illegal_release = dict(spec, release_eligible=True)
        with self.assertRaises(ValueError):
            validate_release_lock(
                illegal_release,
                catalog,
                hardware_inventory=dict(hosts=2, gpus_per_host=2, inventory_digest="d" * 64),
                independent_truth_digest="e" * 64,
            )

    def test_common_schema_normalize_record_forbids_truth_imputation(self):
        raw = dict(
            event_id="ev-1",
            window="win_1",
            actor="tid_42",
            operation="futex_wait",
            begin_ns=50,
            end_ns=90,
            error_ns=2,
        )
        normalized = normalize_record(
            raw,
            supported_fields={"window", "actor", "operation"},
            bounds=BOUNDS,
        )
        self.assertEqual(normalized["actor"], "tid_42")
        self.assertIsNone(normalized["group"])
        self.assertEqual(normalized["missing"]["group"], "unsupported_by_tool")
        self.assertEqual(normalized["missing"]["peer"], "unsupported_by_tool")

        for leaked_key in ("truth", "ground_truth", "injected_fault", "expected_root", "oracle"):
            contaminated = dict(raw, **{leaked_key: "rank_1"})
            with self.assertRaises(ValueError):
                normalize_record(contaminated, {"window", "actor", "operation"}, BOUNDS)

        smuggled = dict(raw, group="imputed_from_truth")
        with self.assertRaises(ValueError):
            normalize_record(smuggled, {"window", "actor", "operation"}, BOUNDS)

    def test_deterministic_tie_break_multi_cause_jaccard_and_negative_binomial_gate(self):
        ref = [make_event("ref_a", 100)]
        obs_forward = [make_event("obs_z", 100), make_event("obs_b", 100)]
        obs_reverse = [make_event("obs_b", 100), make_event("obs_z", 100)]

        res1 = score(ref, obs_forward, BOUNDS)
        res2 = score(ref, obs_reverse, BOUNDS)
        self.assertEqual(res1["matched"], [("ref_a", "obs_b")])
        self.assertEqual(res2["matched"], [("ref_a", "obs_b")])
        self.assertEqual(res1["ambiguous"], ["ref_a"])
        self.assertEqual(res1["boundary_error_p95_ns"], 0)

        partial_multi = score_cause_sets(["rank_1", "nvme_0"], ["rank_1"])
        self.assertTrue(partial_multi["any_hit"])
        self.assertFalse(partial_multi["exact_match"])
        self.assertAlmostEqual(partial_multi["jaccard"], 0.5)

        full_multi = score_cause_sets(["rank_1", "nvme_0"], ["nvme_0", "rank_1"])
        self.assertTrue(full_multi["exact_match"])
        self.assertAlmostEqual(full_multi["jaccard"], 1.0)

        empty_multi = score_cause_sets([], [])
        self.assertTrue(empty_multi["exact_match"])
        self.assertAlmostEqual(empty_multi["jaccard"], 1.0)

        neg_298 = score_negative_controls(["CLEAN_NEGATIVE"] * 298)
        self.assertEqual(neg_298["gate"], "INSUFFICIENT")
        self.assertGreater(neg_298["upper_95"], 0.01)

        neg_299 = score_negative_controls(["CLEAN_NEGATIVE"] * 299)
        self.assertEqual(neg_299["gate"], "PASS")
        self.assertLessEqual(neg_299["upper_95"], 0.01)

        neg_with_missing = score_negative_controls(["CLEAN_NEGATIVE"] * 298 + ["MISSING"] * 10)
        self.assertEqual(neg_with_missing["completed_negatives"], 298)
        self.assertEqual(neg_with_missing["unexecuted"], 10)
        self.assertEqual(neg_with_missing["gate"], "INSUFFICIENT")
        self.assertGreater(neg_with_missing["worst_case_upper_95"], 0.01)

        neg_with_error = score_negative_controls(["CLEAN_NEGATIVE"] * 299 + ["FALSE_CONFIRMATION"])
        self.assertEqual(neg_with_error["gate"], "FAIL")
        self.assertEqual(neg_with_error["false_confirmations"], 1)


if __name__ == "__main__":
    unittest.main()
