import json
import os
import tempfile
import unittest
from pathlib import Path

import sidecar_artifacts


class SidecarArtifactTests(unittest.TestCase):
    def _sample_inputs(self, *, overhead_pairs=35, negative_trials=300, r1_count=100):
        spans = [
            dict(
                window_id=f"w-{i}",
                attempt_id="att-1",
                stage_totals_ns=dict(fetch=10_000_000, build=15_000_000, solve=20_000_000, publish=5_000_000),
                critical_path_ns=50_000_000,
                unaccounted_ns=1_000_000,
            )
            for i in range(r1_count)
        ]
        claim_scope = dict(
            scope=dict(
                arch="aarch64",
                kernel_family="6.8",
                gpu_model="none_simulated",
                workload_class="lockchain_r1",
                scale_tier="single_host",
            ),
            evaluated_claims=["thread_wait_split", "lock_holder_handoff"],
            unsupported_claims=["nccl_slow_rank", "gpu_exposed_stall"],
            release_eligible=False,
        )
        coverage_rows = [
            dict(
                window_id=f"w-{i}",
                claim="lock_holder_handoff",
                verdict="COVERED",
                missing_roles=[],
                degraded_roles=[],
            )
            for i in range(r1_count)
        ]
        quality_rows = [
            dict(
                launch_id=f"launch-{i}",
                truth_edges=["e1", "e2"],
                baseline_edges=["e1", "e2"],
                candidate_edges=["e1", "e2"],
                baseline_closed=True,
                candidate_closed=True,
                baseline_throughput=1000.0,
                candidate_throughput=996.0,
            )
            for i in range(max(overhead_pairs, negative_trials))
        ]
        r1_records = [(f"w-{i}", "CORRECT_COMPLETE", 700_000_000) for i in range(r1_count)]
        return spans, claim_scope, coverage_rows, quality_rows, r1_records

    def test_writes_and_verifies_five_sidecar_artifacts_with_pass_scope_and_non_release_lock(self):
        spans, scope, cov, pairs, r1_records = self._sample_inputs(
            overhead_pairs=35, negative_trials=300, r1_count=300
        )
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            verdict = sidecar_artifacts.write_sidecar_bundle(
                out,
                trace_spans=spans,
                claim_scope=scope,
                coverage_audit=cov,
                quality_pairs=pairs,
                negative_errors=0,
                negative_total=300,
                r1_scheduled=[f"w-{i}" for i in range(300)],
                r1_records=r1_records,
                r1_min_windows=300,
            )
            for fname in (
                "trace-spans.jsonl",
                "claim-scope.json",
                "coverage-audit.jsonl",
                "quality-pairs.jsonl",
                "performance-verdict.json",
            ):
                self.assertTrue((out / fname).is_file(), fname)
            self.assertEqual(verdict["status"], "PASS_SCOPE")
            self.assertFalse(verdict["release_eligible"])

            verified = sidecar_artifacts.verify_sidecar_bundle(out)
            self.assertEqual(verified["status"], "PASS_SCOPE")

            tampered_path = out / "coverage-audit.jsonl"
            os.chmod(tampered_path, 0o600)
            tampered_path.write_text(tampered_path.read_text().replace("COVERED", "PARTIAL", 1))
            with self.assertRaises(ValueError):
                sidecar_artifacts.verify_sidecar_bundle(out)

    def test_verdict_precedence_invalid_over_fail_over_insufficient_and_forbids_release_eligible(self):
        spans, scope, cov, pairs, r1_records = self._sample_inputs(
            overhead_pairs=10, negative_trials=50, r1_count=50
        )
        with tempfile.TemporaryDirectory() as tmp:
            insuff_dir = Path(tmp) / "insufficient"
            insuff_dir.mkdir()
            insuff = sidecar_artifacts.write_sidecar_bundle(
                insuff_dir,
                trace_spans=spans,
                claim_scope=scope,
                coverage_audit=cov,
                quality_pairs=pairs,
                negative_errors=0,
                negative_total=50,
                r1_scheduled=[f"w-{i}" for i in range(50)],
                r1_records=r1_records,
                r1_min_windows=1000,
            )
            self.assertIn(insuff["status"], ("MISSING", "INSUFFICIENT"))

            fail_dir = Path(tmp) / "fail"
            fail_dir.mkdir()
            failed = sidecar_artifacts.write_sidecar_bundle(
                fail_dir,
                trace_spans=spans,
                claim_scope=scope,
                coverage_audit=cov,
                quality_pairs=pairs,
                negative_errors=2,
                negative_total=50,
                r1_scheduled=[f"w-{i}" for i in range(50)],
                r1_records=r1_records,
                r1_min_windows=1000,
            )
            self.assertEqual(failed["status"], "FAIL")

            bad_scope = dict(scope, release_eligible=True)
            bad_dir = Path(tmp) / "bad-release"
            bad_dir.mkdir()
            with self.assertRaises(ValueError):
                sidecar_artifacts.write_sidecar_bundle(
                    bad_dir,
                    trace_spans=spans,
                    claim_scope=bad_scope,
                    coverage_audit=cov,
                    quality_pairs=pairs,
                    negative_errors=0,
                    negative_total=50,
                    r1_scheduled=[f"w-{i}" for i in range(50)],
                    r1_records=r1_records,
                )


if __name__ == "__main__":
    unittest.main()
