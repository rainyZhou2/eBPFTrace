import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.presets import calibrate
from scripts.presets.smoke import load_plan


def candidate(
    profile_id,
    sample_percent,
    events_per_second,
    *,
    linux_events=True,
    pairs=30,
    u95_throughput_loss=0.006,
    u95_p99_growth=0.015,
    u95_edge_recall_drop=0.004,
    u95_closure_drop=0.003,
    completeness=0.995,
    gap_failures=0,
    cpu_cores=0.08,
    rss_bytes=64 << 20,
    map_bytes=16 << 20,
):
    return dict(
        profile_id=profile_id,
        sample_percent=sample_percent,
        events_per_second=events_per_second,
        linux_events=linux_events,
        pairs=pairs,
        u95_throughput_loss=u95_throughput_loss,
        u95_p99_growth=u95_p99_growth,
        u95_edge_recall_drop=u95_edge_recall_drop,
        u95_closure_drop=u95_closure_drop,
        completeness=completeness,
        gap_failures=gap_failures,
        cpu_cores=cpu_cores,
        rss_bytes=rss_bytes,
        map_bytes=map_bytes,
    )


class CalibrationTests(unittest.TestCase):
    def setUp(self):
        self.scope = dict(arch="aarch64", kernel_family="6.8", workload_class="llm_training")

    def test_effective_override_renders_valid_local_schema_and_deterministic_digests(self):
        first = calibrate.render_effective_override(
            "local",
            "tenant-a",
            "train-42",
            ["node-a=1024"],
            sample_percent=5,
            event_rate=1500,
        )
        second = calibrate.render_effective_override(
            "local",
            "tenant-a",
            "train-42",
            ["node-a=1024"],
            sample_percent=5,
            event_rate=1500,
        )
        self.assertEqual(first["schema"], "etrace.calibration-override/v1")
        self.assertEqual(first["effective_sample_percent"], 5)
        self.assertEqual(first["effective_event_rate"], 1500)
        self.assertEqual(first["config_digests"], second["config_digests"])

        local_cfg = first["configs"]["local-node-a"]
        self.assertEqual(local_cfg["schema"], "etrace.local/v1")
        self.assertEqual(local_cfg["baseline"]["sample_percent"], 5)
        self.assertEqual(local_cfg["causality"]["events_per_second"], 1500)
        self.assertEqual(
            set(local_cfg.keys()),
            {"schema", "host_id", "tenant", "state_dir", "control", "baseline", "causality", "recorder", "limits"},
        )

    def test_selects_lowest_overhead_passing_profile_and_rejects_quality_regressions(self):
        rows = [
            candidate("p10_e2500", 10, 2500, u95_throughput_loss=0.009),
            candidate("p2_e1500", 2, 1500, u95_edge_recall_drop=0.025),
            candidate("p5_e1500", 5, 1500, u95_throughput_loss=0.005),
            candidate("p5_e2500", 5, 2500, u95_throughput_loss=0.007),
        ]
        verdict = calibrate.select_lowest_overhead_profile(rows, self.scope)
        self.assertEqual(verdict["schema"], "etrace.profile-calibration/v1")
        self.assertEqual(verdict["status"], "SELECTED")
        self.assertEqual(verdict["selected_profile"], "p5_e1500")
        self.assertEqual(len(verdict["selection_digest"]), 64)

        by_id = {c["profile_id"]: c for c in verdict["candidates"]}
        self.assertFalse(by_id["p2_e1500"]["passed"])
        self.assertIn("edge_recall_drop", by_id["p2_e1500"]["failed_gates"])
        self.assertTrue(by_id["p5_e1500"]["passed"])

    def test_falls_back_to_on_demand_only_when_all_candidates_fail_gates(self):
        rows = [
            candidate("p5_e1500", 5, 1500, pairs=12),
            candidate("p10_e2500", 10, 2500, u95_throughput_loss=0.018, gap_failures=1),
        ]
        verdict = calibrate.select_lowest_overhead_profile(rows, self.scope)
        self.assertEqual(verdict["status"], "ON_DEMAND_ONLY")
        self.assertIsNone(verdict["selected_profile"])
        by_id = {c["profile_id"]: c for c in verdict["candidates"]}
        self.assertIn("insufficient_pairs", by_id["p5_e1500"]["failed_gates"])
        self.assertIn("throughput_loss", by_id["p10_e2500"]["failed_gates"])
        self.assertIn("gap_failures", by_id["p10_e2500"]["failed_gates"])

    def test_cli_calibrate_and_override_render_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cand_path = root / "candidates.json"
            scope_path = root / "scope.json"
            out_path = root / "verdict.json"
            cand_path.write_text(json.dumps([candidate("p5_e1500", 5, 1500)]))
            scope_path.write_text(json.dumps(self.scope))

            proc = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "scripts.presets",
                    "calibrate",
                    "--candidates",
                    str(cand_path),
                    "--scope",
                    str(scope_path),
                    "--out",
                    str(out_path),
                ],
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            saved = json.loads(out_path.read_text())
            self.assertEqual(saved["selected_profile"], "p5_e1500")

            rendered_dir = root / "local-override"
            rproc = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "scripts.presets",
                    "render",
                    "local",
                    "--out",
                    str(rendered_dir),
                    "--tenant",
                    "team",
                    "--job",
                    "trial",
                    "--target",
                    "node-a=99",
                    "--sample-percent",
                    "5",
                    "--event-rate",
                    "1500",
                ],
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(rproc.returncode, 0, rproc.stderr)
            plan = load_plan(rendered_dir)
            self.assertEqual(plan["overrides"], {"sample_percent": 5, "event_rate": 1500})
            cfg = json.loads((rendered_dir / "local-node-a.yaml").read_text())
            self.assertEqual(cfg["baseline"]["sample_percent"], 5)
            self.assertEqual(cfg["causality"]["events_per_second"], 1500)


if __name__ == "__main__":
    unittest.main()
