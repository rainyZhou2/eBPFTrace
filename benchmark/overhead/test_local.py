import tempfile
import unittest
from pathlib import Path

import local


class MeasurementTest(unittest.TestCase):
    def test_round_boundaries_and_nearest_rank(self):
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / "rounds.txt"
            timestamps = [i * 1000000 for i in range(101)] + [110000000, 120000000, 150000000]
            path.write_text("".join(f"1 2 3\n@{t}\n" for t in timestamps))
            row = local.latency(path, 1, 120000000)
            self.assertEqual(row["rounds"], 101)
            self.assertEqual(row["latency_ms"]["99"], 10)
            self.assertAlmostEqual(row["rounds_s"], 101 / 0.119)
            with self.assertRaises(ValueError):
                local.latency(path, 0, 0)

    def test_paired_direction_order_and_minimum(self):
        rows = [dict(mode=mode, pair=i, rounds_s=rate, latency_ms={"99": duration})
                for i in range(30)
                for mode, rate, duration in [("local", 98, 104), ("baseline", 100, 100)]]
        self.assertIsNone(local.paired(rows[:4], 1)["latency_growth"]["upper95"])
        metrics = local.paired(rows, 1)
        self.assertAlmostEqual(metrics["throughput_loss"]["upper95"], 0.02)
        self.assertAlmostEqual(metrics["latency_growth"]["upper95"], 0.04)

    def test_unknown_bpf_and_measured_failures(self):
        def sample(count):
            return {"status": dict(archived=str(count), samples=str(count), state="BASELINE", delivery_pressure="normal",
                                   map_bytes_estimate=1, bpf_runtime_known=False, bpf_cpu_cores=None,
                                   etrace_recorder_gap_total={"history": count, "evicted": 5})}

        row = dict(agent=dict(cpu_cores=0.15, rss_bytes=257 << 20, write_bytes_s=0),
                   samples=[sample(0), sample(1)])
        self.assertEqual(local.resources(row), ["rss_bytes", "gap_history"])
        self.assertIsNone(row["agent"]["bpf_cpu_cores"])
        for entry in row["samples"]:
            entry["status"].update(bpf_runtime_known=True, bpf_cpu_cores=0.1)
        self.assertIn("cpu_cores", local.resources(row))
        row["samples"][-1]["status"]["archived"] = "0"
        with self.assertRaises(RuntimeError):
            local.resources(row)

    def test_orthogonal_templates_and_audited_config_digest(self):
        expected_matrix = {
            (5, 1500, False),
            (5, 1500, True),
            (5, 2500, False),
            (5, 2500, True),
            (10, 1500, False),
            (10, 1500, True),
            (10, 2500, False),
            (10, 2500, True),
        }
        observed = {
            (spec["sample_percent"], spec["events_per_second"], spec["linux_events"])
            for spec in local.TEMPLATES.values()
        }
        self.assertTrue(expected_matrix.issubset(observed))

        yaml_a, meta_a = local.render_local_template(
            "node-0", Path("/tmp/ws"), Path("/tmp/ws/c.sock"), 0, 4321, template="p5_e1500_linux"
        )
        yaml_b, meta_b = local.render_local_template(
            "node-0", Path("/tmp/ws"), Path("/tmp/ws/c.sock"), 0, 4321, template="p5_e1500_linux"
        )
        self.assertEqual(yaml_a, yaml_b)
        self.assertEqual(meta_a["config_digest"], meta_b["config_digest"])
        self.assertEqual(len(meta_a["config_digest"]), 64)
        self.assertEqual(meta_a["sample_percent"], 5)
        self.assertEqual(meta_a["events_per_second"], 1500)
        self.assertTrue(meta_a["linux_events"])
        self.assertIn("sample_percent: 5", yaml_a)
        self.assertIn("events_per_second: 1500", yaml_a)
        self.assertIn("linux_events: true", yaml_a)

        with self.assertRaises(ValueError):
            local.render_local_template("node-0", Path("/tmp/ws"), Path("/tmp/ws/c.sock"), 0, 4321, sample_percent=0)
