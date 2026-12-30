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
