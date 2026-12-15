import pathlib
import subprocess
import sys
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parents[2] / "benchmark/nccl/acceptance.py"


class HardwareGate(unittest.TestCase):
    def test_disallows_unbounded_delay(self):
        run = subprocess.run([sys.executable, str(SCRIPT), "--delay-ms", "10000000"],
                             text=True, capture_output=True, timeout=15)
        self.assertEqual(run.returncode, 2)
        self.assertIn("delay-ms", run.stderr)

    def test_single_rank_is_never_reported_as_multi_gpu(self):
        run = subprocess.run([sys.executable, str(SCRIPT), "--check"],
                             env={"WORLD_SIZE": "1"}, text=True, capture_output=True, timeout=15)
        self.assertEqual(run.returncode, 77, run.stderr)
        self.assertIn("SKIP", run.stdout)


if __name__ == "__main__":
    unittest.main()
