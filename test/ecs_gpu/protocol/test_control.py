# SPDX-License-Identifier: Apache-2.0
import io
import json
import subprocess
import sys
from types import SimpleNamespace
import unittest

from control import broadcast, geometry, receive, stop
from runner import schedule


class ProtocolControl(unittest.TestCase):
    def test_geometry_and_late_assignments(self):
        for job, expected in (("measured2", 2), ("baseline3", 2), ("vendorf16", 16), ("measuredf162", 16)):
            _, world = geometry(job)
            self.assertEqual(world, expected)
            ops = list(schedule(world))
            self.assertEqual(len(ops), 19)
            self.assertEqual([rank for case, rank in ops if case.startswith("late")], [0, world - 1] * 3)
            self.assertEqual(ops[1::3], [("control", -1)] * 6)
            self.assertEqual(ops[3::3], [("recovery", -1)] * 6)
        for job in ("_vendor2", "measured", "measuredf15", "vendor2\n", "baseline2;true", "../vendor2"):
            with self.assertRaises(ValueError):
                geometry(job)

    def test_handles_global_rank_and_line_bound(self):
        peers = [SimpleNamespace(stdin=io.StringIO(), stdout=io.StringIO(
            json.dumps({"rank": r, "ready": True}) + "\n"
        )) for r in (8, 9)]
        self.assertEqual([row["rank"] for row in receive(peers, "ready", 8)], [8, 9])
        broadcast(peers, 17)
        self.assertEqual([p.stdin.getvalue() for p in peers], ["17\n", "17\n"])
        for bad in ("", "x" * 16384 + "\n", '{"rank":0,"uid":""}\n', '{"rank":8,"done":true}\n'):
            with self.assertRaises(RuntimeError):
                receive([SimpleNamespace(stdout=io.StringIO(bad))], "ready", 8)

    def test_terminates_active_child_on_failure(self):
        with subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"]) as proc:
            stop(proc)
            self.assertIsNotNone(proc.poll())
            stop(proc)


if __name__ == "__main__":
    unittest.main()
