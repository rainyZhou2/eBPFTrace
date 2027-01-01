# SPDX-License-Identifier: Apache-2.0
from collections import Counter
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import worker_stats as stats


def write_stat(path, pid, parent, ticks, state="S"):
    fields = [state, str(parent), *(["0"] * 17), str(ticks)]
    (path / "stat").write_text(f"{pid} (sched ) worker) " + " ".join(fields))


def task(proc, pid, parent, ticks, children=(), tid=None):
    tid = tid or pid
    path = proc / str(pid) / "task" / str(tid)
    path.mkdir(parents=True, exist_ok=True)
    write_stat(path, tid, parent, ticks)
    if pid == tid:
        write_stat(proc / str(pid), pid, parent, ticks)
    (path / "status").write_text(
        f"Tgid:\t{pid}\nvoluntary_ctxt_switches:\t4\nnonvoluntary_ctxt_switches:\t7\n"
    )
    (path / "schedstat").write_text("1300 600 9\n")
    (path / "children").write_text(" ".join(str(child) for child in children))
    return path


class TreeTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.proc = Path(tmp.name)
        self.out = self.proc / "observer.jsonl"
        self.root = task(self.proc, 200, 1, 10)
        self.scheduler = task(self.proc, 200, 1, 12, (300,), tid=201)
        self.worker = task(self.proc, 300, 200, 13, (400,))
        task(self.proc, 400, 300, 14)
        task(self.proc, 500, 1, 15)

    def sample(self):
        with stats.directory(self.proc / "200") as root:
            return stats.snapshot(self.proc, root, 200, 10)

    def test_nonleader_children_descendants_and_unrelated_process(self):
        before, issues = self.sample()
        self.assertFalse(issues)
        self.assertEqual({key[2] for key in before}, {200, 201, 300, 400})
        (self.worker / "schedstat").write_text("1600 700 11\n")
        after, issues = self.sample()
        (row,) = stats.changes(before, after, issues)
        self.assertEqual(row["name"], "sched ) worker")
        self.assertEqual(row["identity"][:4], (300, 13, 300, 13))
        self.assertEqual(
            row["delta"],
            dict(runtime_ns=300, runqueue_ns=100, slices=2, voluntary=0, involuntary=0),
        )
        self.assertGreater(row["at_ns"], row["from_ns"])

    def test_recycled_pid_foreign_parent_and_zombie(self):
        before, _ = self.sample()
        task(self.proc, 300, 200, 50)
        after, issues = self.sample()
        (new,) = stats.changes(before, after, issues)
        self.assertNotIn("delta", new)
        self.assertEqual(new["identity"][1], 50)
        write_stat(self.proc / "300", 300, 500, 52)
        current, issues = self.sample()
        self.assertEqual({key[2] for key in current}, {200, 201})
        self.assertEqual(issues["process_lost"], 1)
        write_stat(self.proc / "300", 300, 200, 53, "Z")
        self.assertEqual(self.sample()[1]["process_lost"], 1)
        write_stat(self.proc / "200", 200, 1, 60)
        with self.assertRaises(ProcessLookupError):
            self.sample()
        with self.assertRaises(ValueError):
            stats.observe(self.proc, 200, 10, self.out, 1, 50)
        self.assertFalse(self.out.exists())

    def test_counters_missing_or_reset_have_no_fabricated_deltas(self):
        before, _ = self.sample()
        (self.root / "schedstat").write_text("0 0 0\n")
        (self.worker / "schedstat").write_text("90 0 1\n")
        (self.scheduler / "children").unlink()
        (self.root / "children").write_text("300")
        current, issues = self.sample()
        rows = stats.changes(before, current, issues)
        self.assertEqual(issues["schedstat_unavailable"], 1)
        self.assertEqual(issues["children_unavailable"], 1)
        self.assertEqual(issues["baseline_reset"], 2)
        self.assertEqual(len(rows), 2)
        self.assertTrue(all("delta" not in row for row in rows))
        root = next(row for row in rows if row["identity"][2] == 200)
        self.assertNotIn("runqueue_ns", root["counters"])

    def test_bounded_tree_read_and_exclusive_output(self):
        with patch.object(stats, "MAX_THREADS", 1):
            rows, issues = self.sample()
        self.assertEqual(len(rows), 1)
        self.assertGreater(issues["thread_limit"], 0)
        with patch.object(stats, "MAX_PROCESSES", 1):
            rows, issues = self.sample()
        self.assertEqual(len(rows), 2)
        self.assertEqual(issues["tree_limit"], 1)
        with (
            patch.object(stats, "MAX_LOG", 4400),
            self.assertRaisesRegex(RuntimeError, "log_limit"),
        ):
            stats.observe(self.proc, 200, None, self.out, 1, 50)
        saved = self.out.read_bytes()
        self.assertLess(len(saved), 4400)
        self.assertEqual(json.loads(saved.splitlines()[-1])["reason"], "log_limit")
        with self.assertRaises(FileExistsError):
            stats.observe(self.proc, 200, None, self.out, 1, 50)
        self.assertEqual(self.out.read_bytes(), saved)

    def test_task_disappears_between_scans_and_reappears(self):
        first, _ = self.sample()
        (self.scheduler / "children").write_text("")
        second, _ = self.sample()
        self.assertEqual({k[0] for k in first.keys() - second.keys()}, {300, 400})
        (self.scheduler / "children").write_text("300")
        third, _ = self.sample()
        rows = stats.changes(second, third, Counter())
        self.assertEqual(len(rows), 2)
        self.assertTrue(all("delta" not in row for row in rows))


@unittest.skipUnless(sys.platform == "linux", "requires Linux procfs")
class ProcfsTest(unittest.TestCase):
    def test_live_descendant_runtime_and_exit(self):
        workload = r"""
import subprocess, sys, time
with subprocess.Popen([sys.executable, '-B', '-c',
    'import time\nfor _ in range(40):\n sum(range(20000))\n time.sleep(0.01)']) as child:
    print(child.pid, flush=True)
    child.wait(timeout=3)
time.sleep(0.15)
"""
        with (
            tempfile.TemporaryDirectory() as tmp,
            subprocess.Popen(
                [sys.executable, "-B", "-c", workload], stdout=subprocess.PIPE, text=True
            ) as runner,
        ):
            child = int(runner.stdout.readline())
            out = Path(tmp) / "workers.jsonl"
            stats.observe(Path("/proc"), runner.pid, None, out, 3, 50)
            self.assertEqual(runner.wait(timeout=2), 0)
            records = [json.loads(line) for line in out.read_text().splitlines()]
            self.assertEqual(records[-1]["reason"], "runner_gone")
            samples = records[1:-1]
            rows = [r for frame in samples for r in frame["changed"]]
            self.assertEqual({r["identity"][0] for r in rows}, {runner.pid, child})
            self.assertTrue(
                any(
                    r["identity"][0] == child and r.get("delta", {}).get("runtime_ns", 0) > 0
                    for r in rows
                )
            )
            self.assertTrue(any(k[0] == child for frame in samples for k in frame["detached"]))
            self.assertTrue(all(frame["begin_ns"] <= frame["end_ns"] for frame in samples))
            self.assertNotIn(str(os.getpid()), {str(r["identity"][0]) for r in rows})


if __name__ == "__main__":
    unittest.main()
