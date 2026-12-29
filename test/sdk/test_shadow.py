# SPDX-License-Identifier: Apache-2.0
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmark/diagnosis"))
import shadow


def event(name):
    return dict(source_instance=name, sequence="12014398509481985")


def edge(source, grade="SEMANTIC"):
    return dict(prerequisite=event(source), dependent=event("t"), relation="THREAD_ORDER",
                rule="R-ORDER/1", grade=grade, evidence_refs=[event(source)], reason="prior")


def report(**kw):
    return dict(status="PARTIAL", graph_revision="1", tenant="t", job_id="j", target=event("t"), **kw)


def solver(path, response, prelude=""):
    path.write_text("#!/usr/bin/env python3\nimport json,sys,time\n"
                    "window = json.load(sys.stdin)\n" + prelude + "\nprint(json.dumps(" + repr(response) + "))\n")
    path.chmod(0o700)
    return path


class Shadow(unittest.TestCase):
    def test_semantic_changes_keep_evidence_and_aggregate_context(self):
        gate = dict(aggregate_id="gate", membership_refs=[event("rank")], latest_ranks=[2])
        aggregate = dict(prerequisite=dict(aggregate_id="gate"), dependent=dict(event=event("t")),
                         relation="GATE", grade="SEMANTIC", rule="R-GATE/3")
        original = report(edges=[edge("up", "OBSERVED"), edge("lost"), edge("weaker"), edge("same")])
        proposed = report(edges=[edge("up"), edge("weaker", "INFERRED"), edge("same")],
                          aggregate_edges=[aggregate], aggregate_nodes=[gate])
        audit = shadow.strong_edges(original, proposed)
        self.assertEqual(len(audit["added"]), 1)
        self.assertEqual(audit["added"][0]["after"], [aggregate])
        self.assertEqual(audit["gates"]["after"]["gate"]["membership_refs"], [event("rank")])
        self.assertEqual(audit["upgraded"][0]["before"][0]["grade"], "OBSERVED")
        self.assertEqual(audit["upgraded"][0]["after"][0]["evidence_refs"], [event("up")])
        self.assertEqual(len(audit["removed"]), 2)
        self.assertEqual([r["after"][0]["grade"] for r in audit["removed"] if r["after"]], ["INFERRED"])
        with self.assertRaises(ValueError):
            shadow.strong_edges(original, report(edges=[dict(grade="SEMANTIC")]))

    def test_watch_pins_cutoff_and_preserves_reports_in_separate_namespaces(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            left = solver(root / "old", report(edges=[edge("weak", "OBSERVED")]))
            right = solver(root / "new", report(edges=[edge("weak")]))
            inbox = root / "inbox"
            inbox.mkdir()
            window = dict(tenant="t", job_id="j", revision="1", target=event("t"),
                          end_ns="98", input_cutoff_ns="99")
            for i in range(3):
                (inbox / f"{i}.json").write_text(json.dumps(dict(window, input_cutoff_ns=str(99+i))))
            out = root / "out"
            summary = shadow.watch(inbox, out, left, right, as_json=True, limit=2, seconds=10, timeout=2)
            self.assertEqual((summary["compared"], summary["changed"], summary["failed"]), (2, 2, 0))
            for i in range(2):
                name = shadow.digest((inbox / f"{i}.json").read_bytes()) + ".json"
                diff = json.loads((out / "diff" / name).read_text())
                self.assertEqual(diff["input_cutoff_ns"], str(99+i))
                for side in ("baseline", "candidate"):
                    data = json.loads((out / side / name).read_text())
                    self.assertEqual(shadow.digest(shadow.canonical(data).encode()), diff[side])
                self.assertEqual(len(diff["strong_edges"]["upgraded"]), 1)
            with self.assertRaises(FileExistsError):
                shadow.watch(inbox, out, left, right, limit=1, seconds=1, timeout=1)

    def test_resume_repairs_partial_archive_and_guards_versions(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            inbox = root / "inbox"
            inbox.mkdir(mode=0o700)
            out = root / "out"
            version = solver(root / "version", report())
            data = b"{}"
            content = inbox / (shadow.digest(data) + ".pb")
            content.write_bytes(data)
            settings = dict(consume=True, limit=1, seconds=5, resume=True)
            shadow.watch(inbox, out, version, version, **settings)
            content.write_bytes(data)
            (out / "diff" / (content.stem + ".json")).unlink()
            with (out / "journal.jsonl").open("ab") as log:
                log.write(b'{"partial":')
            self.assertEqual(shadow.watch(inbox, out, version, version, **settings)["compared"], 1)
            self.assertFalse(content.exists())
            for line in (out / "journal.jsonl").read_text().splitlines():
                json.loads(line)
            with self.assertRaises(ValueError):
                shadow.watch(inbox, out, version, solver(root / "new", report(), "x = 2"), **settings)

    def test_retry_transient_failure_before_acknowledging(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            inbox = root / "inbox"
            inbox.mkdir(mode=0o700)
            data = b"{}"
            content = inbox / (shadow.digest(data) + ".pb")
            content.write_bytes(data)
            marker = str(root / "marker")
            check = f"import os\nif not os.path.exists({marker!r}): open({marker!r}, 'w').close(); sys.exit(1)"
            binary = solver(root / "version", report(), check)
            report_out = shadow.watch(inbox, root / "output", binary, binary,
                                      consume=True, attempts=2, limit=1, seconds=5)
            self.assertEqual(report_out["compared"], 1)
            self.assertFalse(content.exists())

    def test_paused_failures_survive_restart_and_do_not_starve_other_work(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            inbox = root / "inbox"
            inbox.mkdir(mode=0o700)
            bad = inbox / ("0" * 64 + ".pb")
            bad.write_bytes(b"{}")
            version = solver(root / "version", report())
            settings = dict(consume=True, limit=1, seconds=2, resume=True, continuous=True)
            for _ in range(3):
                self.assertEqual(shadow.watch(inbox, root / "out", version, version, **settings)["failed"], 1)
            good = inbox / (shadow.digest(b"{}") + ".pb")
            good.write_bytes(b"{}")
            stats = shadow.watch(inbox, root / "out", version, version, **settings)
            self.assertEqual(stats["paused"], 1)
            self.assertEqual(stats["compared"], 1)
            self.assertFalse(good.exists())
            self.assertTrue(bad.exists())

    def test_preserves_impact_scope_before_acknowledgement(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            inbox = root / "inbox"
            inbox.mkdir(mode=0o700)
            data = b"{}"
            content = inbox / (shadow.digest(data) + ".impact.pb")
            content.write_bytes(data)
            check = "assert '--impact' in sys.argv"
            left = solver(root / "old", report(impact_summary=dict(filter=dict(resource=dict(id="a")))), check)
            right = solver(root / "new", report(impact_summary=dict(filter=dict(resource=dict(id="b")))), check)
            stats = shadow.watch(inbox, root / "failed", left, right, consume=True, limit=1, seconds=5)
            self.assertEqual(stats["failed"], 1)
            self.assertTrue(content.exists())
            stats = shadow.watch(inbox, root / "success", left, left, consume=True, limit=1, seconds=5)
            self.assertEqual(stats["compared"], 1)
            self.assertFalse(content.exists())

    def test_acknowledges_only_durable_content_addressed_inputs(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            inbox = root / "inbox"
            inbox.mkdir(mode=0o700)
            data = b"{}"
            content = inbox / (shadow.digest(data) + ".pb")
            content.write_bytes(data)
            wrong = inbox / ("a" * 64 + ".pb")
            wrong.write_bytes(data)
            version = solver(root / "version", report())
            stats = shadow.watch(inbox, root / "archive", version, version, consume=True, limit=2, seconds=5)
            self.assertEqual(stats["compared"], 1)
            self.assertEqual(stats["failed"], 1)
            self.assertFalse(content.exists())
            self.assertTrue(wrong.exists())
            self.assertTrue((root / "archive" / "diff" / (content.stem + ".json")).exists())
            inbox.chmod(0o755)
            with self.assertRaises(ValueError):
                shadow.watch(inbox, root / "retry", version, version, consume=True)

    def test_mismatched_cutoff_failed_comparison_and_timeout(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = b'{"input_cutoff_ns":"100"}'
            left = solver(root / "old", report(input_cutoff_ns="100"))
            right = solver(root / "new", report(input_cutoff_ns="101"))
            with self.assertRaises(ValueError):
                shadow.shadow(source, left, right, True)
            slow = solver(root / "slow", report(), "time.sleep(3)")
            with self.assertRaises(subprocess.TimeoutExpired):
                shadow.solve(source, slow, True, .1)
            inbox = root / "inbox"
            inbox.mkdir()
            (inbox / "window.json").write_bytes(source)
            summary = shadow.watch(inbox, root / "out", left, right, as_json=True, limit=1, seconds=3, timeout=1)
            self.assertEqual((summary["compared"], summary["failed"]), (0, 1))
            self.assertFalse(list((root / "out/diff").iterdir()))
