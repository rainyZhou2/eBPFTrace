# SPDX-License-Identifier: Apache-2.0
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2] / "benchmark/diagnosis"
sys.path.insert(0, str(ROOT))
from fault_reference import verdict


class ReferenceReader(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.query = dict(id="1" * 32, attempt="2" * 32)
        self.trial = dict(**self.query, family="T1", profile="rdma", mode="baseline", case="slow_consumer", delay_ms=1)
        self.binding = dict(**self.query, profile="rdma", mode="baseline", operation_id="wire-9", family="T1")
        self.rows = dict(
            monitor=[dict(kind="before", settings={"delay": 0}, captured=3),
                     dict(kind="begin", stage="slow_consumer", at_ns=100),
                     dict(kind="end", stage="slow_consumer", at_ns=1000100),
                     dict(kind="after", settings={"delay": 0}, captured=8, at_ns=2000010)],
            workload=[dict(kind="send", node="one", at_ns=20), dict(kind="local_cqe", node="one", at_ns=30),
                      dict(kind="delivered", node="two", at_ns=50), dict(kind="consumed", node="two", at_ns=1000110)],
            diagnosis=[dict(kind="claim", level="L0", stage="unrelated"),
                       dict(kind="claim", level="L2", stage="slow_consumer")])

    def path(self, role):
        return self.root / f"{self.query['id']}.{self.query['attempt']}.{role}.json"

    def write(self):
        for role, rows in self.rows.items():
            data = dict(**self.binding, role=role, source=role, complete=True, dropped=0, clock_error_ns=1,
                        version=1, records=[dict(sequence=i, **row) for i, row in enumerate(rows, 1)],
                        last_seq=len(rows))
            file = self.path(role)
            file.write_text(json.dumps(data))
            file.chmod(0o600)

    def observe(self, ok=False):
        child = subprocess.run([sys.executable, str(ROOT / "reference_reader.py")], env=dict(os.environ,
                               ETRACE_REFERENCE_ROOT=str(self.root)), input=json.dumps(self.query),
                               text=True, capture_output=True, timeout=5)
        if ok:
            self.assertEqual(child.returncode, 0, child.stderr)
            return json.loads(child.stdout)
        self.assertEqual(child.returncode, 1, child.stderr)
        self.assertFalse(child.stdout)

    def test_joins_independent_receipts_and_derives_counts_and_timeline(self):
        self.write()
        ref = self.observe(True)
        self.assertEqual(ref["capture_count"], 5)
        result = dict(start_ns=10, completion_ns=2000000, restored_ns=2000010,
                      observations=dict(operation_id="wire-9", transport="rdma"),
                      injected=[dict(stage="slow_consumer", begin_ns=100, end_ns=1000100)])
        self.assertEqual(verdict(self.trial, result, ref), "REFERENCE_MATCH")

    def test_capture_tiers_require_family_specific_evidence(self):
        ranks = [dict(kind="rank", rank=r, begin_ns=21, end_ns=99) for r in (0, 1)]
        training = dict(kind="metadata", world_size=2, hardware="host", model_digest="m", data_digest="d", effective_batch=2)
        cases = [
            ("T0", "cuda2", [dict(kind="metadata", groups=["one", "two"], framework_version="v",
                                   gemm_verified=True), *ranks]),
            ("T2", "ddp", [dict(training, cpu_quota=dict(before=100, after=105)), *ranks]),
            ("T3", "tp", [dict(training, schedule="tp", members=[0, 1]), *ranks]),
            ("T4", "sglang", [dict(kind="metadata", engine_version="v"),
                              dict(kind="client", request_id="one", arrival_ns=25, first_ns=30, last_ns=50,
                                   tokens=4, input_tokens=16),
                              dict(kind="engine", request_id="one", phase="prefill")]),
            ("T5", "3fs", [dict(kind="metadata", required_acks=1, commit_ns=65, consumed_ns=72),
                            dict(kind="target", io_id="wire-9", target="node", attempt=1, ack_ns=58)])]
        for family, profile, rows in cases:
            with self.subTest(family=family):
                self.binding.update(family=family, profile=profile, replay_digest="a" * 64)
                self.rows["monitor"] = [self.rows["monitor"][0], self.rows["monitor"][-1]]
                self.rows.update(workload=rows, diagnosis=[])
                self.write()
                ref = self.observe(True)
                trial = dict(self.trial, case="control", family=family, profile=profile, delay_ms=0)
                result = dict(start_ns=10, completion_ns=2000000, restored_ns=2000010,
                              observations=dict(operation_id="wire-9", replay_digest="a" * 64), injected=[])
                self.assertEqual(verdict(trial, result, ref), "REFERENCE_MATCH")
                if family == "T2":
                    self.assertEqual(ref["cpu_quota_delta"], 5)

    def test_fail_closed_on_incomplete_or_untrusted_streams(self):
        for issue in ("gap", "mixed", "shared", "reset", "spoof", "missing", "permissions", "link", "contradiction"):
            with self.subTest(issue=issue):
                self.write()
                file = self.path("workload")
                data = json.loads(file.read_text())
                if issue == "gap":
                    data["records"][0]["sequence"] = 2
                if issue == "mixed":
                    data["attempt"] = "c" * 32
                if issue == "shared":
                    data["source"] = "diagnosis"
                if issue == "reset":
                    data["dropped"] = 1
                if issue == "spoof":
                    data["confirmed_stages"] = ["slow_consumer"]
                if issue == "missing":
                    data["records"].pop()
                if issue == "contradiction":
                    data["records"][1]["node"] = "three"
                file.write_text(json.dumps(data))
                if issue == "permissions":
                    file.chmod(0o666)
                if issue == "link":
                    target = self.root / "source"
                    file.rename(target)
                    file.symlink_to(target)
                self.observe()
                file.unlink()
