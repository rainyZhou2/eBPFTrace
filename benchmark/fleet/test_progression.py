# SPDX-License-Identifier: Apache-2.0
from pathlib import Path
import tempfile
import unittest

from progression import FLEET_STEPS, JOB_STEPS, assess, replay
from assurance import save
from test_production_review import trial


def passed(i):
    return dict(status="PASS", start_ns=10 * i, reviewed_ns=10 * i + 9, expires_ns=10**20)


class Progression(unittest.TestCase):
    def test_both_sizes_and_no_jump(self):
        records = {key: passed(i) for i, key in enumerate(FLEET_STEPS)}
        records.update({key: passed(i) for i, key in enumerate(JOB_STEPS)})
        records["combined"] = passed(10)
        report = assess(records)
        self.assertTrue(report["combined_verified"])
        self.assertEqual(report["status"], "PASS")
        self.assertFalse(report["release_eligible"])
        del records["F1-100"]
        report = assess(records)
        self.assertEqual((report["fleet"], report["job"]), ("F0", "G5"))
        self.assertFalse(report["combined_verified"])
        self.assertEqual(report["status"], "MISSING")
        self.assertIn("F1-100", report["missing"])
        records["F1-100"] = dict(status="FAIL")
        self.assertEqual(assess(records)["status"], "FAIL")

    def test_approval_precedes_promotion_and_combined_trial(self):
        records = {key: passed(i) for i, key in enumerate(FLEET_STEPS)}
        records.update({key: passed(i) for i, key in enumerate(JOB_STEPS)})
        records["combined"] = passed(6)
        report = assess(records)
        self.assertEqual(report["status"], "FAIL")
        self.assertFalse(report["combined_verified"])
        records["G4"]["expires_ns"] = 1
        self.assertEqual(assess(records)["job"], "G3")
        records["G2"]["start_ns"] = records["G1"]["start_ns"]
        self.assertEqual(assess(records)["job"], "G1")

    def test_reruns_evidence_checks_and_binds_version_size_and_mode(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            folder = root / "F0-1"
            folder.mkdir()
            _, _, _, pin = trial(folder)
            index = dict(
                schema="etrace.progression/v1",
                commit="a" * 40,
                binary_digest="a" * 64,
                mode="local",
                approvals={"F0-1": pin},
            )

            def run(filename):
                path = root / filename
                return replay(root, path, save(path, index))

            report = run("index")
            self.assertEqual(report["status"], "MISSING")
            self.assertIsNone(report["fleet"])
            self.assertEqual(report["attempts"]["F0-1"]["status"], "PASS")
            index["mode"] = "remote"
            with self.assertRaisesRegex(ValueError, "scope"):
                run("mixed")
            index["mode"] = "local"
            index["commit"] = "c" * 40
            with self.assertRaisesRegex(ValueError, "scope"):
                run("changed")
            index["commit"] = "a" * 40
            incident = folder / "trial" / "incident.etrace"
            incident.chmod(0o600)
            incident.write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "incident"):
                run("altered")
