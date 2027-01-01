# SPDX-License-Identifier: Apache-2.0
import base64
import io
from pathlib import Path
import tempfile
import tarfile
import unittest

from attribution import (
    api_audit,
    archive,
    compare_windows,
    detector,
    prediction,
    rca,
    receipt_audit,
    score,
    token,
    window,
)


class AttributionTest(unittest.TestCase):
    def test_report_does_not_claim_success_when_new_conflicts_appear(self):
        result = rca(
            dict(
                jobs={},
                queries={},
                fault=dict(fault=dict(rank=15), exit_code=42, unresolved_at_snapshot=0),
                replay_comparison=dict(
                    status="FAIL", midpoint_only_removed=[], remaining=[], additional=["AllReduce-2"]
                ),
            )
        )
        self.assertIn("FAIL", result)
        self.assertIn("AllReduce-2", result)
        self.assertNotIn("PASS", result)

    def test_replay_rejects_changed_target_or_removed_interval_conflict(self):
        case = dict(
            operation="AllReduce",
            sequence=2,
            target_ref="source#1",
            window_ns=[-300, 300],
            target_rank=2,
            truth=[0],
            latest=[0],
            reasons=["clock_order_conflict"],
            bound_margin_ns=1,
            same_host_proxy_midpoint_margin_ns=30,
        )
        baseline = dict(cases=[case], conflict_midpoint_only=1)
        with self.assertRaises(ValueError):
            compare_windows(baseline, dict(cases=[dict(case, reasons=[])]))
        case["bound_margin_ns"] = -1
        with self.assertRaises(ValueError):
            compare_windows(baseline, dict(cases=[dict(case, target_ref="source#2", reasons=[])]))
        self.assertEqual(compare_windows(baseline, dict(cases=[dict(case, reasons=[])]))["status"], "PASS")

    def test_unlabeled_detector_requires_disjoint_intervals(self):
        rows = [dict(rank=i, ready_ns=50, ready_error_ns=20) for i in range(16)]
        rows[0].update(ready_ns=90)
        self.assertEqual(detector(rows, "ready"), [])
        rows[0].update(ready_ns=91)
        self.assertEqual(detector(rows, "ready"), [0])
        rows[3]["ready_ns"] = None
        self.assertIsNone(detector(rows, "ready"))

    def test_unknown_not_true_negative(self):
        rates = score([([], None), ([2], None)])
        self.assertEqual(rates["tn"], 0)
        self.assertIsNone(rates["precision"])
        self.assertIsNone(rates["false_negative_rate"])
        mixed = score([([2, 3], [2, 4])])
        self.assertEqual((mixed["tp"], mixed["fp"], mixed["fn"], mixed["tn"]), (1, 1, 1, 13))

    def test_query_latest_is_not_a_cause(self):
        ev = dict(source_instance="a", sequence="1")
        report = dict(root_candidates=[], ranked_causes=[], aggregate_nodes=[dict(latest_ranks=[8])])
        group = [dict(rank=8, ready_ref="a#1", arrival_ref="b#2", done_ref="c#3", linked_activity_ref=None)]
        self.assertIsNone(prediction(report, group))
        report["ranked_causes"] = [dict(event=ev, grade="OBSERVED")]
        report["root_candidates"] = [ev]
        self.assertIsNone(prediction(report, group))
        report["ranked_causes"][0]["grade"] = "SEMANTIC"
        self.assertEqual(prediction(report, group), [8])
        self.assertIsNone(prediction(report, []))

    def test_missing_data_and_midpoint_inversion_are_distinct(self):
        target = dict(
            host=0, rank=0, ready_ns=101, ready_error_ns=1, done_ns=200, done_error_ns=60, kernel_end_ns=240
        )
        peer = dict(host=0, rank=1, ready_ns=240, ready_error_ns=30)
        item = window([target, peer], target, 0, 250)
        self.assertEqual(item["ready_bounds_clipped"], [1])
        self.assertFalse(item["ready_outside"])
        self.assertGreater(item["same_host_proxy_midpoint_margin_ns"], 0)
        self.assertLess(item["bound_margin_ns"], 0)
        peer["ready_ns"] = 300
        item = window([target, peer], target, 0, 250)
        self.assertEqual(item["ready_outside"], [1])
        self.assertGreater(item["bound_margin_ns"], 0)

    def test_sequence_duplicates_cannot_replace_missing_records(self):
        events = [dict(id=dict(source_instance="a", sequence=1))] * 2
        terminal = dict(source="a", last=2, dropped=0, sent=2, closed=True)
        self.assertEqual(receipt_audit(events, [terminal])["receipt_mismatches"], 1)
        with self.assertRaises(ValueError):
            receipt_audit(events, [terminal, terminal])

    def test_duplicate_tokens_are_unknown(self):
        ref = dict(kind="cuda_external", generation=1, scope="h", opaque_id="MQ==")
        record = dict(host_id="h", resources=[ref])
        self.assertTrue(token(record))
        record["resources"].append(ref)
        self.assertIsNone(token(record))

    def test_error_pair_must_be_on_one_thread_and_in_order(self):
        def api(n, tid, code):
            return dict(
                activity=dict(activity_kind="cuda_api_error", correlation_id=n),
                actor=tid,
                stamp=dict(raw_ns=n),
                resources=[dict(kind="cuda_api_result", opaque_id=base64.b64encode(code.encode()).decode())],
            )

        events = [
            api(5, 1, "runtime:15:209"),
            api(6, 2, "runtime:10:209"),
            dict(collective={}, stamp=dict(raw_ns=20)),
        ]
        self.assertEqual(api_audit(events)[1], 0)
        events[1]["actor"] = 1
        self.assertEqual(api_audit(events)[1], 1)

    def test_modified_input_cannot_be_scored(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "old16-0.sha256").write_text("0" * 64 + "  old16/clock\n")
            with tarfile.open(root / "old16-0.tgz", "w:gz") as out:
                meta = tarfile.TarInfo("old16/clock")
                meta.size = 1
                out.addfile(meta, io.BytesIO(b"x"))
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                archive(root, "old16", 0)


if __name__ == "__main__":
    unittest.main()
