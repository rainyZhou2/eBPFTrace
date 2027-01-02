# SPDX-License-Identifier: Apache-2.0
import unittest

from local_replay import check_report, summarize


class ReplayAudit(unittest.TestCase):
    def test_requires_full_ownership_and_delivery(self):
        target = dict(source_instance="rank", sequence=1)
        coverage = dict(
            accepted_events=1375,
            rejected_events=0,
            conflicting_ids=0,
            duplicate_events=0,
            sources_with_gaps=0,
        )
        report = dict(
            status="PARTIAL",
            target=dict(source_instance="rank", sequence="1"),
            coverage=coverage,
            peer_gpu_impact_ns=None,
            critical_path_delay_ns=None,
        )
        check_report(report, target, 1375)
        for key in coverage:
            with self.subTest(key=key), self.assertRaises(ValueError):
                check_report(dict(report, coverage=dict(coverage, **{key: 1})), target, 1375)
        for key, value in (
            ("status", "QUEUED"),
            ("target", target),
            ("peer_gpu_impact_ns", 23),
            ("critical_path_delay_ns", 0),
        ):
            with self.subTest(key=key), self.assertRaises(ValueError):
                check_report(dict(report, **{key: value}), target, 1375)

    def test_waiting_recovery_and_steady_windows_are_distinct(self):
        rows = [
            dict(path=f"diag-{i}", wave=i // 2, start_ns=100 * i, visible_ns=100 * i + i + 1)
            for i in range(6)
        ]
        report = summarize(rows, 3, 2)
        self.assertEqual(report["steady"]["p99_ns"], 6)
        self.assertEqual(report["steady"]["p50_ns"], 4)
        self.assertEqual(report["recovery"]["p99_ns"], 2)
        self.assertFalse(report["production_accepted"])
        for bad in [
            rows[:-1],
            rows[:-1] + [rows[-2]],
            rows[:-1] + [dict(rows[-1], wave=1)],
            rows[:-1] + [dict(rows[-1], visible_ns=17)],
        ]:
            with self.assertRaises(ValueError):
                summarize(bad, 3, 2)
