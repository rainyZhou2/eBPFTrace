# SPDX-License-Identifier: Apache-2.0
"""Regression tests for two-host training restart evidence and throughput gates."""

import json
import unittest
from unittest.mock import patch

from business import rows
import training_stability as audit


def jsonl(items):
    return b"\n".join(json.dumps(item).encode() for item in items)


def host_files(host, *, launch="a", reuse=True):
    files = {"counters/hca-before.json": json.dumps(dict(host=host))}
    for local in range(8):
        rank = local + (8 if host == "second" else 0)
        cpu = 4 * local
        pid = 200 + local if reuse else None
        if reuse:
            files[f"{rank}/receiver.json"] = json.dumps(dict(pid=pid, windows=12, startup_ns=2, shutdown_ns=3))
        windows = []
        for pair in range(12):
            for traced in (pair % 2 == 0, pair % 2 != 0):
                window = dict(
                    pair=pair,
                    traced=traced,
                    pid=100 + local,
                    uuid=f"gpu-{rank}",
                    worker_cpus=[cpu],
                    capture_cpus=[cpu + 1, cpu + 2],
                    cpus=[cpu + 3],
                )
                if reuse:
                    window["collector_pid"] = pid if traced else None
                windows.append(window)
            arm = f"arm-{pair}"
            prefix = f"{rank}/{arm}/"
            receipts, events = [], []
            for provider, count in (("etrace-workload", 2), ("etrace-pytorch", 1)):
                source = f"{launch}-{rank}-{pair}-{provider}"
                for closed, sent in ((False, 0), (True, count)):
                    receipts.append(
                        dict(
                            provider=provider,
                            host=host,
                            job=arm,
                            source=source,
                            pulse=2 if closed else 1,
                            first=int(closed),
                            last=sent,
                            watermark=sent,
                            sent=sent,
                            dropped=0,
                            closed=closed,
                        )
                    )
                events.extend(
                    dict(
                        provider=provider,
                        host_id=host,
                        id=dict(source_instance=source, sequence=i),
                    )
                    for i in range(1, count + 1)
                )
            files[prefix + "receipts.jsonl"] = jsonl(receipts)
            files[prefix + "events.jsonl"] = jsonl(events)
        files[f"{rank}/windows.jsonl"] = jsonl(windows)
    return files


class PlacementTests(unittest.TestCase):
    def setUp(self):
        self.files = host_files("first")
        self.windows = rows(self.files["0/windows.jsonl"])

    def prove(self, *, reuse=True):
        archives = (self.files, host_files("second", reuse=reuse))
        with patch.object(audit, "archive", side_effect=archives):
            report = {"job": "run"}
            audit.placement_proof(report, set())
        return report

    def test_receiver_and_cpu_ids_are_local_to_host(self):
        self.assertEqual(len(self.prove()["receivers"]), 16)
        self.files = host_files("first", reuse=False)
        self.assertNotIn("receivers", self.prove(reuse=False))

    def test_mixed_receiver_modes(self):
        with self.assertRaisesRegex(ValueError, "mixed receiver"):
            self.prove(reuse=False)

    def test_missing_or_invalid_lifecycle(self):
        original = json.loads(self.files.pop("0/receiver.json"))
        with self.assertRaisesRegex(ValueError, "missing receiver"):
            audit.receiver_lifecycle(self.files, 0, self.windows)
        for key, value in (("windows", 11), ("startup_ns", 0), ("shutdown_ns", True), ("pid", 201)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.files["0/receiver.json"] = json.dumps({**original, key: value})
                audit.receiver_lifecycle(self.files, 0, self.windows)

    def test_baseline_cannot_report_a_receiver(self):
        self.windows[1]["collector_pid"] = 200
        with self.assertRaisesRegex(ValueError, "wrong receiver"):
            audit.receiver_lifecycle(self.files, 0, self.windows)

    def test_receiver_cannot_be_another_worker_or_receiver(self):
        for pid in (101, 201):
            info = json.loads(self.files["0/receiver.json"])
            info["pid"] = pid
            self.files["0/receiver.json"] = json.dumps(info)
            for window in self.windows:
                if window["traced"]:
                    window["collector_pid"] = pid
            self.files["0/windows.jsonl"] = jsonl(self.windows)
            with self.subTest(pid=pid), self.assertRaisesRegex(ValueError, "shared process"):
                self.prove()

    def test_cpu_drift_and_collisions(self):
        self.windows[-1]["cpus"] = [32]
        self.files["0/windows.jsonl"] = jsonl(self.windows)
        with self.assertRaisesRegex(ValueError, "placement changed"):
            self.prove()
        for window in self.windows:
            window["cpus"] = [4]
        self.files["0/windows.jsonl"] = jsonl(self.windows)
        with self.assertRaisesRegex(ValueError, "shared or invalid CPU"):
            self.prove()

    def test_cross_launch_stream_reuse(self):
        seen = set()
        audit.check_rank(self.files, 0, {"first"}, seen)
        audit.check_rank(host_files("first", launch="b"), 0, {"first"}, seen)
        self.assertEqual(len(seen), 48)
        with self.assertRaisesRegex(ValueError, "repeated training stream"):
            audit.check_rank(self.files, 0, {"first"}, seen)

    def test_lost_open_receipt_or_reordered_events(self):
        for name in ("events", "receipts"):
            key = f"0/arm-0/{name}.jsonl"
            records = rows(self.files[key])
            altered = records[1:] if name == "receipts" else records[::-1]
            with self.subTest(name=name), self.assertRaises(ValueError):
                audit.check_rank({**self.files, key: jsonl(altered)}, 0, {"first"}, set())

    def test_receipt_scope_and_progress(self):
        key = "0/arm-0/receipts.jsonl"
        for field, value in (
            ("host", "second"),
            ("job", "arm-1"),
            ("source", ""),
            ("pulse", 3),
            ("watermark", 1),
            ("dropped", 1),
        ):
            records = rows(self.files[key])
            records[1][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                audit.check_arm({**self.files, key: jsonl(records)}, 0, 0, {"first"}, set())


class RestartOrderTests(unittest.TestCase):
    def test_plan_rebalances_cold_starts_and_preserves_legacy_order(self):
        from paired_plan import schedule
        import random

        legacy = [(True, False), (False, True)] * 6
        random.Random(3778).shuffle(legacy)
        self.assertEqual(schedule(), legacy)
        plans = [schedule(847, index) for index in range(4)]
        self.assertEqual(len(set(map(tuple, plans))), 4)
        self.assertEqual(sum(p[0][0] for p in plans), 2)
        for i, order in enumerate(plans):
            self.assertEqual(order.count((True, False)), 6)
            self.assertEqual(order.count((False, True)), 6)
            self.assertEqual(order, schedule(847, i))
        for seed, index in [(True, 0), (2**64, 0), (-1, 0), (5, 4), (5, None), (None, 0)]:
            with self.assertRaises(ValueError):
                schedule(seed, index)

    def test_rejects_unplanned_restart_order_or_silent_legacy_fallback(self):
        from paired_plan import schedule, check_schedule

        windows = [
            dict(pair=i, traced=arm, restart=1, schedule_seed=99)
            for i, order in enumerate(schedule(99, 1)) for arm in order
        ]
        check_schedule(windows, 99, 1)
        noise = [dict(**{k: v for k, v in w.items() if k != "traced"},
                      traced=False, second_control=w["traced"]) for w in windows]
        check_schedule(noise, 99, 1, "second_control")
        for seed, restart in [(99, 2), (None, None), (98, 1)]:
            with self.assertRaises(ValueError):
                check_schedule(windows, seed, restart)
        windows[0], windows[1] = windows[1], windows[0]
        with self.assertRaises(ValueError):
            check_schedule(windows, 99, 1)

    def test_receiver_worker_cannot_change_between_measured_windows(self):
        files = host_files("first")
        windows = rows(files["0/windows.jsonl"])
        windows[-1]["pid"] += 42
        files["0/windows.jsonl"] = jsonl(windows)
        with self.assertRaisesRegex(ValueError, "worker"):
            audit.check_rank(files, 0, {"first"}, set())


class StabilityTests(unittest.TestCase):
    def test_repeated_job(self):
        with self.assertRaisesRegex(ValueError, "four distinct"):
            audit.review(["a", "b", "c", "a"], "a" * 64, 500, ["p:1"])

    def test_incomplete_launch(self):
        with self.assertRaisesRegex(ValueError, "incomplete restart"):
            audit.clustered_interval([[0] * 12] * 3 + [[0] * 11])

    def test_single_failing_restart_cannot_be_hidden_by_pooling(self):
        reports = [
            dict(
                pairs=[dict(case="ddp", loss=loss, mean=loss, p99=5)] * 12,
                measurements={"ddp": {"loss": {"high": loss}}},
            )
            for loss in (0, 0, 0, 1.1)
        ]
        result = audit.comparison(reports, "ddp")
        self.assertLess(result["pooled"]["loss"]["high"], 1)
        self.assertLess(result["clustered"]["loss"]["high"], 1)
        self.assertFalse(result["stable"])

    def test_threshold_is_inclusive_and_tail_is_reported_separately(self):
        report = dict(
            pairs=[dict(case="reduce", loss=1, mean=1.01, p99=9)] * 12,
            measurements={"reduce": {"loss": {"high": 1}}},
        )
        result = audit.comparison([report] * 4, "reduce")
        self.assertTrue(result["stable"])
        self.assertEqual(result["clustered"]["p99"]["high"], 9)


if __name__ == "__main__":
    unittest.main()
