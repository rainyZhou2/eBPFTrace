"""Regression checks for paired outcomes and archived evidence."""

import gzip
import json
import unittest
from unittest.mock import patch
from business import (
    difference,
    overlap,
    rank_groups,
    summarize,
    training_report,
    verify_stream,
    verify_training_events,
)


class NoiseControlTests(unittest.TestCase):
    @staticmethod
    def capture(host):
        files = {"0/torch.trace.json.gz": b""}
        for rank in range(host * 8, host * 8 + 8):
            rows = [
                dict(
                    uuid=str(rank), rank=rank, pair=i, traced=False, second_control=arm,
                    ddp=dict(elapsed=300, steps=[2] * 100, checksum=1),
                    reduce=dict(elapsed=300, steps=[2] * 100, checksum=2),
                    session_ns=610, close_ns=2,
                )
                for i in range(12) for arm in (i % 2 == 0, i % 2 != 0)
            ]
            files[f"{rank}/windows.jsonl"] = b"\n".join(json.dumps(row).encode() for row in rows)
        return files

    def test_controls_are_never_scored_as_collection(self):
        with patch("business.archive", side_effect=[self.capture(0), self.capture(1)]), patch(
            "business.overlap", return_value={}
        ):
            report = training_report("noise", None, 100, None, noise_control=True)
        self.assertEqual(report["mode"], "uninstrumented_noise_control")
        self.assertNotIn("status", report["measurements"]["ddp"]["loss"])
        self.assertNotIn("combined_capture_session", report)
        with patch("business.archive", return_value=self.capture(0)), patch("business.overlap"):
            with self.assertRaisesRegex(ValueError, "bad paired order"):
                rank_groups("noise", "traced")

    def test_controls_reject_captured_data_and_native_library(self):
        files = self.capture(0)
        files["0/arm-1/events.jsonl"] = b""
        with patch("business.archive", return_value=files):
            with self.assertRaisesRegex(ValueError, "capture evidence"):
                rank_groups("noise", "second_control")
        with self.assertRaisesRegex(ValueError, "no library"):
            training_report("noise", "f" * 64, 100, None, noise_control=True)


class TrainingWindowTests(unittest.TestCase):
    def setUp(self):
        self.window = dict(rank=0, pair=0, begin=1, end=10, evidence={"events": 3})
        common = dict(
            run_key="arm-0",
            rank=0,
            world_size=16,
            global_step="0",
            microbatch="0",
            pipeline_stage=0,
            step_contract="ALL",
            parallel_group="world",
            parallel_mode="DDP",
            result="SATISFIED",
            rank_set_digest="4939a292c2f5164ddcf27a07ddc7ef96928baa3e8967453a7294a9ecebf0a5c3",
            unit_key="f9fa2de90e13a8d89b52824559815fb2e6e647b7caa320d3d21ad314681b59fe",
        )
        self.events = [
            dict(
                provider="etrace-workload",
                stamp=dict(raw_ns="2"),
                workload_phase=dict(common, phase="STEP", end=dict(raw_ns="4")),
            ),
            dict(
                provider="etrace-pytorch",
                stamp=dict(raw_ns=2),
                observation=dict(kind="STEP", end=dict(raw_ns=4)),
            ),
            dict(
                provider="etrace-workload",
                stamp=dict(raw_ns="5"),
                workload_phase=dict(common, phase="COLLECTIVE", end=dict(raw_ns="8")),
            ),
        ]
        for index, event in enumerate(self.events):
            event.update(
                job_id="arm-0",
                id=dict(source_instance=event["provider"], sequence=1 + index // 2),
            )
        self.receipts = [
            dict(source=name, closed=True, sent=count, last=count, dropped=0)
            for name, count in [("etrace-workload", 2), ("etrace-pytorch", 1)]
        ]

    def check_window(self):
        files = {
            f"r/{name}.jsonl": b"\n".join(json.dumps(row).encode() for row in records)
            for name, records in [("events", self.events), ("receipts", self.receipts)]
        }
        verify_training_events(files, "r/", self.window, 1)

    def test_reported_step_times_must_enclose_measured_phases(self):
        self.window.update(ddp=dict(steps=[2],elapsed=2),reduce=dict(steps=[3],elapsed=3))
        self.check_window()
        for key in ("ddp","reduce"):
            current = self.window[key]
            for short in (dict(steps=[1],elapsed=3),dict(steps=[3],elapsed=1)):
                self.window[key]=short
                with self.subTest(key=key),self.assertRaisesRegex(ValueError,"timing"):
                    self.check_window()
            self.window[key]=current

    def test_matching_evidence(self):
        self.check_window()

    def test_foreign_or_duplicate_phase(self):
        phase = self.events[-1]["workload_phase"]
        for field, value in [
            ("unit_key", "a" * 64),
            ("parallel_group", "subgroup"),
            ("rank", 1),
            ("rank_set_digest", "0" * 64),
            ("phase", "STEP"),
            ("microbatch", "1"),
            ("result", "ERROR"),
            ("run_key", "arm-1"),
        ]:
            with self.subTest(field=field):
                original = phase[field]
                phase[field] = value
                with self.assertRaises(ValueError):
                    self.check_window()
                phase[field] = original

    def test_conflicting_latency(self):
        self.events[1]["observation"]["end"]["raw_ns"] = 5
        with self.assertRaisesRegex(ValueError, "step latency"):
            self.check_window()

    def test_out_of_order(self):
        self.events[2]["stamp"]["raw_ns"] = 3
        with self.assertRaisesRegex(ValueError, "overlapping"):
            self.check_window()

    def test_partial_delivery(self):
        self.receipts[0]["dropped"] = 1
        with self.assertRaises(ValueError):
            self.check_window()


class PairedTests(unittest.TestCase):
    def test_units_and_direction(self):
        r = difference("ddp", 0, False, (900, 300), (1000, 360))
        self.assertAlmostEqual(r["loss"], 10)
        self.assertAlmostEqual(r["mean"], 100 / 9)
        self.assertAlmostEqual(r["p99"], 20)

    def test_checkpoint_requires_a_gain(self):
        samples = [
            difference("checkpoint", n, n % 2 == 1, (1000, 360), (1001, 360))
            for n in range(12)
        ]
        self.assertEqual(summarize(samples)["loss"]["status"], "FAIL")

    def test_kernel_intersection_union(self):
        events = [
            dict(cat="kernel", name=k, ts=t, dur=d)
            for k, t, d in [
                ("ncclDevKernel", 0, 8),
                ("ncclKernel", 4, 9),
                ("gemm", 2, 7),
                ("add", 7, 8),
            ]
        ]
        trace = gzip.compress(json.dumps(dict(traceEvents=events)).encode())
        self.assertEqual(overlap(trace)["overlap_us"], 11)

    def test_unknown_coverage_cannot_pass(self):
        files = {
            "events.jsonl": b'{"id":{"source_instance":"a","sequence":1}}\n',
            "receipts.jsonl": b"",
        }
        with self.assertRaises(ValueError):
            verify_stream(files, "", 1)

    def test_event_gap_despite_correct_sequence(self):
        files = {
            "events.jsonl": b'{"id":{"source_instance":"a","sequence":1},"gap":{}}\n',
            "receipts.jsonl": b'{"source":"a","closed":true,"sent":1,"last":1,"dropped":0}\n',
        }
        with self.assertRaises(ValueError):
            verify_stream(files, "", 1)


if __name__ == "__main__":
    unittest.main()
