"""Regression checks for paired outcomes and archived evidence."""

import gzip
import json
import unittest
from business import difference, overlap, summarize, verify_stream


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
