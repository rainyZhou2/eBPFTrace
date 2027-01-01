# SPDX-License-Identifier: Apache-2.0
from pathlib import Path
import socket
import tempfile
import time
from types import SimpleNamespace
import unittest

from facts import audit, capture
from workload import Request, describe, observe, percentiles


class InferenceTest(unittest.TestCase):
    def setUp(self):
        self.output = SimpleNamespace(
            num_scheduled_tokens={"a": 1, "b": 1},
            total_num_scheduled_tokens=2,
            scheduled_spec_decode_tokens={},
            scheduled_new_reqs=[SimpleNamespace(req_id="a", num_computed_tokens=0)],
            scheduled_cached_reqs=SimpleNamespace(req_ids=["b"], num_computed_tokens=[32]),
        )

    def test_single_token_prefill_and_cached_decode_need_offsets(self):
        self.assertEqual(describe(self.output, {"a": 1, "b": 32})["phase"], "MIXED")
        self.assertEqual(describe(self.output, {"a": 1, "b": 33})["phase"], "PREFILL")
        self.output.total_num_scheduled_tokens = 3
        with self.assertRaises(ValueError):
            describe(self.output, {"a": 1, "b": 32})

    def test_unknown_or_duplicate_member_rejected(self):
        with self.assertRaises(ValueError):
            describe(self.output, {"b": 32})
        self.output.scheduled_cached_reqs.req_ids = ["a"]
        with self.assertRaises(ValueError):
            describe(self.output, {"a": 1, "b": 32})

    def test_scheduler_restored_after_failure(self):
        output = self.output

        class Scheduler:
            def schedule(self):
                return output

        scheduler = Scheduler()
        with self.assertRaises(ValueError):
            with observe(scheduler, {}):
                scheduler.schedule()
        self.assertNotIn("schedule", vars(scheduler))
        self.assertIs(scheduler.schedule(), output)

    def test_distributions(self):
        req = Request(32, 3, 1000, None, 1100, [1300, 1700, 1800])
        row = req.metrics()
        self.assertEqual((row["ttft_ns"], row["tpot_ns"], row["itl_ns"]), (300, 250, [400, 100]))
        self.assertEqual(percentiles(row["itl_ns"]), {"p50": 100, "p95": 400, "p99": 400})
        req.times[-1] = 1400
        with self.assertRaises(ValueError):
            req.metrics()

    @unittest.skipUnless(hasattr(socket, "SCM_CREDENTIALS"), "requires Linux UDS credentials")
    def test_real_etrace_delivery_and_loss_audit(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            now = time.time_ns()
            with capture(out, "0.10.1", now, 1000) as (cb, counts):
                handle = cb.request("x", now)
                cb.batch([handle], "PREFILL", now + 100, now + 200, batch_id="b", generation=1)
                cb.output(handle, now + 300, token_index=0, batch_id="b", generation=1)
                cb.finish(handle, now + 400)
            self.assertFalse(any(counts.values()))
            self.assertTrue(audit(out)["complete"])
            stream = out / "events.jsonl"
            stream.write_bytes(b"".join(stream.read_bytes().splitlines(keepends=True)[1:]))
            self.assertFalse(audit(out)["complete"])


if __name__ == "__main__":
    unittest.main()
