# SPDX-License-Identifier: Apache-2.0
import os
import unittest
from unittest.mock import patch

from gpu import stress_steps
from metrics import verify_contention


class ContentionLifetime(unittest.TestCase):
    def test_pipe_controls_background_after_old_limit(self):
        reader, writer = os.pipe()
        with os.fdopen(reader, "rb") as source:
            steps = stress_steps(source)
            with os.fdopen(writer, "wb"):
                for i in range(400):
                    self.assertEqual(next(steps), i)
            with self.assertRaises(StopIteration):
                next(steps)

    def test_missing_stop_is_bounded(self):
        reader, writer = os.pipe()
        with os.fdopen(reader, "rb") as source, os.fdopen(writer, "wb"):
            with patch("gpu.time.monotonic", side_effect=(0, 26)), self.assertRaises(TimeoutError):
                next(stress_steps(source))

    def test_alive_process_does_not_prove_workload_coverage(self):
        trial = [dict(start_ns=8, end_ns=20)]
        rows = [
            dict(mode="stress", i=0, start_ns=5, end_ns=14),
            dict(mode="stress", i=1, start_ns=15, end_ns=24),
        ]
        verify_contention(rows, trial)
        for invalid in ([], rows[:1], rows[1:], rows + rows):
            with self.assertRaises(ValueError):
                verify_contention(invalid, trial)
