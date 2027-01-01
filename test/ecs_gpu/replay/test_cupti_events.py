# SPDX-License-Identifier: Apache-2.0
import unittest
from pathlib import Path

from cupti_events import capture_cupti, select_targets


def event(ns, **payload):
    return dict(
        id=dict(source_instance="device", sequence=str(ns)),
        stamp=dict(raw_ns=ns, normalized_ns=ns, calibration_epoch=1, domain="unix"),
        **payload,
    )


class CuptiReplay(unittest.TestCase):
    def setUp(self):
        self.kernel = event(8, activity=dict(activity_kind="cuda_kernel"))
        self.gate = event(7, synchronization=dict(action="CUDA_EVENT_GATE"))
        self.step = dict(start_ns=5, end_ns=10)

    def test_selects_original_targets_within_one_step(self):
        warmup = event(2, activity=self.kernel["activity"])
        rows = [warmup, self.gate, event(9, activity=dict(activity_kind="cuda_memcpy")), self.kernel]
        self.assertEqual(
            select_targets(rows, self.step),
            [(("cuda_kernel", 8), self.kernel), (("cuda_event_gate", 7), self.gate)],
        )

    def test_rejects_missing_or_ambiguous_target(self):
        for events in ([self.gate], [self.kernel], [self.gate, self.kernel, self.kernel]):
            with self.assertRaises(ValueError):
                select_targets(events, self.step)

    def test_rejects_untrusted_archives_and_wrong_scope(self):
        for stem, job in (("../bad-0", "gpuab"), ("test-2", "gpuab"), ("test-0", "other")):
            with self.assertRaisesRegex(ValueError, "archive or job"):
                capture_cupti(Path("."), stem, job)
