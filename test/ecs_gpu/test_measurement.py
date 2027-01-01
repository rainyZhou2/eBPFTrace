# SPDX-License-Identifier: Apache-2.0
import base64
import json
import sys
import unittest

from metrics import verify_gpu_steps, verify_timing_profile
from placement import assigned, layout


class PlacementTests(unittest.TestCase):
    def setUp(self):
        self.rows = [list(range(n * 7, n * 7 + 7)) for n in range(8)]
        self.allowed = set(range(56))

    def test_disjoint_layout(self):
        rank = layout(json.dumps(self.rows), self.allowed)[3]
        self.assertEqual(rank.main, 27)
        self.assertEqual(rank.workers, (21, 22, 23, 24))
        self.assertEqual(rank.capture, (25, 26))

    def test_invalid_cpu_or_cross_rank_overlap(self):
        for cpu in [False, -1, 56, 7, 1]:
            with self.subTest(cpu=cpu):
                self.rows[0][0] = cpu
                with self.assertRaises(ValueError):
                    layout(json.dumps(self.rows), self.allowed)

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux thread affinity")
    def test_affinity_restored_after_error(self):
        import os

        original = os.sched_getaffinity(0)
        with self.assertRaisesRegex(RuntimeError, "interrupted"):
            with assigned({min(original)}):
                self.assertEqual(os.sched_getaffinity(0), {min(original)})
                raise RuntimeError("interrupted")
        self.assertEqual(os.sched_getaffinity(0), original)


def operation(start, kind):
    def resource(label, value):
        return dict(
            kind="cuda_memcpy_" + label,
            opaque_id=base64.b64encode(value.encode()).decode(),
        )

    copy = kind != "cuda_kernel"
    return dict(
        stamp=dict(raw_ns=start),
        activity=dict(
            activity_kind="cuda_memcpy" if copy else kind, end=dict(raw_ns=start + 1)
        ),
        resources=[resource("bytes", str(16 << 20)), resource("kind", kind)]
        if copy
        else [],
    )


class GPUWindowTests(unittest.TestCase):
    def setUp(self):
        self.samples = [dict(start_ns=n, end_ns=n + 9) for n in (10, 20)]
        self.events = [
            operation(n + i * 2, kind)
            for n in (10, 20)
            for i, kind in enumerate(("H2D", "D2D", "cuda_kernel", "D2H"))
        ]

    def test_unordered_trace(self):
        verify_gpu_steps(list(reversed(self.events)), self.samples)

    def test_duplicate_does_not_mask_missing_kernel(self):
        self.events[6] = self.events[2]
        with self.assertRaises(ValueError):
            verify_gpu_steps(self.events, self.samples)

    def test_copy_beyond_synchronization(self):
        self.events[3]["activity"]["end"]["raw_ns"] = 20
        with self.assertRaises(ValueError):
            verify_gpu_steps(self.events, self.samples)

    def test_short_copy(self):
        self.events[0]["resources"][0]["opaque_id"] = "NA=="
        with self.assertRaises(ValueError):
            verify_gpu_steps(self.events, self.samples)

    def test_device_timing_requires_identity_and_disallows_causality(self):
        def resource(kind, value):
            return dict(kind=kind, generation=1, opaque_id=base64.b64encode(value.encode()).decode())

        identity = dict(host="node", device="physical")
        event = operation(1, "cuda_kernel")
        event.update(
            provider="etrace-cupti",
            actor={"kind": "cuda_timing_stream"},
            host_id="node",
            resources=[resource("cuda_capture_mode", "timing_v1"), resource("gpu", "physical")],
        )
        verify_timing_profile([event], identity)
        with self.assertRaises(ValueError):
            verify_timing_profile([event], dict(identity, device="foreign"))
        event["activity"]["predecessors_complete"] = True
        with self.assertRaises(ValueError):
            verify_timing_profile([event], identity)
        event["activity"].pop("predecessors_complete")
        event["resources"].append(resource("cuda_command", "unobserved"))
        with self.assertRaises(ValueError):
            verify_timing_profile([event], identity)
