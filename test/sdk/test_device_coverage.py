# SPDX-License-Identifier: Apache-2.0
import json
import os
import socket
import tempfile
import unittest

from etrace_device_coverage import TrustedStallPublisher, compute_verified_device_stalls


def _gpu(opaque: str, host: str) -> dict:
    return {
        "kind": "gpu",
        "opaque_id": opaque,
        "scope": host,
        "generation": 1,
        "partial": False,
    }


def _stamp(ns: int, unc: int = 50000, domain: str = "unix") -> dict:
    return {
        "domain": domain,
        "raw_ns": ns,
        "normalized_ns": ns,
        "uncertainty_ns": unc,
        "calibration_epoch": 1,
    }


def _coll_ev(
    src: str,
    seq: int,
    host: str,
    rank: int,
    phase: str,
    ts: int,
    gpu_id: str,
    unc: int = 50000,
) -> dict:
    return {
        "schema_version": 1,
        "provider": "etrace-nccl",
        "host_id": host,
        "job_id": "job-1",
        "id": {"source_instance": src, "sequence": seq},
        "stamp": _stamp(ts, unc, "unix_proxy"),
        "resources": [
            {
                "kind": "collective_group",
                "opaque_id": "grp1",
                "scope": "job-1",
                "generation": 1,
                "partial": False,
            }
        ],
        "collective": {
            "group_uuid": "grp-1",
            "membership_epoch": 1,
            "sequence_namespace": "nccl_v5:AllReduce",
            "sequence": 0,
            "rank": rank,
            "members": [0, 1, 2],
            "bytes": 4096,
            "phase": phase,
            "device": _gpu(gpu_id, host),
            "operation": {"name": "AllReduce", "count": 1024, "dtype": "ncclFloat32"},
        },
    }


class DeviceCoverageTest(unittest.TestCase):
    def test_synthesizes_stalls_ignoring_nccl_spin_kernel_and_clipping_busy_work(self) -> None:
        events = [
            _coll_ev("n0", 1, "node-1", 0, "DEVICE_READY", 90_000_000, "gpu0"),
            _coll_ev("n1", 1, "node-2", 1, "DEVICE_READY", 10_000_000, "gpu1"),
            _coll_ev("n2", 1, "node-2", 2, "DEVICE_READY", 10_000_000, "gpu2"),
            _coll_ev("n1", 2, "node-2", 1, "DEVICE_COMPLETE", 95_000_000, "gpu1"),
            # NCCL collective kernel running during the entire wait does not contradict stall.
            {
                "schema_version": 1,
                "provider": "etrace-cupti",
                "host_id": "node-2",
                "job_id": "job-1",
                "id": {"source_instance": "c1", "sequence": 1},
                "stamp": _stamp(10_000_000),
                "resources": [_gpu("gpu1", "node-2")],
                "activity": {"activity_kind": "cuda_nccl_kernel", "end": _stamp(95_000_000)},
            },
            # Pre-collective compute kernel before DEVICE_READY must not poison the stall window.
            {
                "schema_version": 1,
                "provider": "etrace-cupti",
                "host_id": "node-2",
                "job_id": "job-1",
                "id": {"source_instance": "c1", "sequence": 2},
                "stamp": _stamp(1_000_000),
                "resources": [_gpu("gpu1", "node-2")],
                "activity": {"activity_kind": "cuda_kernel", "end": _stamp(9_000_000)},
            },
        ]

        stalls = compute_verified_device_stalls(
            events, "node-2", "job-1", uncertainty_ns=50000
        )
        # Links from Rank 0 (node-1 gpu0) and Rank 2 (node-2 gpu2 != gpu1) into Rank 1 COMPLETE.
        self.assertEqual(len(stalls), 2)
        for st in stalls:
            self.assertEqual(st["provider"], "etrace-device-coverage")
            self.assertTrue(st["device_stall"]["activity_coverage_complete"])
            self.assertGreaterEqual(st["stamp"]["raw_ns"], 10_100_000)
            self.assertLessEqual(st["device_stall"]["end"]["raw_ns"], 94_900_000)

        # Proto3 JSON omits default-zero rank=0 and sequence=0 fields, stringifies uint64s,
        # and may contain host-only cuda_api_error events without GPU resources.
        proto3_events = json.loads(json.dumps(events))
        del proto3_events[0]["collective"]["rank"]
        for ev in proto3_events[:4]:
            del ev["collective"]["sequence"]
            ev["id"]["sequence"] = str(ev["id"]["sequence"])
            ev["collective"]["device"]["generation"] = "1"
        proto3_events.append({
            "schema_version": 1,
            "provider": "etrace-cupti",
            "host_id": "node-2",
            "job_id": "job-1",
            "id": {"source_instance": "c1", "sequence": "99"},
            "stamp": _stamp(500_000),
            "resources": [{"kind": "cuda_command", "opaque_id": "cmd", "scope": "node-2", "generation": "1", "partial": False}],
            "activity": {"activity_kind": "cuda_api_error", "end": _stamp(510_000)},
        })
        p3_stalls = compute_verified_device_stalls(
            proto3_events, "node-2", "job-1", uncertainty_ns=50000
        )
        self.assertEqual(len(p3_stalls), 2)
        self.assertIsInstance(p3_stalls[0]["device_stall"]["upstream_phase"]["sequence"], int)
        self.assertIsInstance(p3_stalls[0]["device_stall"]["device"]["generation"], int)

    def test_fails_closed_on_gap_or_full_overlap_or_same_gpu(self) -> None:
        base = [
            _coll_ev("n0", 1, "node-2", 0, "DEVICE_READY", 90_000_000, "gpu1"),
            _coll_ev("n1", 1, "node-2", 1, "DEVICE_READY", 10_000_000, "gpu1"),
            _coll_ev("n1", 2, "node-2", 1, "DEVICE_COMPLETE", 95_000_000, "gpu1"),
        ]
        # Same host + same GPU cannot attribute peer GPU stall.
        self.assertEqual(compute_verified_device_stalls(base, "node-2", "job-1"), [])

        cross = [
            _coll_ev("n0", 1, "node-1", 0, "DEVICE_READY", 90_000_000, "gpu0"),
            _coll_ev("n1", 1, "node-2", 1, "DEVICE_READY", 10_000_000, "gpu1"),
            _coll_ev("n1", 2, "node-2", 1, "DEVICE_COMPLETE", 95_000_000, "gpu1"),
        ]
        with_gap = cross + [{"job_id": "job-1", "gap": {"reason": "drop"}}]
        self.assertEqual(compute_verified_device_stalls(with_gap, "node-2", "job-1"), [])

        full_busy = cross + [
            {
                "schema_version": 1,
                "provider": "etrace-cupti",
                "host_id": "node-2",
                "job_id": "job-1",
                "id": {"source_instance": "c1", "sequence": 1},
                "stamp": _stamp(9_000_000),
                "resources": [_gpu("gpu1", "node-2")],
                "activity": {"activity_kind": "cuda_kernel", "end": _stamp(96_000_000)},
            }
        ]
        self.assertEqual(compute_verified_device_stalls(full_busy, "node-2", "job-1"), [])

    def test_publisher_sends_unix_datagrams(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sock_path = os.path.join(tmp, "stall.sock")
            srv = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
            try:
                srv.bind(sock_path)
                srv.settimeout(1.0)
                sample = [{"provider": "etrace-device-coverage", "id": {"sequence": 1}}]
                with TrustedStallPublisher(sock_path) as pub:
                    self.assertEqual(pub.publish(sample), 1)
                raw, _ = srv.recvfrom(65536)
                self.assertEqual(json.loads(raw.decode("utf-8"))["provider"], "etrace-device-coverage")
            finally:
                srv.close()


if __name__ == "__main__":
    unittest.main()
