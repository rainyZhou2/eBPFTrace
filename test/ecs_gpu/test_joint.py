# SPDX-License-Identifier: Apache-2.0
"""Joint capture must not be inferred by stitching independent workloads."""

import copy
import json
import unittest

from test_full_proof import resource, stamp
from joint_proof import check_gpu, match_steps, check_rank_pair
from joint_training import plan_arm, visible_device


def kernel(t, kind, token=None):
    resources = [] if token is None else [resource("cuda_external", token)]
    return dict(
        host_id="host",
        stamp=dict(stamp(t), uncertainty_ns=0),
        activity=dict(activity_kind=kind, end=dict(stamp(t + 1), uncertainty_ns=0)),
        resources=resources,
    )


def operation(t, seq, token, count=262144):
    rows = []
    for phase in ("HOST_ARRIVAL", "ENQUEUED", "DEVICE_READY", "DEVICE_COMPLETE"):
        c = dict(
            rank=0,
            members=list(range(16)),
            membership_epoch=1,
            group_uuid="group",
            sequence=seq,
            sequence_namespace="nccl_v5:AllReduce",
            attempt=0,
            phase=phase,
            rank_space="RANK_LOCAL",
            phase_origin="nccl_proxy_callback" if phase.startswith("DEVICE_") else "nccl_task_callback",
            operation=dict(name="AllReduce", count=count, dtype="ncclFloat32"),
            bytes=4 * count,
            device=resource("gpu", "device"),
        )
        if phase == "DEVICE_COMPLETE":
            c.update(outcome="SATISFIED")
        at = stamp(t)
        if phase.startswith("DEVICE_"):
            at.update(domain="unix_proxy", uncertainty_ns=min(t - 1, 60))
        attrs = [resource("cuda_external", token)] if phase == "DEVICE_READY" else []
        if phase == "DEVICE_COMPLETE":
            attrs.append(resource("nccl_kernel_channels", "v1:0000000000000003"))
        rows.append(
            dict(
                provider="etrace-nccl",
                contract_revision=1,
                host_id="host",
                collective=c,
                stamp=at,
                resources=attrs,
            )
        )
    return rows


class JointCoverageTests(unittest.TestCase):
    def setUp(self):
        import test_full_proof as fixture

        source = fixture.FullProofTests("test_unordered_full_trial")
        source.setUp()
        self.identity = dict(json.loads(source.files["identity.json"]), rank=0)
        self.phases = {("STEP", 0): (100, 985), ("COLLECTIVE", 0): (1100, 1300)}
        self.events = source.events
        self.receipt = source.receipt
        self.heartbeat = source.heartbeat
        for e in self.events:
            if e["id"]["source_instance"] != "dev":
                continue
            n = e["id"]["sequence"]
            if n in (1, 4):
                e["resources"].append(resource("cuda_external", "a" if n == 1 else "b"))
                e["stamp"]["uncertainty_ns"] = 0
                e["activity"]["end"]["uncertainty_ns"] = 0
                e["activity"]["activity_kind"] = "cuda_nccl_kernel"
                self.receipt["records"][n - 1][0] = "cuda_nccl_kernel"
        ops = operation(200, 0, "a", 525312) + operation(1200, 1, "b")
        for i, op in enumerate(ops, 1):
            op.update(
                job_id="gpuab",
                schema_version=1,
                provider="etrace-nccl",
                id=dict(source_instance="nccl", sequence=i),
            )
        self.events.extend(ops)
        self.receipts = source.streams + [
            dict(
                source="nccl",
                host="host",
                job="gpuab",
                provider="etrace-nccl",
                pulse=i,
                first=int(n > 0),
                last=n,
                watermark=n,
                sent=n,
                dropped=0,
                closed=i == 2,
            )
            for i, n in enumerate([0, len(ops)], 1)
        ]
        self.stats = dict(source.stats, events=len(self.events), control=len(self.receipts))

    def verify(self):
        return check_gpu(
            self.events,
            self.receipts,
            self.stats,
            self.identity,
            self.receipt,
            self.heartbeat,
            "gpuab",
            self.phases,
        )

    def test_three_providers_share_the_same_session(self):
        self.assertEqual(self.verify()[:2], ("group", 2))

    def test_memset_requires_stream_order_and_unique_nccl_tokens(self):
        fill = next(e for e in self.events if e.get("activity", {}).get("activity_kind") == "cuda_memcpy")
        fill["activity"]["activity_kind"] = "cuda_memset"
        fill["resources"] = [r for r in fill["resources"] if not r["kind"].startswith("cuda_memcpy_")]
        self.receipt["records"][fill["id"]["sequence"] - 1][0] = "cuda_memset"
        self.assertEqual(self.verify()[:2], ("group", 2))
        for field in ("stream_sequence", "predecessors_complete"):
            value = fill["activity"].pop(field)
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.verify()
            fill["activity"][field] = value
        fill["resources"].append(resource("cuda_external", "a"))
        with self.assertRaises(ValueError):
            self.verify()

    def test_rejects_drops_and_disabled_coverage(self):
        for obj, k, v in [
            (self.stats, "timing_only", True),
            (self.stats, "cupti_dropped", 1),
            (self.receipt, "sampled", True),
            (self.identity, "pid", 8),
            (self.receipts[-1], "closed", False),
            (self.receipts[-1], "sent", 6),
            (self.events[-1], "job_id", "other"),
        ]:
            old = obj[k]
            obj[k] = v
            with self.subTest(k=k), self.assertRaises(ValueError):
                self.verify()
            obj[k] = old

    def test_missing_memcpy_binding_or_stream_prefix(self):
        for key in ("correlation_id", "stream_sequence", "stream_prefix"):
            self.setUp()
            for e in self.events:
                if e.get("activity", {}).get("activity_kind") == "cuda_memcpy" and key in e["activity"]:
                    e["activity"][key] = 999
                    break
                if key in e.get("synchronization", {}):
                    e["synchronization"][key] = 999
                    break
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.verify()

    def test_pending_poll_cannot_produce_a_command(self):
        self.events[0]["resources"] = []
        del self.events[0]["activity"]["predecessors_complete"]
        self.assertEqual(self.verify()[-1], 1)
        self.events[1]["resources"] = []
        del self.events[1]["activity"]["predecessors_complete"]
        with self.assertRaises(ValueError):
            self.verify()

    def test_missing_cuda_command_and_incomplete_marker(self):
        for e in self.events:
            if "synchronization" in e:
                e["point_predecessors_complete"] = False
                with self.assertRaises(ValueError):
                    self.verify()
                break
        self.setUp()
        self.events[0]["activity"]["correlation_id"] = self.events[1]["activity"]["correlation_id"]
        with self.assertRaises(ValueError):
            self.verify()


class JointTests(unittest.TestCase):
    def setUp(self):
        self.phases = {("STEP", 0): (10, 20), ("COLLECTIVE", 0): (30, 40)}
        self.ops = operation(12, 0, "a", 525312) + operation(32, 1, "b")
        self.kernels = [
            kernel(11, "cuda_kernel"),
            kernel(15, "cuda_nccl_kernel", "a"),
            kernel(37, "cuda_nccl_kernel", "b"),
        ]

    def check(self):
        return match_steps(self.phases, self.kernels, self.ops, 0, resource("gpu", "device"))

    def test_reordered_evidence(self):
        self.ops.reverse()
        self.kernels.reverse()
        self.assertEqual(self.check()[:2], ("group", 2))

    def test_ddp_all_buckets_and_bytes_are_required(self):
        self.ops[:4] = operation(12, 0, "a", 262656)
        with self.assertRaises(ValueError):
            self.check()
        self.ops += operation(13, 2, "c", 262656)
        self.kernels.append(kernel(17, "cuda_nccl_kernel", "c"))
        self.assertEqual(self.check()[:2], ("group", 3))
        for row in self.ops[:4]:
            row["collective"]["bytes"] -= 4
        with self.assertRaises(ValueError):
            self.check()

    def test_measured_submission_cannot_escape_as_warmup(self):
        self.ops += operation(14, 2, "c")
        self.kernels.append(kernel(21, "cuda_nccl_kernel", "c"))
        with self.assertRaises(ValueError):
            self.check()
        self.ops[-4:] = operation(21, 2, "c")
        self.assertEqual(self.check()[:2], ("group", 2))

    def test_step_boundaries_are_half_open(self):
        self.kernels[1] = kernel(19, "cuda_nccl_kernel", "a")
        self.assertEqual(self.check()[:2], ("group", 2))
        self.kernels[1] = kernel(20, "cuda_nccl_kernel", "a")
        with self.assertRaises(ValueError):
            self.check()
        self.kernels[1] = kernel(19, "cuda_nccl_kernel", "a")
        self.phases["COLLECTIVE", 0] = (19, 40)
        with self.assertRaises(ValueError):
            self.check()

    def test_rejects_impossible_proxy_or_changed_clock(self):
        for index, field, value in [
            (2, "domain", "unix"),
            (2, "calibration_epoch", 2),
            (2, "uncertainty_ns", 1),
            (3, "uncertainty_ns", 2),
            (3, "uncertainty_ns", True),
            (3, "normalized_ns", 20),
        ]:
            stamp_row = self.ops[index]["stamp"]
            old = stamp_row[field]
            stamp_row[field] = value
            with self.subTest(index=index, field=field), self.assertRaises(ValueError):
                self.check()
            stamp_row[field] = old

    def test_rejects_ambiguous_tokens_and_foreign_descriptors(self):
        self.kernels[0]["resources"] = [resource("cuda_external", "a")]
        with self.assertRaises(ValueError):
            self.check()
        self.kernels[0]["resources"] = []
        self.ops[2]["collective"]["phase_origin"] = "nccl_task_callback"
        with self.assertRaises(ValueError):
            self.check()

    def test_rejects_missing_duplicate_or_ambiguous_collective(self):
        for remove in range(8):
            with self.subTest(remove=remove), self.assertRaises(ValueError):
                match_steps(
                    self.phases,
                    self.kernels,
                    self.ops[:remove] + self.ops[remove + 1 :],
                    0,
                    resource("gpu", "device"),
                )
        self.ops.append(self.ops[0])
        with self.assertRaises(ValueError):
            self.check()

    def test_no_cross_step_or_rank_stitching(self):
        self.ops[2]["resources"], self.ops[6]["resources"] = (
            self.ops[6]["resources"],
            self.ops[2]["resources"],
        )
        with self.assertRaises(ValueError):
            self.check()
        self.setUp()
        self.ops[0]["collective"]["rank"] = 1
        with self.assertRaises(ValueError):
            self.check()

    def test_rejects_changed_payload_and_missing_compute(self):
        for op in self.ops[4:]:
            op["collective"]["bytes"] = 2048
        with self.assertRaises(ValueError):
            self.check()
        self.setUp()
        self.kernels.pop(0)
        with self.assertRaises(ValueError):
            self.check()

    def test_rejects_missing_or_invalid_measured_channel_mask(self):
        for attrs in (
            [],
            [resource("nccl_kernel_channels", "v1:0000000000000000")],
            [resource("nccl_kernel_channels", "v1:0000000000000003", 2)],
        ):
            self.ops[3]["resources"] = attrs
            with self.subTest(attrs=attrs), self.assertRaises(ValueError):
                self.check()

    def test_device_and_arm_plan(self):
        ids = ["GPU-" + f"{i:032x}" for i in range(8)]
        self.assertEqual(visible_device(",".join(ids), 7), ids[7])
        for raw in [",".join(ids[:-1]), ",".join(ids[:1] * 8), "0,1,2,3,4,5,6,7"]:
            with self.assertRaises(ValueError):
                visible_device(raw, 0)
        a, b = [plan_arm(42, 1, 5, i) for i in (0, 1)]
        self.assertNotEqual(a["job"], b["job"])
        self.assertNotEqual(a["traced"], b["traced"])
        with self.assertRaises(ValueError):
            plan_arm(42, 1, 12, 0)

    def test_mismatched_rank_pairs(self):
        first = dict(
            host="h",
            boot="boot",
            uuid="u",
            rank=2,
            pid=123,
            output="a" * 64,
            cpus=[1],
            workers=[2],
            capture=[3, 4],
            begin=10,
            end=20,
            ddp=dict(checksum=1),
            reduce=dict(checksum=136 * 262144),
        )
        second = dict(first, pid=234, begin=35, end=55)
        check_rank_pair(first, second)
        for key, value in [
            ("pid", 123),
            ("boot", "b"),
            ("rank", 1),
            ("begin", 15),
            ("output", "b" * 64),
            ("cpus", [5]),
        ]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                check_rank_pair(first, {**second, key: value})
        changed = copy.deepcopy(second)
        changed["ddp"]["checksum"] = float("nan")
        with self.assertRaises(ValueError):
            check_rank_pair(first, changed)


if __name__ == "__main__":
    unittest.main()
