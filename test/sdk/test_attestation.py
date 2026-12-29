# SPDX-License-Identifier: Apache-2.0
import base64
import unittest

from etrace_device_coverage import coverage_manifests


def stamp(ns):
    return dict(domain="unix", raw_ns=ns, normalized_ns=ns, uncertainty_ns=0, calibration_epoch=1)


def gpu(uuid, generation, kind="gpu"):
    return dict(kind=kind, opaque_id=base64.b64encode(uuid.encode()).decode(),
                generation=generation, partial=False, scope="node")


def ref(source, seq):
    return dict(source_instance=source, sequence=seq)


class AttestationTest(unittest.TestCase):
    def setUp(self):
        self.device = gpu("2"*32, 3, "gpu_partition")
        self.parent = gpu("1"*32, 9)
        self.policy = dict(job_id="job", host_id="node", device=self.device, physical_device=self.parent,
                           source="dedicated", attestor="attestation", epoch=4, exclusive=True, contexts=[22])
        self.receipt = dict(job_id="job", host_id="node", device=self.device, physical_device=self.parent,
                            source="dedicated", epoch=4, opened=stamp(1), closed=stamp(105), watermark=stamp(101),
                            first_seq=1, last_seq=2, event_count=2, sampled=False, dropped=0,
                            classes=["compute", "copy", "communication"],
                            sync_contexts=[dict(context=22, completed_ns=101, event=ref("session",1))],
                            records=[["cuda_memset", 25, 35], ["communication_progress", 50, 60]])
        self.events = [dict(id=ref("dedicated", i), provider="etrace-cupti", job_id="job", host_id="node",
                            stamp=stamp(start), activity=dict(activity_kind=kind, end=stamp(stop)),
                            resources=[self.device, self.parent])
                       for i, (kind,start,stop) in enumerate(self.receipt["records"],1)]
        context = dict(kind="cuda_context", scope="node", generation=1,
                       opaque_id=base64.b64encode(b"session:22").decode())
        self.events.append(dict(id=ref("session",1), provider="etrace-cupti", job_id="job", host_id="node",
                                stamp=stamp(95), resources=[context],
                                activity=dict(activity_kind="cuda_sync", end=stamp(101))))
        for source, device, rank, phase, ns in (("peer",gpu("4"*32, 4), 1, "DEVICE_READY", 90),
                                                ("local",self.device, 0, "DEVICE_COMPLETE", 95)):
            self.events.append(dict(id=ref(source,1), provider="etrace-pytorch", job_id="job", host_id="node",
                                    stamp=stamp(ns), collective=dict(device=device, phase=phase, rank=rank,
                                    group_uuid="group", membership_epoch=4, sequence_namespace="torch_pg:all_reduce",
                                    outcome="SATISFIED")))
        self.blocked = dict(kind="PROTOCOL_BLOCKED", begin=stamp(20), end=stamp(80), evidence_id="measured-19",
                            device=self.device, upstream_phase=ref("peer",1), blocked_phase=ref("local",1))

    def test_mig_scope_is_conserved(self):
        args = {**self.receipt, **self.policy}
        for key in ("records","sync_contexts","physical_device","contexts"):
            del args[key]
        opened, closed = coverage_manifests(self.events[:2], **args)
        self.assertEqual(opened["coverage_manifest"]["scope"], self.device)
        self.assertEqual(closed["coverage_manifest"]["event_count"], 2)

    def test_verified_receipts_never_infer_blocking_from_gaps(self):
        from etrace_device_coverage import attest
        evidence = attest(self.policy, self.receipt, self.events[::-1] + self.events, [])
        self.assertEqual(len(evidence), 2)
        evidence = attest(self.policy, self.receipt, self.events, [self.blocked])
        opened, closed, stall = evidence
        self.assertEqual(stall["id"], ref("attestation", 3))
        self.assertEqual(stall["stamp"], stamp(20))
        self.assertEqual(stall["device_stall"]["end"], stamp(80))
        self.assertEqual(stall["device_stall"]["coverage_refs"], [opened["id"],closed["id"]])
        self.assertEqual(stall["device_stall"]["physical_device"], self.parent)
        self.assertFalse(stall["device_stall"]["activity_coverage_complete"])

    def test_shared_context_evidence_names_completion_and_mode(self):
        from etrace_device_coverage import attest
        policy = self.policy | dict(exclusive=False, sharing="mps")
        opened, closed = attest(policy, self.receipt, self.events, [])
        for marker in (opened, closed):
            self.assertEqual(marker["coverage_manifest"]["sharing"], "mps")
            self.assertFalse(marker["coverage_manifest"]["exclusive"])
        self.assertEqual(closed["coverage_manifest"]["contexts"], [dict(id=22, completion=ref("session", 1))])
        with self.assertRaises(ValueError):
            attest(policy | dict(sharing="unobserved"), self.receipt, self.events, [])

    def test_independent_receipts_do_not_reuse_sequence_or_cross_a_boundary(self):
        from etrace_device_coverage import attest_segments
        second = self.receipt | dict(first_seq=3, last_seq=2, event_count=0, opened=stamp(110),
                                     closed=stamp(135), watermark=stamp(130), records=[],
                                     sync_contexts=[dict(context=22, completed_ns=130, event=ref("session", 2))])
        sync = self.events[2] | dict(id=ref("session", 2), stamp=stamp(120),
                                     activity=dict(activity_kind="cuda_sync", end=stamp(130)))
        events = self.events + [sync]
        proofs = attest_segments(self.policy, [second, self.receipt], events, [self.blocked])
        self.assertEqual([e["id"]["sequence"] for e in proofs], [1, 2, 3, 4, 5])
        self.assertEqual(proofs[-1]["coverage_manifest"]["first_seq"], 3)
        with self.assertRaises(ValueError):
            attest_segments(self.policy, [self.receipt, second | dict(opened=stamp(99))], events, [])
        with self.assertRaises(ValueError):
            attest_segments(self.policy, [self.receipt, second], events, [self.blocked | dict(end=stamp(118))])

    def test_missing_or_conflicting_terminal_evidence_is_rejected(self):
        from etrace_device_coverage import attest
        for change in (dict(sync_contexts=[]), dict(sync_contexts=[dict(context=22,completed_ns=50)]),
                       dict(dropped=1), dict(sampled=True), dict(event_count=3), dict(watermark=stamp(54)),
                       dict(epoch=5), dict(physical_device=gpu("1"*32, 2)), dict(source="other"),
                       dict(classes=["compute"]), dict(records=[["cuda_kernel", 25, 35], self.receipt["records"][1]])):
            with self.subTest(change=change), self.assertRaises(ValueError):
                attest(self.policy, self.receipt | change, self.events, [])
        with self.assertRaises(ValueError):
            attest(self.policy | dict(contexts=[22,23]), self.receipt, self.events, [])
        for events in (self.events[1:], self.events[:2], self.events + [self.events[0] | dict(stamp=stamp(26))]):
            with self.assertRaises(ValueError):
                attest(self.policy, self.receipt, events, [])
        for change in (dict(blocked_phase=ref("unknown",2)), dict(upstream_phase=ref("local",1)),
                       dict(kind="cuda_nccl_kernel"), dict(evidence_id=""), dict(begin=stamp(80))):
            with self.assertRaises(ValueError):
                attest(self.policy, self.receipt, self.events, [self.blocked | change])
