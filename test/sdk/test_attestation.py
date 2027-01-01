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

    def test_a_retry_cannot_inherit_an_earlier_blocker(self):
        from etrace_device_coverage import attest
        self.events[-2]["collective"]["attempt"] = 1
        with self.assertRaises(ValueError):
            attest(self.policy, self.receipt, self.events, [self.blocked])

    def native(self):
        import copy

        def ident(kind, value):
            return dict(kind=kind, scope="node", generation=1, opaque_id=base64.b64encode(value.encode()).decode())

        peer, done = self.events[-2:]
        context = self.events[2]["resources"][0]
        self.events.append(dict(id=ref("session", 2), stamp=stamp(100), provider="etrace-cupti", job_id="job",
                                host_id="node", resources=[self.device], activity=dict(
                                    activity_kind="coverage_heartbeat", coverage_heartbeat=dict(
                                        source="dedicated", epoch=4, last_seq=2, event_count=2,
                                        agent_received=2, agent_persisted=2, watermark=stamp(95)))))
        for rank, ready in enumerate([copy.deepcopy(done), peer]):
            device = ready["collective"]["device"]
            process = dict(host_boot_id="boot", host_tgid=rank+1, namespace_tgid=1, pid_namespace=77,
                           process=ident("process", f"boot:{rank+1}"))
            token = ident("cuda_external", str(101+rank))
            ready.update(provider="etrace-nccl", contract_revision=1, resources=[token],
                         execution_scope=dict(process, device=device),
                         stamp=dict(stamp(50), domain="unix_proxy", uncertainty_ns=48))
            ready["collective"].update(phase="DEVICE_READY", sequence_namespace="nccl_v5:AllReduce",
                                       operation=dict(name="AllReduce", count=1, dtype="float32"), bytes=4,
                                       members=[0, 1], rank_space="RANK_LOCAL", phase_origin="nccl_proxy_callback")
            kernel = dict(job_id="job", host_id="node", provider="etrace-cupti", stamp=stamp(90 if rank else 20),
                          resources=[device, token, context], execution_scope=dict(process, device=device, context=context,
                          physical_device=device if rank else self.parent),
                          activity=dict(activity_kind="cuda_nccl_kernel", end=stamp(95)))
            if rank:
                self.events.append(dict(kernel, id=ref("other", 1)))
                continue
            ready["id"] = ref("local", 1)
            self.events.append(ready)
            done.update(copy.deepcopy(ready))
            done["resources"] = [dict(ident("nccl_kernel_channels", "v1:0000000000000003"), generation=4)]
            self.completion = done
            done["id"] = ref("local", 2)
            done["collective"].update(phase="DEVICE_COMPLETE")
            self.events[0]["execution_scope"] = kernel["execution_scope"]
            self.events[0]["resources"].append(context)
            kernel["resources"].append(self.parent)
            self.receipt["records"][1] = ["cuda_nccl_kernel", 20, 95]
            self.events[1].update(kernel)
            self.events[2]["execution_scope"] = dict(process, context=context)
            self.events[5]["execution_scope"] = dict(process, device=device)
        self.blocked.update(blocked_phase=done["id"], local_ready=ref("local", 1), local_kernel=ref("dedicated", 2),
                            peer_kernel=ref("other", 1), end=stamp(90), observer="gpu-protocol", dropped=0,
                            sampled=False, sealed=True, channels=[dict(channel=i, peer_rank=1, begin=stamp(20),
                                                                       end=stamp(90)) for i in range(2)])

    def pin(self):
        import hashlib
        import json
        index = {(e["id"]["source_instance"], e["id"]["sequence"]): e for e in self.events}
        body = dict(job_id="job", source="dedicated", epoch=4, observation=self.blocked,
                    records=[index[k] for k in (("peer", 1), ("local", 2), ("local", 1), ("dedicated", 2), ("other", 1))])
        raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
        digest = hashlib.sha256(raw).hexdigest()
        self.policy["nccl_witnesses"] = {self.blocked["evidence_id"]: dict(sha256=digest, channels=2,
                                                                          observer="gpu-protocol")}
        return digest

    def test_native_requires_an_independent_pin_and_all_channels(self):
        from etrace_device_coverage import attest, attest_segments
        self.native()
        with self.assertRaises(ValueError):
            attest(self.policy, self.receipt, self.events, [self.blocked])
        digest = self.pin()
        for check, receipt in [(attest, self.receipt), (attest_segments, [self.receipt])]:
            proof = check(self.policy, receipt, self.events, [self.blocked])[-1]
            self.assertEqual(proof["capture_ref"], "nccl-wait-v2:0000000000000003:" + digest)
            self.assertEqual(proof["device_stall"]["blocker_refs"], [
                ref("peer", 1), ref("local", 2), ref("local", 1), ref("dedicated", 2), ref("other", 1)])
        self.blocked["channels"].pop()
        for repin in [False, True]:
            if repin:
                self.pin()
            with self.assertRaises(ValueError):
                attest(self.policy, self.receipt, self.events, [self.blocked])

    def test_native_channel_marker_must_match_even_after_repin(self):
        from etrace_device_coverage import attest
        self.native()
        marker, = self.completion["resources"]
        for resources in ([], [marker, marker], [dict(marker, scope="other")], [dict(marker, generation=3)],
                          [dict(marker, partial=True)], [dict(marker, opaque_id="invalid")],
                          [dict(marker, opaque_id=base64.b64encode(b"v1:0000000000000005").decode())]):
            self.completion["resources"] = resources
            self.pin()
            with self.subTest(resources=resources), self.assertRaisesRegex(ValueError, "channel"):
                attest(self.policy, self.receipt, self.events, [self.blocked])
        self.completion["resources"] = [marker]
        self.blocked["channels"].pop()
        self.pin()
        self.policy["nccl_witnesses"][self.blocked["evidence_id"]]["channels"] = 1
        with self.assertRaisesRegex(ValueError, "channel"):
            attest(self.policy, self.receipt, self.events, [self.blocked])

    def test_native_uses_physical_channel_ids_and_allows_sparse_masks(self):
        from etrace_device_coverage import attest
        self.native()
        self.completion["resources"][0]["opaque_id"] = base64.b64encode(b"v1:8000000000000002").decode()
        row = self.blocked["channels"][0]
        for channel in (1, 64, 2):
            row["channel"] = channel
            self.pin()
            with self.subTest(channel=channel), self.assertRaises(ValueError):
                attest(self.policy, self.receipt, self.events, [self.blocked])
        row["channel"] = 63
        digest = self.pin()
        proof = attest(self.policy, self.receipt, self.events, [self.blocked])[-1]
        self.assertEqual(proof["capture_ref"], "nccl-wait-v2:8000000000000002:" + digest)
        self.assertEqual(len(attest(self.policy, self.receipt, self.events, [])), 2)
        row["end"] = stamp(89)
        self.pin()
        with self.assertRaisesRegex(ValueError, "channel"):
            attest(self.policy, self.receipt, self.events, [self.blocked])

    def test_native_rejects_observations_incompatible_with_local_kernel(self):
        from etrace_device_coverage import attest
        self.native()
        original = self.blocked["channels"][0]
        for change in [dict(begin=stamp(19)), dict(end=stamp(96)), dict(peer_rank=0),
                       dict(begin=dict(stamp(20), calibration_epoch=2))]:
            self.blocked["channels"][0] = original | change
            self.pin()
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "channel"):
                attest(self.policy, self.receipt, self.events, [self.blocked])

    def test_native_rejects_ambiguous_or_wrong_process_kernel(self):
        from etrace_device_coverage import attest
        import copy
        self.native()
        self.pin()
        for field in ["generation", "alias", "attempt", "binding", "progress"]:
            events = copy.deepcopy(self.events)
            if field == "generation":
                events[-1]["execution_scope"]["process"] = dict(events[-1]["execution_scope"]["process"], generation=9)
            elif field == "alias":
                events.append(dict(events[-1], id=ref("another", 2)))
            elif field == "attempt":
                events[-2]["collective"]["attempt"] = 2
            elif field == "binding":
                events[-1]["resources"] = []
            else:
                events[-1]["stamp"] = stamp(79)
            with self.subTest(field=field), self.assertRaises(ValueError):
                attest(self.policy, self.receipt, events, [self.blocked])

    def test_native_retry_preserves_proof_identity_and_detects_mutation(self):
        import copy
        from etrace_device_coverage import attest
        self.native()
        self.pin()
        expected = attest(self.policy, self.receipt, self.events, [self.blocked])
        repeated = [self.blocked, copy.deepcopy(self.blocked)]
        self.assertEqual(attest(self.policy, self.receipt, self.events[::-1], repeated), expected)
        repeated[1]["end"] = stamp(89)
        with self.assertRaises(ValueError):
            attest(self.policy, self.receipt, self.events, repeated)
        with self.assertRaisesRegex(ValueError, "digest"):
            attest(self.policy, self.receipt, self.events, repeated[1:])
