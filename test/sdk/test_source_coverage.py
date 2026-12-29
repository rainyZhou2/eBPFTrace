# SPDX-License-Identifier: Apache-2.0
import base64
import copy
import unittest

from etrace_source_coverage import attest


def stamp(at):
    return dict(domain="unix", raw_ns=at, normalized_ns=at, uncertainty_ns=0, calibration_epoch=1)


def fixture(cpu):
    source = "session-sched_base" if cpu else "storage"
    policy = dict(job_id="job", host_id="host", activity_class="cpu_scheduler" if cpu else "storage_request",
                  source=source, attestor="auditor", epoch=1)
    receipt = dict(**policy, sampled=False, exclusive=True, dropped=0, first_seq=1, last_seq=1, event_count=1,
                   opened=stamp(10), closed=stamp(40), watermark=stamp(35))
    event = dict(job_id="job", host_id="host", provider="etrace-linux" if cpu else "etrace-storage",
                 id=dict(source_instance=source, sequence=1), stamp=stamp(20))
    if cpu:
        event.update(probe_source="sched_base", execution=dict(kind="CPU_EXECUTION", end=stamp(30)),
                     actor=dict(kind="thread", scope="host", opaque_id=base64.b64encode(b"1:1").decode(), generation=1))
    else:
        event.update(storage_io=dict(phase="DEVICE_SERVICE", request_id="req", attempt=1, end=stamp(30)),
                     execution_scope=dict(process=dict(kind="process", scope="host", generation=1,
                                                        opaque_id=base64.b64encode(b"boot:1").decode())))
    return policy, receipt, event


class SourceCoverage(unittest.TestCase):
    def test_paired_seals_exclude_caller_counters_and_duplicate_records(self):
        for cpu in (True, False):
            policy, receipt, event = fixture(cpu)
            opened, closed = attest(policy, receipt, [event, event])
            self.assertEqual(opened["coverage_manifest"]["close_kind"], "OPEN")
            end = closed["coverage_manifest"]
            self.assertEqual(end["close_kind"], "NATURAL_COMPLETION")
            self.assertEqual(end["event_count"], 1)
            self.assertEqual(len(end["digest"]), 64)
            self.assertNotIn("agent_received", end)
            self.assertNotIn("agent_persisted", end)

    def test_scheduler_lifecycle_keeps_the_same_thread_and_sequence(self):
        policy, receipt, event = fixture(True)
        last = copy.deepcopy(event)
        last["id"]["sequence"] = 2
        last["stamp"] = stamp(31)
        del last["execution"]
        last["lifecycle"] = dict(action="DESTROY", resource=dict(last["actor"]))
        receipt.update(event_count=2, last_seq=2)
        self.assertEqual(attest(policy, receipt, [event, last])[1]["coverage_manifest"]["event_count"], 2)
        last["lifecycle"]["resource"]["generation"] = 2
        with self.assertRaises(ValueError):
            attest(policy, receipt, [event, last])

    def test_reject_unbound_or_incomplete_data(self):
        for cpu in (True, False):
            policy, receipt, event = fixture(cpu)
            for invalid in (dict(dropped=1), dict(sampled=True), dict(epoch=2), dict(exclusive=False),
                            dict(host_id="elsewhere"), dict(event_count=0), dict(attestor=policy["source"]),
                            dict(watermark=stamp(29)), dict(agent_received=1)):
                with self.assertRaises(ValueError):
                    attest(policy, {**receipt, **invalid}, [event])
            conflict = copy.deepcopy(event)
            conflict.update(stamp=stamp(21))
            with self.assertRaises(ValueError):
                attest(policy, receipt, [event, conflict])
            with self.assertRaises(ValueError):
                attest(policy, receipt, [event, dict(gap=dict(affected_source=policy["source"]))])
