# SPDX-License-Identifier: Apache-2.0
import os
from types import SimpleNamespace
import unittest

from etrace_permits import PermitJournal


class PermitTest(unittest.TestCase):
    def setUp(self):
        self.pool = dict(pool="compute", generation=7, capacity=3, kind="exclusive_lease")
        self.publisher = PermitJournal(job="job", host="a", instance="epoch", pools=[self.pool])
        self.row = dict(sequence=1, action="ACQUIRE", pool="compute", generation=7, ns=10, error_ns=2,
                        actor="holder", actor_generation=1, slot=0, lease_until_ns=100)
        self.wait = dict(sequence=1, action="WAIT", pool="compute", generation=7, ns=20, error_ns=1,
                         actor="holder", actor_generation=1, slots=[2, 1, 0], wait_id="w", mode="QUORUM", quorum=2)

    def test_permit_identity_is_shared_across_hosts_but_holder_identity_is_not(self):
        remote = PermitJournal(job="job", host="b", instance="epoch", pools=[self.pool])
        held = self.publisher.batch([self.row])["events"][0]
        wait = remote.batch([self.wait])["events"][0]
        self.assertEqual(wait["wait"]["prerequisites"][2], held["resources"][0])
        self.assertNotEqual(wait["actor"], held["actor"])
        self.assertNotEqual(wait["id"], held["id"])
        self.assertTrue(wait["wait"]["alternatives_complete"])
        self.assertEqual(wait["wait"]["quorum"], 2)
        for bad in (dict(slots=[1, 2]), dict(slots=[0, 1, 1]), dict(slots=[0, 1, 3]), dict(quorum=0),
                    dict(generation=6), dict(mode="ANY"), dict(actor_generation=False), dict(actor="")):
            with self.assertRaises(ValueError):
                remote.batch([dict(self.wait, **bad)])

    def test_renewal_and_release_are_distinct_replayable_transitions(self):
        renew = dict(self.row, action="RENEW", ns=50, sequence=2, lease_until_ns=200)
        release = dict(self.row, action="RELEASE", ns=110, sequence=3)
        del release["lease_until_ns"]
        rows = [self.row, renew, release]
        batch = self.publisher.batch(rows)
        self.assertEqual(batch, self.publisher.batch(rows))
        self.assertEqual(batch["events"][1]["synchronization"]["lease_until_ns"], 200)
        self.assertEqual(batch["events"][2]["synchronization"]["action"], "RELEASE")
        for bad in ([self.row, release], [dict(renew, lease_until_ns=52)], [dict(release, lease_until_ns=300)]):
            with self.assertRaises(ValueError):
                self.publisher.batch(bad)
        terminal = dict(self.wait, action="FINISH", sequence=2, outcome="CANCELLED", end_ns=80, end_error_ns=1)
        events = self.publisher.batch([self.wait, terminal])["events"]
        self.assertEqual(events[1]["wait"]["end"]["normalized_ns"], 80)

    @unittest.skipUnless(os.environ.get("ETRACE_PROTO_TEST") == "1", "generated Python proto bindings required")
    def test_wire_compatibility_and_bounded_push(self):
        rpc = SimpleNamespace(PushFacts=lambda request, **options: (request, options))
        batch, options = self.publisher.push([self.row], stub=rpc, credential="test", timeout=1)
        self.assertEqual(batch.events[0].synchronization.lease_until_ns, 100)
        self.assertEqual(options, dict(metadata=(("authorization", "Bearer test"),), timeout=1))
        self.assertEqual(batch.FromString(batch.SerializeToString()), batch)
        wait, _ = self.publisher.push([self.wait], stub=rpc, credential="test")
        self.assertEqual(len(wait.events[0].wait.prerequisites), 3)
        with self.assertRaises(ValueError):
            self.publisher.push([self.row], stub=rpc, credential="test", timeout=float("nan"))
