# SPDX-License-Identifier: Apache-2.0
"""Against the temporary Kubernetes API and etcd created by control-plane.sh."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import signal
import sys
import tempfile
import time
import unittest

from scripts.presets.allocation import SECOND, digest
from scripts.presets.checks import SecureAPI
from scripts.presets.grant_leases import checked, receipt_name, transact
from scripts.presets.grant_store import read, write
from scripts.presets.grant_watch import Supervisor
from scripts.presets.lease_store import ACCOUNT, LeaseStore, RECEIPT, RECORD
from scripts.presets.revisions import ROUTE, SCOPE, advance
from test_grants import workload


def provision(name, annotations):
    api = SecureAPI("https://127.0.0.1:6443", ACCOUNT / "ca.crt")
    token = (ACCOUNT / "token").read_text().strip()
    obj = dict(apiVersion="coordination.k8s.io/v1", kind="Lease",
               metadata=dict(name=name, namespace="default", annotations=annotations), spec={})
    resource = api.request("/apis/coordination.k8s.io/v1/namespaces/default/leases", token, obj, expected=201)
    return LeaseStore(name, resource["metadata"]["uid"])


class KubernetesGrantLease(unittest.TestCase):
    def test_revision_fails_on_stale_writer_and_reverses_active_only(self):
        store = provision("etrace-publication", {SCOPE: "b" * 64})
        snapshot, route = store.fetch(ROUTE)
        concurrent, _ = store.fetch(ROUTE)
        initial = dict(archive_id="1" * 64, revision=1, parent="", status="PARTIAL")
        amend = dict(archive_id="2" * 64, revision=2, parent=initial["archive_id"], status="PARTIAL")
        operation = dict(request_id="first", action="publish", generation=0, archive_id=initial["archive_id"])
        store.commit(snapshot, ROUTE, advance(route, operation, initial))
        with self.assertRaisesRegex(ValueError, "409"):
            store.commit(concurrent, ROUTE, advance(None, dict(operation, request_id="racer"), initial))
        doc, route = store.fetch(ROUTE)
        self.assertEqual(advance(route, operation, initial), route)
        operation.update(request_id="late", generation=1, archive_id=amend["archive_id"])
        store.commit(doc, ROUTE, advance(route, operation, amend))
        doc, route = store.fetch(ROUTE)
        operation.update(request_id="undo", generation=2, action="rollback", archive_id=initial["archive_id"])
        store.commit(doc, ROUTE, advance(route, operation, initial))
        _, result = store.fetch(ROUTE)
        self.assertEqual((result["generation"], result["active"], result["head"]), (3, initial, amend))

    def test_cas_partition_takeover_and_fenced_reassignment(self):
        plan, requests = workload(clusters=2)
        store = provision("etrace-grants", {"etrace.io/grant-inventory": digest(plan)})
        binding = requests[0]["binding_id"]
        receipts = provision(receipt_name(store.uid, binding), {})
        with tempfile.TemporaryDirectory() as directory:
            clock = Path(directory) / "time"
            path = Path(directory) / "permit"
            write(clock, dict(source="ptp", observed_ns=time.time_ns(), uncertainty_ns=100, offset_ns=100))

            def claim(holder):
                operation = dict(op="claim", term=1, sequence=1, holder=holder)
                try:
                    return transact(store, plan, operation, clock)
                except ValueError:
                    return None

            with ThreadPoolExecutor(max_workers=2) as executor:
                wins = [result for result in executor.map(claim, ["alpha", "beta"]) if result]
            self.assertEqual(len(wins), 1)
            owner = wins[0]["holder"]
            next_owner = "alpha" if owner == "beta" else "beta"
            allocation = dict(holder=owner, term=1, sequence=2, op="allocate", requests=requests[:1])
            issued = transact(store, plan, allocation, clock)
            self.assertEqual(transact(store, plan, allocation, clock), issued)
            old_doc, old = store.fetch(RECORD)
            renewed = transact(store, plan, dict(holder=owner, term=1, sequence=3, op="renew"), clock)
            self.assertEqual(old["slots"], renewed["slots"])
            with self.assertRaisesRegex(ValueError, "409"):
                store.commit(old_doc, RECORD, old)
            with self.assertRaisesRegex(ValueError, "identity"):
                LeaseStore(store.name, "other-uid").fetch(RECORD)
            supervisor = Supervisor(store, receipts, binding, path,
                                    [sys.executable, "-c", "import time; time.sleep(40)"])
            supervisor.start()
            child = supervisor.child
            try:
                supervisor.reconcile(renewed, time.time_ns(), time.monotonic_ns())
                self.assertEqual(read(path)["permit"], issued["slots"][binding]["permit"])
                command = dict(holder=next_owner, term=2, sequence=4, op="claim")
                with self.assertRaises(ValueError):
                    transact(store, plan, command, clock)
                child.send_signal(signal.SIGSTOP)
                expiry = checked(renewed, store.uid)
                time.sleep(max(0, (expiry - time.time_ns()) / SECOND + 0.1))
                moved = transact(store, plan, command, clock)
                self.assertTrue(moved["slots"][binding]["revoked"])
                with self.assertRaises(ValueError):
                    transact(store, plan, dict(holder=owner, term=1, sequence=5, op="renew"), clock)
                release = dict(holder=next_owner, term=2, sequence=5, op="release", binding_id=binding,
                               grant_id=read(path)["permit"]["grant_id"], receipt_uid=receipts.uid)
                with self.assertRaises(ValueError):
                    transact(store, plan, release, clock)
                supervisor.reconcile(moved, time.time_ns(), time.monotonic_ns())
                self.assertEqual(child.returncode, -signal.SIGKILL)
                self.assertEqual(read(path)["schema"], "etrace.grant-withdrawn/v1")
                _, ack = receipts.fetch(RECEIPT)
                self.assertEqual(ack["grant_id"], release["grant_id"])
                self.assertFalse(transact(store, plan, release, clock)["slots"])
                transfer = dict(op="rebalance", holder=next_owner, term=2, sequence=6, slots=1,
                                from_cluster="cluster-0", to_cluster="cluster-1",
                                resource_vector=plan["bindings"][0]["resource_vector"])
                moved = transact(store, plan, transfer, clock)
                self.assertEqual(moved["capacities"]["cluster-1"]["slots"], 5)
                new = transact(store, plan, dict(holder=next_owner, term=2, sequence=7, op="allocate",
                                                 requests=requests[128:129]), clock)
                self.assertGreater(new["slots"][requests[128]["binding_id"]]["permit"]["fence"], ack["fence"])
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=2)


if __name__ == "__main__":
    unittest.main()
