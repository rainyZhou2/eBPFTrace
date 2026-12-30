# SPDX-License-Identifier: Apache-2.0
from copy import deepcopy
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scripts.presets.allocation import SECOND
from scripts.presets.grant_leases import advance, bounded_time, receipt_for, transact
from scripts.presets.grant_store import read, write
from scripts.presets.grant_watch import Supervisor, active_permit, stop_recorder
from test_grants import workload


class DynamicGrants(unittest.TestCase):
    def setUp(self):
        self.plan, self.requests = workload(clusters=2)
        self.now = self.plan["not_before_ns"] + SECOND
        self.first = dict(op="claim", term=1, holder="issuer-a", sequence=1)
        self.state = advance(self.plan, None, self.first, "uid", self.now)

    def command(self, action, **options):
        return dict(op=action, term=self.state["term"], holder=self.state["holder"],
                    sequence=self.state["sequence"] + 1, **options)

    def apply(self, command, receipt=None):
        self.state = advance(self.plan, self.state, command, "uid", self.now, receipt)
        return self.state

    def test_fencing_and_idempotence(self):
        issue = self.command("allocate", requests=self.requests[:1] * 1000)
        first = self.apply(issue)
        self.now += 5 * SECOND
        self.assertIs(first, self.apply(issue))
        self.assertEqual(len(first["slots"]), 1)
        self.assertEqual(first["pulse_ns"] + 5 * SECOND, self.now)
        for invalid in (dict(issue, requests=self.requests[:2]), self.first, self.command("renew", extra=1)):
            with self.assertRaises(ValueError):
                self.apply(invalid)
        renewed = self.apply(self.command("renew"))
        self.assertEqual(renewed["slots"], first["slots"])
        takeover = dict(op="claim", holder="issuer-b", term=2, sequence=4)
        self.now += 15 * SECOND + 2 * self.plan["clock_error_ns"]
        with self.assertRaises(ValueError):
            self.apply(takeover)
        self.now += 1
        with self.assertRaises(ValueError):
            self.apply(self.command("renew"))
        moved = self.apply(takeover)
        self.assertTrue(all(x["revoked"] for x in moved["slots"].values()))
        with self.assertRaises(ValueError):
            self.apply(dict(op="renew", term=1, holder="issuer-a", sequence=5))

    def test_rebalance_is_all_or_nothing_and_charges_revoking_owners(self):
        self.apply(self.command("allocate", requests=self.requests))
        self.assertEqual(len(self.state["slots"]), 8)
        first = next(iter(self.state["slots"].values()))["permit"]
        identity = dict(binding_id=first["binding_id"], grant_id=first["grant_id"])
        self.apply(self.command("revoke", **identity))
        donor = first["cluster_uid"]
        other = "cluster-1" if donor == "cluster-0" else "cluster-0"
        transfer = dict(from_cluster=donor, to_cluster=other, slots=1, resource_vector=first["resource_vector"])
        frozen = deepcopy(self.state)
        with self.assertRaises(ValueError):
            self.apply(self.command("rebalance", **transfer))
        self.assertEqual(self.state, frozen)
        receipt = receipt_for("uid", first)
        release = self.command("release", receipt_uid="receipt", **identity)
        for stale in (None, dict(receipt, fence=0), dict(receipt, lease_uid="old"), dict(receipt, boot_id="old")):
            with self.assertRaises(ValueError):
                self.apply(release, stale)
        self.apply(release, receipt)
        bad = dict(transfer, resource_vector=dict(first["resource_vector"], cpu_millis=101))
        with self.assertRaises(ValueError):
            self.apply(self.command("rebalance", **bad))
        self.apply(self.command("rebalance", **transfer))
        self.assertEqual(self.state["capacities"][donor]["slots"], 3)
        self.assertEqual(self.state["capacities"][other]["slots"], 5)
        self.apply(self.command("allocate", requests=self.requests))
        self.assertEqual(len(self.state["slots"]), 7)

    def test_late_commit_and_clock_rollback_cannot_renew(self):
        store = Mock(uid="uid")
        store.fetch.return_value = ({}, self.state)
        for started, ended in ((0, 3), (1, 0), (12, 13)):
            samples = (self.now + started * SECOND, self.now + ended * SECOND)
            with patch("scripts.presets.grant_leases.bounded_time", side_effect=samples):
                with self.assertRaises(ValueError):
                    transact(store, self.plan, self.command("renew"), None)
        store.commit.assert_not_called()

    def test_clock_partition_and_tamper_fail_closed(self):
        first = self.apply(self.command("allocate", requests=self.requests[:1]))
        key = next(iter(first["slots"]))
        installed = active_permit(first, "uid", key, self.now, 0)
        self.assertEqual(installed["monotonic_deadline_ns"], 3 * SECOND)
        self.assertIsNone(active_permit(first, "uid", key, self.now + 15 * SECOND, 0))
        with self.assertRaises(ValueError):
            active_permit(first, "wrong", key, self.now, 0)
        damaged = deepcopy(first)
        damaged["slots"][key]["revoked"] = True
        with self.assertRaises(ValueError):
            active_permit(damaged, "uid", key, self.now, 0)
        with tempfile.TemporaryDirectory() as tmp:
            sample = Path(tmp) / "sync"
            write(sample, dict(source="ptp", observed_ns=self.now, offset_ns=-200, uncertainty_ns=100))
            with patch("time.time_ns", return_value=self.now):
                self.assertEqual(bounded_time(sample, 300), self.now)
                with self.assertRaises(ValueError):
                    bounded_time(sample, 299)
            with patch("time.time_ns", return_value=self.now + 31 * SECOND):
                with self.assertRaises(ValueError):
                    bounded_time(sample, SECOND)

    def test_supervisor_restart_preserves_tombstone_and_never_invents_ack(self):
        active = self.apply(self.command("allocate", requests=self.requests[:1]))
        binding = next(iter(active["slots"]))
        permit = active["slots"][binding]["permit"]
        revoked = self.apply(self.command("revoke", binding_id=binding, grant_id=permit["grant_id"]))
        store = SimpleNamespace(uid="uid")
        acks = Mock()
        acks.fetch.return_value = ({}, None)
        command = [sys.executable, "-c", "import time; time.sleep(5)"]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "permit"
            unseen = Supervisor(store, acks, binding, path, command)
            unseen.reconcile(revoked, self.now, time.monotonic_ns())
            acks.commit.assert_not_called()
            path = Path(tmp) / "local"
            watcher = Supervisor(store, acks, binding, path, command)
            watcher.start()
            try:
                watcher.reconcile(active, self.now, time.monotonic_ns())
                with self.assertRaises(ValueError):
                    Supervisor(store, acks, binding, path, command)
                watcher.revoke()
                acks.fetch.side_effect = OSError("unavailable")
                with self.assertRaises(OSError):
                    watcher.publish_stop()
                acks.fetch.side_effect = None
                restored = Supervisor(store, acks, binding, path, command)
                restored.reconcile(active, self.now, time.monotonic_ns())
                self.assertEqual(read(path)["schema"], "etrace.grant-withdrawn/v1")
                self.assertEqual(acks.commit.call_args.args[-1], receipt_for("uid", permit))
                write(restored.journal, dict(read(restored.journal), sequence=1))
                with self.assertRaises(ValueError):
                    Supervisor(store, acks, binding, path, command)
            finally:
                if watcher.child:
                    stop_recorder(watcher.child)

    @unittest.skipUnless(hasattr(signal, "SIGSTOP"), "requires POSIX process control")
    def test_forced_withdrawal_waits_for_owned_recorder_exit(self):
        code = "import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); print(1,flush=True); time.sleep(10)"
        with subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE) as child:
            try:
                self.assertTrue(select.select([child.stdout], [], [], 3)[0])
                self.assertEqual(child.stdout.readline(), b"1\n")
                child.send_signal(signal.SIGSTOP)
                stop_recorder(child)
                self.assertEqual(child.returncode, -signal.SIGKILL)
            finally:
                if child.poll() is None:
                    child.kill()


if __name__ == "__main__":
    unittest.main()
