# SPDX-License-Identifier: Apache-2.0
import base64
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from test_attestation import gpu, ref, stamp


def encoded(text):
    return base64.b64encode(text.encode()).decode()


def identity(kind, token, generation=1):
    return dict(kind=kind, scope="node", generation=generation, opaque_id=encoded(token))


def pin(inventory):
    return hashlib.sha256(json.dumps(inventory, separators=(",", ":"), sort_keys=True).encode()).hexdigest()


class DeviceInventory(unittest.TestCase):
    def setUp(self):
        self.device = gpu("a" * 32, 3)
        self.policy = dict(tenant="tenant", host_id="node", host_boot_id="boot", job_id="selected",
                           device=self.device, physical_device=self.device, sharing="mps", inventory_epoch=7,
                           begin_ns=100, end_ns=190, heartbeat_ttl_ns=80)
        self.receipts, self.events, owners = [], [], []
        for i, job in enumerate(("selected", "other", "system")):
            session, source = f"session{i}", f"source{i}"
            owner = dict(job_id=job, role="server" if i == 2 else "client", capture_job_id="selected",
                         host_tgid=10 + i, namespace_tgid=1, pid_namespace=77 + i, process_generation=9,
                         source=source, attestor=f"proof{i}", epoch=4, contexts=[22], session=session)
            owners.append(owner)
            self.receipts.append(dict(job_id="selected", host_id="node", device=self.device,
                                      physical_device=self.device, source=source, epoch=4, opened=stamp(90),
                                      watermark=stamp(200), closed=stamp(210), first_seq=1, last_seq=1,
                                      event_count=1, sampled=False, dropped=0, records=[["cuda_kernel", 105, 125]],
                                      classes=["communication", "compute", "copy"],
                                      sync_contexts=[dict(context=22, completed_ns=200, event=ref(session, 2))]))
            context = identity("cuda_context", session + ":22")
            scope = dict(host_boot_id="boot", process=identity("process", f"boot:{10+i}", 9),
                         host_tgid=10+i, namespace_tgid=1, pid_namespace=77+i)
            common = dict(job_id="selected", host_id="node", provider="etrace-cupti")
            self.events.extend([
                dict(common, stamp=stamp(105), id=ref(source, 1), resources=[self.device, context],
                     execution_scope=dict(scope, context=context, device=self.device, physical_device=self.device),
                     activity=dict(activity_kind="cuda_kernel", end=stamp(125))),
                dict(common, stamp=stamp(150), id=ref(session, 1), resources=[self.device],
                     execution_scope=dict(scope, device=self.device, physical_device=self.device),
                     activity=dict(activity_kind="coverage_heartbeat", coverage_heartbeat=dict(
                         source=source, epoch=4, last_seq=1, event_count=1, agent_received=1, agent_persisted=1,
                         watermark=stamp(125)))),
                dict(common, stamp=stamp(191), id=ref(session, 2), resources=[context],
                     execution_scope=dict(scope, context=context), activity=dict(activity_kind="cuda_sync", end=stamp(200)))])
        self.inventory = dict(version=1, tenant="tenant", host_id="node", host_boot_id="boot",
                              device=self.device, physical_device=self.device, sharing="mps", inventory_epoch=7,
                              sealed=True, first_seq=1, last_seq=2, dropped=0, sampled=False, watermark_ns=300,
                              clock_error_ns=1, frames=[
                                  dict(sequence=1, begin_ns=1, end_ns=80, owner_count=2, complete=True,
                                       owners=copy.deepcopy([owners[0], owners[2]])),
                                  dict(sequence=2, begin_ns=80, end_ns=300, owner_count=3, complete=True,
                                       owners=owners)])
        self.policy["inventory_sha256"] = pin(self.inventory)

    def run_inventory(self, repin=False):
        from etrace_device_coverage import attest_inventory
        if repin:
            self.policy["inventory_sha256"] = pin(self.inventory)
        return attest_inventory(self.policy, self.inventory, self.receipts, self.events, [])

    def changes(self):
        before, current = self.inventory.pop("frames")
        remote = current["owners"][1]
        self.inventory.update(version=2, last_seq=3, changes=[
            dict(sequence=1, at_ns=1, complete=True, owner_count=2, snapshot=before["owners"]),
            dict(sequence=2, at_ns=80, complete=True, owner_count=3, attach=[remote], detach=[]),
            dict(sequence=3, at_ns=240, complete=True, owner_count=2, attach=[],
                 detach=[dict(host_tgid=remote["host_tgid"], process_generation=remote["process_generation"])])])
        return self.inventory["changes"]

    def test_replays_allocator_changes_and_seals_the_stable_owner_interval(self):
        self.changes()
        config, proofs = self.run_inventory(True)
        self.assertEqual(len(config["device_sources"]), 3)
        self.assertEqual(len(proofs), 6)
        for bad in ("generation", "count", "sequence", "stale", "crossing", "double", "partial", "ambiguous"):
            self.setUp()
            initial, enter, leave = self.changes()
            if bad == "generation":
                leave["detach"][0]["process_generation"] += 1
            if bad == "count":
                enter["owner_count"] -= 1
            if bad == "sequence":
                leave["sequence"] += 1
            if bad == "stale":
                leave["at_ns"] = 75
            if bad == "crossing":
                leave["at_ns"] = 140
            if bad == "double":
                enter["attach"] *= 2
            if bad == "partial":
                initial["complete"] = False
            if bad == "ambiguous":
                self.inventory["frames"] = []
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.run_inventory(True)

    def test_cross_job_owners_require_already_authorized_job_streams(self):
        config, proofs = self.run_inventory()
        self.assertEqual(len(config["device_sources"]), 3)
        self.assertEqual({s["job"] for s in config["device_sources"]}, {"selected"})
        self.assertEqual(config["device_sources"][1]["device"], "a" * 32)
        self.assertNotIn("other", json.dumps([config, proofs]))
        self.assertEqual(len(proofs), 6)
        self.assertEqual({e["id"]["source_instance"] for e in proofs},
                         {s["attestor"] for s in config["device_sources"]})
        self.assertTrue(all(e["coverage_manifest"]["sharing"] == "mps" for e in proofs))
        self.inventory["frames"][1]["owners"][1]["capture_job_id"] = "other"
        with self.assertRaises(ValueError):
            self.run_inventory(True)

    def test_manifest_identity_changes_with_the_pinned_inventory(self):
        config, _ = self.run_inventory()
        self.inventory["inventory_epoch"] += 1
        self.policy["inventory_epoch"] += 1
        fresh, _ = self.run_inventory(True)
        self.assertNotEqual(config["device_sources"][0]["attestor"], fresh["device_sources"][0]["attestor"])

    def test_owner_changes_or_bad_seals_never_authorize_coverage(self):
        for bad in ("digest", "epoch", "gap", "expiry", "transition", "outside", "partial", "unsampled",
                    "server", "count", "source", "tgid", "job", "boot", "dropped", "watermark"):
            self.setUp()
            data = self.inventory
            first, last = data["frames"]
            owners = last["owners"]
            if bad == "digest":
                data["tenant"] = "another"
            elif bad == "epoch":
                data["inventory_epoch"] += 1
            elif bad == "gap":
                first["end_ns"] -= 1
            elif bad == "expiry":
                last["end_ns"] = 204
            elif bad == "transition":
                first["end_ns"] = last["begin_ns"] = 105
            elif bad == "outside":
                self.policy["end_ns"] = 201
            elif bad == "partial":
                last["complete"] = False
            elif bad == "unsampled":
                data["sampled"] = True
            elif bad == "server":
                owners[-1]["role"] = "client"
            elif bad == "count":
                owners.pop()
            elif bad == "source":
                owners[1]["attestor"] = owners[0]["source"]
            elif bad == "tgid":
                owners[0]["host_tgid"] = owners[1]["host_tgid"]
            elif bad == "job":
                owners[0]["job_id"] = "other"
            elif bad == "boot":
                data["host_boot_id"] = "previous"
            elif bad == "dropped":
                data["dropped"] = 1
            else:
                data["watermark_ns"] = 201
            with self.subTest(case=bad), self.assertRaises(ValueError):
                self.run_inventory(bad != "digest")

    def test_process_identity_loss_and_heartbeat_expiry_block_all_proofs(self):
        for bad in ("generation", "namespace", "context", "agent", "heartbeat", "gap", "mixed", "unknown",
                    "receipt", "sync", "loss"):
            self.setUp()
            scope = self.events[0]["execution_scope"]
            if bad == "generation":
                scope["process"]["generation"] += 1
            elif bad == "namespace":
                scope["pid_namespace"] += 1
            elif bad == "context":
                scope["context"] = identity("cuda_context", "session1:22")
            elif bad == "agent":
                self.events[1]["activity"]["coverage_heartbeat"]["agent_received"] = 0
            elif bad == "heartbeat":
                self.policy["heartbeat_ttl_ns"] = 50
            elif bad == "gap":
                self.events.append(dict(job_id="selected", gap=dict(reason="lost")))
            elif bad == "mixed":
                self.events[2]["job_id"] = "other"
            elif bad == "unknown":
                self.events.append(dict(self.events[0], id=ref("unregistered", 1)))
            elif bad == "receipt":
                self.receipts.pop()
            elif bad == "sync":
                self.events[2]["execution_scope"].pop("context")
            else:
                self.receipts[-1]["dropped"] = 1
            with self.subTest(case=bad), self.assertRaises(ValueError):
                self.run_inventory()

    def test_dynamic_owner_lifetime_and_late_join_gap(self):
        _, enter, leave = self.changes()
        enter["at_ns"], leave["at_ns"] = 110, 180
        receipt = self.receipts[1]
        receipt.update(opened=stamp(115), watermark=stamp(165), closed=stamp(175),
                       records=[["cuda_kernel", 120, 125]])
        receipt["sync_contexts"][0]["completed_ns"] = 165
        self.events[3]["stamp"] = stamp(120)
        self.events[5]["stamp"] = stamp(155)
        self.events[5]["activity"]["end"] = stamp(165)
        config, proofs = self.run_inventory(True)
        self.assertEqual(len(proofs), 6)
        self.assertEqual([(r["owner_begin_ns"], r["owner_end_ns"]) for r in config["device_sources"]],
                         [(100, 190), (109, 181), (100, 190)])
        self.assertEqual(proofs[2]["stamp"], stamp(115))
        self.assertEqual(proofs[3]["coverage_manifest"]["watermark"], stamp(165))
        self.receipts[1]["opened"] = stamp(109)
        with self.assertRaises(ValueError):
            self.run_inventory()

    def test_heartbeat_cannot_regress_or_end_before_agent_catch_up(self):
        for field in ("agent_received", "agent_persisted", "watermark", "stalled", "backwards"):
            self.setUp()
            pulse = self.events[1]["activity"]["coverage_heartbeat"]
            if field == "stalled":
                pulse["agent_persisted"] = 0
            elif field == "backwards":
                later = copy.deepcopy(self.events[1])
                later.update(id=ref("session0", 3), stamp=stamp(170))
                later["activity"]["coverage_heartbeat"]["watermark"] = stamp(124)
                self.events.append(later)
            else:
                del pulse[field]
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.run_inventory()

    def test_private_journal_is_idempotent_and_rejects_overlapping_replacement(self):
        from etrace_inventory_feed import register
        with tempfile.TemporaryDirectory() as directory:
            config, _ = self.run_inventory()
            register(directory, self.policy, config)
            register(directory, self.policy, config)
            path, = Path(directory).glob("*.json")
            data = json.loads(path.read_bytes())
            self.assertEqual(len(data["frames"]), 1)
            self.assertEqual(data["frames"][0]["sources"], config["device_sources"])
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            config["device_sources"][0]["epoch"] += 1
            with self.assertRaises(ValueError):
                register(directory, self.policy, config)

    def test_continuous_registration_does_not_ack_failed_or_conflicting_windows(self):
        from etrace_device_coverage import publish_frame
        from etrace_inventory_feed import drain
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            inbox = root / "inbox"
            inbox.mkdir(mode=0o700)
            published = []
            frame = dict(policy=self.policy, inventory=self.inventory, events=self.events, receipts=self.receipts)
            path = inbox / (pin(frame) + ".json")
            path.write_text(json.dumps(frame))

            def publish(data):
                publish_frame(directory, data, False, published.extend)

            with self.assertRaises(OSError):
                drain(str(inbox), lambda data: (_ for _ in ()).throw(OSError("socket unavailable")))
            self.assertTrue(path.exists())
            self.assertEqual(drain(str(inbox), publish), 1)
            self.assertEqual(len(published), 6)
            self.assertFalse(path.exists())
            self.assertEqual(drain(str(inbox), publish), 0)
            frame["policy"]["inventory_epoch"] += 1
            path.write_text(json.dumps(frame))
            with self.assertRaises(ValueError):
                drain(str(inbox), publish)
            self.assertEqual(len(published), 6)
            self.assertTrue(path.exists())

    def test_cli_only_writes_valid_worker_config(self):
        sdk = Path(__file__).resolve().parents[2] / "sdk/framework/etrace_device_coverage.py"
        with tempfile.TemporaryDirectory() as directory:
            cmd = [sys.executable, str(sdk), "--device-sources"]
            for name, value in [("input", dict(events=self.events)), ("policy", self.policy),
                                ("inventory", self.inventory), ("receipt", dict(receipts=self.receipts))]:
                path = Path(directory) / name
                path.write_text(json.dumps(value))
                cmd.extend(["--" + name, str(path)])
            run = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
            self.assertEqual(run.returncode, 0, run.stderr)
            self.assertEqual(json.loads(run.stdout), self.run_inventory()[0])
