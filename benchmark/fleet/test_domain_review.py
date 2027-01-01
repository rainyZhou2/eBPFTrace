# SPDX-License-Identifier: Apache-2.0

from copy import deepcopy
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, call, patch
from urllib.parse import parse_qs, urlsplit

from domain_capture import capture, expect_offline, keeper
from domain_review import PHASES, lease_name, review, validate_plan
from assurance import digest, encoded, save

SECOND = 10**9
START = 1700000000


def registration():
    hosts = [dict(node=f"n{i}", node_uid=f"node-{i}", zone=f"zone-{i}", physical_host=f"machine-{i}",
                  provider_id=f"cloud://i-{i}", worker=f"w{i}", pod_uid=f"pod-{i}", holder=f"worker-{i}",
                  keeper=f"k{i}", server_id=i+1, replica=f"r{i}", clickhouse=f"c{i}") for i in range(3)]
    return dict(schema="etrace.zone-exercise/v1", run_id="test", attempt_id="test-attempt",
                environment="dedicated_hardware", cluster_uid="test-cluster", victim="n0", hosts=hosts,
                observer="observer", authority="scheduler", injector="operator", namespace="etrace",
                start_ns=START*SECOND, expires_ns=(START+600)*SECOND, clock_error_ns=1000000,
                tenant="t", job="j", diagnosis_id="a"*64, window_begin_ns=10, window_end_ns=20,
                api="api", api_port=443, keeper_port=9181, clickhouse_port=8443)


def lease(plan, revision, version, holder=""):
    proof = dict(revision=revision, token=revision, cutoff=100+revision, digest=str(revision)*64, root="")
    return dict(kind="Lease", apiVersion="coordination.k8s.io/v1",
                metadata=dict(uid="fixed-lease", resourceVersion=str(version), name=lease_name(plan),
                              namespace="etrace", annotations={"etrace.io/publication": encoded(proof).decode()}),
                spec=dict(leaseTransitions=revision, holderIdentity=holder))


def event(plan, revision, seconds):
    worker = plan["hosts"][revision-1]
    return dict(apiVersion="audit.k8s.io/v1", stage="ResponseComplete", verb="update", auditID=f"id-{revision}",
                requestReceivedTimestamp=datetime.fromtimestamp(START+seconds-1, timezone.utc).isoformat(),
                responseStatus=dict(code=200), stageTimestamp=datetime.fromtimestamp(
                    START+seconds, timezone.utc).isoformat(),
                objectRef=dict(resource="leases", namespace="etrace", name=lease_name(plan)),
                user=dict(extra={"authentication.kubernetes.io/pod-uid": [worker["pod_uid"]]}),
                requestObject=lease(plan, revision, 10*revision, worker["holder"]),
                responseObject=lease(plan, revision, 10*revision+1, worker["holder"]))


def snapshot(plan, phase, prior):
    index = PHASES.index(phase)
    timestamp = (START + 10*(index+1))*SECOND
    isolated = phase in ("isolated", "takeover")
    revision = 1 + int(index >= 2)
    active = {h["replica"]: int(not isolated or i != 0) for i, h in enumerate(plan["hosts"])}

    def get(_context, host, port, path, headers=None):
        if host == "api":
            if path.endswith("/kube-system"):
                return encoded(dict(metadata=dict(uid=plan["cluster_uid"])))
            if "/leases/" in path:
                return encoded(lease(plan, revision, 10*revision+2))
            i = int(path[-1])
            member = plan["hosts"][i]
            ready = "Unknown" if isolated and not i else "True"
            status = dict(conditions=[dict(type="Ready", status=ready)])
            if "/nodes/" in path:
                return encoded(dict(metadata=dict(uid=member["node_uid"], name=member["node"],
                                                  labels={"topology.kubernetes.io/zone": member["zone"]}),
                                    spec=dict(providerID=member["provider_id"]), status=status))
            return encoded(dict(metadata=dict(name=member["worker"], uid=member["pod_uid"]),
                                spec=dict(nodeName=member["node"]), status=status))
        query = parse_qs(urlsplit(path).query)["query"][0]
        if not query.startswith("SELECT "):
            raise AssertionError("not a read-only query")
        if "system.replicas" in query:
            return encoded(dict(replica_name="r"+host[-1], zookeeper_path="/table/path", is_readonly=0,
                                is_session_expired=0, total_replicas=3, active_replicas=sum(active.values()),
                                replica_is_active=active))
        return b"".join(encoded(dict(revision=str(i), observed_cutoff=str(100+i), publication_sha256=str(i)*64, variants=1))
                        for i in range(1, revision+1))

    def keeper(_context, host, port):
        leader = int(host[-1]) == int(index > 0)
        return dict(server_id=int(host[-1])+1, state="leader" if leader else "follower",
                    synced=sum(active.values())-1 if leader else None)

    with patch("domain_capture.get", get), patch("domain_capture.keeper", keeper), \
            patch("domain_capture.socket.create_connection", side_effect=ConnectionRefusedError), \
            patch("domain_capture.time.time_ns", side_effect=[timestamp, timestamp + SECOND]):
        return capture(plan, phase, prior, dict(kube=None, keeper=None, clickhouse=None), "read-only")


class DomainReview(unittest.TestCase):
    def setUp(self):
        self.plan = registration()
        self.snapshots = {}
        prior = None
        for phase in PHASES:
            row = snapshot(self.plan, phase, prior)
            self.snapshots[phase] = row
            prior = digest(encoded(row))
        self.commits = [event(self.plan, 1, 5), event(self.plan, 2, 25)]

    def check(self):
        return review(self.plan, self.snapshots, self.commits)

    def test_offline_chain_and_cli(self):
        self.assertFalse(self.check()["release_eligible"])
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            plan = save(directory / "plan", self.plan)
            commits = [save(directory / str(i), row) for i, row in enumerate(self.commits)]
            for name, row in self.snapshots.items():
                last = save(directory / f"{name}.json", row)
            command = [sys.executable, str(Path(__file__).with_name("domain_review.py")), directory / "plan",
                       directory, "--plan-sha256", plan, "--restored-sha256", last,
                       "--commits", directory/"0", directory/"1", "--commit-sha256", *commits, "--out", directory/"out"]
            result = subprocess.run(command, capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 0, result.stdout)
            command[-3] = "f"*64
            result = subprocess.run(command, capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 2)
            self.assertIn(b"artifact digest changed", result.stdout)

    def test_reject_same_host_zone_provider_and_voter(self):
        for key in ("physical_host", "zone", "provider_id", "server_id", "node_uid", "pod_uid"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                plan = deepcopy(self.plan)
                plan["hosts"][1][key] = plan["hosts"][0][key]
                validate_plan(plan)

    def test_placement_or_lease_uid_changed(self):
        self.snapshots["restored"]["members"]["n1"]["zone"] = "zone-0"
        with self.assertRaisesRegex(ValueError, "placement"):
            self.check()
        self.snapshots["restored"]["members"]["n1"]["zone"] = "zone-1"
        self.snapshots["restored"]["lease"]["metadata"]["uid"] = "replacement"
        with self.assertRaisesRegex(ValueError, "replacement"):
            self.check()

    def test_quorum_and_isolation(self):
        members = self.snapshots["isolated"]["members"]
        members["n0"]["ready"] = "True"
        with self.assertRaisesRegex(ValueError, "isolation"):
            self.check()
        members["n0"]["ready"] = "Unknown"
        members["n1"]["keeper"]["synced"] = 0
        with self.assertRaisesRegex(ValueError, "followers"):
            self.check()
        members["n1"]["keeper"]["synced"] = 1
        members["n2"]["keeper"].update(state="leader", synced=1)
        with self.assertRaisesRegex(ValueError, "leadership"):
            self.check()

    def test_replica_lag_and_conflict(self):
        members = self.snapshots["restored"]["members"]
        state = members["n2"]["storage"]["state"]
        state["is_session_expired"] = 1
        with self.assertRaisesRegex(ValueError, "session"):
            self.check()
        state["is_session_expired"] = 0
        members["n2"]["storage"]["history"][1]["variants"] = 2
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.check()

    def test_rewriting_all_replicas_is_not_recovery(self):
        for phase in ("takeover", "restored"):
            row = self.snapshots[phase]
            for name, member in row["members"].items():
                if member["storage"]:
                    member["storage"]["history"][0]["publication_sha256"] = "c"*64
        self.snapshots["restored"]["prior_sha256"] = digest(encoded(self.snapshots["takeover"]))
        with self.assertRaisesRegex(ValueError, "history"):
            self.check()

    def test_fence_must_advance_after_isolation(self):
        self.snapshots["isolated"]["lease"]["spec"]["leaseTransitions"] = 2
        for phase, previous in (("takeover", "isolated"), ("restored", "takeover")):
            self.snapshots[phase]["prior_sha256"] = digest(encoded(self.snapshots[previous]))
        with self.assertRaisesRegex(ValueError, "fence"):
            self.check()

    def test_keeper_commands_and_duplicates(self):
        tls = MagicMock()
        stream = tls.wrap_socket.return_value.__enter__.return_value
        stream.makefile.side_effect = [BytesIO(b"server_id=3\n"), BytesIO(
            b"zk_server_state\tleader\nzk_synced_followers\t2\n"), BytesIO(b"server_id=3\nserver_id=3\n")]
        with patch("domain_capture.socket.create_connection"):
            self.assertEqual(keeper(tls, "k2", 9181), dict(state="leader", server_id=3, synced=2))
            self.assertEqual(stream.sendall.call_args_list, [call(b"conf"), call(b"mntr")])
            with self.assertRaisesRegex(ValueError, "ambiguous"):
                keeper(tls, "k2", 9181)

    def test_wrong_publisher_and_stale_commit(self):
        self.commits[1]["user"] = self.commits[0]["user"]
        with self.assertRaisesRegex(ValueError, "publisher"):
            self.check()
        self.commits[1] = event(self.plan, 2, 19)
        with self.assertRaisesRegex(ValueError, "outside"):
            self.check()

    def test_reordered_or_missing_observation(self):
        self.snapshots["takeover"]["prior_sha256"] = "b"*64
        with self.assertRaisesRegex(ValueError, "chain"):
            self.check()

    def test_transport_failures_are_not_isolation(self):
        with patch("domain_capture.socket.create_connection", side_effect=ssl.SSLCertVerificationError):
            with self.assertRaises(ssl.SSLCertVerificationError):
                expect_offline("k0", 9181)
        with patch("domain_capture.socket.create_connection"):
            with self.assertRaisesRegex(ValueError, "accepts connections"):
                expect_offline("k0", 9181)
