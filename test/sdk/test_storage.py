# SPDX-License-Identifier: Apache-2.0
import copy
import json
import os
import pathlib
import socket
import tempfile
import subprocess
import sys
import unittest

SDK = pathlib.Path(__file__).resolve().parents[2] / "sdk/storage/etrace_storage.py"


def capture():
    begin = "1970-01-01T00:00:00.000000001Z"
    end = "1970-01-01T00:00:00.000000500Z"
    frame = dict(snapshotHash="snap", observedAt=end, complete=True, configVersion="v1",
                 workloadTotal=2, nextOffset=1, workloads=[dict(id="other")])
    page = dict(clusterId="cluster", policyHash="policy", options=dict(offset=0), frames=[frame])
    second = copy.deepcopy(page)
    second["options"]["offset"] = 1
    last = second["frames"][0]
    del last["nextOffset"]
    last["workloads"] = [dict(id="job", chainTableId="table", tableVersion="1", mapping="Trusted",
                              windowStart=begin, windowEnd=end, exposure="Exposed", coOccurrence="Observed",
                              causality="Unknown")]
    q = dict(complete=True)
    snapshot = dict(apiVersion="snapshot.storage.3fsrf.io/v1alpha1", clusterId="cluster", observedAt=end,
                    quality=q, configVersion="v1", configChangedDuringCapture=False,
                    targets=[dict(id="t", nodeId="node", physicalDevice="/dev/private", diskIndex=1, quality=q)],
                    chains=[dict(id="chain", version="1", orderedTargetIds=["t"], quality=q)],
                    chainTables=[dict(id="table", version="1", chainIds=["chain"], quality=q)])
    disk = dict(id="t", host="server", nodeId="node", physicalDevice="/dev/private", diskIndex=1,
                device="disk", device_generation=2, target_generation=3, host_boot="boot")
    client = dict(request_id="request", attempt=1, operation="WRITE", offset=0, length=4096, file_id="inode",
                  file_generation=3, chunk_id="chunk", chain_id="chain", chain_version="1",
                  table_id="table", table_version="1", issue_ns=10)
    server = dict(request_id="request", attempt=1, target="t", device="disk", device_generation=2, host_boot="boot",
                  io_id="io", offset=0, length=4096, issue_ns=20, complete_ns=80, status="SATISFIED",
                  ack_ns=81, ack_status="SATISFIED", fragment="a", role="head", actual_hit=True)
    commit = dict(host="trainer", status="SATISFIED", at_ns=85, request_id="request", attempt=1,
                  accepted=["io"], predicate="ALL", required=1)
    wait = dict(host="trainer", begin_ns=60, end_ns=86, status="SATISFIED", future_id="f", generation=3)
    checkpoint = dict(id="ckpt", generation=3, shard="s", future_id="f", job_attempt=1, step=0, rank=0)
    return dict(version=1, job="job", capture_id="capture", cluster="cluster", policy_hash="policy",
                snapshot_ref="snap", observed_ns=500, valid_from_ns=1, valid_until_ns=500,
                generation=1, clock_error_ns=0, backend="3fs", snapshot=snapshot, history_pages=[page, second],
                targets=[disk], checkpoint=checkpoint, requests=[client], services=[server], commit=commit, join=wait)


def objects():
    c = capture()
    del c["snapshot"], c["history_pages"]
    c.update(backend="object", endpoint_scope="endpoint", complete=True, missing_reasons=[])
    r = c["requests"][0]
    for name in ("chain_id", "chain_version", "table_id", "table_version", "file_id", "file_generation", "chunk_id"):
        del r[name]
    r.update(bucket_token="bucket", object_token="object", version_id="v1", operation="READ")
    c["services"][0].update(bucket_token="bucket", object_token="object", version_id="v1")
    c["targets"].append(dict(c["targets"][0], id="u", device="other"))
    c["services"].append(dict(c["services"][0], io_id="io2", target="u", device="other", fragment="b"))
    c["routes"] = [dict(request_id="request", attempt=1, target=name, bucket_token="bucket",
                        object_token="object", version_id="v1", endpoint_scope="endpoint") for name in ("t", "u")]
    c["commit"].update(predicate="QUORUM", required=2, accepted=["io", "io2"], decode_ns=83)
    return c


def split_capture():
    c = capture()
    service = c["services"][0]
    service.update(offset=2048, length=2048, service_ns=32, segments=["first", "io"],
                   buffered=True, flush_start_ns=80, flush_end_ns=81, durable=True)
    first = dict(service, io_id="first", offset=0, complete_ns=65)
    for name in ("ack_ns", "ack_status", "segments", "flush_start_ns", "flush_end_ns", "durable"):
        del first[name]
    c["services"].insert(0, first)
    return c


class StorageExporter(unittest.TestCase):
    def run_export(self, c, host, invalid=False):
        self.assertTrue(SDK.is_file(), "missing read-only storage exporter")
        proc = subprocess.run([sys.executable, str(SDK), "--job", "job", "--host", host, "--cluster", "cluster"],
                              input=json.dumps(c), text=True, capture_output=True, timeout=10)
        self.assertNotIn("/dev/private", proc.stdout + proc.stderr)
        if invalid:
            self.assertNotEqual(proc.returncode, 0)
            self.assertFalse(proc.stdout)
            return
        self.assertEqual(proc.returncode, 0, proc.stderr)
        events = json.loads(proc.stdout)["events"]
        for event in events:
            self.assertEqual(event["host_id"], host)
            self.assertEqual(event["job_id"], "job")
        return events

    def test_agent_delivery_preflights_every_tag_and_preserves_storage_ids(self):
        with tempfile.TemporaryDirectory() as root, socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as receiver:
            path = os.path.join(root, "agent")
            receiver.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 128 << 10)
            receiver.bind(path)
            receiver.settimeout(1)
            contract = pathlib.Path(path + ".capabilities")
            for host in ("server", "trainer"):
                expected = self.run_export(capture(), host)
                for ready in (False, True):
                    tags = [34, 35, 38] if ready else [34]
                    contract.write_text(json.dumps(dict(contract_revision=1, payload_tags=tags)))
                    env = dict(os.environ, PYTHONPATH=str(SDK.parent.parent / "framework"))
                    cmd = [sys.executable, str(SDK), "--agent-socket", path, "--job", "job",
                           "--host", host, "--cluster", "cluster"]
                    run = subprocess.run(cmd, env=env, input=json.dumps(capture()), text=True,
                                         capture_output=True, timeout=5)
                    if not ready:
                        self.assertNotEqual(run.returncode, 0)
                        with self.assertRaises(BlockingIOError):
                            receiver.setblocking(False)
                            receiver.recv(65536)
                        receiver.settimeout(1)
                        continue
                    self.assertEqual(run.returncode, 0, run.stderr)
                    self.assertEqual(json.loads(run.stdout)["submitted"], len(expected))
                    self.assertEqual([json.loads(receiver.recv(65536)) for _ in expected], expected)

    def test_paginated_history_and_join(self):
        c = capture()
        server = self.run_export(c, "server")
        first = [e for e in server if "topology_binding" in e]
        self.assertEqual({e["topology_binding"]["relation"] for e in first}, {"stored_on", "served_by"})
        self.assertTrue(all(e["topology_binding"]["complete"] for e in first))
        io = [e for e in server if "storage_io" in e]
        self.assertEqual(io[1]["storage_io"]["accepted"], [io[0]["id"]])
        trainer = self.run_export(c, "trainer")
        self.assertEqual(trainer[0]["storage_io"]["accepted"], [io[1]["id"]])
        self.assertTrue(trainer[1]["storage_io"]["joined"])
        self.assertEqual(trainer[2]["workload_phase"]["boundary_ref"], trainer[1]["id"])
        self.assertEqual(server, self.run_export(c, "server"))
        del c["join"]
        self.assertEqual(len(self.run_export(c, "trainer")), 1)

    def test_scope_stale_placement_and_failed_capture(self):
        for change in ("history", "policy", "disk", "version", "host", "range", "job", "join", "failure"):
            c = capture()
            if change == "history":
                c["history_pages"].pop()
            if change == "policy":
                c["history_pages"][1]["policyHash"] = "other"
            if change == "disk":
                c["targets"][0]["diskIndex"] = 2
            if change == "version":
                c["requests"][0]["chain_version"] = "2"
            if change == "host":
                c["services"][0]["host_boot"] = "new"
            if change == "range":
                c["services"][0]["offset"] = 4096
            if change == "job":
                c["job"] = "other"
            if change == "join":
                c["join"]["generation"] = 4
            if change == "failure":
                c["services"][0]["status"] = "ERROR"
            with self.subTest(change=change):
                self.run_export(c, "trainer", invalid=True)

    def test_measured_cancellation_costs_bind_acknowledgements(self):
        c = objects()
        c["services"][1]["ack_ns"] = 83
        proof = dict(complete=True, no_cancellation=False, equivalent=True, candidates=["io", "io2"],
                     winner_costs={"io": 4, "io2": 5}, cancellation_barrier_ns=4)
        c["commit"].update(predicate="ANY", required=1, accepted=["io"], replay_gate=proof)
        gate = self.run_export(c, "trainer")[0]["storage_io"]["replay_gate"]
        self.assertEqual([w["winner"] for w in gate["winner_costs"]], gate["candidates"])
        self.assertEqual([int(w["cancellation_ns"]) for w in gate["winner_costs"]], [4, 5])
        for costs in ({"io": 4}, {"io": 2, "io2": 4}, {"io": 4, "io2": -1}):
            proof["winner_costs"] = costs
            self.run_export(c, "trainer", invalid=True)
        proof["winner_costs"] = {"io": 4, "io2": 5}
        c["services"][1]["ack_ns"] = 81
        self.run_export(c, "trainer", invalid=True)

    def test_proven_race_and_control_refs(self):
        c = objects()
        c["commit"].update(predicate="ANY", required=1, accepted=["io"], replay_gate=dict(
            complete=True, no_cancellation=True, equivalent=True, candidates=["io", "io2"]))
        trainer = self.run_export(c, "trainer")
        gate = trainer[0]["storage_io"]["replay_gate"]
        self.assertEqual(len(gate["candidates"]), 2)
        self.assertEqual(trainer[1]["storage_io"]["join_begin"]["raw_ns"], str(c["join"]["begin_ns"]))
        c["commit"]["replay_gate"]["candidates"].pop()
        self.run_export(c, "trainer", invalid=True)
        c = capture()
        server = c["services"][0]
        server["context_digest"] = "a" * 64
        server["controls"] = dict(independent=True)
        for key in ("before", "local", "peer", "healthy_device"):
            c["services"].append({**{k: v for k, v in server.items() if k != "controls"}, "io_id": key})
            server["controls"][key] = key
        records = [row for row in self.run_export(c, "server") if "storage_io" in row]
        self.assertEqual(records[0]["storage_io"]["controls"]["before"], records[2]["id"])
        server["controls"]["local"] = "before"
        self.run_export(c, "server", invalid=True)

    def test_physical_splits_buffer_barrier_and_ec(self):
        c = split_capture()
        service = c["services"][1]
        facts = [e["storage_io"] for e in self.run_export(c, "server") if "storage_io" in e]
        self.assertEqual([io["phase"] for io in facts],
                         ["DEVICE_QUEUE", "DEVICE_SERVICE"] * 2 + ["FLUSH_BARRIER", "REPLICA_ACK"])
        self.assertEqual(len(facts[-2]["accepted"]), 2)
        service["length"] = 2047
        self.run_export(c, "server", invalid=True)
        c = objects()
        c["commit"]["decode_start_ns"] = 82
        facts = [e["storage_io"] for e in self.run_export(c, "trainer") if "storage_io" in e]
        self.assertEqual([io["phase"] for io in facts], ["EC_DECODE", "COMMIT", "CONSUME"])

    def test_quorum_requires_versioned_independent_fragments_and_decode(self):
        c = objects()
        io = self.run_export(c, "trainer")[0]["storage_io"]
        self.assertEqual(io["acknowledgement"], "QUORUM")
        self.assertEqual(len(io["accepted"]), 2)
        for change in ("decode", "fragment", "bucket", "winner", "version"):
            invalid = copy.deepcopy(c)
            if change == "decode":
                del invalid["commit"]["decode_ns"]
            if change == "fragment":
                invalid["services"][1]["fragment"] = "a"
            if change == "bucket":
                invalid["services"][1]["bucket_token"] = "other"
            if change == "winner":
                invalid["commit"]["accepted"] = ["io", "io"]
            if change == "version":
                invalid["requests"][0]["version_id"] = ""
            with self.subTest(change=change):
                self.run_export(invalid, "trainer", invalid=True)
        c["commit"].update(predicate="ANY", required=1, accepted=["io2"])
        winner = self.run_export(c, "trainer")[0]["storage_io"]["accepted"]
        self.assertEqual(len(winner), 1)
        self.assertEqual(winner[0], io["accepted"][1])

    def test_route_is_independent_of_server_and_commit(self):
        c = objects()
        c["routes"].pop()
        self.run_export(c, "server", invalid=True)
        c = objects()
        c["routes"][0]["endpoint_scope"] = "another"
        self.run_export(c, "server", invalid=True)

    def test_multipart_needs_real_metadata_ack_and_complete_range(self):
        c = objects()
        request = c["requests"][0]
        request.update(operation="WRITE", upload_id="upload", part_no=1)
        c["requests"].append(dict(request, request_id="second", offset=4096, part_no=2))
        for i, r in enumerate(c["requests"]):
            for source in (c["services"], c["routes"]):
                source[i].update(upload_id="upload", request_id=r["request_id"], part_no=i + 1, offset=i * 4096)
        c["commit"].update(request_id="complete", predicate="ALL", upload_id="upload", bucket_token="bucket",
                           object_token="object", version_id="v1", offset=0, length=8192,
                           complete_status="SATISFIED", metadata_status="SATISFIED")
        result = self.run_export(c, "trainer")[0]["storage_io"]
        self.assertEqual(result["request_id"], "complete")
        self.assertNotIn("part_no", result)
        c["commit"]["metadata_status"] = "ERROR"
        self.run_export(c, "trainer", invalid=True)
        c["commit"].update(metadata_status="SATISFIED", length=8191)
        self.run_export(c, "trainer", invalid=True)

    def test_incomplete_capture_exposes_only_candidates(self):
        c = capture()
        for page in c["history_pages"]:
            page["frames"][0].update(complete=False, missingReasons=["MissingTable"])
        rows = self.run_export(c, "server")
        b = rows[0]["topology_binding"]
        self.assertEqual(b["mapping_quality"], "candidate")
        self.assertEqual(b["missing_reasons"], ["MissingTable"])

    def test_manifest_preserves_history_semantics_and_topology_only_has_no_io(self):
        c = capture()
        cmd = [sys.executable, str(SDK), "--job", "job", "--host", "server", "--cluster", "cluster",
               "--topology-only"]
        def invoke(args):
            process = subprocess.run(args, input=json.dumps(c), text=True, capture_output=True, timeout=10)
            self.assertEqual(process.returncode, 0, process.stderr)
            return json.loads(process.stdout)
        manifest = invoke(cmd + ["--manifest"])
        self.assertEqual(manifest["history"], dict(exposure="Exposed", coOccurrence="Observed", causality="Unknown"))
        self.assertIsNone(manifest["nextOffset"])
        self.assertEqual(manifest["snapshotHash"], "snap")
        self.assertEqual(manifest["pages"], 2)
        self.assertTrue(all("topology_binding" in row for row in invoke(cmd)["events"]))

    def test_identical_placement_deduplicates_across_requests(self):
        capture1 = capture()
        capture2 = dict(capture1, capture_id="second")
        first = self.run_export(capture1, "server")
        second = self.run_export(capture2, "server")
        self.assertEqual(first[:2], second[:2])
        self.assertNotEqual(first[2]["id"], second[2]["id"])

    @unittest.skipUnless(os.environ.get("ETRACE_REPLAY_BIN"), "requires Linux eTrace binary")
    def test_real_protobuf_replay_requires_authoritative_snapshot(self):
        def replay(events, target):
            window = dict(job_id="job", tenant="tenant", begin_ns="1", end_ns="100", revision="1",
                          input_cutoff_ns="500", target=target, events=events)
            run = subprocess.run([os.environ["ETRACE_REPLAY_BIN"], "causality-replay", "--json"],
                                 input=json.dumps(window), capture_output=True, text=True, timeout=10)
            self.assertEqual(run.returncode, 0, run.stderr)
            return json.loads(run.stdout)
        decoded = objects()
        decoded["commit"]["decode_start_ns"] = 82
        for c, count in ((capture(), 3), (objects(), 5), (split_capture(), 7), (decoded, 6)):
            server = self.run_export(c, "server")
            trainer = self.run_export(c, "trainer")
            target = next(e["id"] for e in trainer if e.get("storage_io", {}).get("phase") == "CONSUME")
            complete = replay(server + trainer, target)
            self.assertEqual(complete["status"], "COMPLETE")
            self.assertEqual(len(complete["edges"]), count)
            self.assertTrue(all(edge["grade"] == "SEMANTIC" for edge in complete["edges"]))
            unbound = replay([e for e in server if "storage_io" in e] + trainer, target)
            self.assertEqual(unbound["status"], "PARTIAL")
            self.assertEqual(unbound["root_candidates"], [])

    def test_retry_and_timeout(self):
        c = capture()
        c["requests"].append(dict(c["requests"][0], attempt=2, issue_ns=40))
        c["services"].append(dict(c["services"][0], attempt=2, issue_ns=41, io_id="retry",
                                  retry_of="io", backoff_ns=10))
        failed = c["services"][0]
        failed.update(complete_ns=30, status="TIMED_OUT")
        del failed["ack_ns"], failed["ack_status"]
        c["commit"].update(attempt=2, accepted=["retry"])
        services = [e for e in self.run_export(c, "server") if e.get("storage_io", {}).get("phase") == "DEVICE_SERVICE"]
        self.assertEqual(services[1]["storage_io"]["retry_after"], services[0]["id"])
        c["services"][1]["service_ns"] = 45
        queued = [e for e in self.run_export(c, "server") if "storage_io" in e]
        self.assertEqual(queued[1]["storage_io"]["retry_after"], queued[0]["id"])
        self.assertEqual(queued[2]["storage_io"]["accepted"], [queued[1]["id"]])
        self.assertNotIn("retry_after", queued[2]["storage_io"])
        c["services"][1]["backoff_ns"] = 20
        self.run_export(c, "server", invalid=True)


if __name__ == "__main__":
    unittest.main()
