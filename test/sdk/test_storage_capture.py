# SPDX-License-Identifier: Apache-2.0
import json
import importlib.util
import os
from pathlib import Path
import subprocess
import secrets
import sys
import tempfile
import unittest

from test_storage import capture, objects

SDK = Path(__file__).resolve().parents[2] / "sdk/storage"
sys.path.insert(0, str(SDK))


class NativeStorage(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.native = Path(directory.name) / "native"
        if (SDK / "storage_capture.cpp").is_file():
            subprocess.run([os.environ.get("CXX", "c++"), "-std=c++20", "-Wall", "-Wextra", "-Werror", "-pthread",
                            "-I", str(SDK), str(SDK / "storage_capture.cpp"),
                            str(Path(__file__).with_name("storage_capture.cpp")), "-lz", "-o", str(cls.native)],
                           check=True, timeout=90)

    def prepare(self, mode):
        self.assertTrue(self.native.is_file())
        private = tempfile.TemporaryDirectory()
        self.addCleanup(private.cleanup)
        root = Path(private.name)
        subprocess.run([str(self.native), str(root), mode], check=True, timeout=10)
        base = objects() if mode in ("object", "multipart") else capture()
        if mode == "multipart":
            for index, route in enumerate(base["routes"]):
                route.update(upload_id="upload", part_no=index + 1, request_id=("request", "second")[index])
        for key in ("checkpoint", "join", "commit", "services", "requests"):
            del base[key]
        return root, base

    def assemble(self, root, base):
        import storage_capture
        sources = [("client", "trainer", "trainer-boot", root / "client"),
                   ("server", "server", "boot", root / "server"),
                   ("trainer", "trainer", "trainer-boot", root / "trainer")]
        return storage_capture.assemble(base, sources)

    def test_native_export_including_flush_and_consumer(self):
        for mode in ("3fs", "object", "async"):
            root, base = self.prepare(mode)
            data = self.assemble(root, base)
            import etrace_storage
            server = etrace_storage.export(data, host="server", cluster="cluster", job="job")
            trainer = etrace_storage.export(data, host="trainer", cluster="cluster", job="job")
            phases = [x["storage_io"]["phase"] for x in server["events"] if "storage_io" in x]
            self.assertEqual(phases, ["DEVICE_QUEUE", "DEVICE_SERVICE"]
                             + ([] if mode == "object" else ["FLUSH_BARRIER"]) + ["REPLICA_ACK"])
            self.assertEqual(len(trainer["events"]), 1 if mode == "async" else 3)
            self.assertNotIn("private", json.dumps(server))
            if os.environ.get("ETRACE_PROTO_TEST"):
                from causality.v1.service_pb2 import FactBatch
                from google.protobuf.json_format import ParseDict
                for batch in (server, trainer):
                    ParseDict(batch, FactBatch())

    def test_future_cannot_resume_in_another_trainer_boot(self):
        import storage_capture
        import zlib
        root, base = self.prepare("3fs")
        header, checkpoint, join, _ = (root / "trainer").read_bytes().splitlines(keepends=True)
        for name, boot, row in [("trainer", b"trainer-boot", checkpoint), ("restart", b"restarted", join)]:
            body = header.replace(b"trainer-boot", boot) + row
            path = root / name
            path.write_bytes(body + f"SEAL\t1\t{zlib.crc32(body)}\n".encode())
            path.chmod(0o600)
        sources = [("client", "trainer", "trainer-boot", root / "client"),
                   ("server", "server", "boot", root / "server"),
                   ("trainer", "trainer", "trainer-boot", root / "trainer"),
                   ("trainer", "trainer", "restarted", root / "restart")]
        for order in (sources, sources[::-1]):
            with self.assertRaisesRegex(ValueError, "trainer"):
                storage_capture.assemble(base, order)

    def test_missing_flush_or_corrupt_source_never_exports(self):
        for failure in ("missing", "tail", "crc", "job", "device", "generation", "symlink"):
            root, base = self.prepare(failure)
            path = root / "server"
            if failure == "tail":
                path.write_bytes(path.read_bytes()[:-1])
            elif failure == "crc":
                path.write_bytes(path.read_bytes().replace(b"disk", b"fake"))
            elif failure == "job":
                base["job"] = "another"
            elif failure == "device":
                base["targets"][0]["device_generation"] += 1
            elif failure == "generation":
                base["targets"][0]["target_generation"] += 1
            elif failure == "symlink":
                path.rename(root / "moved")
                path.symlink_to(root / "moved")
            with self.assertRaises((ValueError, OSError)):
                self.assemble(root, base)

    def test_lost_or_invalid_records_poison_seal(self):
        for mode in ("overflow", "invalid"):
            root, _ = self.prepare(mode)
            self.assertFalse((root / "client").exists())

    def test_concurrent_producers_retire_before_sealing(self):
        root, _ = self.prepare("concurrent")
        self.assertEqual(len((root / "client").read_text().splitlines()), 130)

    def test_split_ack_and_multipart_associations(self):
        root, base = self.prepare("split")
        data = self.assemble(root, base)
        self.assertEqual(data["services"][-1]["segments"], ["first", "io"])
        root, base = self.prepare("multipart")
        data = self.assemble(root, base)
        self.assertEqual(data["commit"]["accepted"], ["io", "io2"])
        self.assertEqual(data["commit"]["length"], 8192)
        base["endpoint_scope"] = "other"
        with self.assertRaises(ValueError):
            self.assemble(root, base)

    def test_rpc_and_server_trace_match_independent_chunk(self):
        root, base = self.prepare("rpc")
        data = self.assemble(root, base)
        self.assertEqual(data["services"][0]["threefs"]["chunk_id"], "chunk")
        root, base = self.prepare("stale")
        with self.assertRaises(ValueError):
            self.assemble(root, base)
        root, _ = self.prepare("foreign")
        self.assertFalse((root / "server").exists())

    def test_native_batch_read_and_failed_observation_preserve_request(self):
        root, base = self.prepare("batch-read")
        data = self.assemble(root, base)
        self.assertEqual(data["requests"][0]["operation"], "READ")
        self.assertEqual(data["services"][0]["threefs"]["operation"], "READ")
        root, _ = self.prepare("bad-batch")
        self.assertFalse((root / "client").exists())

    def test_short_native_write_and_secondary_ack(self):
        import etrace_storage
        root, base = self.prepare("short")
        data = self.assemble(root, base)
        self.assertEqual(data["services"][0]["completed_length"], 2048)
        self.assertEqual(data["services"][0]["writeback_id"], "wb")
        root, base = self.prepare("both")
        data = self.assemble(root, base)
        server = etrace_storage.export(data, host="server", cluster="cluster", job="job")
        self.assertEqual({e["storage_io"]["request_id"] for e in server["events"]
                          if e.get("storage_io", {}).get("phase") == "REPLICA_ACK"}, {"request", "second"})

    def test_merge_uses_observed_physical_identity(self):
        root, base = self.prepare("merged")
        data = self.assemble(root, base)
        self.assertEqual(data["services"][0].get("physical_id"), "bio")
        self.assertEqual([r["request_id"] for r in data["services"][0]["merged"]], ["request", "second"])

    @unittest.skipUnless(importlib.util.find_spec("botocore"), "optional botocore scheduler")
    def test_s3_client_hooks_require_version_and_hide_object_names(self):
        self.assertTrue((SDK / "etrace_s3.py").is_file())
        from botocore.session import get_session
        from botocore.stub import Stubber
        from etrace_s3 import S3Observer
        from unittest.mock import patch
        import storage_capture
        session = get_session()
        client = session.create_client("s3", region_name="us-east-1", aws_access_key_id=secrets.token_hex(16),
                                       aws_secret_access_key=secrets.token_hex(32))
        self.addCleanup(client.close)
        names = dict(request="request", bucket="bucket", object="object", version="v1", endpoint="endpoint")
        expected = {"Bucket": "private-bucket", "Key": "private/folder/name"}
        for versioned in (True, False):
            root, base = self.prepare("object")
            response = dict(ContentLength=4096, ResponseMetadata=dict(RequestId="s3-request", RetryAttempts=0))
            if versioned:
                response["VersionId"] = "object-version"
            with Stubber(client) as stub, S3Observer(client, lambda kind, value: names[kind]) as observer:
                stub.add_response("get_object", response, expected)
                with patch("etrace_s3.time.time_ns", return_value=10):
                    self.assertEqual(client.get_object(**expected), response)
            if not versioned:
                self.assertEqual(observer.dropped, 1)
                with self.assertRaises(ValueError):
                    observer.seal(root / "s3", base, host="trainer", boot="trainer-boot")
                continue
            observer.seal(root / "s3", base, host="trainer", boot="trainer-boot")
            self.assertNotIn(b"private", (root / "s3").read_bytes())
            sources = [("client", "trainer", "trainer-boot", root / "s3"),
                       ("server", "server", "boot", root / "server")]
            sources.append(("trainer", "trainer", "trainer-boot", root / "trainer"))
            with self.assertRaises(ValueError):
                storage_capture.assemble(base, sources)
            commit = dict(host="trainer", request_id="request", attempt=1, accepted=["io"], required=1,
                          predicate="ANY", at_ns=85, status="SATISFIED")
            observer.seal(root / "bound", base, host="trainer", boot="trainer-boot", commit=commit)
            sources[0] = ("client", "trainer", "trainer-boot", root / "bound")
            self.assertEqual(storage_capture.assemble(base, sources)["commit"], commit)

    def test_bound_target_hooks_reconstruct_merged_bio_short_completion_and_page_generation(self):
        from etrace_storage import export
        root, base = self.prepare("device")
        data = self.assemble(root, base)
        vector, placement = self.prepare("vector")
        self.assertEqual(self.assemble(vector, placement), data)
        rows = data["services"]
        self.assertEqual(sorted(s["length"] for s in rows), [1024, 1024, 2048])
        self.assertEqual(len({s["physical_id"] for s in rows}), 2)
        self.assertEqual(sum(len(s.get("segments", [])) for s in rows), 3)
        result = export(data, job="job", cluster="cluster", host="server")
        if os.environ.get("ETRACE_PROTO_TEST"):
            from causality.v1.service_pb2 import FactBatch
            from google.protobuf.json_format import ParseDict
            ParseDict(result, FactBatch())
        for event in result["events"]:
            if "storage_io" in event:
                self.assertTrue({"storage_pages", "storage_bio", "storage_writeback"}
                                <= {r["kind"] for r in event["resources"]})
        root, base = self.prepare("invalid-page")
        with self.assertRaises(ValueError):
            self.assemble(root, base)
