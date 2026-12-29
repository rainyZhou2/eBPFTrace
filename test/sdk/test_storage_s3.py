# SPDX-License-Identifier: Apache-2.0
import importlib.util
import io
from pathlib import Path
import secrets
import sys
import tempfile
import unittest
from unittest.mock import patch

from test_storage import objects

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk/storage"))
from storage_capture import _journal, _request, MAX_BYTES


def opaque(kind, raw):
    if kind == "request":
        return raw.split("-")[-1]
    return dict(endpoint="endpoint", bucket="bucket", object="object", version="v1", upload="upload")[kind]


@unittest.skipUnless(importlib.util.find_spec("botocore"), "requires optional botocore")
class S3Observations(unittest.TestCase):
    def setUp(self):
        from botocore.session import get_session
        from botocore.config import Config
        self.client = get_session().create_client("s3", region_name="us-east-1",
            aws_access_key_id=secrets.token_hex(16), aws_secret_access_key=secrets.token_hex(32),
            config=Config(retries={"mode": "standard", "total_max_attempts": 2}))
        self.addCleanup(self.client.close)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "client"
        self.base = objects()
        self.params = dict(Bucket="private-bucket", Key="private/key")

    def seal(self, observer, commit=None):
        observer.seal(self.path, self.base, host="trainer", boot="boot", commit=commit)
        self.assertNotIn(b"private", self.path.read_bytes())
        scope = ["job", "cluster", "capture", "snap", "trainer", "boot", "client"]
        return list(_journal(self.path, scope, [MAX_BYTES]))

    def test_multipart_version_only_after_exact_completion(self):
        from botocore.stub import Stubber
        from etrace_s3 import S3Observer
        for match in (False, True):
            with Stubber(self.client) as stub, S3Observer(self.client, opaque) as observer:
                upload = dict(self.params, UploadId="private-upload")
                parts = []
                for n in (1, 2):
                    tag = f"private-tag{n}"
                    response = dict(ETag=tag, ResponseMetadata=dict(RequestId=f"private-{n}", RetryAttempts=0))
                    stub.add_response("upload_part", response)
                    self.client.upload_part(**upload, Body=b"data", PartNumber=n, ContentLength=4)
                    parts.append(dict(PartNumber=n, ETag=tag))
                if not match:
                    parts[1]["ETag"] = "wrong"
                result = dict(VersionId="private-version", ResponseMetadata=dict(RequestId="private-end",
                                                                                 RetryAttempts=0))
                stub.add_response("complete_multipart_upload", result)
                self.client.complete_multipart_upload(**upload, MultipartUpload=dict(Parts=parts))
            commit = dict(host="trainer", request_id="end", attempt=1, predicate="ALL", required=2,
                          accepted=["io1", "io2"], status="SATISFIED", at_ns=10,
                          metadata_status="SATISFIED")
            if not match:
                with self.assertRaises(ValueError):
                    self.seal(observer, commit)
                continue
            rows = self.seal(observer, commit)
            requests = [_request(k, r, self.base) for k, r in rows if k == "OBJECT"]
            self.assertEqual([(r["part_no"], r["offset"], r["version_id"]) for r in requests],
                             [(1, 0, "v1"), (2, 4, "v1")])
            self.assertEqual(rows[-1][0], "MULTIPART")

    def test_real_endpoint_retry_attempts_are_correlated_without_network(self):
        from botocore.awsrequest import AWSResponse
        from etrace_s3 import S3Observer

        class Body(io.BytesIO):
            def stream(self, *args, **kwargs):
                yield self.read()

        responses = iter([
            AWSResponse("https://localhost", 503, {"x-amz-request-id": "private-try1"},
                        Body(b"<Error><Code>SlowDown</Code></Error>")),
            AWSResponse("https://localhost", 200, {"x-amz-request-id": "private-try2",
                        "x-amz-version-id": "private-version", "content-length": "4"}, Body(b"data"))])
        def send(**kwargs):
            return next(responses)
        self.client.meta.events.register("before-send.s3.GetObject", send)
        with S3Observer(self.client, opaque) as observer, patch("botocore.endpoint.time.sleep"):
            response = self.client.get_object(**self.params, VersionId="private-version")
            self.assertEqual(response["Body"].read(), b"data")
            self.assertEqual(response["ResponseMetadata"]["RetryAttempts"], 1)
        rows = self.seal(observer)
        requests = [_request(k, r, self.base) for k, r in rows if k == "OBJECT"]
        self.assertEqual([(r["request_id"], r["attempt"], r.get("wire_request_id")) for r in requests],
                         [("try2", 1, "try1"), ("try2", 2, "try2")])
        self.assertLessEqual(requests[0]["issue_ns"], requests[1]["issue_ns"])


class MinioAudit(unittest.TestCase):
    def test_server_journal_cannot_infer_hits_from_audit(self):
        from etrace_minio import seal_server
        entry = dict(version="1", deploymentid="d1", trigger="incoming", requestID="private-request",
                     api=dict(name="GetObject", bucket="private-bucket", object="private-object", statusCode=200),
                     responseHeader={"X-Amz-Version-Id": "private-version"}, accessKey="private-key")
        base = objects()
        io_record = base["services"][0]
        hit = dict(io_record, target_generation=3, buffered=False, operation="READ")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "server"
            args = dict(host="server", boot="boot", deployment="d1", opaque=opaque)
            for entries, hits in (([entry], []), ([entry, entry], [hit]), ([entry], [dict(hit, actual_hit=False)]),
                                  ([entry], [dict(hit, operation="WRITE")]),
                                  ([dict(entry, deploymentid="wrong")], [hit]),
                                  ([dict(entry, responseHeader={})], [hit])):
                with self.assertRaises(ValueError):
                    seal_server(path, base, entries, hits, **args)
                self.assertFalse(path.exists())
            seal_server(path, base, [entry], [hit], **args)
            self.assertNotIn(b"private", path.read_bytes())
            scope = ["job", "cluster", "capture", "snap", "server", "boot", "server"]
            self.assertEqual([k for k, _ in _journal(path, scope, [MAX_BYTES])], ["ISSUE", "COMPLETE", "ACK"])

    def test_go_target_journal_audit_and_client_binding(self):
        import os
        import shutil
        import subprocess
        from etrace_minio import seal_device
        from storage_capture import assemble
        import zlib
        if not shutil.which("go"):
            self.skipTest("Go compiler unavailable")
        base = objects()
        for key in ("services", "requests", "commit", "join", "checkpoint"):
            base.pop(key)
        entry = dict(version="1", deploymentid="d1", trigger="incoming", requestID="private-request",
                     api=dict(name="GetObject", bucket="private-bucket", object="private-object", statusCode=200),
                     responseHeader={"X-Amz-Version-Id": "private-version"})
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            journal, server = root / "device", root / "server"
            subprocess.run(["go", "test", "-count=1", "target.go", "target_test.go"],
                           cwd=Path(__file__).resolve().parents[2] / "sdk/storage/minio",
                           timeout=120, capture_output=True, check=True,
                           env=dict(os.environ, ETRACE_TEST_DEVICE_JOURNAL=str(journal)))
            args = dict(host="server", boot="boot", deployment="d1", opaque=opaque)
            with self.assertRaises(ValueError):
                seal_device(server, base, [dict(entry, requestID="other")], journal, **args)
            seal_device(server, base, [entry], journal, **args)
            self.assertNotIn(b"private", server.read_bytes())
            sources = [("server", "server", "boot", server)]
            for role, body in (("client", "OBJECT\trequest\t1\tREAD\t0\t4096\t10\tendpoint\tbucket\tobject\tv1\t\t0"),
                               ("trainer", "CHECKPOINT\tckpt\t3\ts\tf\t1\t0\t0")):
                path = root / role
                text = f"ETRACE_STORAGE_1\tjob\tcluster\tcapture\tsnap\ttrainer\ttrainer-boot\t{role}\n{body}\n".encode()
                path.write_bytes(text + f"SEAL\t1\t{zlib.crc32(text)}\n".encode())
                path.chmod(0o600)
                sources.append((role, "trainer", "trainer-boot", path))
            data = assemble(base, sources)
            self.assertEqual(data["services"][0]["bio_generation"], 11)
            self.assertEqual(data["services"][0]["ack_ns"], 75)
            from etrace_minio import export_audit
            import json
            payload = json.dumps(entry).encode() + b"\n"
            batch = export_audit(root / "bound", base, io.BytesIO(payload), journal, sources[1:], **args)
            self.assertIn("DEVICE_SERVICE", json.dumps(batch))
            self.assertNotIn(b"private", (root / "bound").read_bytes())
            for invalid in (payload[:-1], payload + payload, b"x" * 65537 + b"\n",
                            payload.replace(b'{"version":', b'{"version":"bad","version":')):
                with self.assertRaises(ValueError):
                    export_audit(root / "rejected", base, io.BytesIO(invalid), journal, sources[1:], **args)
                self.assertFalse((root / "rejected").exists())
