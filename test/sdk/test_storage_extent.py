# SPDX-License-Identifier: Apache-2.0
from pathlib import Path
import sys
import unittest

from test_storage import capture, split_capture

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk/storage"))
from etrace_storage import export


def services(data):
    batch = export(data, host="server", job="job", cluster="cluster")
    return [e for e in batch["events"] if "storage_io" in e]


def merged():
    data = capture()
    client = data["requests"][0]
    client.update(length=2048)
    data["requests"].append(dict(client, request_id="second", offset=2048))
    data["services"][0].update(physical_id="bio", service_ns=24, merged=[
        dict(request_id="request", attempt=1),
        dict(request_id="second", attempt=1, io_id="projection", ack_ns=82, ack_status="SATISFIED")])
    return data


class StorageExtents(unittest.TestCase):
    def test_merge_projects_every_request_and_requires_independent_ack(self):
        data = merged()
        data["commit"].update(request_id="second", accepted=["projection"])
        rows = services(data)
        calls = [r["storage_io"] for r in rows if r["storage_io"]["phase"] == "DEVICE_SERVICE"]
        self.assertEqual([(x["request_id"], x["io_id"], x["extents"][0]["offset"]) for x in calls],
                         [("request", "bio", "0"), ("second", "bio", "2048")])
        self.assertEqual(len([e for e in rows if e["storage_io"]["phase"] == "REPLICA_ACK"]), 2)
        second = data["services"][0]["merged"][1]
        del second["ack_ns"], second["ack_status"]
        with self.assertRaises(ValueError):
            services(data)
        del data["commit"], data["join"]
        self.assertEqual(len([e for e in services(data) if e["storage_io"]["phase"] == "REPLICA_ACK"]), 1)

    def test_merge_cannot_change_file_or_issue_twice(self):
        for field, value in (("file_id", "other"), ("file_generation", 4), ("operation", "READ"),
                             ("issue_ns", 30), ("offset", 2047)):
            data = merged()
            data["requests"][1][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                services(data)
        data = capture()
        data["services"].append(dict(data["services"][0], io_id="other", physical_id="io"))
        with self.assertRaises(ValueError):
            services(data)

    def test_short_write_preserves_delivered_bytes_without_full_success(self):
        data = capture()
        io = data["services"][0]
        io["completed_length"] = 512
        with self.assertRaises(ValueError):
            services(data)
        del data["commit"], data["join"], io["ack_ns"], io["ack_status"]
        self.assertEqual(services(data)[0]["storage_io"]["extents"][0]["length"], "512")
        io["completed_length"] = 4097
        with self.assertRaises(ValueError):
            services(data)

    def test_short_write_then_tail_requires_complete_lineage(self):
        data = split_capture()
        a, b = data["services"]
        a.update(length=4096, completed_length=2048)
        for s in (a, b):
            s.update(writeback_id="wb", dirty_ns=15, writeback_ns=19)
        facts = services(data)
        for f in facts:
            self.assertIn("storage_writeback", {r["kind"] for r in f["resources"]})
        b["writeback_id"] = "different"
        with self.assertRaises(ValueError):
            services(data)
        b.update(writeback_id="wb", writeback_ns=30)
        with self.assertRaises(ValueError):
            services(data)

    def test_device_log_requires_prior_failure_and_positive_completion_on_retry(self):
        from _device import Callbacks
        data = capture()
        data["requests"].append(dict(data["requests"][0], attempt=2, issue_ns=45))
        device = Callbacks(data, "server", "boot")
        for attempt, name in ((1, "failed"), (2, "io")):
            device.accept("TARGET", [name, "request", str(attempt), "t", "disk", "2", "3", "a", "head",
                                    "0", "4096", "WRITE", "0", "failed" if attempt == 2 else "",
                                    "5" if attempt == 2 else "0", "cluster", "node", "chunk", "chain", "1"])
            device.accept("BIO_SUBMIT", ["bio", str(attempt), "0", "4096", "20" if attempt == 1 else "50", name])
            device.accept("BIO_END", ["bio", str(attempt), "40" if attempt == 1 else "60",
                                     "ERROR" if attempt == 1 else "SATISFIED", "0" if attempt == 1 else "4096"])
        device.accept("CONFIRM", ["io", "70"])
        data["services"] = list(device.hits())
        data["commit"]["attempt"] = 2
        rows = services(data)
        self.assertEqual(rows[1]["storage_io"]["retry_after"], rows[0]["id"])
        self.assertEqual(rows[2]["storage_io"]["accepted"], [rows[1]["id"]])
        data["services"][1]["backoff_ns"] = 6
        with self.assertRaises(ValueError):
            services(data)

    def test_writeback_by_page_vector_cannot_guess_bio_owners(self):
        from _device import Callbacks

        def collect(vector, tail="45", dirty="15", end="3072", generation="2"):
            data = merged()
            dev = Callbacks(data, "server", "boot")
            for i, (operation, request) in enumerate([("io", "request"), ("io2", "second")]):
                dev.accept("TARGET", [operation, request, "1", "t", "disk", "2", "3", "a", "head", str(i*2048),
                                      "2048", "WRITE", "1", "", "0", "cluster", "node", "chunk", "chain", "1"])
                dev.accept("DIRTY", [operation, "page", str(i+1), str(i*2048), "2048", dirty])
                dev.accept("PAGE_WRITEBACK", [operation, "page", str(i+1), "wb", "19"])
            dev.accept("DEVICE_PAGES", ["disk", generation, "a", "1", "0", "4096", "20", *vector])
            dev.accept("BIO_END", ["a", "1", "40", "SATISFIED", end])
            dev.accept("BIO_PAGES", ["a", "2", "3072", "1024", tail, "page", "2"])
            dev.accept("BIO_END", ["a", "2", "60", "SATISFIED", "1024"])
            for name in ("io", "io2"):
                dev.accept("FLUSH", [name, "65", "70"])
                dev.accept("CONFIRM", [name, "80"])
            data["services"] = list(dev.hits())
            return services(data)
        vector = ["page", "1", "page", "2"]
        self.assertEqual(sum(s["storage_io"]["phase"] == "DEVICE_SERVICE" for s in collect(vector)), 3)
        for malformed in (["page", "1"], ["page", "2", "page", "1"], ["page", "1", "page", "3"]):
            with self.assertRaises(ValueError):
                collect(malformed)
        for change in (dict(tail="39"), dict(end="2048"), dict(dirty="21"), dict(generation="3")):
            with self.assertRaises(ValueError):
                collect(vector, **change)
