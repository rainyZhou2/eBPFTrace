# SPDX-License-Identifier: Apache-2.0
from copy import deepcopy
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from test_storage_topology import inventory

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk/storage"))
from inventory_watch import Archive, Reader, Expired


class Remote:
    def __init__(self):
        data = inventory()
        self.api = data["kubernetes"]
        self.cmdb = data["cmdb"]
        self.log = []
        self.events = []
        self.fail = 0

    def get(self, path, **query):
        self.log.append((path, query))
        if path.startswith("/api/v1/nodes/"):
            return self.api["node"]
        if path == "/api/v1/pods":
            result = deepcopy(self.api["pages"][int(bool(query.get("continue")))])
            for item in result["items"]:
                item["spec"]["secret"] = "private"
            return result
        cmdb = self.cmdb
        return dict(**{k: v for k, v in cmdb.items() if k not in ("pages", "changes", "revision")},
                    **cmdb["pages"][int(bool(query.get("cursor")))])

    def watch(self, path, **query):
        self.log.append((path, query))
        if self.fail:
            self.fail -= 1
            raise Expired
        if path == "/api/v1/pods":
            yield from self.events
        else:
            yield from self.cmdb["changes"]


class Watch(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.remote = Remote()
        self.now = 100

    def cycle(self, job="job"):
        with Archive(self.root) as archive:
            reader = Reader(self.remote, self.remote, archive, job=job, host="server", cluster="cluster",
                            policy_hash="policy", generation=2, clock_error_ns=0, clock=lambda: self.now)
            return reader.cycle()

    def change(self):
        api = self.remote.api
        pod = api["pages"][0]["items"][0]
        pod["metadata"].update(resourceVersion="p2", annotations={"etrace.io/effective-ns": "130"})
        pod["status"]["containerStatuses"][0].update(containerID="cri://new", restartCount=3)
        self.remote.events = [dict(type="MODIFIED", object=pod)]
        for page in api["pages"]:
            page["metadata"]["resourceVersion"] = "p2"
        cmdb = self.remote.cmdb
        cmdb["revision"] = "r2"
        cmdb["rack"] = "rack2"
        for page in cmdb["pages"]:
            page["revision"] = "r2"
        cmdb["changes"] = [dict(type="MODIFIED", kind="rack", revision="r2", previous_revision="rev1",
                                object=dict(id="rack2"), effective_ns=140)]

    def test_restart_replays_both_sources_and_persists_immutable_capture(self):
        self.assertEqual(self.cycle()["status"], "LISTED")
        self.change()
        self.now = 200
        row = self.cycle()
        self.assertEqual(row["status"], "COMPLETE")
        self.assertEqual(row["revisions"], {"kubernetes": "p2", "cmdb": "r2"})
        content = (self.root / row["file"]).read_text()
        self.assertNotIn("private", content)
        payload = json.loads(content)
        self.assertEqual(payload["kubernetes"]["changes"][0]["effective_ns"], 130)
        requests = [q for _, q in self.remote.log]
        for k, v in (("continue", "opaque=1/"), ("cursor", "cmdb/2="), ("resourceVersion", "123"),
                     ("revision", "rev1")):
            self.assertTrue(any(q.get(k) == v for q in requests))
        self.now = 300
        self.assertEqual(self.cycle()["status"], "COMPLETE")
        self.assertEqual((self.root / row["file"]).read_text(), content)
        with self.assertRaises(ValueError):
            self.cycle(job="other")

    def test_relist_on_expiry_and_missing_effective_time_never_rewrites_history(self):
        for issue in ("expired", "missing", "truncated", "jump"):
            with self.subTest(issue=issue):
                self.setUp()
                self.cycle()
                self.change()
                if issue == "expired":
                    self.remote.fail = 1
                elif issue == "missing":
                    self.remote.events[0]["object"]["metadata"].pop("annotations")
                elif issue == "truncated":
                    self.remote.events = []
                elif issue == "jump":
                    self.remote.cmdb["changes"][0]["previous_revision"] = "old"
                self.now = 200
                self.assertEqual(self.cycle()["status"], "GAP")
                self.assertFalse(list(self.root.glob("window-*")))
                self.now = 300
                self.assertEqual(self.cycle()["status"], "COMPLETE")

    def test_recover_after_publication_without_duplicate_replay(self):
        self.cycle()
        self.now = 200
        put = Archive.put
        def interrupted(archive, name, data, **options):
            if name == "cursor.json":
                raise OSError("interrupted")
            put(archive, name, data, **options)
        with patch.object(Archive, "put", interrupted), self.assertRaises(OSError):
            self.cycle()
        self.now = 300
        receipt = self.cycle()
        self.assertEqual(receipt["validUntilNs"], "200")
        self.assertEqual(len(list(self.root.glob("window-*"))), 1)
        self.assertEqual(self.cycle()["validFromNs"], "200")

    def test_lock_cursor_drift_permissions_and_bounded_relist(self):
        with Archive(self.root):
            with self.assertRaises(OSError):
                self.cycle()
        self.remote.api["pages"][1]["metadata"]["resourceVersion"] = "changed"
        with self.assertRaises(ValueError):
            self.cycle()
        self.assertLess(len(self.remote.log), 20)
        self.root.chmod(0o755)
        with self.assertRaises(ValueError):
            self.cycle()
