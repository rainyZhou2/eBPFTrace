# SPDX-License-Identifier: Apache-2.0
import copy
import json
from pathlib import Path
import sys
import unittest

import test_infrastructure

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk/storage"))
from etrace_topology import export


def inventory():
    case = test_infrastructure.Infrastructure()
    case.setUp()
    source = case.source
    api, cmdb = source["kubernetes"], source["cmdb"]
    first = api.pop("pods")
    first["metadata"]["continue"] = "opaque=1/"
    second = dict(metadata=dict(resourceVersion="123"), items=[], cursor="opaque=1/")
    api.update(pages=[first, second], changes=[])
    cmdb.update(revision="rev1", changes=[], pages=[
        dict(revision="rev1", nics=cmdb.pop("nics"), paths=[], next_cursor="cmdb/2="),
        dict(revision="rev1", cursor="cmdb/2=", paths=cmdb.pop("paths"), nics=[])])
    return source


def read(data, **extra):
    return export(data, host="server", job="job", cluster="cluster", **extra)


class TopologyHistory(unittest.TestCase):
    def test_paginated_export_and_bounded_manifest(self):
        data = inventory()
        batch = read(data)
        self.assertEqual(len(batch["events"]), 7)
        self.assertNotIn("opaque=1", json.dumps(batch))
        manifest = read(data, manifest=True)
        self.assertEqual(manifest["batchId"], batch["batch_id"])
        self.assertEqual(manifest["pages"], {"kubernetes": 2, "cmdb": 2})
        self.assertEqual(manifest["revisions"], {"kubernetes": "123", "cmdb": "rev1"})
        self.assertIsNone(manifest["nextCursor"])
        self.assertNotIn("cmdb/2", json.dumps(manifest))

    def test_pagination_and_change_gaps_fail_closed(self):
        for kind in ("truncated", "drift", "cursor", "duplicate", "cycle", "cmdb", "rv", "expired", "time"):
            src = inventory()
            api, cmdb = src["kubernetes"], src["cmdb"]
            if kind == "truncated":
                api["pages"].pop()
            elif kind == "drift":
                api["pages"][1]["metadata"]["resourceVersion"] = "124"
            elif kind == "cursor":
                api["pages"][1]["cursor"] = "other"
            elif kind == "duplicate":
                api["pages"][1]["items"] = api["pages"][0]["items"]
            elif kind == "cycle":
                api["pages"][1]["metadata"]["continue"] = "opaque=1/"
            elif kind == "cmdb":
                cmdb["pages"][1]["revision"] = "rev2"
            elif kind == "rv":
                cmdb["changes"].append(dict(type="DELETED", kind="path", previous_revision="old",
                                             revision="rev2", effective_ns=200, observed_ns=201,
                                             object=dict(id="power")))
            elif kind == "expired":
                api["changes"].append(dict(type="ERROR", object=dict(code=410)))
            else:
                cmdb["pages"][0]["nics"][0].update(valid_from_ns=10, valid_until_ns=10)
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                read(src)

    def test_watch_delete_and_replacement_preserve_historical_windows(self):
        data = inventory()
        api, cmdb = data["kubernetes"], data["cmdb"]
        pod = api["pages"][0]["items"][0]
        pod.update(valid_from_ns=10, valid_until_ns=420, observed_ns=12)
        pod["status"]["containerStatuses"][0].update(valid_from_ns=20, valid_until_ns=100, observed_ns=30)
        updated = copy.deepcopy(pod)
        updated["metadata"]["resourceVersion"] = "124"
        updated.pop("observed_ns")
        updated["status"]["containerStatuses"] = [dict(containerID="containerd://restarted", restartCount=3)]
        api["changes"].extend([
            dict(type="MODIFIED", previous_revision="123", effective_ns=110, observed_ns=112, object=updated),
            dict(type="DELETED", previous_revision="124", effective_ns=200, observed_ns=215,
                 object=dict(metadata=dict(uid="pod-uid", resourceVersion="125")))])
        cmdb["pages"][0]["nics"][0]["observed_ns"] = 5
        bond = cmdb["pages"][1]["paths"][0]
        replacement = copy.deepcopy(bond)
        replacement["members"][0].update(available=True, valid_from_ns=160, valid_until_ns=470)
        cmdb["changes"].append(dict(type="MODIFIED", previous_revision="rev1", revision="rev2",
                                    kind="path", effective_ns=150, observed_ns=165, object=replacement))
        rows = [row["topology_binding"] for row in read(data)["events"]]
        def windows(relation):
            return sorted((int(r["valid_from_ns"]), int(r["valid_until_ns"]), int(r["observed_at_ns"]))
                          for r in rows if r["relation"] == relation)
        self.assertEqual(windows("part_of"), [(20, 100, 30), (110, 200, 215)])
        self.assertEqual(windows("runs_on"), [(10, 110, 112), (110, 200, 215)])
        self.assertEqual(windows("connected_to"), [(1, 150, 500)] * 2 + [(150, 500, 165), (160, 470, 165)])
        self.assertEqual(read(data, manifest=True)["revisions"], {"kubernetes": "125", "cmdb": "rev2"})
