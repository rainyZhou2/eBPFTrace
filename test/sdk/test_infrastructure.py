# SPDX-License-Identifier: Apache-2.0
import copy
import os
from pathlib import Path
import sys
import unittest

from test_storage import capture

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk/storage"))
sys.path.insert(0, str(ROOT / "benchmark/diagnosis"))


class Infrastructure(unittest.TestCase):
    def setUp(self):
        self.source = capture()
        self.source["kubernetes"] = {
            "node": {"metadata": {"name": "server", "uid": "node-uid"},
                     "status": {"nodeInfo": {"bootID": "host-boot"}}},
            "pods": {"metadata": {"resourceVersion": "123"}, "items": [
                {"metadata": {"uid": "pod-uid", "labels": {"job": "job"}},
                 "spec": {"nodeName": "server"},
                 "status": {"containerStatuses": [{"containerID": "containerd://abcdef", "restartCount": 2}]}}]}}
        self.source["cmdb"] = dict(node_uid="node-uid", boot_id="host-boot", rack="rack1", generation=2,
                                   nics=[dict(id="eth0", generation=3)],
                                   paths=[dict(nic="eth0", id="bond", required=1, count=2, members=[
                                       dict(id="sw1", available=False), dict(id="sw2", available=True)]),
                                          dict(id="power", required=1, count=1, members=[dict(id="psu", available=True)])])

    def test_scoped_temporal_export(self):
        from etrace_topology import export
        result = export(self.source, job="job", host="server", cluster="cluster")
        self.assertEqual(result, export(copy.deepcopy(self.source), job="job", host="server", cluster="cluster"))
        facts = [row["topology_binding"] for row in result["events"]]
        self.assertEqual({r["relation"] for r in facts},
                         {"located_in", "part_of", "runs_on", "connected_to", "powered_by", "attached_to"})
        self.assertEqual(len(facts), 7)
        for mutation in ("boot", "page", "member"):
            invalid = copy.deepcopy(self.source)
            if mutation == "boot":
                invalid["cmdb"]["boot_id"] = "previous"
            elif mutation == "page":
                invalid["kubernetes"]["pods"]["metadata"]["continue"] = "token"
            else:
                invalid["cmdb"]["paths"][0]["members"].pop()
            with self.assertRaises(ValueError):
                export(invalid, job="job", host="server", cluster="cluster")

    def test_shadow_diff_detects_evidence_regression_and_preserves_order_equivalence(self):
        from shadow import compare
        control = {"status": "COMPLETE", "graph_revision": "1", "edges": [{"rule": "A"}, {"rule": "B"}]}
        candidate = dict(control, edges=list(reversed(control["edges"])))
        self.assertFalse(compare(control, candidate))
        candidate["edges"].pop()
        self.assertIn("edges", compare(control, candidate))
        candidate["graph_revision"] = "2"
        with self.assertRaises(ValueError):
            compare(control, candidate)

    @unittest.skipUnless(os.environ.get("ETRACE_REPLAY_BIN"), "requires Linux eTrace binary")
    def test_identical_binary_shadow(self):
        from shadow import shadow
        binary = Path(os.environ["ETRACE_REPLAY_BIN"])
        source = b'{"job_id":"job","tenant":"tenant","revision":"1","begin_ns":"1","end_ns":"11","target":{"sequence":"1","source_instance":"m"}}'
        result = shadow(source, binary, binary, True, 5)
        self.assertFalse(result["changes"])
        self.assertEqual(result["baseline"], result["candidate"])


if __name__ == "__main__":
    unittest.main()
