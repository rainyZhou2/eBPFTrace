# SPDX-License-Identifier: Apache-2.0
"""Exercise replica validation and publication with two actual CLI merge revisions."""

import argparse
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

from equivalence import command, inventory

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.presets import revisions  # noqa: E402


class RouteStore:
    def __init__(self, scope):
        self.doc = dict(metadata=dict(annotations={revisions.SCOPE: revisions.digest(scope)}))
        self.route = None
        self.changes = 0

    def fetch(self, key):
        return self.doc, self.route

    def commit(self, doc, key, value):
        self.route = value
        self.changes += 1


class PublicationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.parent = Path(directory.name).resolve()
        run = cls.parent / "inventory.json"
        run.write_text(json.dumps(inventory()))
        command(cls.fixture, run, "normal")
        late = cls.parent / "rank-3.etrace"
        held = late.rename(cls.parent / "held.etrace")
        previous = cls.parent / "first.etrace"
        base = cls.cli, "merge", "--manifest", run, "--out"
        cls.first = json.loads(command(*base, previous))["archive_id"]
        meta = json.loads(command(cls.cli, "inspect", "--input", previous, "--verify"))["metadata"]
        cls.scope = {k: meta[k] for k in ("tenant", "job_id", "run_id", "inventory_digest")}
        held.rename(late)
        current = cls.parent / "amended.etrace"
        cls.second = json.loads(command(*base, current, "--previous", previous,
                                        "--previous-id", cls.first))["archive_id"]
        cls.archives = {cls.first: previous, cls.second: current}

    def setUp(self):
        self.roots = []
        for _ in range(2):
            replica = tempfile.TemporaryDirectory(dir=self.parent)
            self.addCleanup(replica.cleanup)
            root = Path(replica.name)
            self.roots.append(root)
            for identity, item in self.archives.items():
                shutil.copy(item, root / (identity + ".etrace"))
        self.store = RouteStore(self.scope)

    def resolve(self, identity=None, generation=0, request="initial", action="publish"):
        op = dict(action=action, request_id=request, generation=generation, archive_id=identity) if identity else None
        return revisions.resolve(self.store, self.scope, self.roots, self.cli, op)

    def test_revision_retry_fencing_and_recovery(self):
        with self.assertRaisesRegex(ValueError, "lineage"):
            self.resolve(self.second)
        initial = self.resolve(self.first)
        self.assertEqual(self.resolve(self.first), initial)
        self.assertEqual(self.store.changes, 1)
        with self.assertRaisesRegex(ValueError, "identity"):
            self.resolve(self.second, 1)
        self.resolve(self.second, 1, "amend")
        self.assertEqual(self.resolve()["active"]["archive_id"], self.second)
        with self.assertRaisesRegex(ValueError, "stale"):
            self.resolve(self.first, 1, "stale", "rollback")
        result = self.resolve(self.first, 2, "revert", "rollback")
        self.assertEqual(result["active"]["status"], "PARTIAL")
        self.assertEqual(result["head"]["archive_id"], self.second)
        self.assertEqual(result["generation"], 3)
        self.assertEqual(self.resolve(self.second, 3, "recover", "rollback")["generation"], 4)
        (self.roots[0] / (self.second + ".etrace")).write_bytes(b"truncated")
        self.assertEqual(self.resolve()["replica"], str(self.roots[1]))
        (self.roots[1] / (self.second + ".etrace")).unlink()
        with self.assertRaisesRegex(ValueError, "no verified"):
            self.resolve()

    def test_unsafe_copy_alias_and_scope_change_block_publication(self):
        first, second = [root / (self.first + ".etrace") for root in self.roots]
        second.chmod(0o666)
        with self.assertRaisesRegex(ValueError, "invalid replica"):
            self.resolve(self.first)
        second.unlink()
        second.hardlink_to(first)
        with self.assertRaisesRegex(ValueError, "alias"):
            self.resolve(self.first)
        self.store.doc["metadata"]["annotations"][revisions.SCOPE] = "0" * 64
        with self.assertRaisesRegex(ValueError, "scope"):
            self.resolve(self.first)
        self.assertEqual(self.store.changes, 0)

    def test_read_rechecks_generation_after_verification(self):
        first = self.resolve(self.first)
        second = self.resolve(self.second, 1, "amend")
        snapshots = iter([first, second])
        self.store.fetch = lambda key: (self.store.doc, next(snapshots))
        with self.assertRaisesRegex(ValueError, "publication changed"):
            self.resolve()

    def test_malformed_route_is_never_treated_as_initial(self):
        for bad in ({}, {"generation": 1}):
            self.store.route = bad
            with self.assertRaisesRegex(ValueError, "missing"):
                self.resolve(self.first)
        self.assertEqual(self.store.changes, 0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("cli", type=Path)
    parser.add_argument("fixture", type=Path)
    opts = parser.parse_args()
    PublicationTests.cli = opts.cli.resolve()
    PublicationTests.fixture = opts.fixture.resolve()
    unittest.main(argv=[__file__], verbosity=2)
