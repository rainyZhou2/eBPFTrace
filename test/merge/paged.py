"""Exercise external sorting, source selection and late rank publication with real archives."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

from equivalence import inventory


class PagedMergeTests(unittest.TestCase):
    def cli(self, *args):
        command = [self.binary, *args, "--timeout-ms", "120000"]
        result = subprocess.run(command, capture_output=True, timeout=130, check=False)
        self.assertEqual(result.returncode, 0, result.stderr[:512])
        return json.loads(result.stdout)

    def test_paged_merge_derive_and_late_rank(self):
        with tempfile.TemporaryDirectory(prefix="merge-pages-") as folder:
            root = Path(folder)
            manifest = root / "run.json"
            manifest.write_text(json.dumps(inventory()))
            subprocess.run([self.fixture, manifest, "paged"], timeout=90, check=True)
            late = root / "rank-3.etrace"
            held = late.rename(root / "held.etrace")
            first, revised, full = (root / f"{name}.etrace" for name in ("first", "revised", "full"))
            args = ["merge", "--manifest", manifest, "--out"]
            initial = self.cli(*args, first)
            original = hashlib.sha256(first.read_bytes()).digest()
            pages = initial["provenance"]["pages"]
            self.assertEqual(pages["unique_events"], "200003")
            self.assertEqual(len(pages["leaves"]), 5)
            self.assertGreater(int(pages["spilled_bytes"]), 0)
            self.assertEqual(int(pages["closed_selections"]), 3)
            self.assertTrue(all(not leaf.get("source_index") for leaf in pages["leaves"]))
            self.assertTrue(all(len(item["consulted_pages"]) == 1 for item in pages["selections"]))
            self.assertEqual(initial["provenance"]["missing_ranks"], [3])
            held.rename(late)
            result = self.cli(*args, revised, "--previous", first, "--previous-id", initial["archive_id"])
            revision = result["provenance"]
            self.assertEqual(revision["revision"], "2")
            self.assertEqual(revision["revised_ranks"], [3])
            self.assertEqual(revision["pages"]["unique_events"], "200004")
            self.assertEqual(int(revision["pages"]["reused_indices"]), 4)
            self.assertEqual(int(revision["pages"]["changed_rows"]), 4)
            self.assertEqual(hashlib.sha256(first.read_bytes()).digest(), original)
            rebuilt = self.cli(*args, full)
            self.assertEqual(revision["pages"]["root_digest"], rebuilt["provenance"]["pages"]["root_digest"])
            self.assertLess(int(revision["pages"]["read_bytes"]), int(rebuilt["provenance"]["pages"]["read_bytes"]))
            sealed = self.cli("analyze", "--input", revised)
            self.assertEqual(sealed["merge"], revision)
            self.assertEqual(sealed["windows"], self.cli("analyze", "--input", full)["windows"])
            derived = self.cli("analyze", "--input", revised, "--derive")
            self.assertEqual(derived["pages"]["root_digest"], revision["pages"]["root_digest"])
            self.assertEqual(derived["windows"], sealed["windows"])
            self.assertEqual(derived["status"], "PARTIAL")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("cli")
    parser.add_argument("fixture")
    options = parser.parse_args()
    PagedMergeTests.binary = options.cli
    PagedMergeTests.fixture = options.fixture
    unittest.main(argv=[__file__], verbosity=2)
