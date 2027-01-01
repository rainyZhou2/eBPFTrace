# SPDX-License-Identifier: Apache-2.0
import contextlib
import hashlib
import io
import os
from pathlib import Path
import runpy
import shlex
import shutil
import subprocess
import tempfile
import unittest


HERE = Path(__file__).resolve().parent
PATCH = runpy.run_path(str(HERE / "patch.py"))


class TestPatch(unittest.TestCase):
    def test_reject_drift_without_writing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "makefiles/version.mk"
            path.parent.mkdir()
            path.write_text("NCCL_PATCH := 4\n")
            with self.assertRaisesRegex(ValueError, "uncertified"):
                PATCH["patch"](root)
            self.assertEqual(path.read_text(), "NCCL_PATCH := 4\n")
            self.assertFalse((root / "src").exists())

    def test_require_unique_anchor(self):
        for count in (0, 2):
            with self.assertRaisesRegex(ValueError, "ambiguous"):
                PATCH["replace_once"]("join" * count, "join", "replace")

    def check_journal(self, duplex):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            headers = PATCH["observer_headers"](duplex)
            for header, anchor, replacement in (
                ("etrace_wait.cuh", 'asm volatile("mov.u64 %0, %%globaltimer;" : "=l"(tick) :: "memory");',
                 "tick = ++timer;"),
                ("etrace_wait_export.cuh", "calibrate<<<1, 1, 0, stream>>>", "calibrate"),
            ):
                source = headers[header]
                (root / header).write_text(PATCH["replace_once"](source, anchor, replacement))
            command = shlex.split(os.environ.get("CXX", "c++"))
            flags = shlex.split(os.environ.get("WAIT_TEST_FLAGS", ""))
            binary = root / "check_wait"
            shutil.copyfile(HERE / "check_wait.cpp", root / "check_wait.cpp")
            subprocess.run(
                [*command, "-std=c++14", "-Wall", "-Wextra", "-Werror", "-pthread",
                 f"-DTEST_VERSION={2 if duplex else 1}", *flags,
                 str(root / "check_wait.cpp"), "-o", str(binary)],
                timeout=60, check=True,
            )
            subprocess.run([str(binary)], timeout=10, check=True)

    def test_journal_on_cpu(self):
        self.check_journal(False)

    def test_duplex_on_cpu(self):
        self.check_journal(True)

    def check_source(self, duplex):
        source = Path(os.environ["NCCL_SOURCE"])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in PATCH["PINS"]:
                (root / name).parent.mkdir(exist_ok=True, parents=True)
                shutil.copyfile(source / name, root / name)
            with contextlib.redirect_stdout(io.StringIO()):
                PATCH["patch"](root, duplex)
            path = Path("src/device/prims_simple.h")
            original = (source / path).read_text()
            updated = (root / path).read_text()
            self.assertEqual(original.count("loadStepValue("), updated.count("loadStepValue("))
            self.assertEqual(original.count("checkAbort("), updated.count("checkAbort("))
            self.assertEqual(updated.count("poll.failed("), 1)
            self.assertEqual(updated.count("poll.finish("), 1)
            self.assertIn("connStepPtr == conn->tail", updated)
            if duplex:
                self.assertEqual(original.count("ptr = *slot;"), updated.count("ptr = *slot;"))
                self.assertEqual(original.count("*slot = nullptr;"), updated.count("*slot = nullptr;"))
                self.assertIn("tid == 1 && (flags & RoleWaitSend)", updated)
                self.assertIn("connStepPtr == conn->head", updated)
                self.assertIn("nelts == 0 ? 3u : 0u", updated)
                self.assertIn("exchange.failed(before, 0)", updated)
                self.assertIn("exchange.finish(1, ptr != nullptr ? 1 : 0, 0, matched, 2)", updated)
                self.assertEqual(updated.count("exchange.finish("), 1)
            else:
                self.assertIn("!isSendNotRecv && (flags & RoleWaitRecv)", updated)
                self.assertIn("nelts > 0", updated)
                self.assertEqual(hashlib.sha256(updated.encode()).hexdigest(),
                                 "b4ae0934783059a65d8fa0b6de4604d6cda51ad927f8e49707726d6dbda3a23f")
                for header in PATCH["HEADERS"]:
                    self.assertEqual((root / "src/device" / header).read_bytes(), (HERE / header).read_bytes())
            with self.assertRaisesRegex(ValueError, "uncertified"):
                PATCH["patch"](root)

    @unittest.skipUnless(os.environ.get("NCCL_SOURCE"), "requires pinned NCCL_SOURCE")
    def test_real_source(self):
        self.check_source(False)

    @unittest.skipUnless(os.environ.get("NCCL_SOURCE"), "requires pinned NCCL_SOURCE")
    def test_duplex_real_source(self):
        self.check_source(True)


if __name__ == "__main__":
    unittest.main()
