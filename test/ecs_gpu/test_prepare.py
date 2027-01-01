# SPDX-License-Identifier: Apache-2.0
"""Exercise the staging script with a private PATH and no package installer."""

from hashlib import sha256
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


PREPARE = Path(__file__).resolve().with_name("prepare.sh")
PAYLOAD = b"abcdef"
DIGEST = sha256(PAYLOAD).hexdigest()
CURL = r"""
[[ " $* " == *" --continue-at - "* ]] || exit 91
[[ " $* " == *" --max-filesize 67108864 "* ]] || exit 92
[[ " $* " == *" --proto =https --proto-redir =https "* ]] || exit 93
out=${!#}
[[ "$out" == *.deb.part ]] || exit 94
printf x >> attempts
case "$SCENARIO" in
    transient) printf abc >> "$out"; exit 56 ;;
    resume)
        if [[ ! -s "$out" ]]; then printf abc > "$out"; exit 18; fi
        [[ $(<"$out") == abc ]] || exit 95
        printf def >> "$out" ;;
    corrupt) printf invalid >> "$out" ;;
    denied) exit 22 ;;
    fresh) printf abcdef >> "$out" ;;
    *) exit 96 ;;
esac
"""


class PreparationTests(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)
        self.package = self.root / f"{DIGEST}.deb"
        self.partial = self.root / f"{DIGEST}.deb.part"
        (self.root / "toolchain.lock").write_text(f"{DIGEST} pool/test.deb\n")
        for program in ("bash", "mkdir", "sha256sum", "mv", "xargs"):
            (self.root / program).symlink_to(shutil.which(program))
        for program, body in {
            "curl": CURL,
            "sleep": "printf s >> delays",
            "dpkg-deb": '[[ "$2" == *.deb ]] && exit 71',
        }.items():
            executable = self.root / program
            executable.write_text("#!/bin/bash\nset -eu\n" + body + "\n")
            executable.chmod(0o700)

    def prepare(self, scenario, attempts, delays=0, *, verified=False):
        calls = self.root / "attempts"
        waits = self.root / "delays"
        calls.write_bytes(b"")
        waits.write_bytes(b"")
        result = subprocess.run(
            ["bash", str(PREPARE)],
            cwd=self.root,
            env={"PATH": str(self.root), "SCENARIO": scenario},
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(calls.read_text(), "x" * attempts, result.stderr)
        self.assertEqual(waits.read_text(), "s" * delays, result.stderr)
        if verified:
            self.assertEqual(result.returncode, 71, result.stderr)
            self.assertEqual(self.package.read_bytes(), PAYLOAD)
            self.assertFalse(self.partial.exists())
        else:
            self.assertNotIn(result.returncode, (0, 71), result.stderr)
            self.assertFalse(self.package.exists())
        return result

    def test_interrupted_download_resumes_and_verified_package_is_reused(self):
        self.prepare("resume", 2, 1, verified=True)
        self.prepare("denied", 0, verified=True)

    def test_complete_fragment_is_recovered_without_network(self):
        self.partial.write_bytes(PAYLOAD)
        self.prepare("denied", 0, verified=True)

    def test_corrupt_reply_is_quarantined_then_clean_retry_succeeds(self):
        result = self.prepare("corrupt", 1)
        self.assertIn("digest mismatch", result.stderr)
        self.assertFalse(self.partial.exists())
        (rejected,) = self.root.glob("*.deb.rejected.*")
        self.assertEqual(rejected.read_bytes(), b"invalid")
        self.prepare("fresh", 1, verified=True)

    def test_exhaustion_preserves_fragment_without_publishing(self):
        self.prepare("transient", 3, 2)
        self.assertEqual(self.partial.read_bytes(), b"abc" * 3)

    def test_http_error_is_terminal(self):
        self.prepare("denied", 1)
