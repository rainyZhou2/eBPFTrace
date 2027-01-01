# SPDX-License-Identifier: Apache-2.0
import os
from pathlib import Path
import signal
import socket
import sys
import tempfile
import unittest

from facts import audit, capture
from inference import DistributedTraining
from rank_receiver import rank_receiver


@unittest.skipUnless(sys.platform == "linux", "Linux process credentials required")
class ReceiverTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)

    @staticmethod
    def callback(sender):
        return DistributedTraining(
            sender, rank=0, world_size=2, parallel_mode="DDP", step_contract="ALL",
            engine_version="test", engine_epoch=1, run_key="trial",
        )

    def test_no_cross_window_events(self):
        with rank_receiver(self.root) as service:
            for arm in range(12):
                out = self.root / f"arm-{arm}"
                out.mkdir()
                with capture(out, "test", 1, 1000, callback=self.callback, collector=service) as (cb, counts):
                    cb.bind_phase("STEP", parallel_group="world")(arm, 1, 5)
                self.assertFalse(any(counts.values()))
                self.assertTrue(audit(out)["complete"])
                self.assertEqual(audit(out)["events"], 2)
                self.assertIn(f'"job_id":"arm-{arm}"', (out / "events.jsonl").read_text())
            with self.assertRaises(ValueError):
                with service.window(None, out):
                    self.fail("duplicate handoff")
        self.assertEqual(service.lifecycle["windows"], 12)
        self.assertGreater(service.lifecycle["startup_ns"], 0)
        self.assertGreater(service.lifecycle["shutdown_ns"], 0)

    def test_exit_during_window_cannot_acknowledge(self):
        with self.assertRaises((OSError, RuntimeError)):
            with rank_receiver(self.root) as service:
                dest = self.root / "arm-0"
                dest.mkdir()
                with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as channel:
                    channel.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
                    channel.bind(str(self.root / "socket"))
                    with service.window(channel, dest):
                        os.kill(service.lifecycle["pid"], signal.SIGKILL)

    def test_reject_wrong_directory(self):
        with rank_receiver(self.root) as service:
            with self.assertRaises(ValueError):
                with service.window(None, self.root / "arm-2"):
                    self.fail("unexpected window")
