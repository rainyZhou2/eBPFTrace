# SPDX-License-Identifier: Apache-2.0
import base64
import json
import os
import socket
import struct
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from etrace_allocator import fetch_inventory
from etrace_flight_recorder import EventSender
from inference import InferenceCallbacks


class GpuScopeTest(unittest.TestCase):
    def test_callback_freezes_valid_scope_and_restores_prior_binding(self):
        uuid = "f" * 32
        with tempfile.TemporaryDirectory(dir="/tmp") as folder, socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as rx:
            path = str(Path(folder) / "test.sock")
            rx.bind(path)
            rx.settimeout(1)
            config = Path(folder) / "inventory"
            config.write_text(json.dumps(dict(job_id="job", host_id="host", devices=[dict(uuid=uuid, generation=7)])))
            with patch.dict(os.environ, ETRACE_DEVICE_MAP_FILE=str(config)), EventSender(
                    path, job_id="job", host_id="host", clock_error_ns=1) as sender, InferenceCallbacks(
                        sender, "vllm", run_key="run", engine_epoch=3, engine_version="1", contract_revision=1) as cb:
                binding = dict(device_uuid=uuid, session="session", context=22, stream=0, generation=7,
                               valid_from_ns=10, valid_until_ns=100)
                with cb.cuda_scope(**binding):
                    cb.request("first", 20)
                    with cb.cuda_scope(**(binding | dict(context=23, generation=8))):
                        cb.request("second", 21)
                    cb.request("third", 22)
                cb.request("outside", 23)
                with self.assertRaises(ValueError), cb.cuda_scope(**(binding | dict(device_uuid="e" * 32))):
                    pass
            facts = [json.loads(rx.recv(65536)) for _ in range(4)]
            self.assertEqual([base64.b64decode(e["resources"][2]["opaque_id"]) for e in facts[:3]],
                             [b"session:22:0", b"session:23:0", b"session:22:0"])
            self.assertEqual([e["resources"][2]["generation"] for e in facts[:3]], [7, 8, 7])
            self.assertNotIn("resources", facts[3])

    def test_allocator_socket_binds_nonce_and_rejects_oversized_responses(self):
        for case in ("sealed", "wrong_nonce", "oversized"):
            with self.subTest(case=case), tempfile.TemporaryDirectory(dir="/tmp") as folder, socket.socket(
                    socket.AF_UNIX, socket.SOCK_STREAM) as listener:
                path = str(Path(folder) / "allocator.sock")
                listener.bind(path)
                listener.listen(1)
                listener.settimeout(2)
                policy = dict(tenant="t", job_id="j", host_id="node", host_boot_id="boot", sharing="shared",
                              inventory_epoch=1, begin_ns=1, end_ns=20, device={}, physical_device={},
                              allocator_peer=dict(socket=path, uid=os.getuid(), pid=os.getpid()))
                errors = []

                def serve():
                    try:
                        connection, _ = listener.accept()
                        with connection, connection.makefile("rb") as stream:
                            connection.settimeout(2)
                            size, = struct.unpack("!I", stream.read(4))
                            request = json.loads(stream.read(size))
                            self.assertEqual(request["operation"], "read_owner_journal")
                            self.assertEqual(request["end_ns"], 20)
                            nonce = "old" if case == "wrong_nonce" else request["nonce"]
                            data = json.dumps(dict(nonce=nonce, inventory=dict(version=2, sealed=True))).encode()
                            connection.sendall(struct.pack("!I", (9 << 20) if case == "oversized" else len(data)) + data)
                    except Exception as error:
                        errors.append(error)

                thread = threading.Thread(target=serve)
                thread.start()
                with patch("etrace_allocator._verify_peer") as verify:
                    if case == "sealed":
                        self.assertEqual(fetch_inventory(policy), dict(version=2, sealed=True))
                    else:
                        with self.assertRaises(ValueError):
                            fetch_inventory(policy)
                    verify.assert_called_once()
                thread.join(timeout=3)
                self.assertFalse(thread.is_alive())
                self.assertFalse(errors, errors)

    @unittest.skipUnless(hasattr(socket, "SO_PEERCRED"), "Linux peer credentials")
    def test_live_linux_credentials_include_process_generation(self):
        from etrace_allocator import _verify_peer
        ticks = int(Path("/proc/self/stat").read_bytes().rsplit(b")", 1)[1].split()[19])
        peer = dict(pid=os.getpid(), uid=os.geteuid(), process_generation=ticks * 10**9 // os.sysconf("SC_CLK_TCK"))
        policy = dict(host_boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip(), allocator_peer=peer)
        local, remote = socket.socketpair()
        with local, remote:
            _verify_peer(local, policy)
            peer["process_generation"] += 1
            with self.assertRaises(ValueError):
                _verify_peer(local, policy)
