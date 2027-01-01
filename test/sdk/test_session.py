"""Exercise library loading and, on opted-in GPU runners, CUPTI registration."""

import base64
import ctypes
import json
import os
import socket
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from etrace_process_group import ActivitySession


@unittest.skipUnless(os.getenv("ETRACE_TEST_LIBRARY"), "optional CUPTI shared library unavailable")
class SessionTests(unittest.TestCase):
    def test_config_required_before_cupti_registration(self):
        library = ctypes.CDLL(os.environ["ETRACE_TEST_LIBRARY"])
        with patch.dict(os.environ):
            os.environ.pop("ETRACE_FACT_SOCKET", None)
            self.assertNotEqual(library.etrace_activity_start(), 0)
            self.assertNotEqual(library.etrace_activity_push(1), 0)
            self.assertNotEqual(library.etrace_activity_flush(), 0)
            self.assertNotEqual(library.etrace_activity_enable_uvm(0), 0)
            self.assertNotEqual(library.etrace_activity_enable_uvm(301), 0)
            self.assertEqual(library.etrace_activity_stop(), 0)

    def _copy_to_device(self, session):
        cuda = ctypes.CDLL("libcudart.so")
        host_to_device = 1
        device = ctypes.c_void_p()
        host = ctypes.c_int(42)
        size = ctypes.c_size_t(ctypes.sizeof(host))
        self.assertEqual(cuda.cudaMalloc(ctypes.byref(device), size), 0)
        try:
            with session.prerequisite() as token:
                self.assertEqual(cuda.cudaMemcpy(device, ctypes.byref(host), size, host_to_device), 0)
            self.assertEqual(cuda.cudaDeviceSynchronize(), 0)
        finally:
            self.assertEqual(cuda.cudaFree(device), 0)
        return token

    @unittest.skipUnless(os.getenv("ETRACE_TEST_GPU") == "1", "requires an isolated CUDA runner")
    def test_runtime_copy_correlation_and_shutdown(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sink:
            path = os.path.join(directory, "facts.sock")
            sink.bind(path)
            sink.settimeout(.2)
            done = threading.Event()

            def collect():
                packets = []
                while True:
                    try:
                        packets.append(sink.recv(65536))
                    except socket.timeout:
                        if done.is_set():
                            return list(map(json.loads, packets))

            with ThreadPoolExecutor(max_workers=1) as pool, patch.dict(
                    os.environ, ETRACE_FACT_SOCKET=path, ETRACE_JOB_ID="registration", ETRACE_CLOCK_ERROR_NS="1000000"):
                result = pool.submit(collect)
                try:
                    with ActivitySession(os.environ["ETRACE_TEST_LIBRARY"]) as session:
                        token = self._copy_to_device(session)
                        self.assertEqual(session.lib.etrace_activity_flush(), 0)
                finally:
                    done.set()
                self.assertFalse(session.shutdown_error)
                self.assertEqual(session.dropped, 0)
                facts = result.result(timeout=5)
            copies = [e for e in facts if e.get("activity", {}).get("activity_kind") == "cuda_memcpy"]
            self.assertEqual(len(copies), 1)
            resources = copies[0]["resources"]
            self.assertEqual([base64.b64decode(r["opaque_id"]) for r in resources if r["kind"] == "cuda_memcpy_kind"],
                             [b"H2D"])
            self.assertEqual([base64.b64decode(r["opaque_id"]) for r in resources if r["kind"] == "cuda_memcpy_bytes"],
                             [str(ctypes.sizeof(ctypes.c_int)).encode()])
            self.assertEqual([base64.b64decode(r["opaque_id"]) for r in resources if r["kind"] == "cuda_external"],
                             [str(token).encode()])
            command, = [r for r in resources if r["kind"] == "cuda_command"]
            self.assertTrue(any(e.get("activity", {}).get("activity_kind") == "cuda_api"
                                and command in e["resources"] for e in facts))


if __name__ == "__main__":
    unittest.main()
