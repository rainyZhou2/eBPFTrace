import array
import json
import os
import socket
import struct
import tempfile
import unittest

from etrace_capture import CaptureClient, ControlError
from etrace_capture.transport import _receive


class TransportTest(unittest.TestCase):
    def setUp(self):
        self.sender, self.reader = socket.socketpair(type=socket.SOCK_SEQPACKET)
        self.addCleanup(self.sender.close)
        self.addCleanup(self.reader.close)
        self.output = tempfile.NamedTemporaryFile()
        self.addCleanup(self.output.close)
        self.output.write(b"capture")
        self.output.flush()
        self.fd = os.open(self.output.name, os.O_RDONLY)
        self.addCleanup(os.close, self.fd)
        self.result = json.dumps(dict(code=0, state="published", incident_id="case", revision=1)).encode()

    def send(self, data, fds=(), length=None):
        frame = struct.pack("!I", len(data) if length is None else length) + data
        ancillary = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", fds))] if fds else []
        self.sender.sendmsg([frame], ancillary)

    def test_result_file(self):
        self.send(self.result, [self.fd])
        _, file = _receive(self.reader, "case", 7)
        with file:
            self.assertFalse(os.get_inheritable(file.fileno()))
            self.assertEqual(file.read(), b"capture")

    def test_scope_and_descriptors(self):
        for fds, incident, limit in [([], "case", 100), ([self.fd], None, 100), ([self.fd], "old", 100),
                                     ([self.fd], "case", 6), ([self.output.fileno()], "case", 7),
                                     ([self.fd] * 2, "case", 7), ([self.fd] * 3, "case", 7)]:
            count = len(os.listdir("/proc/self/fd"))
            self.send(self.result, fds)
            with self.assertRaises(ValueError):
                _receive(self.reader, incident, limit)
            self.assertEqual(count, len(os.listdir("/proc/self/fd")))

    def test_frames_and_rejections(self):
        for data, length in [(b"{}", 0), (b'{"code":0,"code":1}', None), (b"x" * 65537, None)]:
            self.send(data, length=length)
            with self.assertRaises(ValueError):
                _receive(self.reader, None, 1)
        self.send(b'{"code":3,"error":"denied"}')
        with self.assertRaises(ControlError) as error:
            _receive(self.reader, None, 1)
        self.assertEqual(error.exception.code, 3)
        with self.assertRaises(PermissionError):
            CaptureClient(self.output.name, job="hold", agent_uid=os.getuid())
