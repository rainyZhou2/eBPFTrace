# SPDX-License-Identifier: Apache-2.0
"""One private Linux datagram receiver process per rank, with a new socket per arm."""

from contextlib import contextmanager
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

from facts import receive


def _expect(control, response):
    if control.recv(2) != response:
        raise RuntimeError("rank receiver closed or returned an invalid acknowledgement")


def _serve(control, rank_dir, sender_pid):
    control.settimeout(240)
    control.sendall(b"R")
    for arm in range(13):
        command, fds, flags, _ = socket.recv_fds(control, 2, 1)
        if not flags and command == b"X" and not fds:
            return
        if flags or command != bytes([arm]) or len(fds) != 1 or arm == 12:
            for fd in fds:
                os.close(fd)
            raise RuntimeError("unexpected capture window or socket")
        # The acknowledgement follows file close, so the parent can audit immediately.
        receive(fds[0], sender_pid, rank_dir / f"arm-{arm}", ready=lambda: control.sendall(b"R"))
        control.sendall(b"D")


class RankReceiver:
    """Serial windows only. A failed handshake invalidates this receiver permanently."""

    def __init__(self, control, rank_dir, pid):
        self._control = control
        self._root = rank_dir
        self._next = 0
        self._ready = True
        self.lifecycle = dict(pid=pid, windows=0)

    @contextmanager
    def window(self, receiver, out):
        if not self._ready or self._next >= 12 or out != self._root / f"arm-{self._next}":
            raise ValueError("unexpected rank capture destination or window")
        self._ready = False
        if socket.send_fds(self._control, [bytes([self._next])], [receiver.fileno()]) != 1:
            raise RuntimeError("incomplete receiver handoff")
        _expect(self._control, b"R")
        try:
            yield
        finally:
            with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as stop:
                stop.settimeout(2)
                stop.sendto(b"", receiver.getsockname())
            _expect(self._control, b"D")
            self._next += 1
            self.lifecycle["windows"] = self._next
            self._ready = True


@contextmanager
def rank_receiver(rank_dir):
    started = time.monotonic_ns()
    parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    with parent, child:
        parent.settimeout(5)
        fd = child.fileno()
        proc = subprocess.Popen(
            [sys.executable, "-B", __file__, str(fd), str(rank_dir), str(os.getpid())], pass_fds=(fd,)
        )
        try:
            child.close()
            _expect(parent, b"R")
            receiver = RankReceiver(parent, rank_dir, proc.pid)
            receiver.lifecycle["startup_ns"] = time.monotonic_ns() - started
            yield receiver
            closing = time.monotonic_ns()
            parent.sendall(b"X")
            if proc.wait(timeout=5):
                raise RuntimeError("rank receiver failed")
            receiver.lifecycle["shutdown_ns"] = time.monotonic_ns() - closing
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)


if __name__ == "__main__":
    with socket.socket(fileno=int(sys.argv[1])) as channel:
        _serve(channel, Path(sys.argv[2]), int(sys.argv[3]))
