# SPDX-License-Identifier: Apache-2.0
"""Bound the wall time and output of a single POSIX runner process group."""
import os
import selectors
import signal
import subprocess
import tempfile
import time


def execute(command, payload, timeout, maximum, *, env=None, diagnostics=None):
    if timeout <= 0:
        raise subprocess.TimeoutExpired(command, timeout)
    deadline = time.monotonic() + timeout
    with tempfile.TemporaryDirectory() as work, tempfile.TemporaryFile() as source:
        source.write(payload)
        source.seek(0)
        stderr = subprocess.DEVNULL if diagnostics is None else subprocess.PIPE
        with subprocess.Popen(command, stdin=source, stdout=subprocess.PIPE, stderr=stderr,
                              cwd=work, start_new_session=True, env=env) as child, selectors.DefaultSelector() as ready:
            try:
                output = bytearray()
                ready.register(child.stdout, selectors.EVENT_READ, (output, maximum))
                if diagnostics is not None:
                    ready.register(child.stderr, selectors.EVENT_READ, (diagnostics, 64 << 10))
                while ready.get_map():
                    remaining = deadline - time.monotonic()
                    if remaining <= 0 or not (events := ready.select(remaining)):
                        raise subprocess.TimeoutExpired(command, timeout)
                    for key, _ in events:
                        block = os.read(key.fd, 65536)
                        if not block:
                            ready.unregister(key.fd)
                            continue
                        buffer, limit = key.data
                        if len(buffer) + len(block) > limit:
                            raise ValueError("runner result exceeds budget")
                        buffer.extend(block)
                return child.wait(timeout=max(0, deadline - time.monotonic())), output
            finally:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
