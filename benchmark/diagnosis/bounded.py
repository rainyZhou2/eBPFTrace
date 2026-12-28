# SPDX-License-Identifier: Apache-2.0
"""Bound the wall time and stdout of a single POSIX runner process group."""
import os
import selectors
import signal
import subprocess
import tempfile
import time


def execute(command, payload, timeout, maximum, *, env=None):
    if timeout <= 0:
        raise subprocess.TimeoutExpired(command, timeout)
    deadline = time.monotonic() + timeout
    with tempfile.TemporaryDirectory() as work, tempfile.TemporaryFile() as source:
        source.write(payload)
        source.seek(0)
        with subprocess.Popen(command, stdin=source, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              cwd=work, start_new_session=True, env=env) as child, selectors.DefaultSelector() as ready:
            try:
                ready.register(child.stdout, selectors.EVENT_READ)
                output = bytearray()
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0 or not ready.select(remaining):
                        raise subprocess.TimeoutExpired(command, timeout)
                    block = os.read(child.stdout.fileno(), 65536)
                    if not block:
                        break
                    if len(output) + len(block) > maximum:
                        raise ValueError("runner result exceeds budget")
                    output.extend(block)
                return child.wait(timeout=max(0, deadline - time.monotonic())), output
            finally:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
