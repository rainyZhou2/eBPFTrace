#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run the single-connection RC probe in an empty private workspace on one Linux node."""
import json
import math
import os
from pathlib import Path
import re
import socket
import struct
import subprocess
import sys
import time

if __package__:
    from .probe import require, token
else:
    from probe import require, token

HERE = Path(__file__).resolve().parent


def uncertainty(text):
    def field(label):
        match = re.search(r"^" + label + r"\s*:\s*([+-]?[0-9]+(?:\.[0-9]+)?) seconds", text, re.MULTILINE)
        require(match, "missing clock calibration")
        return abs(float(match[1]))

    require(re.search(r"^Leap status\s*:\s*Normal\s*$", text, re.MULTILINE), "clock unsynchronized")
    bound = math.ceil(1e9 * (field("System time") + field("Root dispersion") + field("Root delay") / 2))
    require(0 < bound <= 500_000_000, "invalid or excessive clock error")
    return bound


def snapshot(phase, host, job, hca):
    with Path(phase + ".json").open("xb") as out:
        result = subprocess.run([sys.executable, "-B", str(HERE / "probe.py"), "--host", host, "--job", job,
                                 "--hca", hca], stdout=out, timeout=6)
    require(result.returncode == 0, "HCA unavailable")
    clock = subprocess.run(["chronyc", "tracking"], env=dict(os.environ, LC_ALL="C"),
                           stdout=subprocess.PIPE, check=True, timeout=5).stdout
    with Path(phase + ".clock").open("xb") as out:
        out.write(clock)
    return uncertainty(clock.decode())


def drain(receiver, pid):
    count = 0
    with Path("verbs.jsonl").open("xb") as stream:
        while count < 4:
            try:
                data, ancillary, flags, _ = receiver.recvmsg(65536, socket.CMSG_SPACE(12), socket.MSG_DONTWAIT)
            except BlockingIOError:
                break
            require(not flags & (socket.MSG_CTRUNC | socket.MSG_TRUNC) and b"\n" not in data and
                    any(level == socket.SOL_SOCKET and kind == socket.SCM_CREDENTIALS and
                        struct.unpack("3i", value)[:2] == (pid, os.getuid()) for level, kind, value in ancillary),
                    "truncated or foreign SDK datagram")
            stream.write(data + b"\n")
            count += 1
    return count


def run(job, role, local, peer, port, hca):
    host = token(socket.gethostname())
    require(len(host) <= 64, "host identifier exceeds endpoint limit")
    try:
        error = snapshot("before", host, job, hca)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        print(json.dumps(dict(kind="unavailable", reason=str(exc))), flush=True)
        return 77
    path = Path.cwd() / "wr.sock"
    require(len(os.fsencode(path)) < 108, "lab path exceeds SDK UNIX socket limit")
    env = dict(os.environ, ETRACE_FACT_SOCKET=str(path), ETRACE_HOST_ID=host, ETRACE_JOB_ID=job,
               ETRACE_CLOCK_ERROR_NS=str(error))
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as receiver:
        receiver.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        receiver.bind(str(path))
        try:
            time.sleep(error / 1e9)
            print(json.dumps(dict(kind="ready", job=job, host=host, role=role, error_ns=error)), flush=True)
            command = [str(HERE / "rc_send"), role, local, peer, port, hca]
            with subprocess.Popen(command, env=env) as child:
                try:
                    rc = child.wait(timeout=55)
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.wait(timeout=3)
                    count = drain(receiver, child.pid)
        finally:
            path.unlink()
    time.sleep(error / 1e9)
    after = snapshot("after", host, job, hca)
    status = dict(kind="closed", pid=child.pid, events=count, exit=rc, before_error_ns=error, after_error_ns=after)
    with Path("result.json").open("x") as stream:
        json.dump(status, stream)
    print(json.dumps(status), flush=True)
    return 0 if not rc and count == 3 else 1


if __name__ == "__main__":
    os.umask(0o077)
    sys.exit(run(*sys.argv[1:]))
