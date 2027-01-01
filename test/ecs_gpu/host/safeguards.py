"""Exercise fail-closed startup and termination without filling a disk or reusing system PIDs."""

import argparse
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time

from faults import command, terminate
from host_session import configuration, running, save, wait_for


def guards(binary, folder, target, work):
    from etrace_capture import CaptureClient

    config = folder / "guards.yaml"
    spec = configuration(target.pid, work, "standard")
    freeze = work / "freeze"
    spec["causality"]["kill_file"] = str(freeze)
    args = [binary, "agent", "--local", "--config", config]
    checks = {}

    def check_startup(name, status, message):
        path = folder / (name + ".yaml")
        save(path, spec)
        result = command([*args[:-1], path], folder, name, (status,), timeout=12)
        if message not in result.stderr:
            raise RuntimeError(f"{name} failed for unexpected reason")
        checks[name] = dict(expected=status, actual=result.returncode)

    spec["limits"] = {"free_space_floor": 1 << 40}
    check_startup("space_floor", 4, b"insufficient disk")
    del spec["limits"]
    freeze.touch(mode=0o600)
    check_startup("frozen", 3, b"local capture frozen")
    freeze.unlink()
    spec["baseline"]["sample_percent"] = 101
    check_startup("invalid_rate", 2, b"sample_percent")
    spec["baseline"]["sample_percent"] = 10
    save(config, spec)

    for case in ["emergency", "identity"]:
        with (folder / (case + ".log")).open("xb") as log, running(args, log, stdout=log) as agent:
            sock = work / "control.sock"
            wait_for(sock.is_socket, agent, 20)
            client = CaptureClient(sock, job="host-accept", agent_uid=os.geteuid())
            wait_for(lambda: int(client.get_status()["samples"]) > 0, agent, 12)
            save(folder / (case + ".json"), client.get_status())
            start = time.monotonic_ns()
            if case == "emergency":
                freeze.touch(mode=0o600)
                expected, reason = 1, b"emergency control"
            else:
                target.kill()
                if target.wait(timeout=5) != -signal.SIGKILL:
                    raise RuntimeError("target injection failed")
                expected, reason = 3, b"target identity changed"
            rc = agent.wait(timeout=25)
            stop = time.monotonic_ns()
            checks[case] = dict(
                expected=expected, actual=rc, duration_ns=stop - start, start_ns=start, stop_ns=stop
            )
            save(folder / "checks.json", checks)
            if rc != expected or reason not in (folder / (case + ".log")).read_bytes():
                raise RuntimeError(f"{case} failed for unexpected reason")
            if case == "emergency":
                freeze.unlink()


if __name__ == "__main__":
    os.umask(0o077)
    signal.signal(signal.SIGTERM, terminate)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("lockchain", type=Path)
    opts = parser.parse_args()
    out = opts.out.absolute()
    out.mkdir(mode=0o700)
    with (
        (out / "target.log").open("xb") as log,
        running(
            [opts.lockchain.resolve(strict=True), "3000"], log, stdin=subprocess.PIPE, stdout=log
        ) as target,
        tempfile.TemporaryDirectory(dir=out, prefix="s-") as work,
    ):
        target.stdin.write(b"x")
        target.stdin.close()
        guards(opts.binary.resolve(strict=True), out, target, Path(work))
