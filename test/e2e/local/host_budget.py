import json
import os
import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path

from etrace_capture import CaptureClient, ControlError


BINARY = sys.argv[1]
ROOT = Path.cwd()
DIRECTORY = ROOT / "host-budget"


@contextmanager
def target():
    with subprocess.Popen(
        ["./lockchain", "2000"], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL
    ) as process:
        try:
            process.stdin.write(b"x")
            process.stdin.close()
            yield process.pid
        finally:
            process.terminate()
            process.wait(timeout=5)


def configure(name, pid):
    path = ROOT / (name + ".yaml")
    config = {
        "schema": "etrace.local/v1",
        "host_id": socket.gethostname(),
        "tenant": "local",
        "state_dir": str(ROOT / name),
        "control": {
            "socket": str(ROOT / (name + ".sock")),
            "allowed_uids": [os.getuid()],
        },
        "causality": {
            "job_id": name,
            "target_pid": pid,
            "linux_events": False,
            "events_per_second": 1500,
        },
        "host_budget": {
            "directory": str(DIRECTORY),
            "capacity": {
                "events_per_second": 3000,
                "write_bytes_per_second": 16384000,
                "export_bytes_per_second": 1048576,
                "rss_bytes": 2147483648,
                "map_bytes": 268435456,
                "cpu_millis": 8000,
                "bpf_cpu_millis": 4000,
            },
        },
    }
    path.write_text(json.dumps(config))
    path.chmod(0o600)
    command = [BINARY, "agent", "--local", "--config", str(path)]
    subprocess.run(command + ["--check-config"], timeout=10, check=True)
    return command


def wait_status(process, name, expected, *, samples=1):
    last = None
    client = None
    deadline = time.monotonic() + 12 + samples
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"{name} exited with {process.returncode}")
        try:
            if client is None:
                client = CaptureClient(
                    str(ROOT / (name + ".sock")), job=name, agent_uid=os.getuid()
                )
            status = client.get_status()
            budget = status["host_budget"]
            last = budget
            if budget["holders"] == expected and budget["samples"] >= samples:
                assert budget["enabled"] and not budget["limited"], budget
                assert budget["events_per_second"] == 1500 * expected, budget
                return status
        except (ControlError, OSError) as error:
            last = str(error)
            client = None
        time.sleep(0.2)
    raise RuntimeError(
        f"{name} did not reach {expected} holders and {samples} samples: {last}"
    )


@contextmanager
def running(command):
    name = Path(command[-1]).stem
    with (
        (ROOT / (name + ".log")).open("w+") as log,
        subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT) as process,
    ):
        try:
            yield process
        finally:
            failing = sys.exc_info()[0] is not None
            process.terminate()
            try:
                code = process.wait(timeout=25)
            except subprocess.TimeoutExpired:
                process.kill()
                code = process.wait(timeout=5)
            if failing or code:
                log.seek(0)
                print(f"{name} exit={code}\n" + log.read()[-1600:], file=sys.stderr)
            if not failing and code:
                raise RuntimeError(f"{name} exited with {code}")


def main():
    DIRECTORY.mkdir(mode=0o700)
    with target() as first, target() as second, target() as third:
        cmd_a = configure("hold-a", first)
        cmd_b = configure("hold-b", second)
        cmd_c = configure("hold-c", third)
        with running(cmd_b) as survivor:
            original = wait_status(survivor, "hold-b", 1)
            with running(cmd_a) as owner:
                ready = wait_status(owner, "hold-a", 2)
                assert ready["capture_id"] != original["capture_id"]
                wait_status(survivor, "hold-b", 2)
                denied = subprocess.run(
                    cmd_c, capture_output=True, text=True, timeout=12
                )
                assert denied.returncode in (1, 4), denied
                assert "host budget exceeded: events_per_second" in denied.stderr, (
                    denied.stderr
                )
                assert (
                    not (ROOT / "hold-c.sock").exists()
                    and not (ROOT / "hold-c").exists()
                )
                wait_status(owner, "hold-a", 2, samples=7)
                archive = "host-budget.etrace"
                subprocess.run(
                    [
                        BINARY,
                        "snapshot",
                        "--socket",
                        str(ROOT / "hold-a.sock"),
                        "--before",
                        "30s",
                        "--after",
                        "1s",
                        "--out",
                        archive,
                    ],
                    timeout=25,
                    check=True,
                )
                report = subprocess.check_output(
                    [BINARY, "inspect", "--input", archive, "--verify"], timeout=10
                )
                inspected = json.loads(report)
                assert inspected["verified"]
                frames = inspected["frames"]
                assert (
                    int(frames["CLOCK_EVIDENCE"]) >= 2 and int(frames["BATCH"]) > 0
                ), frames
            assert (
                wait_status(survivor, "hold-b", 1)["capture_id"]
                == original["capture_id"]
            )
            with running(cmd_c) as replacement:
                wait_status(replacement, "hold-c", 2)
                assert (
                    wait_status(survivor, "hold-b", 2)["capture_id"]
                    == original["capture_id"]
                )
    assert not list(DIRECTORY.iterdir())
    print("Host budget admission, release, peer isolation and clock evidence verified")


if __name__ == "__main__":
    main()
