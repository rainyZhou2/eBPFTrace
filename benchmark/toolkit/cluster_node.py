#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""One scheduler-launched Linux task. Authorization and target are fixed before listening."""

import argparse
import os
from pathlib import Path
import resource
import shutil
import signal
import socket
import subprocess
import sys
import time

from scheduler import PHASES, endpoint, receive, request_for, validate, inventory, slot
from allocation import private, read_json
from bounded import execute
from assurance import digest, encoded, file_digest, number, parse, read, require, save, sha


def process_birth(pid):
    ticks = int(Path(f"/proc/{pid}/stat").read_bytes().rsplit(b")", 1)[1].split()[19])
    return ticks * 1000000000 // os.sysconf("SC_CLK_TCK")


class Recorder:
    def __init__(self, plan, lease, binary, directory):
        self.plan = plan
        self.key = digest(encoded(plan))
        self.lease = lease
        self.duration = number(lease["duration_s"], "duration", 1, 3600)
        validate(plan, self.duration)
        require(
            lease["dedicated"] is True
            and lease["permitted"] is True
            and lease["probes"] is True
            and lease["allocation_id"] == plan["allocation_id"]
            and sha(lease["plan_digest"]) == self.key
            and lease["expires_ns"] == plan["expires_ns"],
            "missing recording authority",
        )
        require(
            binary.is_absolute()
            and os.access(binary, os.X_OK)
            and file_digest(binary) == sha(lease["binary_digest"]),
            "unapproved binary",
        )
        self.binary = str(binary)
        self.node = lease["node_uid"]
        local = [item for item in plan["nodes"] if item["node_uid"] == self.node]
        self.local_count = len(local)
        if self.local_count > 1 or "rank" in lease:
            rank = number(lease["rank"], "rank", 0, len(plan["nodes"]) - 1)
            local = [item for item in local if item["rank"] == rank]
        require(len(local) == 1, "missing or ambiguous allocation")
        self.target = local[0]
        self.slot = slot(plan, self.target)
        self.prefix = self.key if self.local_count == 1 else self.key + f".rank-{self.target['rank']}"
        self.budget = None
        if self.local_count > 1 or "host_budget" in lease:
            self.budget = Path(lease["host_budget"])
            self.check_budget()
        self.deadline = time.monotonic() + min(
            self.duration + 150, (lease["expires_ns"] - time.time_ns()) / 1e9
        )
        self.directory = private(directory)
        self.bundle = directory / (self.prefix + ".etrace")
        self.manifest = directory / (self.prefix + ".inventory.json")
        self.child = None
        self.sealed = {}
        self.receipts = {}
        self.phase = 0

    def check_budget(self):
        if self.budget is not None:
            require(
                self.budget.is_absolute() and not self.budget.is_symlink()
                and file_digest(self.budget, 65536) == self.plan["config_digest"],
                "host budget identity mismatch",
            )

    def validate_target(self):
        require(
            Path("/proc/sys/kernel/random/boot_id").read_text().strip() == self.target["boot_id"]
            and process_birth(self.target["host_tgid"]) == self.target["process_birth"],
            "stale recording target",
        )

    def start(self):
        self.validate_target()
        self.check_budget()
        require(time.monotonic() + self.duration + 1 < self.deadline, "insufficient lease")
        limit = self.plan["max_capture_bytes"]
        previous = resource.getrlimit(resource.RLIMIT_FSIZE)
        require(previous[0] == resource.RLIM_INFINITY or previous[0] >= limit, "file size budget unavailable")
        resource.setrlimit(resource.RLIMIT_FSIZE, (limit, previous[1]))
        try:
            self.child = subprocess.Popen(
                [
                    self.binary,
                    "record",
                    "--pid",
                    str(self.target["host_tgid"]),
                    "--duration",
                    f"{self.duration}s",
                    "--job",
                    self.plan["job_id"],
                    "--run-manifest",
                    str(self.manifest),
                    "--rank",
                    str(self.target["rank"]),
                    *(["--host-budget", str(self.budget)] if self.budget else []),
                    "--out",
                    str(self.bundle),
                ],
                cwd=self.directory,
                start_new_session=True,
                env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        finally:
            resource.setrlimit(resource.RLIMIT_FSIZE, previous)
        require(self.child.poll() is None, "capture failed to start")

    def stop(self):
        if self.child is not None and self.child.poll() is None:
            os.killpg(self.child.pid, signal.SIGTERM)
            try:
                self.child.wait(timeout=1)
            except subprocess.TimeoutExpired:
                os.killpg(self.child.pid, signal.SIGKILL)
                self.child.wait(timeout=1)

    def seal(self):
        require(self.child.wait(timeout=max(0, self.deadline - time.monotonic())) == 0, "recorder failed")
        self.validate_target()
        code, data = execute(
            [self.binary, "inspect", "--input", str(self.bundle), "--verify"],
            b"",
            min(30, self.deadline - time.monotonic()),
            1 << 20,
            env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
        )
        require(code == 0, "inspection failed")
        inspection = parse(data)
        meta = inspection["metadata"]
        require(
            inspection["schema"] == "etrace.inspect/v1"
            and inspection["verified"] is True
            and all(meta[k] == self.plan[k] for k in ("run_id", "job_id", "tenant"))
            and meta["host_id"] == self.target.get("host_id", self.node)
            and meta["boot_id"] == self.target["boot_id"]
            and str(meta["process_generation"]) == str(self.target["process_birth"])
            and meta["inventory_digest"] == file_digest(self.manifest),
            "archive identity mismatch",
        )
        self.sealed = dict(
            verified=True,
            bundle_digest=file_digest(self.bundle, self.plan["max_capture_bytes"]),
            size_bytes=self.bundle.stat().st_size,
        )
        save(self.directory / (self.prefix + ".sealed.json"), self.sealed)
        return self.sealed

    def respond(self, request):
        phase = request["phase"]
        expected = request_for(self.plan, self.target, self.duration, phase, self.key)
        require(phase in PHASES and encoded(request) == encoded(expected), "unapproved request")
        if phase in self.receipts:
            return self.receipts[phase]
        require(phase == "Close" or phase == PHASES[self.phase], "out of order")
        receipt = dict(
            accepted=True,
            phase=phase,
            request_id=request["request_id"],
            node_uid=self.node,
            plan_digest=self.key,
        )
        if phase == "Prepare":
            self.validate_target()
            age = time.time_ns() - self.lease["clock_sample_ns"]
            number(age, "clock freshness", 0, 30 * 10**9)
            free = shutil.disk_usage(self.directory).free
            receipt.update(
                boot_id=self.target["boot_id"],
                permitted=True,
                probes=True,
                free_bytes=free,
                clock_error_ns=number(
                    self.lease["clock_error_ns"], "clock", 0, self.plan["max_clock_error_ns"]
                ),
            )
        elif phase == "Arm":
            self.validate_target()
            require(shutil.disk_usage(self.directory).free >= self.local_count * self.plan["max_capture_bytes"], "disk full")
            save(self.directory / (self.prefix + ".reservation.json"), request)
            save(self.manifest, inventory(self.plan))
            receipt.update(reserved=True, expires_ns=self.plan["expires_ns"])
        elif phase == "Capture":
            self.start()
            receipt.update(started=True)
        elif phase == "Seal":
            receipt.update(self.seal())
        elif phase == "Collect":
            require(
                file_digest(self.bundle, self.plan["max_capture_bytes"]) == self.sealed["bundle_digest"],
                "corrupt bundle",
            )
            receipt.update(self.sealed)
        elif phase == "Close":
            self.stop()
            receipt.update(restored=True, remaining_processes=0)
            save(self.directory / (self.prefix + ".closed.json"), receipt)
        self.receipts[phase] = receipt
        self.phase += 1
        return receipt


def serve(root, recorder):
    path = endpoint(private(root), recorder.slot)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
        server.bind(str(path))
        try:
            path.chmod(0o600)
            server.listen(4)
            for _ in range(2 * len(PHASES)):
                remaining = recorder.deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("expired allocation")
                server.settimeout(remaining)
                client, _ = server.accept()
                with client:
                    request = receive(client, min(recorder.deadline, time.monotonic() + 5))
                    receipt = recorder.respond(request)
                    client.settimeout(2)
                    client.sendall(encoded(receipt))
                    if receipt["phase"] == "Close":
                        return
            raise ValueError("request budget exhausted")
        finally:
            try:
                recorder.stop()
            finally:
                path.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("cluster-plan", "lease", "binary", "directory", "socket-root"):
        parser.add_argument("--" + flag, type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    try:
        serve(
            args.socket_root,
            Recorder(parse(read(args.cluster_plan)), read_json(args.lease), args.binary, args.directory),
        )
    except (OSError, TypeError, KeyError, ValueError, IndexError, subprocess.SubprocessError) as error:
        print(f"scheduler task failed ({type(error).__name__})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
