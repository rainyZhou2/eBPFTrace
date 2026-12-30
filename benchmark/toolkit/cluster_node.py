#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""One scheduler-launched Linux task. Authorization and target are fixed before listening."""

import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import resource
import shutil
import signal
import socket
import stat
import subprocess
import sys
import time

from scheduler import PHASES, endpoint, receive, request_for, validate, inventory, slot
from scheduler_tls import Endpoints, timeout
from bundle_transfer import ATTEMPTS, CHUNK, PROTOCOL, chunk_request, file_identity, send_chunk
from allocation import private, read_json
from bounded import execute
from assurance import digest, encoded, file_digest, number, parse, read, require, save, sha


def process_birth(pid):
    ticks = int(Path(f"/proc/{pid}/stat").read_bytes().rsplit(b")", 1)[1].split()[19])
    return ticks * 1000000000 // os.sysconf("SC_CLK_TCK")


def sdk_endpoint(target, lease):
    enabled = target.get("sdk", False)
    require(enabled == ("sdk_directory" in lease), "SDK authorization mismatch")
    if not enabled:
        return None
    directory = Path(lease["sdk_directory"])
    info = directory.lstat()
    require(
        directory.is_absolute()
        and directory.resolve(strict=True) == directory
        and stat.S_ISDIR(info.st_mode)
        and info.st_uid == os.geteuid()
        and stat.S_IMODE(info.st_mode) in (0o700, 0o710),
        "untrusted SDK directory",
    )
    path = directory / f"rank-{target['rank']}.sock"
    require(len(os.fsencode(path)) < 108, "SDK socket path too long")
    for suffix in ("", ".lock", ".capabilities"):
        require(not os.path.lexists(str(path) + suffix), "SDK path already occupied")
    return path, info.st_dev, info.st_ino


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
        self.sdk = sdk_endpoint(self.target, self.lease)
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
        self.bundle_identity = None
        self.inventory_digest = None
        self.attempts = {}
        self.receipts = {}
        self.phase = 0

    def check_budget(self):
        if self.budget is not None:
            require(
                self.budget.is_absolute()
                and not self.budget.is_symlink()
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
        require(self.sdk == sdk_endpoint(self.target, self.lease), "SDK directory changed")
        sdk_flags = ["--sdk-socket", str(self.sdk[0]), "--require-source", "sdk"] if self.sdk else []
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
                    *sdk_flags,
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
        before = file_identity(self.bundle.lstat())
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
            and number(meta["rank"], "rank") == self.target["rank"]
            and number(meta["target_pid"], "pid") == self.target["host_tgid"]
            and str(meta["process_generation"]) == str(self.target["process_birth"])
            and meta["inventory_digest"] == self.inventory_digest == file_digest(self.manifest),
            "archive identity mismatch",
        )
        if self.sdk:
            require(
                "sdk" in meta["expected_sources"] and "sdk" not in meta.get("missing_sources", []),
                "required SDK source unavailable",
            )
        self.sealed = dict(
            verified=True,
            bundle_digest=file_digest(self.bundle, self.plan["max_capture_bytes"]),
            size_bytes=before[-1],
        )
        self.bundle_identity = file_identity(self.bundle.lstat())
        require(self.bundle_identity == before, "bundle changed during inspection")
        save(self.directory / (self.prefix + ".sealed.json"), self.sealed)
        return self.sealed

    def fetch(self, client, request):
        require(
            self.lease.get("download") is True
            and "Collect" in self.receipts
            and "Close" not in self.receipts
            and time.time_ns() < self.lease["expires_ns"],
            "download not permitted",
        )
        expected = chunk_request(
            self.plan,
            self.target,
            self.duration,
            self.key,
            self.inventory_digest,
            self.sealed,
            request["offset"],
        )
        require(encoded(request) == encoded(expected), "unapproved chunk")
        offset = expected["offset"]
        attempts = self.attempts.get(offset, 0)
        require(attempts < ATTEMPTS, "request budget exhausted")
        self.attempts[offset] = attempts + 1
        send_chunk(
            client, expected, self.bundle, self.bundle_identity, min(self.deadline, time.monotonic() + 5)
        )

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
            require(
                shutil.disk_usage(self.directory).free >= self.local_count * self.plan["max_capture_bytes"],
                "disk full",
            )
            save(self.directory / (self.prefix + ".reservation.json"), request)
            self.inventory_digest = save(self.manifest, inventory(self.plan))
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
            if self.lease.get("download") is True:
                receipt.update(protocol=PROTOCOL, inventory_digest=self.inventory_digest)
        elif phase == "Close":
            self.stop()
            receipt.update(restored=True, remaining_processes=0)
            save(self.directory / (self.prefix + ".closed.json"), receipt)
        self.receipts[phase] = receipt
        self.phase += 1
        return receipt


@contextmanager
def listener(root, allocation):
    if isinstance(root, Endpoints):
        with root.listen(allocation) as server:
            yield server
        return
    path = endpoint(private(root), allocation)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
        server.bind(str(path))
        try:
            path.chmod(0o600)
            server.listen(4)
            yield server
        finally:
            path.unlink()


def serve(root, recorder):
    controls = 2 * len(PHASES)
    chunks = ATTEMPTS * ((recorder.plan["max_capture_bytes"] + CHUNK - 1) // CHUNK)
    try:
        with listener(root, recorder.slot) as server:
            while controls:
                server.settimeout(timeout(recorder.deadline))
                client, _ = server.accept()
                deadline = min(recorder.deadline, time.monotonic() + 5)
                if isinstance(root, Endpoints):
                    try:
                        with client:
                            client = root.authenticate(client, recorder.slot, deadline, server=True)
                    except OSError as error:
                        print(f"scheduler authentication failed ({type(error).__name__})", file=sys.stderr)
                        controls -= 1
                        continue
                with client:
                    try:
                        request = receive(client, deadline)
                    except (OSError, ValueError, RecursionError) as error:
                        print(f"invalid scheduler frame ({type(error).__name__})", file=sys.stderr)
                        controls -= 1
                        continue
                    if request.get("phase") == "Fetch":
                        if chunks == 0:
                            controls -= 1
                            continue
                        chunks -= 1
                        try:
                            recorder.fetch(client, request)
                        except (OSError, KeyError, TypeError, ValueError, RecursionError) as error:
                            print(f"bundle request rejected ({type(error).__name__})", file=sys.stderr)
                        continue
                    controls -= 1
                    receipt = recorder.respond(request)
                    client.settimeout(min(2, timeout(recorder.deadline)))
                    client.sendall(encoded(receipt))
                    if receipt["phase"] == "Close":
                        return
            raise ValueError("request budget exhausted")
    finally:
        recorder.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("cluster-plan", "lease", "binary", "directory"):
        parser.add_argument("--" + flag, type=Path, required=True)
    transport = parser.add_mutually_exclusive_group(required=True)
    transport.add_argument("--socket-root", type=Path)
    transport.add_argument("--scheduler-tls", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    try:
        recorder = Recorder(
            parse(read(args.cluster_plan)), read_json(args.lease), args.binary, args.directory
        )
        root = args.socket_root
        if args.scheduler_tls:
            root = Endpoints(args.scheduler_tls, recorder.key, [recorder.slot], server=True)
        serve(root, recorder)
    except (OSError, TypeError, KeyError, ValueError, IndexError, subprocess.SubprocessError) as error:
        print(f"scheduler task failed ({type(error).__name__})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
