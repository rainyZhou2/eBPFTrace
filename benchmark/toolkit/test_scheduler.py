# SPDX-License-Identifier: Apache-2.0
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

import cluster_capture
from scheduler import PHASES, endpoint, receive, slot
from assurance import encoded


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(dir="/private/tmp" if Path("/private/tmp").is_dir() else "/tmp")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.plan = dict(
            schema="etrace.cluster/v1",
            run_id="run",
            attempt_id="attempt",
            allocation_id="allocation",
            tenant="tenant",
            job_id="job",
            expires_ns=time.time_ns() + 60000000000,
            max_capture_bytes=1024,
            max_clock_error_ns=100,
            config_digest="a" * 64,
            nodes=[
                dict(node_uid=f"n{i}", boot_id=f"b{i}", rank=i, host_tgid=123, process_birth=9)
                for i in range(2)
            ],
        )
        self.directory = self.root / "out"
        self.phases = {}

    def worker(self, i, reject=None, corrupt=False):
        host = self.plan["nodes"][i]
        name = host["node_uid"]
        allocation = slot(self.plan, host)
        path = endpoint(self.root, allocation)
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(sock.close)
        sock.bind(str(path))
        path.chmod(0o600)
        sock.listen()
        sock.settimeout(3)
        results = self.phases[allocation] = []

        def run():
            with sock:
                for _ in PHASES:
                    client, _ = sock.accept()
                    with client:
                        req = receive(client, time.monotonic() + 1)
                        phase = req["phase"]
                        results.append(phase)
                        row = dict(
                            phase=phase,
                            node_uid=name,
                            request_id=req["request_id"],
                            plan_digest=req["plan_digest"],
                            accepted=phase != reject,
                            permitted=True,
                            probes=True,
                            reserved=True,
                            expires_ns=req["expires_ns"],
                            clock_error_ns=1,
                            free_bytes=4096,
                            boot_id=host["boot_id"],
                            started=True,
                            restored=True,
                            remaining_processes=0,
                            verified=True,
                            size_bytes=512,
                            bundle_digest=("c" if corrupt and phase == "Collect" else "b") * 64,
                        )
                        client.sendall(encoded(row))
                        if phase == "Close":
                            return

        thread = threading.Thread(target=run)
        thread.start()
        self.addCleanup(thread.join, 4)

    def test_cli_completes_and_refuses_overwrite(self):
        self.worker(0)
        self.worker(1)
        path = self.root / "plan.json"
        path.write_bytes(encoded(self.plan))
        cmd = [
            sys.executable,
            cluster_capture.__file__,
            "--duration",
            "1s",
            "--cluster-plan",
            str(path),
            "--out-dir",
            str(self.directory),
        ]
        env = dict(os.environ, ETRACE_SCHEDULER_ROOT=str(self.root))
        if env.get("ETRACE_TEST_CLI"):
            cmd = [env["ETRACE_TEST_CLI"], "record", *cmd[2:]]
            env["ETRACE_SCHEDULER_ADAPTER"] = cluster_capture.__file__
        result = subprocess.run(cmd, capture_output=True, env=env, timeout=5)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.phases, {"n0": list(PHASES), "n1": list(PHASES)})
        self.assertTrue((self.directory / "manifest.json").is_file())
        self.assertEqual(subprocess.run(cmd, capture_output=True, env=env, timeout=5).returncode, 1)

    def test_arm_failure_withdraws_everywhere(self):
        self.worker(0)
        self.worker(1, reject="Arm")
        result = cluster_capture.coordinate(self.plan, 1, self.directory, self.root)
        self.assertEqual(result["status"], "FAILED")
        self.assertTrue(result["restored"])
        self.assertEqual(self.phases, {"n0": ["Prepare", "Arm", "Close"], "n1": ["Prepare", "Arm", "Close"]})

    def test_two_processes_on_one_node(self):
        self.plan["nodes"][1].update(node_uid="n0", boot_id="b0", host_tgid=124)
        self.worker(0)
        self.worker(1)
        result = cluster_capture.coordinate(self.plan, 1, self.directory, self.root)
        self.assertEqual(result["status"], "COLLECTED", result)
        self.assertEqual(set(result["bundles"]), {"n0/rank-0", "n0/rank-1"})
        self.assertEqual(list(self.phases.values()), [list(PHASES), list(PHASES)])

    def test_reject_repeated_process_and_split_boot(self):
        self.plan["nodes"][1].update(node_uid="n0")
        with self.assertRaises(ValueError):
            cluster_capture.coordinate(self.plan, 1, self.directory, self.root)
        self.plan["nodes"][1].update(boot_id="b0")
        with self.assertRaises(ValueError):
            cluster_capture.coordinate(self.plan, 1, self.directory, self.root)

    def test_changed_bundle_rejected(self):
        self.worker(0, corrupt=True)
        self.worker(1)
        result = cluster_capture.coordinate(self.plan, 1, self.directory, self.root)
        self.assertEqual(result["errors"][0]["phase"], "Collect")
        self.assertTrue(result["restored"])

    def test_no_command_or_reused_boot(self):
        for bad in (
            {**self.plan, "command": "false"},
            {**self.plan, "expires_ns": 1},
            {**self.plan, "nodes": [self.plan["nodes"][0], {**self.plan["nodes"][1], "boot_id": "b0"}]},
        ):
            with self.assertRaises(ValueError):
                cluster_capture.coordinate(bad, 1, self.directory, self.root)

    def test_missing_endpoints_are_not_success(self):
        result = cluster_capture.coordinate(self.plan, 1, self.directory, self.root)
        self.assertEqual(result["status"], "FAILED")
        self.assertFalse(result["restored"])

    def test_timeout(self):
        reader, writer = socket.socketpair()
        with reader, writer:
            with self.assertRaises(TimeoutError):
                receive(reader, time.monotonic() - 1)

    @unittest.skipUnless(sys.platform == "linux", "Linux task identity")
    def test_linux_task_with_pinned_process(self):
        from cluster_node import process_birth
        from assurance import file_digest, digest, save

        node = "n0"
        pid = os.getpid()
        self.plan["nodes"] = [
            dict(
                node_uid=node,
                boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                rank=0,
                host_tgid=pid,
                process_birth=process_birth(pid),
            )
        ]
        binary = self.root / "capture-fixture"
        binary.write_text("""#!/usr/bin/env python3
import sys, json, hashlib, pathlib
def path(key):
    return pathlib.Path(sys.argv[sys.argv.index(key)+1])
if sys.argv[1]=="record":
    path("--out").write_bytes(path("--run-manifest").read_bytes())
elif sys.argv[1]=="inspect":
    data=path("--input").read_bytes()
    run=json.loads(data)
    print(json.dumps(dict(schema="etrace.inspect/v1",verified=True,
        metadata=dict(run["inputs"][0],run_id=run["run_id"],job_id=run["job_id"],tenant=run["tenant"],
                      inventory_digest=hashlib.sha256(data).hexdigest()))))
""")
        binary.chmod(0o700)
        key = digest(encoded(self.plan))
        save(
            self.root / "lease",
            dict(
                node_uid=node,
                binary_digest=file_digest(binary),
                dedicated=True,
                permitted=True,
                probes=True,
                allocation_id=self.plan["allocation_id"],
                duration_s=1,
                plan_digest=key,
                expires_ns=self.plan["expires_ns"],
                clock_sample_ns=time.time_ns(),
                clock_error_ns=2,
            ),
        )
        path = self.root / "plan.json"
        save(path, self.plan)
        cmd = [
            sys.executable,
            str(Path(__file__).parent / "cluster_node.py"),
            "--cluster-plan",
            str(path),
            "--lease",
            str(self.root / "lease"),
            "--binary",
            str(binary),
            "--directory",
            str(self.root),
            "--socket-root",
            str(self.root),
        ]
        with subprocess.Popen(cmd) as worker:
            try:
                for _ in range(300):
                    if endpoint(self.root, node).exists() or worker.poll() is not None:
                        break
                    time.sleep(0.01)
                result = cluster_capture.coordinate(self.plan, 1, self.directory, self.root)
                self.assertEqual(result["status"], "COLLECTED", result)
                self.assertEqual(worker.wait(timeout=4), 0)
                self.assertEqual(
                    file_digest(self.directory / "run.json"), result["bundles"][node]["bundle_digest"]
                )
            finally:
                if worker.poll() is None:
                    worker.kill()
