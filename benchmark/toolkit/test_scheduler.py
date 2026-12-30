# SPDX-License-Identifier: Apache-2.0
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import os
from pathlib import Path
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest

import cluster_capture
import bundle_transfer as transfer
from scheduler import PHASES, endpoint, exchange, inventory, receive, request_for, slot, validate
from assurance import digest, encoded, file_digest, parse
from scheduler_tls import Endpoints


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

    def worker(self, i, reject=None, corrupt=False, *, payload=None, fault=None):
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
        requests = []

        def run():
            with sock:
                for _ in range(32):
                    client, _ = sock.accept()
                    with client:
                        req = receive(client, time.monotonic() + 1)
                        phase = req["phase"]
                        results.append(phase)
                        if phase == "Fetch":
                            requests.append(req)
                            offset = req["offset"]
                            data = payload[offset : offset + req["length"]]
                            checksum = hashlib.sha256(data).digest()
                            length = len(data)
                            request_id = bytes.fromhex(req["request_id"])
                            if fault == "offline" or (fault == "disconnect" and len(requests) == 1):
                                continue
                            if fault == "collision":
                                (self.directory / f"rank-{i}.etrace").symlink_to(self.root / "existing")
                            if fault == "checksum" and len(requests) == 1:
                                checksum = bytes(32)
                            if fault == "oversize":
                                length = 0xFFFFFFFF
                                data = b""
                            if fault == "replay":
                                request_id = bytes(32)
                                data = b""
                            client.sendall(
                                transfer.HEADER.pack(transfer.MAGIC, request_id, checksum, length) + data
                            )
                            continue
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
                            free_bytes=self.plan["max_capture_bytes"],
                            boot_id=host["boot_id"],
                            started=True,
                            restored=True,
                            remaining_processes=0,
                            verified=True,
                            size_bytes=512,
                            bundle_digest=("c" if corrupt and phase == "Collect" else "b") * 64,
                        )
                        if payload is not None and phase in ("Seal", "Collect"):
                            row.update(size_bytes=len(payload), bundle_digest=digest(payload))
                            if fault == "seal":
                                row["bundle_digest"] = "0" * 64
                            if phase == "Collect":
                                row.update(
                                    protocol=transfer.PROTOCOL,
                                    inventory_digest=digest(encoded(inventory(self.plan))),
                                )
                        client.sendall(encoded(row))
                        if phase == "Close":
                            return

        thread = threading.Thread(target=run)
        thread.start()
        self.addCleanup(thread.join, 4)
        return requests

    def test_cli_completes_and_refuses_overwrite(self):
        self.run_cli(False)

    def test_cli_selected_fetch(self):
        self.run_cli(True)

    def run_cli(self, fetch):
        self.worker(0, payload=b"authorized" if fetch else None)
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
        if fetch:
            cmd.extend(["--fetch-rank", "0", "--fetch-max-bytes", "10"])
        result = subprocess.run(cmd, capture_output=True, env=env, timeout=5)
        self.assertEqual(result.returncode, 0, result.stderr)
        expected = list(PHASES)
        if fetch:
            expected.insert(-1, "Fetch")
            self.assertEqual((self.directory / "rank-0.etrace").read_bytes(), b"authorized")
            self.assertFalse((self.directory / "rank-1.etrace").exists())
        self.assertEqual(self.phases, {"n0": expected, "n1": list(PHASES)})
        self.assertTrue((self.directory / "manifest.json").is_file())
        self.assertEqual((self.directory / "retrieval.json").exists(), fetch)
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

    def test_gpu_inventory_uses_scheduler_group_and_device_generations(self):
        self.plan.update(group_uuid="dp-8", membership_epoch=13)
        for rank, target in enumerate(self.plan["nodes"]):
            target.update(
                device=f"GPU-{rank}", generation=2 + rank, authorization_ref=f"grants/{rank}", sdk=True
            )
            self.worker(rank)
        result = cluster_capture.coordinate(self.plan, 1, self.directory, self.root)
        self.assertEqual(result["status"], "COLLECTED", result)
        run = parse((self.directory / "run.json").read_bytes())
        self.assertEqual((run["group_uuid"], run["membership_epoch"]), ("dp-8", "13"))
        for rank, row in enumerate(run["inputs"]):
            self.assertEqual(
                (row["device"], row["generation"], row["authorization_ref"]),
                (f"GPU-{rank}", str(2 + rank), f"grants/{rank}"),
            )
            self.assertNotIn("sdk", row)

    def test_reject_incomplete_or_ambiguous_gpu_authority(self):
        for fields in (
            {"group_uuid": "dp"},
            {"membership_epoch": 2},
            {"group_uuid": "dp", "membership_epoch": False},
        ):
            with self.assertRaises(ValueError):
                validate({**self.plan, **fields}, 1)
        gpu = dict(device="GPU-A", generation=1, authorization_ref="grant")
        for field in (*gpu, "sdk"):
            row = (
                {**gpu, "sdk": "/tmp/no.sock"}
                if field == "sdk"
                else {k: v for k, v in gpu.items() if k != field}
            )
            plan = dict(self.plan, group_uuid="dp", membership_epoch=2)
            plan["nodes"] = [{**self.plan["nodes"][0], **row}, self.plan["nodes"][1]]
            with self.assertRaises(ValueError):
                validate(plan, 1)
        self.plan["nodes"][0].update(gpu)
        with self.assertRaises(ValueError):
            validate(self.plan, 1)
        self.plan.update(group_uuid="dp", membership_epoch=2)
        self.plan["nodes"][1].update(gpu)
        with self.assertRaises(ValueError):
            validate(self.plan, 1)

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

    def test_verified_chunks_retry_and_keep_both_ranks_on_one_host(self):
        self.plan["nodes"][1].update(node_uid="n0", boot_id="b0", host_tgid=124)
        self.plan["max_capture_bytes"] = transfer.CHUNK + 1
        body = b"x" * transfer.CHUNK + b"y"
        first = self.worker(0, payload=body, fault="checksum")
        second = self.worker(1, payload=b"another", fault="disconnect")
        result = cluster_capture.coordinate(self.plan, 1, self.directory, self.root, fetch_ranks=[1, 0])
        self.assertEqual(result["status"], "COLLECTED", result)
        self.assertEqual(first[0], first[1])
        self.assertEqual(second[0], second[1])
        self.assertEqual([request["offset"] for request in first], [0, 0, transfer.CHUNK])
        self.assertEqual((self.directory / "rank-0.etrace").read_bytes(), body)
        self.assertEqual((self.directory / "rank-1.etrace").read_bytes(), b"another")
        self.assertEqual((self.directory / "rank-1.etrace").stat().st_mode & 0o777, 0o400)
        raw = (self.directory / "retrieval.json").read_bytes()
        self.assertEqual(digest(raw), result["retrieval_digest"])
        evidence = parse(raw)
        self.assertEqual(evidence["inventory_digest"], file_digest(self.directory / "run.json"))
        self.assertEqual([entry["retries"] for entry in evidence["completed"]], [1, 1])
        self.assertEqual(evidence["missing_ranks"], [])

    def test_capture_failure_preserves_other_rank(self):
        self.worker(0, reject="Capture")
        self.worker(1, payload=b"retained")
        result = cluster_capture.coordinate(self.plan, 1, self.directory, self.root, fetch_ranks=[0, 1])
        self.assertEqual(result["status"], "PARTIAL")
        self.assertTrue(result["restored"])
        self.assertEqual(self.phases["n0"], ["Prepare", "Arm", "Capture", "Close"])
        self.assertEqual((self.directory / "rank-1.etrace").read_bytes(), b"retained")
        self.assertEqual(parse((self.directory / "retrieval.json").read_bytes())["missing_ranks"], [0])
        self.assertEqual(parse((self.directory / "run.json").read_bytes())["expected_ranks"], [0, 1])

    def test_unapproved_download_keeps_other_rank(self):
        self.worker(0)
        self.worker(1, payload=b"available")
        result = cluster_capture.coordinate(self.plan, 1, self.directory, self.root, fetch_ranks=[0, 1])
        self.assertEqual(result["status"], "PARTIAL")
        self.assertEqual(self.phases["n0"], list(PHASES))
        self.assertEqual(result["errors"][0]["reason"], "DownloadUnavailable")
        self.assertEqual(result["retrieved_ranks"], [1])

    def test_fetch_budget_applies_to_combined_bytes(self):
        self.worker(0, payload=b"ok")
        second = self.worker(1, payload=b"large")
        result = cluster_capture.coordinate(
            self.plan, 1, self.directory, self.root, fetch_ranks=[1, 0], max_fetch_bytes=6
        )
        self.assertEqual(second, [])
        self.assertEqual(result["errors"][0]["reason"], "FetchBudgetExceeded")
        self.assertEqual(result["retrieved_ranks"], [0])

    def test_corrupt_sealed_digest_and_oversize_rejected(self):
        self.worker(0, payload=b"wrong", fault="seal")
        requests = self.worker(1, payload=b"large", fault="oversize")
        result = cluster_capture.coordinate(self.plan, 1, self.directory, self.root, fetch_ranks=[0, 1])
        self.assertEqual(result["status"], "FAILED")
        self.assertTrue(result["restored"])
        self.assertEqual(len(requests), 1)
        self.assertFalse(list(self.directory.glob("*.etrace")))
        self.assertFalse(list(self.directory.glob("tmp*")))

    def test_replayed_chunk_rejected_and_no_implicit_download(self):
        self.worker(0, payload=b"wrong", fault="replay")
        second = self.worker(1, payload=b"available")
        result = cluster_capture.coordinate(self.plan, 1, self.directory, self.root, fetch_ranks=[0])
        self.assertEqual(result["status"], "FAILED")
        self.assertTrue(result["restored"])
        self.assertEqual(second, [])
        self.assertFalse(list(self.directory.glob("*.etrace")))

    def test_no_clobber_or_unbounded_retry(self):
        target = self.root / "existing"
        target.write_bytes(b"untouched")
        self.worker(0, payload=b"bytes", fault="collision")
        requests = self.worker(1, payload=b"offline", fault="offline")
        result = cluster_capture.coordinate(self.plan, 1, self.directory, self.root, fetch_ranks=[0, 1])
        self.assertEqual(result["status"], "FAILED")
        self.assertEqual(len(requests), transfer.ATTEMPTS)
        self.assertTrue((self.directory / "rank-0.etrace").is_symlink())
        self.assertEqual(target.read_bytes(), b"untouched")
        self.assertFalse((self.directory / "rank-1.etrace").exists())
        self.assertTrue(result["restored"])

    def test_cancellation_and_read_deadline(self):
        cancelled = threading.Event()
        cancelled.set()
        with self.assertRaises(InterruptedError):
            transfer.retrieve_chunk(None, None, {}, time.monotonic() + 1, cancelled)
        reader, writer = socket.socketpair()
        with reader, writer:
            with self.assertRaises((TimeoutError, socket.timeout)):
                transfer.read_exact(reader, 1, time.monotonic() + 0.01)

    def test_invalid_fetch_options(self):
        for ranks, budget in (([True], 1), ([0, 0], 1), ([2], 1), ([0], transfer.MAX_TOTAL + 1), ([1], 0)):
            with self.assertRaises(ValueError):
                cluster_capture.coordinate(
                    self.plan, 1, self.directory, self.root, fetch_ranks=ranks, max_fetch_bytes=budget
                )
        self.assertFalse(self.directory.exists())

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
        self.run_linux_task(False)

    @unittest.skipUnless(sys.platform == "linux", "Linux task identity")
    def test_linux_sdk_socket_requires_a_separate_lease_and_private_path(self):
        self.run_linux_task(True, sdk=True)

    @unittest.skipUnless(sys.platform == "linux", "Linux task identity")
    def test_linux_task_fetch_approved_rank(self):
        self.run_linux_task(True)

    @unittest.skipUnless(sys.platform == "linux", "Linux task identity")
    def test_linux_task_refuses_unapproved_read(self):
        self.run_linux_task(False, probe=True)

    @unittest.skipUnless(sys.platform == "linux", "Linux task identity")
    def test_linux_task_refuses_substitution(self):
        self.run_linux_task(True, probe=True)

    @unittest.skipUnless(sys.platform == "linux", "Linux task identity")
    def test_linux_tls_download_and_rejected_pin(self):
        self.run_linux_task(True, tls=True)

    @unittest.skipUnless(sys.platform == "linux", "Linux task identity")
    def test_kubernetes_job_rechecked_before_collect(self):
        self.run_linux_task(True, tls=True, jobs="valid")

    @unittest.skipUnless(sys.platform == "linux", "Linux task identity")
    def test_kubernetes_recreated_pod_cannot_deliver(self):
        self.run_linux_task(True, tls=True, jobs="recreated")

    @unittest.skipUnless(sys.platform == "linux", "Linux task identity")
    def test_kubernetes_foreign_owner_cannot_start(self):
        self.run_linux_task(True, tls=True, jobs="foreign-owner")

    def kubernetes_api(self, plan_digest, node, mode):
        from assurance import save

        peer = parse((self.root / "client").read_bytes())
        server = parse((self.root / "server").read_bytes())
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.verify_mode = ssl.CERT_REQUIRED
        context.load_verify_locations(cafile=server["ca"])
        context.load_cert_chain(server["certificate"], server["key"])
        annotations = {"etrace.io/plan-digest": plan_digest, "etrace.io/rank": "0"}
        job = dict(
            apiVersion="batch/v1",
            kind="Job",
            metadata=dict(name="task", namespace="trace", uid="job-1", resourceVersion="23"),
            spec=dict(
                completions=1,
                parallelism=1,
                activeDeadlineSeconds=45,
                backoffLimit=0,
                template=dict(metadata=dict(annotations=annotations)),
            ),
            status=dict(active=1, startTime=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())),
        )
        pod = dict(
            apiVersion="v1",
            kind="Pod",
            metadata=dict(
                name="task-a",
                namespace="trace",
                uid="pod-1",
                resourceVersion="31",
                annotations=annotations,
                ownerReferences=[
                    dict(controller=True, kind="Job", apiVersion="batch/v1", name="task", uid="job-1")
                ],
            ),
            spec=dict(nodeName="node0", hostPID=True, restartPolicy="Never"),
            status=dict(phase="Running", podIP="127.0.0.1", conditions=[dict(type="Ready", status="True")]),
        )
        machine = dict(
            apiVersion="v1",
            kind="Node",
            metadata=dict(name="node0", uid=node, resourceVersion="9"),
            status=dict(
                nodeInfo=dict(bootID=self.plan["nodes"][0]["boot_id"]),
                conditions=[dict(type="Ready", status="True")],
            ),
        )
        if mode == "foreign-owner":
            pod["metadata"]["ownerReferences"][0]["uid"] = "foreign"
        objects = {
            "/apis/batch/v1/namespaces/trace/jobs/task": job,
            "/api/v1/namespaces/trace/pods/task-a": pod,
            "/api/v1/nodes/node0": machine,
        }
        self.lookups = []
        calls = self.lookups

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                doc = objects[self.path]
                if doc is pod and self.path in calls and mode == "recreated":
                    doc["metadata"]["uid"] = "pod-2"
                calls.append(self.path)
                body = encoded(doc)
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        api = HTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(api.server_close)
        api.socket = context.wrap_socket(api.socket, server_side=True)
        thread = threading.Thread(target=api.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        self.addCleanup(thread.join, 2)
        self.addCleanup(api.shutdown)
        config = dict(
            schema="etrace.kubernetes-jobs/v1",
            plan_digest=plan_digest,
            namespace="trace",
            ip="127.0.0.1",
            port=api.server_port,
            ca=peer["ca"],
            certificate=peer["certificate"],
            key=peer["key"],
            slots={node: dict(job="task", job_uid="job-1", pod="task-a", pod_uid="pod-1", node="node0")},
        )
        path = self.root / "jobs.json"
        save(path, config)
        return path

    def tls_configuration(self, plan_digest, node):
        from assurance import save

        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        credentials, pins = {}, {}
        for role in ("client", "server"):
            key = self.root / (role + ".key")
            cert = self.root / (role + ".pem")
            subprocess.run(
                [
                    "openssl",
                    "req",
                    "-x509",
                    "-newkey",
                    "ec",
                    "-pkeyopt",
                    "ec_paramgen_curve:prime256v1",
                    "-nodes",
                    "-subj",
                    "/CN=" + role,
                    "-days",
                    "1",
                    "-addext",
                    "subjectAltName=IP:127.0.0.1",
                    "-keyout",
                    str(key),
                    "-out",
                    str(cert),
                ],
                check=True,
                capture_output=True,
                timeout=5,
            )
            key.chmod(0o600)
            cert.chmod(0o600)
            credentials[role] = dict(key=str(key), certificate=str(cert))
            pins[role] = digest(ssl.PEM_cert_to_DER_cert(cert.read_text()))
        for role, peer in (("client", "server"), ("server", "client")):
            config = dict(
                schema="etrace.scheduler-tls/v1",
                plan_digest=plan_digest,
                ca=credentials[peer]["certificate"],
                peers={node: dict(ip="127.0.0.1", port=port, peer_sha256=pins[peer])},
                **credentials[role],
            )
            save(self.root / role, config)
            if role == "client":
                config["peers"][node]["peer_sha256"] = "0" * 64
                save(self.root / "wrong-pin", config)
        return Endpoints(self.root / "wrong-pin", plan_digest, [node], server=False)

    def check_rejected_reads(self, key, download):
        target = self.plan["nodes"][0]
        deadline = time.monotonic() + 4
        allocation = target["node_uid"]
        for phase in PHASES[:-1]:
            row = exchange(self.root, request_for(self.plan, target, 1, phase, key), deadline)
        inventory_digest = digest(encoded(inventory(self.plan)))
        request = transfer.chunk_request(self.plan, target, 1, key, inventory_digest, row, 0)
        if download:
            for fields in ({"path": str(self.root / "lease")}, {"target": dict(target, rank=1)}):
                changed = dict(request, **fields)
                del changed["request_id"]
                changed["request_id"] = digest(encoded(changed))
                with self.assertRaises(ConnectionError):
                    transfer.receive_chunk(self.root, allocation, changed, deadline)
            bundle = self.root / (key + ".etrace")
            bundle.rename(self.root / "retained")
            bundle.symlink_to(self.root / "retained")
        with self.assertRaises(ConnectionError):
            transfer.receive_chunk(self.root, allocation, request, deadline)
        receipt = exchange(self.root, request_for(self.plan, target, 1, "Close", key), deadline)
        self.assertTrue(receipt["restored"])

    def run_linux_task(self, download, probe=False, tls=False, sdk=False, jobs=None):
        from cluster_node import process_birth
        from assurance import save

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
        if sdk:
            self.plan.update(group_uuid="dp", membership_epoch=4)
            self.plan["nodes"][0].update(sdk=True, device="GPU-A", generation=8, authorization_ref="grant")
        binary = self.root / "capture-fixture"
        binary.write_text(f"""#!/usr/bin/env python3
import sys, json, hashlib, pathlib
def path(key):
    return pathlib.Path(sys.argv[sys.argv.index(key)+1])
if sys.argv[1]=="record":
    if "device" in json.loads(path("--run-manifest").read_bytes())["inputs"][0]:
        assert path("--sdk-socket") == pathlib.Path.cwd()/"sdk"/"rank-0.sock"
        assert str(path("--require-source")) == "sdk"
    else:
        assert "--sdk-socket" not in sys.argv
    path("--out").write_bytes(path("--run-manifest").read_bytes())
elif sys.argv[1]=="inspect":
    data=path("--input").read_bytes()
    run=json.loads(data)
    print(json.dumps(dict(schema="etrace.inspect/v1",verified=True,
        metadata=dict(run["inputs"][0],run_id=run["run_id"],job_id=run["job_id"],tenant=run["tenant"],
                      target_pid={pid},
                      expected_sources=["sdk"] if "device" in run["inputs"][0] else [],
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
                **({"sdk_directory": str(self.root / "sdk")} if sdk else {}),
                **({"download": True} if download else {}),
                allocation_id=self.plan["allocation_id"],
                duration_s=1,
                plan_digest=key,
                expires_ns=self.plan["expires_ns"],
                clock_sample_ns=time.time_ns(),
                clock_error_ns=2,
            ),
        )
        if sdk:
            from cluster_node import Recorder

            lease = parse((self.root / "lease").read_bytes())
            directory = self.root / "sdk"
            directory.mkdir(mode=0o700)
            with self.assertRaises(ValueError):
                Recorder(
                    self.plan, {k: v for k, v in lease.items() if k != "sdk_directory"}, binary, self.root
                )
            directory.chmod(0o777)
            with self.assertRaises(ValueError):
                Recorder(self.plan, lease, binary, self.root)
            directory.chmod(0o700)
            (directory / "rank-0.sock").symlink_to(binary)
            with self.assertRaises(ValueError):
                Recorder(self.plan, lease, binary, self.root)
            (directory / "rank-0.sock").unlink()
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
        if tls:
            untrusted = self.tls_configuration(key, node)
            cmd[-2:] = ["--scheduler-tls", str(self.root / "server")]
        with subprocess.Popen(cmd) as worker:
            try:
                for _ in range(300):
                    if endpoint(self.root, node).exists() or worker.poll() is not None:
                        break
                    if tls:
                        try:
                            with untrusted.connect(node, time.monotonic() + 2):
                                self.fail("untrusted server pin accepted")
                        except ssl.SSLError as error:
                            self.assertIn("unexpected scheduler certificate", str(error))
                            break
                        except ConnectionRefusedError:
                            pass
                    time.sleep(0.01)
                else:
                    self.fail("scheduler listener timeout")
                if probe:
                    self.check_rejected_reads(key, download)
                    self.assertEqual(worker.wait(timeout=4), 0)
                    return
                checks = {"jobs": self.kubernetes_api(key, node, jobs)} if jobs else {}
                result = cluster_capture.coordinate(
                    self.plan,
                    1,
                    self.directory,
                    self.root,
                    fetch_ranks=[0] if download else [],
                    tls=self.root / "client" if tls else None,
                    **checks,
                )
                if jobs:
                    self.assertTrue(result["restored"], result)
                    if jobs == "foreign-owner":
                        self.assertEqual(result["status"], "FAILED")
                        self.assertEqual(result["errors"][0]["phase"], "Capture")
                        self.assertEqual(worker.wait(timeout=4), 0)
                        self.assertFalse((self.root / (key + ".etrace")).exists())
                        return
                    self.assertEqual(self.lookups.count("/api/v1/namespaces/trace/pods/task-a"), 2)
                    self.assertEqual(worker.wait(timeout=4), 0)
                    if jobs == "recreated":
                        self.assertEqual(result["status"], "FAILED")
                        self.assertEqual(result["errors"][0]["phase"], "Collect")
                        self.assertFalse((self.directory / "rank-0.etrace").exists())
                        return
                    self.assertEqual(result["kubernetes"]["verified_slots"], 1)
                self.assertEqual(result["status"], "COLLECTED", result)
                self.assertEqual(worker.wait(timeout=4), 0)
                self.assertEqual(
                    file_digest(self.directory / "run.json"), result["bundles"][node]["bundle_digest"]
                )
                if download:
                    self.assertEqual(
                        file_digest(self.directory / "rank-0.etrace"),
                        result["bundles"][node]["bundle_digest"],
                    )
            finally:
                if worker.poll() is None:
                    worker.kill()
