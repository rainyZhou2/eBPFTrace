# SPDX-License-Identifier: Apache-2.0
import base64
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
STORAGE = ROOT / "sdk/storage"


@unittest.skipUnless(sys.platform == "linux", "requires Linux process scope and dynamic loader")
class CheckpointGpuTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import test_storage_capture
        cls.capture = test_storage_capture.NativeStorage
        cls.capture.setUpClass()
        cls.addClassCleanup(cls.capture.doClassCleanups)
        build = tempfile.TemporaryDirectory()
        cls.addClassCleanup(build.cleanup)
        cls.library = Path(build.name) / "bridge.so"
        cls.binary = Path(build.name) / "trainer"
        flags = [os.environ.get("CXX", "c++"), "-std=c++20", "-Wall", "-Wextra", "-Werror", "-pthread"]
        subprocess.run([*flags, "-I", ROOT / "sdk/cupti", "-fPIC", "-shared", ROOT / "test/sdk/checkpoint_gpu_bridge.cpp",
                        "-o", cls.library], timeout=90, check=True)
        subprocess.run([*flags, "-I", STORAGE, STORAGE / "storage_capture.cpp", STORAGE / "checkpoint_gpu.cpp",
                        ROOT / "test/sdk/checkpoint_gpu.cpp", "-o", cls.binary, "-ldl", "-lz"], timeout=90, check=True)

    def test_only_observed_single_stream_submissions_follow_a_successful_join(self):
        import storage_capture
        import etrace_storage
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        for mode in ("ok", "unloaded", "pending", "failed_join", "launch_failed", "stale", "boot",
                     "missing_gpu", "push_failed", "pop_failed", "changed_gpu", "ambiguous_stream"):
            with self.subTest(mode=mode):
                native = self.capture()
                self.addCleanup(native.doCleanups)
                folder, placement = native.prepare("rpc")
                result = subprocess.run([self.binary, folder, self.library, mode], check=True, timeout=10,
                                        stdout=subprocess.PIPE, text=True)
                sources = [("client", "trainer", "trainer-boot", folder / "client"),
                           ("server", "server", "boot", folder / "server"),
                           ("trainer", "trainer", "foreign" if mode == "boot" else boot, folder / "gpu")]
                capture = storage_capture.assemble(placement, sources)
                rows = etrace_storage.export(capture, host="trainer", job="job", cluster="cluster")["events"]
                if mode != "ok":
                    self.assertNotIn("gpu_kernel", capture.get("join", {}))
                    self.assertFalse(any("resources" in r for r in rows if "workload_phase" in r))
                    continue
                wait, = [r for r in rows if "workload_phase" in r]
                self.assertEqual(wait["workload_phase"]["phase"], "CHECKPOINT_WAIT")
                self.assertEqual(wait["workload_phase"]["engine_version"], "storage-v1")
                resources = {r["kind"]: (base64.b64decode(r["opaque_id"]).decode(), int(r["generation"]))
                             for r in wait["resources"] if r["scope"] == "trainer"}
                self.assertEqual(resources["cuda_external"], (result.stdout, 1))
                self.assertEqual(resources["checkpoint_gpu"], ("a"*32, 3))
                self.assertEqual(resources["checkpoint_stream"], ("b"*32 + ":45:13", 11))
                self.assertTrue(resources["checkpoint_process"][0].startswith(boot + ":"))
                self.assertGreater(resources["checkpoint_process"][1], 0)

    @unittest.skipUnless(os.environ.get("ETRACE_REPLAY_BIN"), "requires the Linux replay binary")
    def test_native_checkpoint_and_cupti_contract_replay(self):
        import storage_capture
        from etrace_storage import export, identity

        native = self.capture()
        self.addCleanup(native.doCleanups)
        folder, placement = native.prepare("rpc")
        command = subprocess.run([self.binary, folder, self.library, "ok"], check=True, timeout=10,
                                 stdout=subprocess.PIPE, text=True)
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        capture = storage_capture.assemble(placement, [("client", "trainer", "trainer-boot", folder / "client"),
                                                 ("server", "server", "boot", folder / "server"),
                                                 ("trainer", "trainer", boot, folder / "gpu")])
        events = [event for host in ("server", "trainer")
                  for event in export(capture, job="job", cluster="cluster", host=host)["events"]]
        wait, = [event for event in events if "workload_phase" in event]
        marker = capture["join"]["gpu_kernel"]
        process = identity("process", "trainer", f"{boot}:{marker['pid']}", marker["process_generation"])
        device = identity("gpu", "trainer", "a" * 32, 1)
        context = identity("cuda_context", "trainer", "b" * 32 + ":45", 1)
        stream = identity("cuda_stream", "trainer", "b" * 32 + ":45:13", 11)
        token = identity("cuda_external", "trainer", command.stdout, 1)
        scope = dict(process=process, namespace_tgid=marker["pid"], host_tgid=marker["pid"],
                     host_boot_id=boot, pid_namespace=str(marker["pid_namespace"]), device=device,
                     physical_device=device, context=context, stream=stream)

        def stamp(ns):
            return dict(raw_ns=ns, normalized_ns=ns, uncertainty_ns=0, calibration_epoch=1, domain="unix")

        target = dict(source_instance="device", sequence="1")
        events.append(dict(id=target, provider="etrace-cupti", schema_version=1, contract_revision=1,
                           job_id="job", host_id="trainer", execution_scope=scope, stamp=stamp(92), actor=stream,
                           resources=[device, context, stream, token], activity=dict(activity_kind="cuda_kernel",
                           stream_sequence="1", predecessors_complete=True, end=stamp(98))))
        window = dict(job_id="job", tenant="tenant", begin_ns="1", end_ns="100", revision="1",
                      input_cutoff_ns="500", target=target, events=events)
        for valid in (True, False):
            if not valid:
                process["generation"] = str(marker["process_generation"] + 1)
            run = subprocess.run([os.environ["ETRACE_REPLAY_BIN"], "causality-replay", "--json"],
                                 input=json.dumps(window), capture_output=True, text=True, timeout=10)
            self.assertEqual(run.returncode, 0, run.stderr)
            report = json.loads(run.stdout)
            bound = any(edge["prerequisite"] == wait["id"] and edge["dependent"] == target and
                        edge["grade"] == "SEMANTIC" and edge["relation"] == "EXECUTION_ORDER"
                        for edge in report.get("edges", []))
            self.assertEqual(bound, valid, report)
            if valid:
                self.assertEqual(report["status"], "COMPLETE", report)
                self.assertFalse(report.get("peer_gpu_impact_ns"))
