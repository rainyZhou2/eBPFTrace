import json
import os
import secrets
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.presets.catalog import configs
from scripts.presets.smoke import load_plan


def render(profile, directory, *args):
    return subprocess.run([sys.executable, "-m", "scripts.presets", "render", profile,
                           "--out", str(directory), *args], capture_output=True, text=True, timeout=10)


def credentials():
    return dict(os.environ, ETRACE_INGEST_TOKEN_0=secrets.token_hex(32), ETRACE_INGEST_TOKEN_1=secrets.token_hex(32),
                ETRACE_READER_TOKEN=secrets.token_hex(32), ETRACE_WRITER_TOKEN=secrets.token_hex(32),
                ETRACE_COLLECTOR="localhost:4317", CLICKHOUSE_ADDR="localhost:9440",
                CLICKHOUSE_USER="etrace", CLICKHOUSE_PASSWORD=secrets.token_hex(32),
                ETRACE_WORKER_ID="worker-0")


class Presets(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.args = ["--tenant", "team", "--job", "trial", "--target", "node-a=22"]

    def test_offline_profile_has_no_backend(self):
        path = self.root / "doctor"
        result = render("doctor", path)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("etrace doctor", (path / "doctor.sh").read_text())
        self.assertFalse((path / "collector.yaml").exists())

    def test_profiles_bind_only_declared_hosts_and_pass_runtime_validation(self):
        env = credentials()
        for profile in ("cpu", "gpu-training", "nccl", "inference", "sdk-only"):
            with self.subTest(profile=profile):
                path = self.root / profile
                options = ["--target", "node-b=23"] if profile == "nccl" else []
                result = render(profile, path, *self.args, *options)
                self.assertEqual(result.returncode, 0, result.stderr)
                def read(name):
                    return json.loads((path / (name + ".yaml")).read_text())

                for name, expected in configs(load_plan(path)):
                    self.assertEqual(read(name), expected)
                    if name != "migrate":
                        self.assertTrue(expected["admin"]["listen"].startswith("127.0.0.1:"))
                worker = read("graph-worker")
                self.assertTrue(worker["lease"]["k8s_enabled"])
                self.assertTrue(read("migrate")["storage"]["options"]["auto_migrate"])
                self.assertEqual(read("query")["trace_backend"]["driver"], "storage")
                self.assertEqual([s["read_only"] for s in read("query")["auth"]["scoped_tokens"]], [True, False])
                agent = read("agent-node-a")
                self.assertEqual(agent["causality"]["linux_events"], profile != "sdk-only")
                if profile != "cpu":
                    self.assertEqual(agent["causality"]["sdk_peer_pid"], 22)
                if profile == "sdk-only":
                    self.assertFalse(agent["sources"])
                else:
                    self.assertEqual(agent["sources"][0]["options"]["gpu"]["enabled"], profile != "cpu")
                grants = read("collector")["fact_policy"]["evidence_grants"]
                self.assertEqual({g["host"] for g in grants}, {"node-a", "node-b"} if options else {"node-a"})
                self.assertTrue(all(g["job"] == "trial" for g in grants))
                self.assertEqual(any(g["provider"] == "etrace-nccl" for g in grants), profile in ("nccl", "gpu-training"))
                for service in ("collector", "query", "graph-worker"):
                    store = read(service)["storage"]
                    self.assertEqual(store["driver"], "clickhouse")
                    self.assertTrue(store["options"]["tls_ca_file"])
                    self.assertFalse(store["options"]["auto_migrate"])
                for config in path.glob("*.yaml"):
                    self.assertNotIn(env["ETRACE_READER_TOKEN"], config.read_text())
                    if "ETRACE_BINARY" in os.environ:
                        role = "agent" if config.stem.startswith("agent-") else config.stem
                        subprocess.run([os.environ["ETRACE_BINARY"], role, "-config", str(config), "-check-config"],
                                       env=env, timeout=10, check=True)

    def test_local_profiles_isolate_control_and_sdk_without_backend(self):
        for name in ("local", "local-low-overhead", "local-training", "local-inference"):
            path = self.root / name
            result = render(name, path, *self.args)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(sorted(p.name for p in path.iterdir()), ["inventory.json", "local-node-a.yaml"])
            cfg = dict(configs(load_plan(path)))["local-node-a"]
            self.assertEqual(cfg["schema"], "etrace.local/v1")
            self.assertNotIn("exporter", cfg)
            self.assertFalse(cfg["baseline"]["gpu_launches"])
            self.assertFalse(cfg["causality"]["adaptive"])
            self.assertEqual(cfg["causality"]["target_pid"], 22)
            if name in ("local-training", "local-inference"):
                self.assertNotEqual(cfg["control"]["socket"], cfg["causality"]["sdk_socket"])
                self.assertEqual(cfg["causality"]["sdk_peer_pid"], 22)
            if "ETRACE_BINARY" in os.environ:
                subprocess.run([os.environ["ETRACE_BINARY"], "agent", "--local", "--check-config",
                                "--config", str(path / "local-node-a.yaml")], check=True, timeout=10)

    def test_invalid_inventory_never_runs_checks(self):
        for plan in (dict(profile=[]), dict(profile="cpu", tenant="team", job="trial", nodes={"a": "23"}),
                     dict(profile="cpu", tenant=True, job="trial", nodes={"a": 23})):
            (self.root / "inventory.json").write_text(json.dumps(plan))
            with self.assertRaises(ValueError):
                load_plan(self.root)

    def test_invalid_or_duplicate_targets_do_not_publish_partial_configuration(self):
        path = self.root / "invalid"
        for profile, extra in (("nccl", []), ("cpu", ["--target", "node-a=3"]),
                               ("gpu-training", ["--target", "../bad=2"]), ("cpu", ["--target", "bad=0"])):
            result = render(profile, path, *self.args, *extra)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(path.exists())
        path.mkdir()
        result = render("cpu", path, *self.args)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(list(path.iterdir()))
