# SPDX-License-Identifier: Apache-2.0
from contextlib import redirect_stderr
import hashlib
import io
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import unittest
from unittest.mock import patch

import deepseek
import engines
import serve
import weights


class CheckpointTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.shard = self.path / "model_mtp.safetensors"
        self.shard.write_bytes((2).to_bytes(8, "little") + b"{}abcd")
        metadata = {
            name: b"{}"
            for name in (
                "config.json",
                "tokenizer.json",
                "generation_config.json",
                "tokenizer_config.json",
            )
        }
        metadata[weights.INDEX] = json.dumps(
            {
                "weight_map": {"w": self.shard.name},
                "metadata": {"total_size": 1},
            }
        ).encode() + b" " * (1 << 20)
        for name, data in metadata.items():
            (self.path / name).write_bytes(data)
        self.pin = dict(
            repository="test",
            revision="fixture",
            shard_bytes=self.shard.stat().st_size,
            sha256={k: hashlib.sha256(v).hexdigest() for k, v in metadata.items()},
        )
        for item in (
            patch.dict(weights.CATALOG, {"fixture": self.pin}),
            patch.dict(
                weights.SHARDS, {"fixture": {self.shard.name: weights.shard_digest(self.shard)}}
            ),
        ):
            item.start()
            self.addCleanup(item.stop)

    def test_repacked_total_does_not_override_hash_or_lfs_bytes(self):
        result = weights.inspect_service(self.path, "fixture")
        self.assertEqual((result["tensor_bytes"], result["index_tensor_bytes"]), (4, 1))
        with self.assertRaisesRegex(ValueError, "oversized"):
            deepseek.inspect_snapshot(self.path)
        with patch.dict(self.pin, {"shard_bytes": 1}), self.assertRaisesRegex(ValueError, "LFS"):
            weights.inspect_service(self.path, "fixture")
        self.shard.write_bytes(self.shard.read_bytes()[:-1] + b"e")
        with self.assertRaisesRegex(ValueError, "SHA256"):
            weights.inspect_service(self.path, "fixture")

    def test_reject_code_symlink_or_tokenizer_tampering(self):
        code = self.path / "modeling.py"
        code.touch()
        with self.assertRaisesRegex(ValueError, "unexpected"):
            weights.inspect_service(self.path, "fixture")
        code.unlink()
        tokenizer = self.path / "tokenizer.json"
        tokenizer.unlink()
        tokenizer.symlink_to("config.json")
        with self.assertRaisesRegex(ValueError, "link"):
            weights.inspect_service(self.path, "fixture")
        tokenizer.unlink()
        tokenizer.write_bytes(b"[]")
        with self.assertRaisesRegex(ValueError, "tokenizer"):
            weights.inspect_service(self.path, "fixture")

    def test_pin_coverage_and_offline_allowlist(self):
        for profile, count in (("r1-70b", 17), ("v4-flash-fp8", 46), ("r1-0528-int4", 64)):
            pin = weights.CATALOG[profile]
            self.assertRegex(pin["revision"], r"^[0-9a-f]{40}$")
            self.assertEqual(len(pin["sha256"]), 5)
            shards = weights.SHARDS[pin["revision"]]
            self.assertEqual(len(shards), count)
            for sha in (*shards.values(), *pin["sha256"].values()):
                self.assertRegex(sha, r"^[0-9a-f]{64}$")
            self.assertEqual(
                (pin["sha256"]["config.json"], pin["sha256"][weights.INDEX]) in deepseek.SNAPSHOTS,
                profile == "r1-70b",
            )


def inventory():
    return "\n".join(
        f"{n}, GPU-abcdef01-0234-1234-abcd-00000000000{n}, NVIDIA L20, 8.9, 46068, 46000, 580.1"
        for n in range(8)
    )


def topology(rank):
    return ["--nodes", "172.20.0.1", "172.20.0.2", "--nic", "eth0", "--node-rank", str(rank)]


def args_for(profile, *opts):
    return serve.parse_args(
        [
            "--profile",
            profile,
            "--run-id",
            "exp1",
            "--model",
            str(Path(__file__).parent),
            "--out",
            "/tmp/engine-out",
            *opts,
        ]
    )


class EngineTest(unittest.TestCase):
    def test_loopback_only_and_no_remote_code_or_ambient_secrets(self):
        for profile in ("r1-70b", "v4-flash-fp8"):
            args = args_for(profile)
            argv = engines.command(args)
            self.assertEqual(argv[argv.index("--host") + 1], "127.0.0.1")
            self.assertNotIn("--trust-remote-code", argv)
            self.assertIn("safetensors", argv)
            with patch.dict(os.environ, {"HF_TOKEN": "test", "PYTHONPATH": "test"}):
                env = engines.environment(args)
            self.assertEqual(env["HF_HUB_OFFLINE"], "1")
            self.assertNotIn("HF_TOKEN", env)
            self.assertNotIn("PYTHONPATH", env)
            if profile == "v4-flash-fp8":
                self.assertIn("sglang.launch_server", argv)
                self.assertEqual(env["SGLANG_DSV4_FP4_EXPERTS"], "0")

    def test_distinct_two_node_modes(self):
        for n in range(2):
            args = args_for("r1-0528-int4", *topology(n))
            argv = engines.command(args)
            self.assertEqual("--headless" in argv, n == 1)
            self.assertIn("--pipeline-parallel-size", argv)
            self.assertEqual(argv[argv.index("--master-addr") + 1], args.nodes[0])
            self.assertEqual(engines.environment(args)["VLLM_HOST_IP"], args.nodes[n])
            args = args_for(engines.PD, *topology(n))
            env = engines.environment(args)
            self.assertEqual(env["VLLM_NIXL_SIDE_CHANNEL_HOST"], args.nodes[n])
            self.assertEqual(env["UCX_NET_DEVICES"], args.nic)
            argv = engines.command(args)
            self.assertNotIn("--headless", argv)
            self.assertNotIn("--pipeline-parallel-size", argv)
            config = json.loads(argv[argv.index("--kv-transfer-config") + 1])
            self.assertEqual(config["kv_load_failure_policy"], "fail")
            self.assertEqual(config["kv_role"], ("kv_producer", "kv_consumer")[n])
            self.assertEqual(config["engine_id"], args.served_name)
            self.assertEqual(args.checkpoint, "r1-70b")

    def test_bad_topologies_or_budgets(self):
        for profile, opts in (
            ("r1-70b", ["--node-rank", "0"]),
            ("r1-70b", ["--duration-seconds", "0"]),
            ("r1-70b", ["--port", "1"]),
            ("r1-70b", ["--run-id", "../fail"]),
            ("r1-0528-int4", []),
            ("r1-0528-int4", topology(1) + ["--nic", "eth0,eth1"]),
            (engines.PD, topology(1) + ["--nodes", "1.2.3.4", "10.0.0.1"]),
            (engines.PD, topology(1) + ["--nodes", "10.0.0.1", "10.0.0.1"]),
        ):
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                args_for(profile, *opts)

    def test_device_bounds(self):
        rows = inventory()
        self.assertEqual(len(engines.inventory("r1-70b", rows)), 8)
        with self.assertRaisesRegex(ValueError, "Hopper"):
            engines.inventory("v4-flash-fp8", rows)
        for broken in (
            rows.replace("46000", "42000"),
            rows.split("\n", 1)[1],
            rows.replace("000000000007", "000000000006"),
        ):
            with self.assertRaises(ValueError):
                engines.inventory("r1-70b", broken)

    def test_runtime_checks_route_versions_and_isolated_cuda(self):
        args = args_for(engines.PD, *topology(1))
        route = json.dumps([dict(dev="eth0", prefsrc=args.nodes[1])])
        libs = dict(version="0.18.1", torch="2", cuda="12.8", devices=8, nccl=True)
        with (
            patch.object(sys, "platform", "linux"),
            patch.dict(os.environ, CUDA_VISIBLE_DEVICES=engines.DEVICES),
            patch("engines.metadata.version", return_value="0.18.1") as version,
            patch("engines.query") as query,
        ):
            query.side_effect = [inventory(), "", route, json.dumps(libs), "0.9.0"]
            self.assertEqual(engines.runtime(args)["nixl"], "0.9.0")
            for rows in (
                ["42"],
                ["", "[]"],
                ["", route, json.dumps(dict(libs, devices=4))],
                ["", route, json.dumps(libs), "0.1"],
            ):
                query.side_effect = [inventory(), *rows]
                with self.assertRaises(ValueError):
                    engines.runtime(args)
            version.return_value = "0.10.1"
            query.side_effect = [inventory(), "", route]
            with self.assertRaisesRegex(ValueError, "0.18.1"):
                engines.runtime(args)


CONTROL_SERVER = """
from http.server import BaseHTTPRequestHandler, HTTPServer
import json, sys
class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(dict(model=req["model"], usage=dict(completion_tokens=1),
                                         choices=[dict(finish_reason="length")])).encode())
HTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
"""


class SupervisorTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.args = args_for("r1-70b", "--duration-seconds", "1")
        self.args.out = Path(tmp.name)
        self.events = []
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.args.port = sock.getsockname()[1]

    def supervise(self, code):
        def record(event, **fields):
            self.events.append((event, fields))

        serve.supervise(
            self.args,
            [sys.executable, "-I", "-B", "-c", code, str(self.args.port)],
            engines.environment(self.args),
            record,
        )

    def test_real_loopback_and_process_reaping(self):
        self.supervise(CONTROL_SERVER)
        self.assertEqual(
            [e for e, _ in self.events],
            ["started", "synthetic_completion", "window_ended", "stopped"],
        )
        with self.assertRaises(ProcessLookupError):
            os.kill(self.events[0][1]["pid"], 0)

    def test_startup_timeout_reaps_child(self):
        self.args.startup_seconds = 0.05
        with self.assertRaises(TimeoutError):
            self.supervise("import time; time.sleep(60)")
        self.assertEqual([e for e, _ in self.events], ["started", "stopped"])

    def test_unexpected_exit_is_not_readiness(self):
        with self.assertRaisesRegex(RuntimeError, "before stop"):
            self.supervise("raise SystemExit(7)")
        self.assertEqual(self.events[-1], ("stopped", {"returncode": 7}))
