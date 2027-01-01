# SPDX-License-Identifier: Apache-2.0
from contextlib import redirect_stderr, redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import socket
import struct
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import deepseek
from facts import read_rows


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.shard = self.root / "model-00001-of-000001.safetensors"
        config = b'{"vocab_size": 1000}'
        index = json.dumps(
            dict(metadata=dict(total_size=4), weight_map={"w": self.shard.name})
        ).encode()
        (self.root / "config.json").write_bytes(config)
        (self.root / "model.safetensors.index.json").write_bytes(index)
        header = b'{"w":{"dtype":"BF16","shape":[2],"data_offsets":[0,4]}} '
        self.shard.write_bytes(struct.pack("<Q", len(header)) + header + bytes(4))
        hashes = hashlib.sha256(config).hexdigest(), hashlib.sha256(index).hexdigest()
        fixtures = patch.dict(deepseek.SNAPSHOTS, {hashes: ("test", "local")})
        fixtures.start()
        self.addCleanup(fixtures.stop)
        digests = patch.dict(
            deepseek.SHARDS, {"local": {self.shard.name: hashlib.sha256(self.shard.read_bytes()).hexdigest()}}
        )
        digests.start()
        self.addCleanup(digests.stop)

    def test_reject_same_size_corruption(self):
        self.shard.write_bytes(self.shard.read_bytes()[:-1] + b"x")
        with self.assertRaisesRegex(ValueError, "SHA256 mismatch"):
            deepseek.inspect_snapshot(self.root)

    def test_digests_cover_each_revision(self):
        for _, revision in deepseek.SNAPSHOTS.values():
            self.assertTrue(deepseek.SHARDS[revision])
            for digest in deepseek.SHARDS[revision].values():
                self.assertRegex(digest, r"^[a-f0-9]{64}$")

    def test_only_allowlisted_metadata_pairs(self):
        snapshot = deepseek.inspect_snapshot(self.root)
        self.assertEqual(snapshot["tensor_bytes"], 4)
        for name in ("config.json", "model.safetensors.index.json"):
            path = self.root / name
            original = path.read_bytes()
            path.write_bytes(original + b" ")
            with self.assertRaisesRegex(ValueError, "unrecognized"):
                deepseek.inspect_snapshot(self.root)
            path.write_bytes(original)

    def test_shard_layout_and_truncation(self):
        extra = self.root / "other.safetensors"
        extra.touch()
        with self.assertRaisesRegex(ValueError, "unexpected"):
            deepseek.inspect_snapshot(self.root)
        extra.unlink()
        self.shard.write_bytes(self.shard.read_bytes()[:-1])
        with self.assertRaisesRegex(ValueError, "payload size"):
            deepseek.inspect_snapshot(self.root)
        self.shard.write_bytes(b"version https://git-lfs.github.com/spec/v1")
        with self.assertRaisesRegex(ValueError, "header"):
            deepseek.inspect_snapshot(self.root)
        self.shard.unlink()
        with self.assertRaisesRegex(ValueError, "missing"):
            deepseek.inspect_snapshot(self.root)


class TokenTest(unittest.TestCase):
    def setUp(self):
        self.engine = Mock()
        self.checked = deepseek.CheckedEngine(self.engine, 1000)
        self.checked.add_request("key", {"prompt_token_ids": [1, 2]}, None)

    def emit(self, tokens, finished=False):
        self.engine.step.return_value = [
            SimpleNamespace(
                request_id="key",
                outputs=[SimpleNamespace(token_ids=tokens)],
                finished=finished,
            )
        ]
        self.checked.step()

    def test_output_snapshot_and_little_endian_digest(self):
        buffer = [9]
        self.emit([])
        self.emit(buffer)
        buffer.append(258)
        self.emit(buffer, True)
        rows = {"key": dict(output_tokens=2)}
        self.checked.attach(rows)
        self.assertEqual(
            rows["key"]["output_ids_sha256"],
            hashlib.sha256(bytes([9, 0, 0, 0, 2, 1, 0, 0])).hexdigest(),
        )
        self.assertEqual(
            set(rows["key"]), {"output_tokens", "output_ids_sha256", "prompt_ids_sha256"}
        )

    def test_no_partial_empty_invalid_or_rewritten_token_streams(self):
        for ids in ([], [-1], [1000], [True], [0, 1]):
            with self.assertRaises(ValueError):
                self.emit(ids, True)
        self.emit([9])
        with self.assertRaises(ValueError):
            self.emit([8, 7], True)
        with self.assertRaises(ValueError):
            self.checked.attach({"key": dict(output_tokens=2)})
        with self.assertRaises(ValueError):
            self.checked.add_request("key", {"prompt_token_ids": [2]}, None)


class EngineBoundary:
    def __init__(self):
        self.engine_core = SimpleNamespace(
            engine_core=SimpleNamespace(scheduler=self), shutdown=Mock()
        )
        self.running = {}
        self.waiting = []
        self.kv_cache_manager = SimpleNamespace(usage=0.2)

    def add_request(self, key, inputs, params):
        self.running[key] = SimpleNamespace(
            prompt=len(inputs["prompt_token_ids"]), limit=params.max_tokens, ids=[]
        )

    def has_unfinished_requests(self):
        return bool(self.running)

    def schedule(self):
        counts = {k: 1 if r.ids else r.prompt for k, r in self.running.items()}
        cached = {k: r.prompt + len(r.ids) - 1 for k, r in self.running.items() if r.ids}
        return SimpleNamespace(
            num_scheduled_tokens=counts,
            total_num_scheduled_tokens=sum(counts.values()),
            scheduled_new_reqs=[
                SimpleNamespace(req_id=k, num_computed_tokens=0) for k in counts if k not in cached
            ],
            scheduled_cached_reqs=SimpleNamespace(
                req_ids=list(cached), num_computed_tokens=list(cached.values())
            ),
            scheduled_spec_decode_tokens={},
        )

    def step(self):
        self.schedule()
        results = []
        for key, request in list(self.running.items()):
            request.ids.append(len(request.ids))
            finished = len(request.ids) == request.limit
            output = SimpleNamespace(
                token_ids=request.ids, finish_reason="length" if finished else None
            )
            results.append(SimpleNamespace(request_id=key, outputs=[output], finished=finished))
            if finished:
                del self.running[key]
        return results


class BenchmarkTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name) / "trial"
        self.argv = [
            "--model",
            tmp.name,
            "--out",
            str(self.out),
            "--tp",
            "4",
            "--clock-error-ns",
            "1000",
            "--rounds",
            "2",
        ]
        env = patch.dict(os.environ, {"CUDA_VISIBLE_DEVICES": "0,1,2,3"})
        env.start()
        self.addCleanup(env.stop)

    def test_device_and_workload_bounds(self):
        for opt, value in (
            ("--rounds", "1"),
            ("--max-model-len", "507"),
            ("--gpu-memory-utilization", "nan"),
            ("--tp", "2"),
        ):
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                deepseek.parse_args(self.argv + [opt, value])
        os.environ["CUDA_VISIBLE_DEVICES"] = "1,1,2,3"
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            deepseek.parse_args(self.argv)

    def exercise(self, *options):
        args = deepseek.parse_args(self.argv + list(options))
        engine = EngineBoundary()
        dist = SimpleNamespace(is_initialized=lambda: False)
        modules = {
            "vllm": SimpleNamespace(SamplingParams=SimpleNamespace),
            "torch": SimpleNamespace(distributed=dist),
            "torch.distributed": dist,
        }
        with (
            patch.dict(sys.modules, modules),
            patch("deepseek.importlib.metadata.version", return_value="0.10.1"),
            patch("deepseek.inspect_snapshot", return_value=dict(vocab_size=1000)),
            patch("deepseek.load_engine", return_value=engine),
            redirect_stdout(io.StringIO()),
        ):
            deepseek.measure(args)
        engine.engine_core.shutdown.assert_called_once()
        return json.loads((self.out / "result.json").read_text())

    def test_plain_replay_excludes_warmup_and_does_not_publish_raw_tokens(self):
        result = self.exercise("--plain")
        self.assertEqual(result["status"], "PASS")
        self.assertIsNone(result["evidence"])
        self.assertFalse((self.out / "events.jsonl").exists())
        samples = list(read_rows(self.out / "rounds.jsonl"))
        self.assertEqual(samples, result["runs"])
        self.assertEqual(result["summary"]["requests"], 12)
        self.assertEqual(result["summary"]["output_tokens"], 404)
        self.assertTrue(result["summary"]["output_hashes_stable"])
        self.assertNotIn("prompt_token_ids", json.dumps(samples))
        self.assertNotIn('"token_ids"', json.dumps(samples))
        self.assertGreater(result["summary"]["tokens_per_s"], 0)
        with self.assertRaises(FileExistsError):
            self.exercise("--plain")
        samples[1]["requests"]["round-1-0"]["output_ids_sha256"] = "changed"
        self.assertFalse(deepseek.summarize(samples)["output_hashes_stable"])
        samples[1]["requests"]["round-1-0"]["prompt_ids_sha256"] = "changed"
        with self.assertRaisesRegex(ValueError, "workload changed"):
            deepseek.summarize(samples)

    @unittest.skipUnless(hasattr(socket, "SCM_CREDENTIALS"), "requires Linux UDS credentials")
    def test_traced_replay_checks_actual_sdk_receipts(self):
        result = self.exercise()
        self.assertTrue(result["evidence"]["complete"])
        self.assertEqual(sum(result["evidence"]["outputs"].values()), 404)
        self.assertFalse(any(result["delivery"].values()))


if __name__ == "__main__":
    unittest.main()
