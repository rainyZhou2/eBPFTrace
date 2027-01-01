# SPDX-License-Identifier: Apache-2.0
"""Offline, fixed-token R1 Distill acceptance on revision-pinned HF snapshots."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import re
import struct
import time

from facts import audit, capture
from workload import percentiles, run


SHARDS = json.loads(Path(__file__).with_name("shards.json").read_bytes())
SNAPSHOTS = {
    # SHA256(config.json), SHA256(model.safetensors.index.json) at each HF revision.
    (
        "2c003fe40b13d2d1f372254d77177ed753176150f3d424d1b5ad22ff1d78a987",
        "6bd0c2b1bdb158258e07fcfee6e6347edae0540a68c84182e8ef12388158a4e0",
    ): ("DeepSeek-R1-Distill-Qwen-32B", "711ad2ea6aa40cfca18895e8aca02ab92df1a746"),
    (
        "95ef9768e4741543dbfaf0c274f101855883ff338b235c99eca2b6a4f4abee12",
        "3b91e78c60e2708c9354d46fe4fc20520d0a12713e13d5ffab60118305c96620",
    ): ("DeepSeek-R1-Distill-Llama-70B", "b1c0b44b4369b597ad119a196caf79a9c40e141e"),
}


def metadata(path):
    if not path.is_file() or not 0 < path.stat().st_size <= 1 << 20:
        raise ValueError(f"missing or oversized {path.name}")
    data = path.read_bytes()
    return json.loads(data), hashlib.sha256(data).hexdigest()


def shard_digest(path):
    sha = hashlib.sha256()
    with path.open("rb") as stream:
        while data := stream.read(4 << 20):
            sha.update(data)
    return sha.hexdigest()


def inspect_snapshot(path):
    config, config_hash = metadata(path / "config.json")
    index, index_hash = metadata(path / "model.safetensors.index.json")
    if (config_hash, index_hash) not in SNAPSHOTS:
        raise ValueError(f"unrecognized R1 config/index SHA256: {config_hash}, {index_hash}")
    model, revision = SNAPSHOTS[config_hash, index_hash]
    names = set(index["weight_map"].values())
    expected = SHARDS[revision]
    if not names or names != expected.keys() or names != {p.name for p in path.glob("*.safetensors")}:
        raise ValueError("missing or unexpected safetensors shards")
    size = 0
    for name in sorted(names):
        shard = path / name
        if not re.fullmatch(r"model-\d+-of-\d+\.safetensors", name) or not shard.is_file():
            raise ValueError("invalid safetensors shard")
        with shard.open("rb") as stream:
            header = int.from_bytes(stream.read(8), "little")
            payload = os.fstat(stream.fileno()).st_size - header - 8
            if not 0 < header <= 1 << 20 or payload <= 0:
                raise ValueError(f"invalid safetensors header in {name}")
            size += payload
    if size != index["metadata"]["total_size"]:
        raise ValueError("safetensors payload size disagrees with index")
    ordered = sorted(names)
    with ThreadPoolExecutor(max_workers=4) as workers:
        hashes = dict(zip(ordered, workers.map(shard_digest, (path / n for n in ordered))))
    for name, sha in hashes.items():
        if sha != expected[name]:
            raise ValueError(f"SHA256 mismatch for {name}")
    return dict(
        model=model,
        revision=revision,
        config_sha256=config_hash,
        index_sha256=index_hash,
        shards=len(names),
        shard_sha256=hashes,
        tensor_bytes=size,
        vocab_size=config["vocab_size"],
    )


def token_digest(tokens):
    return hashlib.sha256(struct.pack(f"<{len(tokens)}I", *tokens)).hexdigest()


class CheckedEngine:
    """Validate cumulative outputs while the engine still owns the token buffers."""

    def __init__(self, engine, vocab_size):
        self.engine = engine
        self.engine_core = engine.engine_core
        self.vocab_size = vocab_size
        self.prompts = {}
        self.outputs = {}

    def add_request(self, key, inputs, params):
        if key in self.prompts:
            raise ValueError("duplicate request")
        self.prompts[key] = token_digest(inputs["prompt_token_ids"])
        self.outputs[key] = ()
        self.engine.add_request(key, inputs, params)

    def step(self):
        results = self.engine.step()
        for result in results:
            key = result.request_id
            (output,) = result.outputs
            current = tuple(output.token_ids)
            previous = self.outputs[key]
            if current == previous and not result.finished:
                continue
            if (
                not current
                or current[:-1] != previous
                or type(current[-1]) is not int
                or not 0 <= current[-1] < self.vocab_size
            ):
                raise ValueError("invalid or discontinuous cumulative token IDs")
            self.outputs[key] = current
        return results

    def has_unfinished_requests(self):
        return self.engine.has_unfinished_requests()

    def attach(self, requests):
        if not requests or self.outputs.keys() != requests.keys():
            raise ValueError("request set mismatch")
        for key, row in requests.items():
            tokens = self.outputs[key]
            if not tokens or len(tokens) != row["output_tokens"]:
                raise ValueError("incomplete generated token stream")
            row.update(prompt_ids_sha256=self.prompts[key], output_ids_sha256=token_digest(tokens))


def summarize(samples):
    requests = [row for sample in samples for row in sample["requests"].values()]
    prompts, outputs = set(), set()
    for sample in samples:
        rows = [row for _, row in sorted(sample["requests"].items())]
        prompts.add(tuple((r["prompt_ids_sha256"], r["output_tokens"]) for r in rows))
        outputs.add(tuple(r["output_ids_sha256"] for r in rows))
        if sample["fault"] or not all(sample["batches"].get(k) for k in ("PREFILL", "DECODE")):
            raise ValueError("missing inference phases or unexpected injected pause")
    if len(prompts) != 1 or not requests:
        raise ValueError("workload changed between rounds")
    count = sum(r["output_tokens"] for r in requests)
    return dict(
        rounds=len(samples),
        requests=len(requests),
        prompt_tokens=sum(r["prompt_tokens"] for r in requests),
        output_tokens=count,
        output_hashes_stable=len(outputs) == 1,
        tokens_per_s=count * 1e9 / sum(s["duration_ns"] for s in samples),
        round_tokens_per_s=percentiles(s["tokens_per_s"] for s in samples),
        peak_kv_fraction=max(s["peak_kv_fraction"] for s in samples),
        ttft_ns=percentiles(r["ttft_ns"] for r in requests),
        tpot_ns=percentiles(r["tpot_ns"] for r in requests),
        itl_ns=percentiles(t for r in requests for t in r["itl_ns"]),
    )


def load_engine(args):
    from vllm.engine.arg_utils import EngineArgs
    from vllm.v1.engine.llm_engine import LLMEngine

    config = EngineArgs(
        model=str(args.model.resolve(strict=True)),
        trust_remote_code=False,
        load_format="safetensors",
        generation_config="vllm",
        skip_tokenizer_init=True,
        enforce_eager=True,
        enable_prefix_caching=False,
        enable_chunked_prefill=True,
        tensor_parallel_size=args.tp,
        distributed_executor_backend="mp" if args.tp > 1 else "uni",
        disable_custom_all_reduce=True,
        disable_log_stats=True,
        block_size=16,
        dtype="bfloat16",
        seed=27,
        max_model_len=args.max_model_len,
        max_num_batched_tokens=args.max_num_batched_tokens,
        max_num_seqs=args.max_num_seqs,
        gpu_memory_utilization=args.gpu_memory_utilization,
    )
    return LLMEngine.from_engine_args(config)


def trial(engine, vocab_size, name, cb, stream):
    checked = CheckedEngine(engine, vocab_size)
    sample = run(checked, name, cb, stream)
    checked.attach(sample["requests"])
    return sample


def measure(args):
    version = importlib.metadata.version("vllm")
    if version != "0.10.1":
        raise RuntimeError("requires vLLM 0.10.1 V1 scheduler")
    snapshot = inspect_snapshot(args.model)
    out = args.out.resolve()
    out.mkdir(mode=0o700)
    settings = dict(
        **snapshot,
        vllm=version,
        torch=importlib.metadata.version("torch"),
        tensor_parallel=args.tp,
        devices=os.environ["CUDA_VISIBLE_DEVICES"],
        max_model_len=args.max_model_len,
        max_num_batched_tokens=args.max_num_batched_tokens,
        max_num_seqs=args.max_num_seqs,
        gpu_memory_utilization=args.gpu_memory_utilization,
        dtype="bfloat16",
        mode="plain" if args.plain else "etrace",
        host_clock_error_ns=args.clock_error_ns,
        enqueue_and_output_scope="in_process_host",
        token_hash_encoding="sha256_uint32_le",
        generated_weights=False,
        synthetic_prompts=True,
        online=False,
    )
    (out / "settings.json").write_text(json.dumps(settings, indent=2) + "\n")
    engine = load_engine(args)
    samples = []
    try:
        vocab = snapshot["vocab_size"]
        with (out / "warmup.jsonl").open("x") as stream:
            warmup = trial(engine, vocab, "warmup", None, stream)
            stream.write(json.dumps(warmup, allow_nan=False) + "\n")
        receiver = (
            nullcontext((None, {}))
            if args.plain
            else capture(out, version, time.time_ns(), args.clock_error_ns)
        )
        with (
            receiver as (cb, counts),
            (out / "timeline.jsonl").open("x", buffering=1) as stream,
            (out / "rounds.jsonl").open("x", buffering=1) as rounds,
        ):
            for n in range(args.rounds):
                sample = trial(engine, vocab, f"round-{n}", cb, stream)
                rounds.write(json.dumps(sample, allow_nan=False) + "\n")
                samples.append(sample)
    finally:
        import torch.distributed as dist

        try:
            engine.engine_core.shutdown()
        finally:
            if dist.is_initialized():
                dist.destroy_process_group()
    expected = {key: row["output_tokens"] for s in samples for key, row in s["requests"].items()}
    evidence = None if args.plain else audit(out)
    complete = args.plain or (
        evidence["complete"] and evidence["outputs"] == expected and not any(counts.values())
    )
    result = dict(
        **settings,
        status="PASS" if complete else "FAIL",
        summary=summarize(samples),
        evidence=evidence,
        delivery=counts,
        runs=samples,
    )
    (out / "result.json").write_text(json.dumps(result, allow_nan=False, indent=2) + "\n")
    print(json.dumps(dict(status=result["status"], summary=result["summary"])), flush=True)
    if not complete:
        raise RuntimeError("incomplete inference evidence")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--tp", required=True, type=int, choices=(1, 2, 4, 8))
    parser.add_argument("--clock-error-ns", required=True, type=int)
    parser.add_argument("--plain", action="store_true")
    parser.add_argument("--rounds", type=int, choices=range(2, 9), default=3)
    parser.add_argument("--max-num-seqs", type=int, choices=range(1, 7), default=3)
    parser.add_argument("--max-model-len", type=int, default=768)
    parser.add_argument("--max-num-batched-tokens", type=int, default=256)
    parser.add_argument("--gpu-memory-utilization", type=float, default=0.9)
    args = parser.parse_args(argv)
    if not 0 < args.clock_error_ns <= 1_000_000_000:
        parser.error("clock error must be between 1 ns and 1 s")
    if not 0.5 <= args.gpu_memory_utilization <= 0.95:
        parser.error("GPU memory fraction must be in [0.5, 0.95]")
    if not 508 <= args.max_model_len <= 4096 or not 128 <= args.max_num_batched_tokens <= 4096:
        parser.error("model length must be 508..4096 and batch tokens 128..4096")
    devices = os.environ.get("CUDA_VISIBLE_DEVICES", "").split(",")
    if (
        len(devices) != args.tp
        or len(set(devices)) != args.tp
        or not all(re.fullmatch(r"[0-7]", d) for d in devices)
    ):
        parser.error("select exactly --tp distinct L20 device indices via CUDA_VISIBLE_DEVICES")
    return args


if __name__ == "__main__":
    os.umask(0o077)
    os.environ.update(
        HF_HUB_OFFLINE="1",
        TRANSFORMERS_OFFLINE="1",
        HF_HUB_DISABLE_TELEMETRY="1",
        VLLM_NO_USAGE_STATS="1",
        VLLM_DO_NOT_TRACK="1",
        DO_NOT_TRACK="1",
        VLLM_USE_V1="1",
        VLLM_ENABLE_V1_MULTIPROCESSING="0",
        VLLM_WORKER_MULTIPROC_METHOD="spawn",
        VLLM_HOST_IP="127.0.0.1",
    )
    measure(parse_args())
