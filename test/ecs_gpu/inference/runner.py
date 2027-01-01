# SPDX-License-Identifier: Apache-2.0
"""Local vLLM acceptance workload on generated weights, with no remote model access."""

import argparse
from contextlib import nullcontext
import hashlib
import importlib.metadata
import json
import os
import random
from pathlib import Path
import tempfile
import time

from facts import audit, capture
from workload import run, submit


def build_model(path):
    import torch
    from transformers import LlamaConfig, LlamaForCausalLM

    torch.manual_seed(27)
    config = LlamaConfig(
        vocab_size=1024,
        hidden_size=512,
        intermediate_size=1024,
        num_hidden_layers=4,
        num_attention_heads=8,
        num_key_value_heads=4,
        max_position_embeddings=1024,
    )
    model = LlamaForCausalLM(config).half().eval()
    model.save_pretrained(path, safe_serialization=True)
    return hashlib.sha256((path / "model.safetensors").read_bytes()).hexdigest()


def load_engine(path, args):
    from vllm.engine.arg_utils import EngineArgs
    from vllm.v1.engine.llm_engine import LLMEngine

    config = EngineArgs(
        model=str(path),
        trust_remote_code=False,
        skip_tokenizer_init=True,
        enforce_eager=True,
        enable_prefix_caching=False,
        enable_chunked_prefill=True,
        tensor_parallel_size=args.tp,
        distributed_executor_backend="mp" if args.tp > 1 else "uni",
        disable_custom_all_reduce=True,
        disable_log_stats=True,
        block_size=16,
        num_gpu_blocks_override=args.blocks,
        dtype="float16",
        seed=27,
        max_model_len=768,
        max_num_batched_tokens=256,
        max_num_seqs=3,
        gpu_memory_utilization=0.2,
    )
    engine = LLMEngine.from_engine_args(config)
    for trial in range(2):
        submit(engine, None, f"warmup-{trial}", 320, 5)
        for _ in range(20):
            engine.step()
            if not engine.has_unfinished_requests():
                break
        else:
            raise TimeoutError("warmup failed to drain")
    return engine


def compare(engine, args, out, version):
    schedule = [(True, False), (False, True)] * 8
    random.Random(981).shuffle(schedule)
    (out / "schedule.json").write_text(json.dumps(schedule))
    for n, pair in enumerate(schedule):
        for traced in pair:
            arm = out / f"{n}-{'traced' if traced else 'plain'}"
            arm.mkdir(mode=0o700)
            context = (
                capture(arm, version, time.time_ns(), args.clock_error_ns)
                if traced
                else nullcontext((None, {}))
            )
            with context as (cb, counts), (arm / "timeline.jsonl").open("x") as log:
                sample = run(engine, "control", cb, log)
            if traced:
                evidence = audit(arm)
                outputs = {
                    key: row["output_tokens"] for key, row in sample["requests"].items()
                }
                if (
                    not evidence["complete"]
                    or evidence["outputs"] != outputs
                    or any(counts.values())
                ):
                    raise ValueError("lost observations during A/B test")
                sample.update(evidence=evidence, delivery=counts)
            (arm / "result.json").write_text(json.dumps(sample, allow_nan=False))


def measure(args):
    version = importlib.metadata.version("vllm")
    if version != "0.10.1":
        raise RuntimeError("requires the pinned vLLM scheduler implementation")
    out = args.out.resolve()
    out.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(prefix="local-weights-") as tmp:
        weights = build_model(Path(tmp))
        engine = load_engine(Path(tmp), args)
        try:
            if args.pairs:
                compare(engine, args, out, version)
            epoch = time.time_ns()
            receiver = (
                nullcontext((None, {}))
                if args.plain
                else capture(out, version, epoch, args.clock_error_ns)
            )
            with (
                (out / "timeline.jsonl").open("x", buffering=1) as stream,
                receiver as (callbacks, counts),
            ):
                samples = [
                    run(engine, case, callbacks, stream)
                    for case in ("control", "stall", "recovery")
                ]
        finally:
            import torch.distributed as dist

            try:
                engine.engine_core.shutdown()
            finally:
                if dist.is_initialized():
                    dist.destroy_process_group()
    expected = {
        key: row["output_tokens"]
        for case in samples
        for key, row in case["requests"].items()
    }
    evidence = None if args.plain else audit(out)
    complete = args.plain or (
        evidence["complete"]
        and evidence["outputs"] == expected
        and not any(counts.values())
    )
    checks = {
        "prefill": all(s["batches"]["PREFILL"] > 0 for s in samples),
        "decode": all(s["batches"]["DECODE"] > 0 for s in samples),
        "mixed": all(s["batches"]["MIXED"] > 0 for s in samples),
        "waiting": all(s["peak_waiting"] > 0 for s in samples),
        "kv_pressure": all(s["peak_kv_fraction"] >= 0.8 for s in samples),
        "stall_detected_in_host_itl": samples[1]["itl_ns"]["p99"] >= 80_000_000,
    }
    data = dict(
        status="PASS" if complete else "FAIL",
        vllm=version,
        torch=importlib.metadata.version("torch"),
        weights_sha256=weights,
        generated_weights=True,
        online=False,
        tensor_parallel=args.tp,
        mode="plain" if args.plain else "etrace",
        host_clock_error_ns=args.clock_error_ns,
        max_kv_blocks=args.blocks,
        enqueue_and_output_scope="in_process_host",
        runs=samples,
        delivery=counts,
        evidence=evidence,
        observations=checks,
        device_wait_ns=None,
        cross_host_kv="BLOCKED",
        pd_disaggregation="BLOCKED",
    )
    (out / "result.json").write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
    print(
        json.dumps(dict(status=data["status"], observations=checks, delivery=counts)),
        flush=True,
    )
    if not complete:
        raise RuntimeError("incomplete inference event stream")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--tp", type=int, choices=(1, 2), default=1)
    parser.add_argument("--blocks", type=int, choices=(64, 256), default=64)
    parser.add_argument("--clock-error-ns", type=int, required=True)
    parser.add_argument("--plain", action="store_true")
    parser.add_argument("--pairs", action="store_true")
    options = parser.parse_args()
    if not 0 < options.clock_error_ns <= 1_000_000_000:
        parser.error("clock error must be between 1 ns and 1 s")
    if len(
        os.environ.get("CUDA_VISIBLE_DEVICES", "").split(",")
    ) != options.tp or not os.getenv("CUDA_VISIBLE_DEVICES"):
        parser.error("select exactly --tp devices through CUDA_VISIBLE_DEVICES")
    measure(options)
