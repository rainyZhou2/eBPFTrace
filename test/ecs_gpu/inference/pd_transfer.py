# SPDX-License-Identifier: Apache-2.0
"""Check one isolated 70B prefill-to-decode transfer over two loopback API tunnels."""

import argparse
from decimal import Decimal, InvalidOperation
import hashlib
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import secrets
import time

from engines import PD, private_address, service_name


REQUESTS = "request_success_total"
EXTERNAL = "prompt_tokens_by_source_total"
BYTES = "nixl_bytes_transferred_sum"
TRANSFERS = "nixl_bytes_transferred_count"
ERRORS = (
    "nixl_num_failed_transfers_total",
    "nixl_num_failed_notifications_total",
    "nixl_num_kv_expired_reqs_total",
)
METRICS = (REQUESTS, EXTERNAL, BYTES, TRANSFERS, *ERRORS)
PROMPT_TOKENS = 128
BLOCK_SIZE = 16


def counters(body, model):
    selected = {}
    seen = set()
    for line in body.decode("utf-8").splitlines():
        if not line.startswith("vllm:"):
            continue
        key, _, sample = line[5:].partition("{")
        if key not in METRICS:
            continue
        raw, _, text = sample.partition("} ")
        labels = dict(re.findall(r'([a-z_]+)="([a-zA-Z0-9_-]+)"', raw))
        if labels.get("model_name") != model or labels.get("engine") != "0":
            raise ValueError("unexpected model or engine in dedicated PD metrics")
        if key == EXTERNAL and labels.get("source") != "external_kv_transfer":
            continue
        identity = key, labels.get("finished_reason") if key == REQUESTS else None
        if identity in seen:
            raise ValueError("duplicate metric series")
        seen.add(identity)
        try:
            value = Decimal(text)
        except InvalidOperation as exc:
            raise ValueError("invalid PD metric") from exc
        if not value.is_finite() or not 0 <= value < 2**53 or value != value.to_integral_value():
            raise ValueError("PD metrics must be nonnegative exact integer counters")
        selected[key] = selected.get(key, 0) + int(value)
    if set(selected) != set(METRICS):
        raise ValueError(f"missing vLLM metrics: {sorted(set(METRICS) - selected.keys())}")
    return selected


def transfer_parameters(params, model, request_id, host, port):
    fixed = dict(
        do_remote_prefill=True,
        do_remote_decode=False,
        remote_engine_id=model,
        remote_host=host,
        remote_port=port,
        tp_size=8,
    )
    if (
        not isinstance(params, dict)
        or params.keys() != fixed.keys() | {"remote_request_id", "remote_block_ids"}
        or any(type(params[k]) is not type(v) or params[k] != v for k, v in fixed.items())
        or not re.fullmatch(
            rf"cmpl-{re.escape(request_id)}-0-[0-9a-f]{{8}}", str(params["remote_request_id"])
        )
    ):
        raise ValueError("prefill transfer identity, topology or endpoint mismatch")
    groups = params["remote_block_ids"]
    if (
        not isinstance(groups, list)
        or len(groups) != 1
        or not isinstance(groups[0], list)
        or len(groups[0]) != PROMPT_TOKENS // BLOCK_SIZE
        or any(type(i) is not int or not 0 <= i < 2**31 for i in groups[0])
        or len(set(groups[0])) != len(groups[0])
    ):
        raise ValueError("invalid remote KV block set")
    return params


def verify(before, after):
    delta = []
    for old, new in zip(before, after):
        diff = {k: new[k] - old[k] for k in METRICS}
        if min(diff.values()) < 0 or any(diff[k] for k in ERRORS):
            raise ValueError("counter reset, failed transfer, notification or expired KV")
        if diff[REQUESTS] != 1:
            raise ValueError("expected exactly one isolated request per engine")
        delta.append(diff)
    producer, consumer = delta
    if (
        producer[EXTERNAL]
        or not PROMPT_TOKENS - 1 <= consumer[EXTERNAL] <= PROMPT_TOKENS
        or consumer[BYTES] <= 0
        or consumer[TRANSFERS] <= 0
    ):
        raise ValueError("no consistent external token and NIXL transfer evidence")
    return dict(prefill=producer, decode=consumer)


def call(port, deadline, payload=None, request_id=None):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("PD request budget exhausted")
    connection = HTTPConnection("127.0.0.1", port, timeout=min(remaining, 45))
    try:
        if payload is None:
            connection.request("GET", "/metrics")
        else:
            connection.request(
                "POST",
                "/v1/completions",
                json.dumps(payload),
                {"Content-Type": "application/json", "X-Request-Id": request_id},
            )
        response = connection.getresponse()
        limit = 4 << 20 if payload is None else 64 << 10
        data = response.read(limit + 1)
        if response.status != 200 or len(data) > limit or time.monotonic() > deadline:
            raise RuntimeError(
                f"PD endpoint failed or exceeded size/time budget: HTTP {response.status}"
            )
        return data
    finally:
        connection.close()


def execute(args, record):
    request_id = secrets.token_hex(16)
    prompt = [2000 + int(b) for b in bytes.fromhex(request_id)] * 8
    ports = (args.prefill_port, args.decode_port)
    models = [service_name(PD, args.run_id, i) for i in range(2)]
    deadline = time.monotonic() + 90

    def sample():
        return [counters(call(port, deadline), name) for port, name in zip(ports, models)]

    before = sample()
    record("before", request_id=request_id, counters=before, synthetic=True)
    params = dict(do_remote_decode=True, do_remote_prefill=False)
    for rank, count in enumerate((1, 8)):
        payload = dict(
            model=models[rank],
            prompt=prompt,
            max_tokens=count,
            temperature=0,
            ignore_eos=True,
            stream=False,
            add_special_tokens=False,
            kv_transfer_params=params,
        )
        body = call(ports[rank], deadline, payload, request_id)
        reply = json.loads(body)
        usage = reply.get("usage", {})
        if (
            reply.get("id") != f"cmpl-{request_id}"
            or reply.get("model") != models[rank]
            or usage.get("prompt_tokens") != PROMPT_TOKENS
            or usage.get("completion_tokens") != count
            or len(reply.get("choices", [])) != 1
            or reply["choices"][0].get("finish_reason") != "length"
        ):
            raise ValueError("unexpected PD request identity or incomplete generation")
        if rank == 0:
            params = transfer_parameters(
                reply.get("kv_transfer_params"),
                models[0],
                request_id,
                args.prefill_host,
                args.side_port,
            )
        record(
            "completion",
            model=models[rank],
            request_id=request_id,
            prompt_tokens=PROMPT_TOKENS,
            completion_tokens=count,
            response_sha256=hashlib.sha256(body).hexdigest(),
            remote_request_id=params["remote_request_id"],
        )
    after = sample()
    record("after", counters=after)
    record("transfer_observed", request_id=request_id, delta=verify(before, after))


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--prefill-host", required=True, type=private_address)
    parser.add_argument("--prefill-port", default=8100, type=int)
    parser.add_argument("--decode-port", default=8200, type=int)
    parser.add_argument("--side-port", default=5600, type=int)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    if args.prefill_port == args.decode_port or not all(
        1024 <= p <= 65535 for p in (args.prefill_port, args.decode_port, args.side_port)
    ):
        parser.error("require two distinct loopback API ports and ports within 1024..65535")
    args.out.mkdir(mode=0o700)
    with (args.out / "pd.jsonl").open("x", buffering=1) as stream:

        def record(event, **fields):
            row = dict(event=event, time_ns=time.time_ns(), run_id=args.run_id, **fields)
            stream.write(json.dumps(row) + "\n")

        try:
            execute(args, record)
        except Exception as exc:
            record("failed", error=type(exc).__name__)
            raise


if __name__ == "__main__":
    os.umask(0o077)
    main()
