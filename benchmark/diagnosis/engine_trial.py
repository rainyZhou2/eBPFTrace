# SPDX-License-Identifier: Apache-2.0
"""Fixed token replay and one-shot stage delays for dedicated SGLang/vLLM installations."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import json
import os
import random
import re
import ssl
import time
from urllib.parse import urlsplit

from allocation import delay, private, read_json, require, result, unique


def _write(path, value):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(value, stream)
    except BaseException:
        path.unlink(missing_ok=True)
        raise


def attach(callbacks, scheduler, directory, *, ingress=None, observed=None, monitor=None, **options):
    """Attach on the dedicated engine thread. Optional ingress resolves authenticated native ID mappings."""
    root = private(directory)

    def phase(native_id, stage):
        rid = ingress(native_id) if ingress else native_id
        if not isinstance(rid, str) or not re.fullmatch("[a-f0-9]{32}", rid):
            return
        if observed:
            observed(rid, stage)
        inject(root, rid, stage, monitor=monitor)

    return callbacks.attach(scheduler, phase_sink=phase, **options)


def inject(directory, request_id, stage, *, monitor=None):
    """Call at the actual lab scheduler boundary, with the ingress request ID propagated unchanged."""
    if not re.fullmatch("[a-f0-9]{32}", request_id):
        return False
    root = private(directory)
    path = root / (request_id + ".plan")
    try:
        plan = read_json(path)
    except FileNotFoundError:
        return False
    require(plan["id"] == request_id and type(plan["delay_ms"]) is int and 1 <= plan["delay_ms"] <= 2000)
    require(type(plan["expires_ns"]) is int)
    remaining = plan["expires_ns"] - time.time_ns()
    if stage != plan["case"] or not plan["delay_ms"] * 10**6 < remaining <= 45 * 10**9:
        return False
    # Exclusive acquisition permits only one rank to arm a given stage.
    receipt = root / (request_id + ".receipt")
    try:
        fd = os.open(receipt, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    except FileExistsError:
        return False
    with os.fdopen(fd, "w") as stream:
        require(path.exists() and time.time_ns() < plan["expires_ns"])
        if monitor:
            monitor.edge(stage, True)
        try:
            result = delay(plan)
        finally:
            if monitor:
                monitor.edge(stage, False)
        require(result["end_ns"] <= plan["expires_ns"])
        json.dump(result, stream)
    return True


def _send(params, prompt, identifier, count):
    endpoint = urlsplit(params["origin"])
    require(endpoint.scheme == "https" and endpoint.hostname and not endpoint.username and not endpoint.password
            and not endpoint.query and not endpoint.fragment and endpoint.path in ("", "/"))
    context = ssl.create_default_context(cafile=params.get("ca"))
    context.load_cert_chain(params["cert"], params["key"])
    connection = http.client.HTTPSConnection(endpoint.hostname, endpoint.port, context=context, timeout=30)
    body = dict(model=params["model"], prompt=prompt, max_tokens=count, temperature=0,
                stream=True, stream_options={"include_usage": True}, ignore_eos=True)
    start = time.time_ns()
    try:
        connection.request("POST", "/v1/completions", body=json.dumps(body),
                           headers={"Content-Type": "application/json", "X-Request-Id": identifier})
        with connection.getresponse() as stream:
            require(stream.status == 200 and stream.getheader("Content-Type", "").startswith("text/event-stream"))
            first = last = usage = None
            remaining = 1 << 20
            for _ in range(256):
                raw = stream.readline(65537)
                remaining -= len(raw)
                require(raw.endswith(b"\n") and remaining >= 0 and len(raw) <= 65536)
                line = raw.strip()
                if not line or line.startswith(b":"):
                    continue
                require(line.startswith(b"data:"))
                payload = line[5:].strip()
                if payload == b"[DONE]":
                    break
                response = json.loads(payload, object_pairs_hook=unique)
                require("error" not in response)
                if response.get("usage"):
                    usage = response["usage"]
                for choice in response["choices"]:
                    require(choice["index"] == 0)
                    if choice.get("text"):
                        last = time.time_ns()
                        first = first or last
            else:
                raise ValueError("unterminated engine response")
            require(first and usage and usage["prompt_tokens"] == len(prompt) and usage["completion_tokens"] == count)
            return dict(request_id=identifier, input_tokens=len(prompt), tokens=count,
                        arrival_ns=start, first_ns=first, last_ns=last)
    finally:
        connection.close()


def run(trial, request, params):
    root = private(params["plans"])
    vocab = params["vocab_size"]
    require(type(vocab) is int and 256 <= vocab <= 1 << 20 and params["engine"] == trial["profile"])
    case = trial["case"]
    if case not in params["phases"] and case != "control":
        return None
    rng = random.Random(trial["workload_seed"])
    def prompts():
        return [[rng.randrange(128, vocab) for _ in range(size)] for size in request["input_lengths"]]
    warm, measured = prompts(), prompts()
    if request["prefix_tokens"]:
        prefix = request["prefix_tokens"]
        measured[1][:prefix] = warm[1][:prefix]
    if case == "prefix_miss":
        measured[1][0] = 128 + (warm[1][0] - 127) % (vocab - 128)
    def rid(index, iteration):
        return hashlib.sha256(f"{trial['attempt']}/{iteration}/{index}".encode()).hexdigest()[:32]
    with ThreadPoolExecutor(max_workers=2) as pool:
        def replay(iteration, batch):
            futures = [pool.submit(_send, params, prompt, rid(i, iteration), request["output_tokens"])
                       for i, prompt in enumerate(batch)]
            return [task.result(timeout=45) for task in futures]
        replay(0, warm)
        selected = rid(0 if case == "short_input" else 1, 1)
        plan, receipt = root / (selected + ".plan"), root / (selected + ".receipt")
        require(not plan.exists() and not receipt.exists())
        before = dict(armed=False, engine=params["engine"])
        start = time.time_ns()
        expires = min(params["expires_ns"], start + 45 * 10**9)
        if case != "control":
            _write(plan, dict(id=selected, case=case, delay_ms=trial["delay_ms"], expires_ns=expires))
        try:
            clients = replay(1, measured)
            end = time.time_ns()
            spans = [] if case == "control" else [read_json(receipt)]
        finally:
            if case != "control":
                plan.unlink(missing_ok=True)
                receipt.unlink(missing_ok=True)
    after = dict(armed=plan.exists() or receipt.exists(), engine=params["engine"])
    return result(trial, request, before, after, start, end, spans, operations=clients,
                  injected_request_id=selected if spans else None)
