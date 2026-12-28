# SPDX-License-Identifier: Apache-2.0
"""A single authorized two-host GPU transfer. The peer runs once per scheduled attempt."""

import argparse
from datetime import timedelta
import hashlib
import json
import os
from pathlib import Path
import socket
import ssl
import time
from urllib.parse import urlsplit

from allocation import delay, read_json, require, result, unique


def _tls(params, server):
    purpose = ssl.Purpose.CLIENT_AUTH if server else ssl.Purpose.SERVER_AUTH
    ctx = ssl.create_default_context(purpose, cafile=params["ca"])
    ctx.verify_mode = ssl.CERT_REQUIRED
    ctx.load_cert_chain(params["cert"], params["key"])
    return ctx


def _send(stream, data):
    stream.write(json.dumps(data, allow_nan=False).encode() + b"\n")
    stream.flush()


def _read(stream):
    payload = stream.readline(8193)
    require(len(payload) <= 8192 and payload.endswith(b"\n"))
    return json.loads(payload, object_pairs_hook=unique)


def _binding(params, sock):
    require(hashlib.sha256(sock.getpeercert(binary_form=True)).hexdigest() == params["peer_cert_sha256"])


def _ready():
    if not os.environ.get("CUDA_VISIBLE_DEVICES"):
        return False
    import torch
    return torch.cuda.is_available() and torch.distributed.is_nccl_available()


def _transfer(request, params, rank, stream):
    import torch
    import torch.distributed as dist
    endpoint = urlsplit(params["rendezvous"])
    require(endpoint.scheme == "tcp" and endpoint.hostname and endpoint.port and not endpoint.username
            and not endpoint.password and not endpoint.fragment and not endpoint.path and not endpoint.query)
    require(request["transport"] in ("rdma", "socket") and request["payload_bytes"] == 65536)
    # Both endpoints force the chosen NCCL network, and a separate observer verifies actual selection.
    os.environ["NCCL_NET"] = "IB" if request["transport"] == "rdma" else "Socket"
    os.environ["NCCL_IB_DISABLE"] = "0" if request["transport"] == "rdma" else "1"
    os.environ.update(ETRACE_TRIAL_ID=request["id"], ETRACE_TRIAL_ATTEMPT=request["attempt"],
                      ETRACE_TRIAL_MODE=request["mode"])
    torch.cuda.set_device(0)
    dist.init_process_group("nccl", init_method=params["rendezvous"], world_size=2, rank=rank,
                            timeout=timedelta(seconds=30))
    spans = []
    try:
        for iteration in range(3 if request["case"] == "recovery" else 2):
            case = request["case"] if iteration == 1 else "control"
            torch.manual_seed(request["workload_seed"] + iteration)
            source = torch.randint(0, 256, (65536,), dtype=torch.uint8, device="cuda:0")
            received = torch.empty_like(source)
            dist.barrier()
            torch.cuda.synchronize()
            if iteration == 1:
                start = time.time_ns()
            if rank == 0:
                if case in ("slow_sender", "one_way", "recovery"):
                    spans.append(delay(request))
                sent = time.time_ns()
                dist.send(source, 1)
                torch.cuda.synchronize()
                peer = _read(stream)
                require(peer["iteration"] == iteration and peer["verified"] is True)
                if iteration == 1:
                    spans.extend(peer["injected"])
                    record = dict(send_ns=sent, delivered_ns=peer["delivered_ns"], consumed_ns=peer["consumed_ns"])
            else:
                dist.recv(received, 0)
                torch.cuda.synchronize()
                delivered = time.time_ns()
                if case == "slow_consumer":
                    spans.append(delay(request))
                require(torch.equal(received, source))
                _send(stream, dict(iteration=iteration, verified=True, delivered_ns=delivered,
                                   consumed_ns=time.time_ns(), injected=spans))
        return start, time.time_ns(), spans, record if rank == 0 else None
    finally:
        dist.destroy_process_group()


def run(trial, request, params):
    if not _ready():
        return None
    settings = dict(network=params["rendezvous_id"], connected=False)
    with socket.create_connection((params["host"], params["port"]), timeout=10) as raw:
        with _tls(params, False).wrap_socket(raw, server_hostname=params["host"]) as sock:
            _binding(params, sock)
            sock.settimeout(40)
            with sock.makefile("rwb") as stream:
                _send(stream, request)
                ready = _read(stream)
                if ready.get("unavailable") is True:
                    return None
                require(ready["attempt"] == request["attempt"] and ready["host"] != params["host_id"])
                start, end, spans, record = _transfer(request, params, 0, stream)
                require(_read(stream) == {"closed": trial["attempt"]})
    require(raw.fileno() < 0)
    return result(trial, request, settings, dict(network=params["rendezvous_id"], connected=False),
                  start, end, spans, operations=[record], transport=trial["profile"])


def peer(path):
    from isolated import _request, validate
    from allocation import lease
    config = read_json(path)
    peer = config["listen"]
    require(config["isolated"] is True and config["automatic_expiry"] is True and time.time_ns() < config["expires_ns"])
    with socket.create_server((peer["host"], peer["port"]), backlog=1) as listener:
        listener.settimeout(60)
        raw, _ = listener.accept()
        with raw:
            raw.settimeout(40)
            with _tls(peer, True).wrap_socket(raw, server_side=True) as sock, sock.makefile("rwb") as stream:
                _binding(peer, sock)
                data = _read(stream)
                trial = {k: data[k] for k in ("id", "attempt", "mode", "family", "profile", "case", "repeat",
                                               "seed", "workload_seed", "delay_ms", "warmup", "measure")}
                validate(trial)
                require(trial["family"] == "T1" and data == _request(trial))
                params = lease(path, trial, 120)
                if not params or not _ready():
                    _send(stream, {"unavailable": True})
                    return 77
                _send(stream, {"attempt": trial["attempt"], "host": params["host_id"]})
                _transfer(data, params, 1, stream)
                _send(stream, {"closed": trial["attempt"]})
    return 0


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--peer", type=Path, required=True)
    raise SystemExit(peer(cli.parse_args().peer))
