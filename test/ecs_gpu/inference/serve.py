# SPDX-License-Identifier: Apache-2.0
"""Validate an immutable checkpoint or supervise a private, time-limited engine."""

import argparse
import hashlib
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time

from engines import (
    PD,
    PROFILES,
    command,
    environment,
    headless,
    runtime,
    service_name,
    validate_topology,
)
from weights import inspect_service


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--profile", choices=PROFILES, required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--verify-only", action="store_true")
    mode.add_argument("--check-runtime", action="store_true")
    parser.add_argument("--model", type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--run-id")
    parser.add_argument("--nodes", nargs=2, metavar=("HEAD", "WORKER"))
    parser.add_argument("--node-rank", type=int, choices=(0, 1))
    parser.add_argument("--nic")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--master-port", type=int)
    parser.add_argument("--startup-seconds", type=int, default=1800)
    parser.add_argument("--duration-seconds", type=int, default=300)
    args = parser.parse_args(argv)
    args.checkpoint = "r1-70b" if args.profile == PD else args.profile
    if not args.check_runtime and not args.model:
        parser.error("checkpoint verification and startup require --model")
    if args.verify_only:
        return args
    if args.nodes and args.master_port is None:
        args.master_port = 5600 if args.profile == PD else 29500
    if not all(1024 <= p <= 65535 for p in (args.port, args.master_port) if p is not None):
        parser.error("ports must be 1024..65535")
    if not 30 <= args.startup_seconds <= 7200 or not 1 <= args.duration_seconds <= 7200:
        parser.error("startup must be 30..7200 s and runtime 1..7200 s")
    try:
        validate_topology(args)
    except ValueError as exc:
        parser.error(str(exc))
    if not args.check_runtime:
        if not args.out:
            parser.error("provide --out")
        try:
            args.served_name = service_name(args.profile, args.run_id, args.node_rank)
        except ValueError as exc:
            parser.error(str(exc))
        args.model = args.model.resolve(strict=True)
        args.out = args.out.resolve()
        if args.out.is_relative_to(args.model) or "%" in str(args.out):
            parser.error("output must be outside the checkpoint, with no percent signs")
    return args


def probe(port, name, timeout):
    request = dict(model=name, prompt="A short test", max_tokens=1, temperature=0, stream=False)
    connection = HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        connection.request(
            "POST", "/v1/completions", json.dumps(request), {"Content-Type": "application/json"}
        )
        response = connection.getresponse()
        if response.status == 503:
            return None
        if response.status != 200:
            raise RuntimeError(f"synthetic startup request failed: HTTP {response.status}")
        body = response.read(65537)
        if len(body) > 65536:
            raise ValueError("oversized completion response")
        reply = json.loads(body)
    except ConnectionRefusedError:
        return None
    finally:
        connection.close()
    if (
        reply.get("model") != name
        or reply.get("usage", {}).get("completion_tokens") != 1
        or len(reply.get("choices", [])) != 1
        or reply["choices"][0].get("finish_reason") not in ("stop", "length")
    ):
        raise ValueError("invalid model name or incomplete startup response")
    return dict(
        model=name,
        synthetic=True,
        completion_tokens=1,
        response_sha256=hashlib.sha256(body).hexdigest(),
    )


def stop_group(process, grace=15):
    try:
        os.killpg(process.pid, signal.SIGTERM)
        deadline = time.monotonic() + grace
        while time.monotonic() < deadline:
            process.poll()
            os.killpg(process.pid, 0)
            time.sleep(0.1)
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait(timeout=5)


def supervise(args, argv, env, record):
    if not headless(args):
        with socket.socket() as check:
            check.bind(("127.0.0.1", args.port))
    cancelled = False

    def cancel(signum, frame):
        nonlocal cancelled
        cancelled = True

    previous = {sig: signal.signal(sig, cancel) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        with (args.out / "engine.log").open("xb") as log:
            process = subprocess.Popen(
                argv,
                env=env,
                start_new_session=True,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
            try:
                record("started", pid=process.pid)
                deadline = time.monotonic() + args.startup_seconds
                if headless(args):
                    # Headless workers cannot attest to API readiness on another host.
                    deadline += args.duration_seconds
                ready = False
                while not cancelled:
                    if process.poll() is not None:
                        if headless(args) and process.returncode == 0:
                            record("worker_exited")
                            return
                        raise RuntimeError(f"engine exited before stop: {process.returncode}")
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        if not ready:
                            raise TimeoutError("worker lifetime or startup deadline exceeded")
                        record("window_ended")
                        return
                    if not headless(args) and not ready:
                        result = probe(args.port, args.served_name, min(60, remaining))
                        if result:
                            if time.monotonic() > deadline or process.poll() is not None:
                                raise RuntimeError("late response or engine exited during startup")
                            record("synthetic_completion", **result)
                            ready = True
                            deadline = time.monotonic() + args.duration_seconds
                    time.sleep(min(1, remaining))
                raise InterruptedError("shutdown requested")
            finally:
                stop_group(process)
                record("stopped", returncode=process.returncode)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def main(args):
    if args.verify_only:
        print(json.dumps(dict(checkpoint=inspect_service(args.model, args.checkpoint))))
        return
    host = runtime(args)
    if args.check_runtime:
        print(json.dumps(dict(runtime=host)))
        return
    args.out.mkdir(mode=0o700)
    with (args.out / "lifecycle.jsonl").open("x", buffering=1) as stream:

        def record(event, **fields):
            row = dict(event=event, time_ns=time.time_ns(), run_id=args.run_id, **fields)
            stream.write(json.dumps(row) + "\n")
            print(json.dumps(row), flush=True)

        try:
            pin = inspect_service(args.model, args.checkpoint)
            argv = command(args)
            settings = dict(
                checkpoint=pin,
                runtime=host,
                argv=argv,
                run_id=args.run_id,
                profile=args.profile,
                startup_seconds=args.startup_seconds,
                duration_seconds=args.duration_seconds,
                nodes=args.nodes,
                node_rank=args.node_rank,
                nic=args.nic,
                master_port=args.master_port,
            )
            (args.out / "settings.json").write_text(json.dumps(settings, indent=2) + "\n")
            record("verified", revision=pin["revision"])
            supervise(args, argv, environment(args), record)
        except Exception as exc:
            record("failed", error=type(exc).__name__)
            raise


if __name__ == "__main__":
    os.umask(0o077)
    try:
        main(parse_args())
    except (ValueError, RuntimeError, OSError, ImportError, subprocess.SubprocessError) as exc:
        sys.exit(f"serve: {exc}")
